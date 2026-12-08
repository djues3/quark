use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use quark_client::CoordinatorClient;
use quark_core::{block_offset::BlockOffsetIndex, proto};
use tokio::sync::OnceCell;

use crate::{QuarkError, core::strip_trailing_slash, error::Result};

const DEFAULT_CACHE_CAPACITY: usize = 256;

/// Finalized block layout for an immutable Quark file.
#[derive(Debug, Clone)]
pub struct CachedBlockMap {
    pub response: proto::GetFileBlocksResponse,
    pub offsets: BlockOffsetIndex,
}

impl CachedBlockMap {
    /// Total file size in bytes across all blocks.
    pub fn file_size(&self) -> u64 {
        self.offsets.file_end()
    }
}

struct BlockMapCacheState {
    entries: HashMap<String, Arc<OnceCell<Arc<CachedBlockMap>>>>,
    order: VecDeque<String>,
}

/// Bounded LRU + `OnceCell` cache mapping normalized Quark absolute paths to
/// finalized [`CachedBlockMap`] entries.
#[derive(Clone)]
pub struct BlockMapCache {
    capacity: usize,
    state: Arc<Mutex<BlockMapCacheState>>,
}

impl std::fmt::Debug for BlockMapCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let len = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len();
        f.debug_struct("BlockMapCache")
            .field("capacity", &self.capacity)
            .field("entries", &len)
            .finish()
    }
}

impl Default for BlockMapCache {
    fn default() -> Self {
        Self::new(DEFAULT_CACHE_CAPACITY)
    }
}

impl BlockMapCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: Arc::new(Mutex::new(BlockMapCacheState {
                entries: HashMap::new(),
                order: VecDeque::new(),
            })),
        }
    }

    fn get_or_create_cell(&self, key: &str) -> Arc<OnceCell<Arc<CachedBlockMap>>> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cell) = state.entries.get(key).cloned() {
            if state.order.back().map(String::as_str) != Some(key)
                && let Some(pos) = state.order.iter().position(|k| k == key)
            {
                state.order.remove(pos);
                state.order.push_back(key.to_owned());
            }
            return cell;
        }
        while state.entries.len() >= self.capacity {
            if let Some(oldest) = state.order.pop_front() {
                state.entries.remove(&oldest);
            } else {
                break;
            }
        }
        let cell = Arc::new(OnceCell::new());
        state.entries.insert(key.to_owned(), cell.clone());
        state.order.push_back(key.to_owned());
        cell
    }

    fn remove_if_same_cell(&self, key: &str, cell: &Arc<OnceCell<Arc<CachedBlockMap>>>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .entries
            .get(key)
            .is_some_and(|existing| Arc::ptr_eq(existing, cell))
        {
            state.entries.remove(key);
            if let Some(pos) = state.order.iter().position(|k| k == key) {
                state.order.remove(pos);
            }
        }
    }

    /// Fetch the finalized block map for `abs_path`, deduplicating concurrent
    /// coordinator RPCs for the same path.
    ///
    /// Returns `Ok(None)` without caching when any block still has provisional
    /// `size == 0` (e.g., immediately after upload before worker heartbeats report
    /// finalized block sizes).
    pub async fn get_or_fetch(
        &self,
        abs_path: &str,
        client: &CoordinatorClient,
    ) -> Result<Option<Arc<CachedBlockMap>>> {
        let key = strip_trailing_slash(abs_path);
        let cell = self.get_or_create_cell(key);
        if let Some(cached) = cell.get() {
            return Ok(Some(cached.clone()));
        }

        enum FetchError {
            Provisional,
            Failed(QuarkError),
        }

        let result = cell
            .get_or_try_init(|| async {
                let response = match client.clone().get_file_blocks(key).await {
                    Ok(response) => response,
                    Err(err) => return Err(FetchError::Failed(QuarkError::from(err))),
                };

                if response.blocks.iter().any(|b| b.size == 0) {
                    return Err(FetchError::Provisional);
                }

                let offsets =
                    match BlockOffsetIndex::try_new(response.blocks.iter().map(|b| b.size)) {
                        Some(offsets) => offsets,
                        None => {
                            return Err(FetchError::Failed(QuarkError::QuarkClientError(
                                quark_client::ClientError::InvalidArgument(format!(
                                    "invalid block sizes for {key}"
                                )),
                            )));
                        }
                    };

                Ok(Arc::new(CachedBlockMap { response, offsets }))
            })
            .await;

        match result {
            Ok(cached) => Ok(Some(cached.clone())),
            Err(FetchError::Provisional) => {
                self.remove_if_same_cell(key, &cell);
                Ok(None)
            }
            Err(FetchError::Failed(err)) => {
                self.remove_if_same_cell(key, &cell);
                Err(err)
            }
        }
    }

    /// Insert or replace the finalized cached block map for `abs_path`,
    /// maintaining LRU ordering and bounded capacity.
    pub fn insert(&self, abs_path: &str, map: Arc<CachedBlockMap>) {
        let key = strip_trailing_slash(abs_path);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = state.order.iter().position(|k| k == key) {
            state.order.remove(pos);
        } else {
            while state.entries.len() >= self.capacity {
                if let Some(oldest) = state.order.pop_front() {
                    state.entries.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        state
            .entries
            .insert(key.to_owned(), Arc::new(OnceCell::from(map)));
        state.order.push_back(key.to_owned());
    }

    /// Remove any cached block map for `abs_path`.
    pub fn invalidate(&self, abs_path: &str) {
        let key = strip_trailing_slash(abs_path);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.entries.remove(key).is_some()
            && let Some(pos) = state.order.iter().position(|k| k == key)
        {
            state.order.remove(pos);
        }
    }

    /// Remove any cached block maps for `abs_path` and all descendants beneath it.
    pub fn invalidate_prefix(&self, abs_path: &str) {
        let clean = strip_trailing_slash(abs_path);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if clean == "/" {
            state.entries.clear();
            state.order.clear();
            return;
        }
        let prefix = format!("{clean}/");
        state
            .entries
            .retain(|k, _| k != clean && !k.starts_with(&prefix));
        state
            .order
            .retain(|k| k != clean && !k.starts_with(&prefix));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quark_client::ClientIdentity;
    use uuid::Uuid;

    fn sample_map(size: u64) -> Arc<CachedBlockMap> {
        Arc::new(CachedBlockMap {
            response: proto::GetFileBlocksResponse {
                blocks: vec![proto::BlockLocation {
                    block_id: Some(proto::BlockId::from_uuid(Uuid::now_v7())),
                    size,
                    workers: vec![proto::WorkerInfo {
                        id: 1,
                        advertise_addr: "http://[::1]:51001".into(),
                    }],
                }],
            },
            offsets: BlockOffsetIndex::new([size]),
        })
    }

    fn unreachable_client() -> CoordinatorClient {
        let channel = tonic::transport::Endpoint::from_static("http://[::1]:1").connect_lazy();
        CoordinatorClient::from_channel(channel, ClientIdentity::new_client(1))
    }

    #[tokio::test]
    async fn insert_seeds_replaces_and_enforces_lru_capacity() {
        let cache = BlockMapCache::new(2);
        let client = unreachable_client();

        cache.insert("/a.csv/", sample_map(10));
        cache.insert("/b.csv", sample_map(20));

        // Both entries are served straight from cache without hitting coordinator.
        let a = cache
            .get_or_fetch("/a.csv", &client)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.file_size(), 10);
        let b = cache
            .get_or_fetch("/b.csv", &client)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b.file_size(), 20);

        // Replacing /a.csv updates its value and promotes it to MRU (making /b.csv oldest).
        cache.insert("/a.csv", sample_map(15));
        let a2 = cache
            .get_or_fetch("/a.csv", &client)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a2.file_size(), 15);

        // Inserting /c.csv evicts /b.csv while retaining /a.csv and /c.csv.
        cache.insert("/c.csv", sample_map(30));
        {
            let state = cache.state.lock().unwrap();
            assert_eq!(state.entries.len(), 2);
            assert_eq!(
                state.order.iter().map(String::as_str).collect::<Vec<_>>(),
                vec!["/a.csv", "/c.csv"]
            );
        }

        assert_eq!(
            cache
                .get_or_fetch("/a.csv", &client)
                .await
                .unwrap()
                .unwrap()
                .file_size(),
            15
        );
        assert_eq!(
            cache
                .get_or_fetch("/c.csv", &client)
                .await
                .unwrap()
                .unwrap()
                .file_size(),
            30
        );
    }
}
