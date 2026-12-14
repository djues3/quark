//! Shared connections and bounded per-job scan caches used for analysis range reads and artifact uploads.
use anyhow::{Context, ensure};
use bytes::Bytes;
use opendal::Operator;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::{FooterTail, ParquetMetaDataReader};
use quark_client::{ClientIdentity, CoordinatorClient, WorkerPool};
use quark_core::{block_offset::BlockOffsetIndex, proto};
use quark_opendal::{BlockMapCache, CachedBlockMap, LocalBlockLayer, QuarkBuilder};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OnceCell, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::warn;

const CONNECT_RETRIES: u32 = 20;
const CONNECT_RETRY_DELAY: Duration = Duration::from_millis(200);
const SCAN_CACHE_CAPACITY: usize = 64;
const MAX_CONCURRENT_ARTIFACT_UPLOADS: usize = 8;
const MAX_CONCURRENT_SHUFFLE_READS: usize = 16;
const PARQUET_FOOTER_PREFETCH_BYTES: u64 = 64 * 1024;
const PARQUET_FOOTER_SIZE: u64 = 8;

pub(super) fn opendal_path(abs_path: &str) -> &str {
    abs_path.trim_start_matches('/')
}

#[derive(Clone, Debug)]
pub(super) struct CachedSourceMetadata {
    pub(super) response: proto::GetFileBlocksResponse,
    pub(super) offsets: BlockOffsetIndex,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ScanCacheKey {
    job_id: String,
    source_path: String,
}

#[derive(Default)]
struct ScanSourceCacheEntry {
    metadata: OnceCell<Arc<CachedSourceMetadata>>,
    csv_header: OnceCell<Bytes>,
    parquet_metadata: OnceCell<ArrowReaderMetadata>,
}

struct ScanCacheState {
    entries: HashMap<ScanCacheKey, Arc<ScanSourceCacheEntry>>,
    order: VecDeque<ScanCacheKey>,
}

#[derive(Clone)]
pub(super) struct ScanCache {
    capacity: usize,
    state: Arc<Mutex<ScanCacheState>>,
}

impl ScanCache {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: Arc::new(Mutex::new(ScanCacheState {
                entries: HashMap::new(),
                order: VecDeque::new(),
            })),
        }
    }

    fn get_or_create_entry(&self, job_id: &str, source_path: &str) -> Arc<ScanSourceCacheEntry> {
        let key = ScanCacheKey {
            job_id: job_id.to_owned(),
            source_path: source_path.to_owned(),
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.entries.get(&key).cloned() {
            if state.order.back() != Some(&key)
                && let Some(pos) = state.order.iter().position(|existing| existing == &key)
            {
                state.order.remove(pos);
                state.order.push_back(key);
            }
            return entry;
        }
        while state.entries.len() >= self.capacity {
            if let Some(oldest) = state.order.pop_front() {
                state.entries.remove(&oldest);
            } else {
                break;
            }
        }
        let entry = Arc::new(ScanSourceCacheEntry::default());
        state.entries.insert(key.clone(), entry.clone());
        state.order.push_back(key);
        entry
    }

    pub(super) async fn get_or_try_init_metadata<F, Fut>(
        &self,
        job_id: &str,
        source_path: &str,
        cancel: &CancellationToken,
        init: F,
    ) -> anyhow::Result<Arc<CachedSourceMetadata>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<CachedSourceMetadata>>,
    {
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled while awaiting block sizes"
        );
        let entry = self.get_or_create_entry(job_id, source_path);
        if let Some(cached) = entry.metadata.get() {
            return Ok(cached.clone());
        }
        let cached = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                anyhow::bail!("Task cancelled while awaiting block sizes");
            }
            result = entry.metadata.get_or_try_init(|| async {
                init().await.map(Arc::new)
            }) => result?,
        };
        Ok(cached.clone())
    }

    pub(super) async fn get_or_try_init_csv_header<F, Fut>(
        &self,
        job_id: &str,
        source_path: &str,
        cancel: &CancellationToken,
        init: F,
    ) -> anyhow::Result<Bytes>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Bytes>>,
    {
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled while reading CSV header"
        );
        let entry = self.get_or_create_entry(job_id, source_path);
        if let Some(cached) = entry.csv_header.get() {
            return Ok(cached.clone());
        }
        let cached = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                anyhow::bail!("Task cancelled while reading CSV header");
            }
            result = entry.csv_header.get_or_try_init(init) => result?,
        };
        Ok(cached.clone())
    }

    pub(super) async fn get_or_try_init_parquet_metadata<F, Fut>(
        &self,
        job_id: &str,
        source_path: &str,
        cancel: &CancellationToken,
        init: F,
    ) -> anyhow::Result<ArrowReaderMetadata>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<ArrowReaderMetadata>>,
    {
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled while reading Parquet metadata"
        );
        let entry = self.get_or_create_entry(job_id, source_path);
        if let Some(cached) = entry.parquet_metadata.get() {
            return Ok(cached.clone());
        }
        let cached = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                anyhow::bail!("Task cancelled while reading Parquet metadata");
            }
            result = entry.parquet_metadata.get_or_try_init(init) => result?,
        };
        Ok(cached.clone())
    }
}

#[derive(Clone)]
pub(super) struct SharedStorage {
    worker_id: u64,
    local_fs: Operator,
    coordinator_addr: String,
    coordinator: Arc<OnceCell<CoordinatorClient>>,
    worker_pool: WorkerPool,
    block_cache: BlockMapCache,
    qfs: Arc<OnceCell<Operator>>,
    shuffle_qfs: Arc<OnceCell<Operator>>,
    scan_cache: ScanCache,
    upload_permits: Arc<Semaphore>,
    download_permits: Arc<Semaphore>,
}

impl SharedStorage {
    pub(super) fn new(worker_id: u64, local_fs: Operator, coordinator_addr: String) -> Self {
        Self::with_transfer_limits(
            worker_id,
            local_fs,
            coordinator_addr,
            MAX_CONCURRENT_ARTIFACT_UPLOADS,
            MAX_CONCURRENT_SHUFFLE_READS,
        )
    }

    pub(super) fn with_transfer_limits(
        worker_id: u64,
        local_fs: Operator,
        coordinator_addr: String,
        max_uploads: usize,
        max_downloads: usize,
    ) -> Self {
        Self {
            worker_id,
            local_fs,
            coordinator_addr,
            coordinator: Arc::new(OnceCell::new()),
            worker_pool: WorkerPool::new(),
            block_cache: BlockMapCache::default(),
            qfs: Arc::new(OnceCell::new()),
            shuffle_qfs: Arc::new(OnceCell::new()),
            scan_cache: ScanCache::new(SCAN_CACHE_CAPACITY),
            upload_permits: Arc::new(Semaphore::new(max_uploads.max(1))),
            download_permits: Arc::new(Semaphore::new(max_downloads.max(1))),
        }
    }

    pub(super) fn upload_permits(&self) -> Arc<Semaphore> {
        Arc::clone(&self.upload_permits)
    }

    pub(super) fn download_permits(&self) -> Arc<Semaphore> {
        Arc::clone(&self.download_permits)
    }

    pub(super) fn local_fs(&self) -> &Operator {
        &self.local_fs
    }

    pub(super) async fn scan_source_metadata(
        &self,
        job_id: &str,
        source_path: &str,
        cancel: &CancellationToken,
    ) -> anyhow::Result<Arc<CachedSourceMetadata>> {
        self.scan_cache
            .get_or_try_init_metadata(job_id, source_path, cancel, || async {
                // Upload completion can precede the heartbeat publishing finalized sizes.
                // Zero sizes cannot define file offsets; wait boundedly, without a compute
                // permit, instead of treating provisional registry metadata as EOF.
                let mut coordinator = self.coordinator().await?;
                let mut response = coordinator.get_file_blocks(source_path).await?;
                for _ in 0..50 {
                    if response.blocks.iter().all(|block| block.size > 0) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    response = coordinator.get_file_blocks(source_path).await?;
                }
                ensure!(
                    response.blocks.iter().all(|block| block.size > 0),
                    "Finalized source block sizes were not published"
                );
                let offsets =
                    BlockOffsetIndex::try_new(response.blocks.iter().map(|block| block.size))
                        .context("File size overflow")?;
                self.block_cache.insert(
                    source_path,
                    Arc::new(CachedBlockMap {
                        response: response.clone(),
                        offsets: offsets.clone(),
                    }),
                );
                Ok(CachedSourceMetadata { response, offsets })
            })
            .await
    }

    pub(super) async fn scan_csv_header<F, Fut>(
        &self,
        job_id: &str,
        source_path: &str,
        cancel: &CancellationToken,
        fetch: F,
    ) -> anyhow::Result<Bytes>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<Bytes>>,
    {
        self.scan_cache
            .get_or_try_init_csv_header(job_id, source_path, cancel, fetch)
            .await
    }

    pub(super) async fn scan_parquet_metadata(
        &self,
        job_id: &str,
        source_path: &str,
        file_size: u64,
        cancel: &CancellationToken,
    ) -> anyhow::Result<ArrowReaderMetadata> {
        self.scan_cache
            .get_or_try_init_parquet_metadata(job_id, source_path, cancel, || async {
                ensure!(
                    file_size >= PARQUET_FOOTER_SIZE,
                    "Parquet file {source_path} is too small ({file_size} bytes)"
                );
                let qfs = self.qfs().await?;
                let key = opendal_path(source_path);
                let tail_len = file_size.min(PARQUET_FOOTER_PREFETCH_BYTES);
                let tail_start = file_size - tail_len;
                let tail_bytes = qfs
                    .read_with(key)
                    .range(tail_start..file_size)
                    .await?
                    .to_bytes();
                ensure!(
                    tail_bytes.len() as u64 == tail_len,
                    "Parquet footer tail read for {source_path} returned {} bytes, expected {tail_len}",
                    tail_bytes.len()
                );

                let footer_tail = FooterTail::try_from(&tail_bytes[tail_bytes.len() - 8..])
                    .with_context(|| format!("Invalid Parquet footer for {source_path}"))?;
                ensure!(
                    !footer_tail.is_encrypted_footer(),
                    "Encrypted Parquet footer for {source_path} is not supported"
                );

                let metadata_len = footer_tail.metadata_length() as u64;
                let total_footer_len = metadata_len
                    .checked_add(PARQUET_FOOTER_SIZE)
                    .context("Parquet footer length overflow")?;
                ensure!(
                    total_footer_len <= file_size,
                    "Parquet footer length ({total_footer_len}) exceeds file size ({file_size}) for {source_path}"
                );

                let metadata_start = file_size - total_footer_len;
                let metadata_end = file_size - PARQUET_FOOTER_SIZE;

                let parquet_meta = if metadata_start >= tail_start {
                    let rel_start = (metadata_start - tail_start) as usize;
                    let rel_end = (metadata_end - tail_start) as usize;
                    ParquetMetaDataReader::decode_metadata(&tail_bytes[rel_start..rel_end])
                        .with_context(|| {
                            format!("Failed to decode Parquet metadata for {source_path}")
                        })?
                } else {
                    ensure!(
                        !cancel.is_cancelled(),
                        "Task cancelled while reading Parquet footer prefix"
                    );
                    let prefix_bytes = qfs
                        .read_with(key)
                        .range(metadata_start..tail_start)
                        .await?
                        .to_bytes();
                    let expected_prefix = tail_start - metadata_start;
                    ensure!(
                        prefix_bytes.len() as u64 == expected_prefix,
                        "Parquet footer prefix read for {source_path} returned {} bytes, expected {expected_prefix}",
                        prefix_bytes.len()
                    );
                    let mut full_meta = Vec::with_capacity(metadata_len as usize);
                    full_meta.extend_from_slice(&prefix_bytes);
                    full_meta.extend_from_slice(&tail_bytes[..tail_bytes.len() - 8]);
                    ParquetMetaDataReader::decode_metadata(&full_meta).with_context(|| {
                        format!("Failed to decode Parquet metadata for {source_path}")
                    })?
                };

                ArrowReaderMetadata::try_new(Arc::new(parquet_meta), ArrowReaderOptions::default())
                    .with_context(|| {
                        format!("Failed to build ArrowReaderMetadata for {source_path}")
                    })
            })
            .await
    }

    pub(super) async fn coordinator(&self) -> anyhow::Result<CoordinatorClient> {
        let client = self
            .coordinator
            .get_or_try_init(|| async {
                let identity = ClientIdentity::new_worker(self.worker_id);
                for attempt in 1..=CONNECT_RETRIES {
                    match CoordinatorClient::connect(self.coordinator_addr.clone(), identity).await
                    {
                        Ok(client) => return Ok(client),
                        Err(error) if attempt == CONNECT_RETRIES => {
                            return Err(anyhow::Error::from(error));
                        }
                        Err(error) => {
                            warn!(%error, attempt, "Retrying analysis coordinator connection");
                        }
                    }
                    tokio::time::sleep(CONNECT_RETRY_DELAY).await;
                }
                unreachable!()
            })
            .await?;
        Ok(client.clone())
    }

    async fn build_qfs(&self, replication_factor: Option<u32>) -> anyhow::Result<Operator> {
        let coordinator = self.coordinator().await?;
        let mut builder = QuarkBuilder::default()
            .coordinator_client(coordinator.clone())
            .worker_pool(self.worker_pool.clone())
            .block_cache(self.block_cache.clone())
            .root("/");
        if let Some(rf) = replication_factor {
            builder = builder.replication_factor(rf);
        }
        let op = Operator::new(builder)?.layer(
            LocalBlockLayer::new(self.local_fs.clone(), coordinator, self.worker_id)
                .with_block_cache(self.block_cache.clone()),
        );
        Ok(op)
    }

    pub(super) async fn qfs(&self) -> anyhow::Result<Operator> {
        let op = self.qfs.get_or_try_init(|| self.build_qfs(None)).await?;
        Ok(op.clone())
    }

    pub(super) async fn shuffle_qfs(&self) -> anyhow::Result<Operator> {
        let op = self
            .shuffle_qfs
            .get_or_try_init(|| self.build_qfs(Some(1)))
            .await?;
        Ok(op.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::analysis::input::{scan, shuffle};
    use opendal::{Operator, services::Memory};
    use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
    use quark_coordinator::{WorkerId, service::CoordinatorService};
    use quark_plan::{
        CsvOptions, DataType, Field, LogicalPlan, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan,
        Schema, ShuffleInput, Sink, SourcePartition,
    };
    use quark_test_support::{
        init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;
    use tokio::sync::{Barrier, Notify};
    use tokio::task::JoinSet;
    use tonic::transport::Server;
    use uuid::Uuid;

    fn sample_metadata(sizes: &[u64], workers_per_block: &[&[u64]]) -> CachedSourceMetadata {
        assert_eq!(sizes.len(), workers_per_block.len());
        let blocks = sizes
            .iter()
            .zip(workers_per_block)
            .map(|(&size, workers)| proto::BlockLocation {
                block_id: Some(proto::BlockId::from_uuid(Uuid::now_v7())),
                size,
                workers: workers
                    .iter()
                    .map(|&id| proto::WorkerInfo {
                        id,
                        advertise_addr: format!("http://[::1]:{}", 51000 + id),
                    })
                    .collect(),
            })
            .collect();
        let response = proto::GetFileBlocksResponse { blocks };
        let offsets = BlockOffsetIndex::new(sizes.iter().copied());
        CachedSourceMetadata { response, offsets }
    }

    #[tokio::test]
    async fn scan_cache_coalesces_concurrent_metadata_and_header_init() {
        let cache = ScanCache::new(64);
        let cancel = CancellationToken::new();
        let meta_calls = Arc::new(AtomicUsize::new(0));
        let header_calls = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let expected_meta = sample_metadata(&[10, 20], &[&[1], &[1]]);
        let mut join_set = JoinSet::new();
        let start_barrier = Arc::new(Barrier::new(16));

        for _ in 0..16 {
            let cache = cache.clone();
            let cancel = cancel.clone();
            let meta_calls = meta_calls.clone();
            let started = started.clone();
            let release = release.clone();
            let expected_meta = expected_meta.clone();
            let start_barrier = start_barrier.clone();
            join_set.spawn(async move {
                start_barrier.wait().await;
                cache
                    .get_or_try_init_metadata("job-1", "/events.csv", &cancel, || async {
                        meta_calls.fetch_add(1, Ordering::SeqCst);
                        started.notify_one();
                        release.notified().await;
                        Ok(expected_meta)
                    })
                    .await
            });
        }

        started.notified().await;
        tokio::task::yield_now().await;
        assert_eq!(meta_calls.load(Ordering::SeqCst), 1);
        release.notify_waiters();

        while let Some(res) = join_set.join_next().await {
            let meta = res.unwrap().unwrap();
            assert_eq!(meta.offsets.file_end(), 30);
        }
        assert_eq!(meta_calls.load(Ordering::SeqCst), 1);

        // Concurrent CSV header fetches for the same (job_id, source_path) also coalesce.
        let header_started = Arc::new(Notify::new());
        let header_release = Arc::new(Notify::new());
        let header_barrier = Arc::new(Barrier::new(16));
        let mut header_join_set = JoinSet::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let cancel = cancel.clone();
            let header_calls = header_calls.clone();
            let header_started = header_started.clone();
            let header_release = header_release.clone();
            let header_barrier = header_barrier.clone();
            header_join_set.spawn(async move {
                header_barrier.wait().await;
                cache
                    .get_or_try_init_csv_header("job-1", "/events.csv", &cancel, || async {
                        header_calls.fetch_add(1, Ordering::SeqCst);
                        header_started.notify_one();
                        header_release.notified().await;
                        Ok(Bytes::from_static(b"id,value\n"))
                    })
                    .await
            });
        }
        header_started.notified().await;
        tokio::task::yield_now().await;
        assert_eq!(header_calls.load(Ordering::SeqCst), 1);
        header_release.notify_waiters();

        while let Some(res) = header_join_set.join_next().await {
            assert_eq!(res.unwrap().unwrap(), Bytes::from_static(b"id,value\n"));
        }
        assert_eq!(header_calls.load(Ordering::SeqCst), 1);

        // Different job_id or source_path must NOT share cached entries.
        let other_job = cache
            .get_or_try_init_metadata("job-2", "/events.csv", &cancel, || async {
                meta_calls.fetch_add(1, Ordering::SeqCst);
                Ok(sample_metadata(&[5], &[&[1]]))
            })
            .await
            .unwrap();
        assert_eq!(other_job.offsets.file_end(), 5);
        assert_eq!(meta_calls.load(Ordering::SeqCst), 2);

        let other_path = cache
            .get_or_try_init_metadata("job-1", "/other.csv", &cancel, || async {
                meta_calls.fetch_add(1, Ordering::SeqCst);
                Ok(sample_metadata(&[7], &[&[1]]))
            })
            .await
            .unwrap();
        assert_eq!(other_path.offsets.file_end(), 7);
        assert_eq!(meta_calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn scan_cache_does_not_poison_on_error_or_cancellation() {
        let cache = ScanCache::new(64);
        let cancel = CancellationToken::new();

        // Failed metadata init does not poison the cache.
        let err = cache
            .get_or_try_init_metadata("job-err", "/f.csv", &cancel, || async {
                anyhow::bail!("transient rpc failure")
            })
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("transient rpc failure"));

        let ok = cache
            .get_or_try_init_metadata("job-err", "/f.csv", &cancel, || async {
                Ok(sample_metadata(&[12], &[&[1]]))
            })
            .await
            .unwrap();
        assert_eq!(ok.offsets.file_end(), 12);

        // Failed header init does not poison the cache.
        assert!(
            cache
                .get_or_try_init_csv_header("job-err", "/f.csv", &cancel, || async {
                    anyhow::bail!("transient header read failure")
                })
                .await
                .is_err()
        );
        let header = cache
            .get_or_try_init_csv_header("job-err", "/f.csv", &cancel, || async {
                Ok(Bytes::from_static(b"a,b\n"))
            })
            .await
            .unwrap();
        assert_eq!(header, Bytes::from_static(b"a,b\n"));

        // Cancelling the initializing task hands initialization over to a waiting task.
        let started = Arc::new(Notify::new());
        let never = Arc::new(Notify::new());
        let cancel_first = CancellationToken::new();
        let cancel_second = CancellationToken::new();

        let cache_first = cache.clone();
        let started_first = started.clone();
        let never_first = never.clone();
        let cancel_first_task = cancel_first.clone();
        let first = tokio::spawn(async move {
            cache_first
                .get_or_try_init_metadata("job-cancel", "/f.csv", &cancel_first_task, || async {
                    started_first.notify_one();
                    never_first.notified().await;
                    Ok(sample_metadata(&[1], &[&[1]]))
                })
                .await
        });

        started.notified().await;

        let cache_second = cache.clone();
        let second = tokio::spawn(async move {
            cache_second
                .get_or_try_init_metadata("job-cancel", "/f.csv", &cancel_second, || async {
                    Ok(sample_metadata(&[42], &[&[1]]))
                })
                .await
        });

        tokio::task::yield_now().await;
        cancel_first.cancel();

        assert!(first.await.unwrap().is_err());
        let meta = second.await.unwrap().unwrap();
        assert_eq!(meta.offsets.file_end(), 42);
    }

    #[tokio::test]
    async fn scan_cache_evicts_oldest_entries_when_bounded() {
        let cache = ScanCache::new(3);
        let cancel = CancellationToken::new();
        let calls = Arc::new(AtomicUsize::new(0));

        for job in ["job-0", "job-1", "job-2"] {
            let calls = calls.clone();
            cache
                .get_or_try_init_metadata(job, "/f", &cancel, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(sample_metadata(&[4], &[&[1]]))
                })
                .await
                .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Touch job-0 so job-1 becomes the oldest entry.
        cache
            .get_or_try_init_metadata("job-0", "/f", &cancel, || async {
                panic!("job-0 should still be cached")
            })
            .await
            .unwrap();

        // Inserting job-3 must evict job-1, keeping job-0, job-2, job-3.
        cache
            .get_or_try_init_metadata("job-3", "/f", &cancel, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(sample_metadata(&[4], &[&[1]]))
            })
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        for job in ["job-0", "job-2", "job-3"] {
            cache
                .get_or_try_init_metadata(job, "/f", &cancel, || async {
                    panic!("{job} should remain cached")
                })
                .await
                .unwrap();
        }

        // job-1 was evicted and must re-initialize.
        cache
            .get_or_try_init_metadata("job-1", "/f", &cancel, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(sample_metadata(&[9], &[&[1]]))
            })
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn concurrent_scans_coalesce_metadata_and_fallback_when_local_boundary_missing() {
        init_tracing();
        let temp = tempfile::TempDir::new().unwrap();
        let coordinator = spawn_coordinator(test_coordinator_config(temp.path(), 2))
            .await
            .unwrap();
        let worker0 = spawn_worker_with_heartbeat(
            &coordinator,
            &temp.path().join("worker-0"),
            Duration::from_millis(50),
        )
        .await
        .unwrap();
        let _worker1 = spawn_worker_with_heartbeat(
            &coordinator,
            &temp.path().join("worker-1"),
            Duration::from_millis(50),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Count GetFileBlocks RPCs via a thin tonic server wrapping the real CoordinatorService.
        let get_file_blocks_calls = Arc::new(AtomicUsize::new(0));
        let counter = get_file_blocks_calls.clone();
        let listener = TcpListener::bind("[::1]:0").await.unwrap();
        let counting_addr = listener.local_addr().unwrap();
        let counting_uri = format!("http://{counting_addr}");
        let service = CoordinatorService::new(coordinator.state.clone());
        let counting_server = tokio::spawn(async move {
            Server::builder()
                .layer(tower::ServiceBuilder::new().map_request(
                    move |req: tonic::codegen::http::Request<tonic::body::Body>| {
                        if req.uri().path().ends_with("/GetFileBlocks") {
                            counter.fetch_add(1, Ordering::SeqCst);
                        }
                        req
                    },
                ))
                .add_service(
                    proto::coordinator_service_server::CoordinatorServiceServer::new(service),
                )
                .serve_with_incoming(async_stream::stream! {
                    loop { yield listener.accept().await.map(|(socket, _)| socket); }
                })
                .await
                .unwrap();
        });

        let mut writer = BlockWriter::new(
            BlockWriterConfig::default()
                .with_coordinator(coordinator.uri.clone())
                .with_block_size(12),
            ClientIdentity::new_client(123),
        )
        .await
        .unwrap();
        let csv_data = b"key,n\na,1\nb,2\nc,3\nd,4\ne,5\nf,6\n";
        writer
            .upload_data(Bytes::from_static(csv_data), "/data.csv")
            .await
            .unwrap();

        let mut client = quark_client::CoordinatorClient::connect(
            coordinator.uri.clone(),
            ClientIdentity::new_client(122),
        )
        .await
        .unwrap();
        let blocks = loop {
            let resp = client.get_file_blocks("/data.csv").await.unwrap();
            if resp
                .blocks
                .iter()
                .all(|b| b.size > 0 && b.workers.len() == 2)
            {
                break resp.blocks;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert!(blocks.len() >= 3);

        let schema = Schema::new([
            Field::new("key", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ])
        .unwrap();
        let logical = LogicalPlan::Csv {
            path: "/data.csv".into(),
            schema,
            options: CsvOptions {
                has_header: true,
                ..CsvOptions::default()
            },
        };

        let shared = SharedStorage::new(worker0.id, worker0.operator.clone(), counting_uri.clone());
        let cancel = CancellationToken::new();
        let barrier = Arc::new(Barrier::new(blocks.len()));
        let mut join_set = JoinSet::new();

        for (index, block) in blocks.iter().enumerate() {
            let shared = shared.clone();
            let cancel = cancel.clone();
            let barrier = barrier.clone();
            let logical = logical.clone();
            let block_uuid = block.block_id.unwrap().to_uuid().to_string();
            let is_last = index + 1 == blocks.len();
            join_set.spawn(async move {
                let task = PhysicalTaskPlan {
                    job_id: "job-coalesce".into(),
                    stage_id: 0,
                    task_id: format!("task-{index}"),
                    kind: PhysicalTaskKind::ScanWrite {
                        input: logical,
                        sink: Sink::Save {
                            path: "/out".into(),
                            format: OutputFormat::JsonLines,
                        },
                        source: SourcePartition {
                            partition_index: index as u32,
                            source_path: "/data.csv".into(),
                            block_id: block_uuid,
                            is_last_block: is_last,
                            row_group_index: None,
                        },
                    },
                };
                barrier.wait().await;
                let source = scan(&mut Default::default(), &shared, &task, None, &cancel).await?;
                let mut rows = 0usize;
                for batch in source.open()? {
                    rows += batch?.num_rows();
                }
                Ok::<_, anyhow::Error>(rows)
            });
        }

        let mut total_rows = 0usize;
        while let Some(res) = join_set.join_next().await {
            total_rows += res.unwrap().unwrap();
        }
        assert_eq!(total_rows, 6);
        assert_eq!(get_file_blocks_calls.load(Ordering::SeqCst), 1);

        // Delete block 0 locally on worker 0; scanning block 1 under a new job_id must
        // fall back over gRPC to worker 1 for the CSV header and 1-byte preceding prefix.
        let block0_uuid = blocks[0].block_id.unwrap().to_uuid().to_string();
        worker0.operator.delete(&block0_uuid).await.unwrap();
        let block1_uuid = blocks[1].block_id.unwrap().to_uuid().to_string();
        let task = PhysicalTaskPlan {
            job_id: "job-fallback".into(),
            stage_id: 0,
            task_id: "task-fallback-1".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: logical,
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: SourcePartition {
                    partition_index: 1,
                    source_path: "/data.csv".into(),
                    block_id: block1_uuid,
                    is_last_block: false,
                    row_group_index: None,
                },
            },
        };
        let source = scan(&mut Default::default(), &shared, &task, None, &cancel)
            .await
            .unwrap();
        let mut fallback_rows = 0usize;
        for batch in source.open().unwrap() {
            fallback_rows += batch.unwrap().num_rows();
        }
        assert!(fallback_rows > 0);
        assert_eq!(get_file_blocks_calls.load(Ordering::SeqCst), 2);

        counting_server.abort();
        coordinator.server.abort();
    }

    #[tokio::test]
    async fn shared_storage_shares_transfer_semaphores_across_clones() {
        let local_fs = Operator::new(Memory::default()).unwrap();
        let storage_a =
            SharedStorage::with_transfer_limits(1, local_fs, "http://[::1]:50000".into(), 2, 3);
        let storage_b = storage_a.clone();

        let u1 = storage_a.upload_permits().try_acquire_owned().unwrap();
        let u2 = storage_b.upload_permits().try_acquire_owned().unwrap();
        assert!(storage_a.upload_permits().try_acquire_owned().is_err());
        assert!(storage_b.upload_permits().try_acquire_owned().is_err());
        drop(u1);
        let u3 = storage_a.upload_permits().try_acquire_owned().unwrap();
        drop((u2, u3));

        let d1 = storage_a.download_permits().try_acquire_owned().unwrap();
        let d2 = storage_b.download_permits().try_acquire_owned().unwrap();
        let d3 = storage_a.download_permits().try_acquire_owned().unwrap();
        assert!(storage_b.download_permits().try_acquire_owned().is_err());
        drop((d1, d2, d3));
    }

    #[tokio::test]
    async fn worker_wide_upload_semaphore_caps_concurrent_artifact_uploads() {
        use crate::worker::analysis::artifacts;
        use quark_compute::task::{ArtifactFormat, ArtifactMetadata, TaskArtifact};

        init_tracing();
        let temp = tempfile::TempDir::new().unwrap();
        let cluster = quark_test_support::Cluster::boot(temp.path(), 2)
            .await
            .unwrap();
        let mut client = cluster
            .connect(ClientIdentity::new_client(77))
            .await
            .unwrap();
        client.create_directory("/shuffle").await.unwrap();

        // Cap worker-wide uploads to 1 and hold the sole permit while spawning
        // both single-artifact and multi-artifact upload tasks across clones.
        let shared = SharedStorage::with_transfer_limits(
            cluster.nodes[0].id,
            cluster.nodes[0].operator.clone(),
            cluster.coordinator_uri.clone(),
            1,
            4,
        );
        let held = shared.upload_permits().acquire_owned().await.unwrap();
        let cancel = CancellationToken::new();

        // Use payloads > INLINE_SHUFFLE_MAX_BYTES so uploads hit BlockWriter.
        let payload = Bytes::from(vec![b'u'; 70 * 1024]);
        let make_artifact = |name: &str, part: u32| TaskArtifact {
            metadata: ArtifactMetadata {
                path: format!("/shuffle/{name}"),
                format: ArtifactFormat::ArrowIpc,
                byte_size: payload.len() as u64,
                row_count: 1,
                shuffle_partition: Some(part),
            },
            bytes: payload.clone(),
        };

        let single = vec![make_artifact("single.arrow", 0)];
        let multi = vec![
            make_artifact("multi-0.arrow", 0),
            make_artifact("multi-1.arrow", 1),
        ];

        let s1 = shared.clone();
        let c1 = cancel.clone();
        let t1 = tokio::spawn(async move { artifacts::upload(&s1, 0, single, &c1).await });

        let s2 = shared.clone();
        let c2 = cancel.clone();
        let t2 = tokio::spawn(async move { artifacts::upload(&s2, 0, multi, &c2).await });

        // Neither upload can proceed while the worker-wide permit is held.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!t1.is_finished());
        assert!(!t2.is_finished());
        assert!(client.stat("/shuffle/single.arrow").await.is_err());

        drop(held);
        let r1 = t1.await.unwrap().unwrap();
        let r2 = t2.await.unwrap().unwrap();
        assert_eq!(r1.shuffle_artifacts.len(), 1);
        assert_eq!(r2.shuffle_artifacts.len(), 2);
        assert!(client.stat("/shuffle/single.arrow").await.is_ok());
        assert!(client.stat("/shuffle/multi-0.arrow").await.is_ok());
        assert!(client.stat("/shuffle/multi-1.arrow").await.is_ok());
    }

    #[tokio::test]
    async fn shuffle_input_reads_local_replica_through_local_block_layer() {
        init_tracing();
        let temp = tempfile::TempDir::new().unwrap();
        let coordinator = spawn_coordinator(test_coordinator_config(temp.path(), 1))
            .await
            .unwrap();
        let worker = spawn_worker_with_heartbeat(
            &coordinator,
            &temp.path().join("worker-0"),
            Duration::from_millis(50),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let shared =
            SharedStorage::new(worker.id, worker.operator.clone(), coordinator.uri.clone());
        let payload = Bytes::from(vec![b's'; 70 * 1024]);
        let path = "/_quark/analysis/job-local-shuffle/shuffle/stage-0/part-0.arrow";
        shared
            .shuffle_qfs()
            .await
            .unwrap()
            .write_with(opendal_path(path), payload.clone())
            .if_not_exists(true)
            .await
            .unwrap();

        let mut client = quark_client::CoordinatorClient::connect(
            coordinator.uri.clone(),
            ClientIdentity::new_client(88),
        )
        .await
        .unwrap();
        loop {
            let resp = client.get_file_blocks(path).await.unwrap();
            if !resp.blocks.is_empty()
                && resp
                    .blocks
                    .iter()
                    .all(|b| b.size > 0 && b.workers.iter().any(|w| w.id == worker.id))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Poison the worker's advertised gRPC endpoint so any remote DownloadBlock RPC fails.
        {
            let mut info = coordinator
                .state
                .cluster
                .workers
                .get_mut(&WorkerId(worker.id))
                .unwrap();
            info.advertise_addr = "[::1]:1".into();
        }

        let cancel = CancellationToken::new();
        let inputs = vec![ShuffleInput {
            stage_id: 0,
            partition_index: 0,
            path: path.into(),
            size_bytes: payload.len() as u64,
            format: quark_plan::BATCH_SHUFFLE_FORMAT.into(),
            row_count: 1,
            inline_data: None,
        }];
        let fetched = shuffle(&shared, &inputs, &cancel).await.unwrap();
        assert_eq!(fetched, vec![payload]);

        coordinator.server.abort();
    }
}
