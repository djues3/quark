use super::DirectoryEntry;
use super::errors::FileError;
use super::path::normalize_path;
use super::wal::Wal;
use super::wal::op_envelope::Op;
use super::{FileSystem, wal};
use crate::{BlockId, INodeId};
use std::any::Any;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::{RwLock, oneshot};

type BoxedValue = Box<dyn Any + Send>;
type ApplyFn =
    Box<dyn FnOnce(&mut FileSystem) -> Result<(BoxedValue, inner::Undo), FileError> + Send>;

struct PendingTx {
    op: Op,
    apply: ApplyFn,
    reply: oneshot::Sender<Result<BoxedValue, FileError>>,
}

struct PendingQueue {
    flushing: bool,
    queue: Vec<PendingTx>,
}

impl std::fmt::Debug for PendingQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingQueue")
            .field("flushing", &self.flushing)
            .field("queued", &self.queue.len())
            .finish()
    }
}

/// `FsManager` orchestrates the application of namespace operations.
#[derive(Debug)]
pub struct FsManager {
    inner: Arc<RwLock<inner::Inner>>,
    pending: Arc<Mutex<PendingQueue>>,
}

impl FsManager {
    pub async fn new(mut fs: FileSystem, wal_path: Option<impl AsRef<Path>>) -> Self {
        let pending = Arc::new(Mutex::new(PendingQueue {
            flushing: false,
            queue: Vec::new(),
        }));
        let Some(wal_path) = wal_path else {
            let inner = Arc::new(RwLock::new(inner::Inner { fs, wal: None }));
            return Self { inner, pending };
        };
        let mut wal = Wal::open(wal_path).await.expect("Failed to open WAL");

        // TODO: load snapshot

        replay_wal(&mut wal, &mut fs)
            .await
            .unwrap_or_else(|e| panic!("Failed to replay WAL: {e}"));
        let inner = Arc::new(RwLock::new(inner::Inner { fs, wal: Some(wal) }));
        Self { inner, pending }
    }

    pub async fn create_file(&self, path: impl AsRef<Path>) -> Result<INodeId, FileError> {
        self.create_file_with_replication(path, None).await
    }

    pub async fn create_file_with_replication(
        &self,
        path: impl AsRef<Path>,
        replication_factor: Option<u8>,
    ) -> Result<INodeId, FileError> {
        let path = normalize_path(path)?;
        let path_str = path.to_str().unwrap().to_string();
        let now = std::time::SystemTime::now();
        let id = uuid::Uuid::new_v7(now.try_into().expect("Now is after UNIX_EPOCH"));
        let (id_high, id_low) = id.as_u64_pair();

        self.transaction(
            Op::CreateFile(wal::CreateFile {
                path: path_str,
                id_high,
                id_low,
                replication_factor: u32::from(replication_factor.unwrap_or(0)),
            }),
            move |fs| {
                let file_id =
                    fs.create_file_with_id_and_replication(path, INodeId(id), replication_factor)?;
                Ok((file_id, inner::Undo::Remove(file_id)))
            },
        )
        .await
    }
    pub async fn create_directory(&self, path: impl AsRef<Path>) -> Result<INodeId, FileError> {
        let path = normalize_path(path)?;
        let path_str = path.to_str().unwrap().to_string();
        let now = std::time::SystemTime::now();
        let id = uuid::Uuid::new_v7(now.try_into().expect("Now is after UNIX_EPOCH"));
        let (id_high, id_low) = id.as_u64_pair();

        self.transaction(
            Op::CreateDirectory(wal::CreateDirectory {
                path: path_str,
                id_high,
                id_low,
            }),
            move |fs| {
                let directory_id = fs.create_directory_with_id(path, INodeId(id))?;
                Ok((directory_id, inner::Undo::Remove(directory_id)))
            },
        )
        .await
    }

    pub async fn rename(
        &self,
        from: impl AsRef<Path>,
        to: impl AsRef<Path>,
    ) -> Result<(), FileError> {
        let from = normalize_path(from)?;
        let to = normalize_path(to)?;

        self.transaction(
            Op::Rename(wal::Rename {
                from: from.to_str().unwrap().to_string(),
                to: to.to_str().unwrap().to_string(),
            }),
            move |fs| {
                let inode = fs.get_inode(&from)?;
                let undo = inner::Undo::Rename {
                    id: inode.id,
                    parent: inode.parent,
                    name: inode.name.clone(),
                };
                fs.rename(from, to)?;
                Ok(((), undo))
            },
        )
        .await
    }
    pub async fn mv(&self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<(), FileError> {
        self.rename(from, to).await
    }
    pub async fn delete(
        &self,
        path: impl AsRef<Path>,
        recursive: bool,
    ) -> Result<Vec<BlockId>, FileError> {
        let path = normalize_path(path)?;

        self.transaction(
            Op::Delete(wal::Delete {
                path: path.to_str().unwrap().to_string(),
                recursive,
            }),
            move |fs| {
                let id = fs.get_inode(&path)?.id;
                let undo = inner::Undo::capture_deleted(fs, id, true)?;
                let blocks = fs.delete(path, recursive)?;
                Ok((blocks, undo))
            },
        )
        .await
    }

    pub async fn list_directory(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<Vec<DirectoryEntry>, FileError> {
        self.inner.read().await.fs.list_directory(path)
    }

    pub async fn stat(&self, path: impl AsRef<Path>) -> Result<DirectoryEntry, FileError> {
        self.inner.read().await.fs.stat(path)
    }

    pub async fn get_inode_by_id(&self, id: INodeId) -> Result<super::INode, FileError> {
        let inner = self.inner.read().await;
        inner
            .fs
            .namespace
            .get(&id)
            .cloned()
            .ok_or(FileError::NotFound)
    }

    pub async fn get_inode_revision(&self, id: INodeId) -> Result<u64, FileError> {
        let inner = self.inner.read().await;
        inner.fs.get_inode_revision(id)
    }

    pub async fn bump_inode_revision(&self, id: INodeId) -> Result<u64, FileError> {
        let mut inner = self.inner.write().await;
        inner.fs.bump_inode_revision(id)
    }

    pub async fn allocate_blocks(
        &self,
        file_id: INodeId,
        blocks: Vec<BlockId>,
    ) -> Result<(), FileError> {
        let (id_high, id_low) = file_id.0.as_u64_pair();
        let mut block_id_pairs = Vec::with_capacity(blocks.len() * 2);
        for b in &blocks {
            let (high, low) = b.0.as_u64_pair();
            block_id_pairs.push(high);
            block_id_pairs.push(low);
        }

        self.transaction(
            Op::AllocateBlocks(wal::AllocateBlocks {
                id_high,
                id_low,
                block_ids: block_id_pairs,
            }),
            move |fs| {
                let inode = fs.namespace.get(&file_id).ok_or(FileError::NotFound)?;
                let super::INodeKind::File {
                    blocks: previous, ..
                } = &inode.kind
                else {
                    return Err(FileError::AppendBlocksToDirectory);
                };
                let undo = inner::Undo::TruncateBlocks {
                    id: file_id,
                    len: previous.len(),
                };
                fs.allocate_blocks_to_id(file_id, blocks)?;
                Ok(((), undo))
            },
        )
        .await
    }

    pub async fn complete_file(&self, file_id: INodeId) -> Result<(), FileError> {
        let (id_high, id_low) = file_id.0.as_u64_pair();

        self.transaction(
            Op::CompleteFile(wal::CompleteFile { id_high, id_low }),
            move |fs| {
                // Completion currently only checks existence; there is no FS mutation to undo.
                fs.namespace.get(&file_id).ok_or(FileError::NotFound)?;
                Ok(((), inner::Undo::None))
            },
        )
        .await
    }

    pub async fn fail_file(&self, file_id: INodeId) -> Result<(), FileError> {
        let (id_high, id_low) = file_id.0.as_u64_pair();
        self.transaction(Op::FailFile(wal::FailFile { id_high, id_low }), move |fs| {
            let undo = inner::Undo::capture_deleted(fs, file_id, false)?;
            fs.delete_by_id(file_id)?;
            Ok(((), undo))
        })
        .await
    }

    async fn transaction<T, F>(&self, op: Op, apply: F) -> Result<T, FileError>
    where
        T: Send + 'static,
        F: FnOnce(&mut FileSystem) -> Result<(T, inner::Undo), FileError> + Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let tx = PendingTx {
            op,
            apply: Box::new(move |fs| {
                let (value, undo) = apply(fs)?;
                Ok((Box::new(value) as BoxedValue, undo))
            }),
            reply: reply_tx,
        };
        let should_spawn = {
            let mut pending = self
                .pending
                .lock()
                .expect("WAL group-commit queue poisoned");
            pending.queue.push(tx);
            if pending.flushing {
                false
            } else {
                pending.flushing = true;
                true
            }
        };
        if should_spawn {
            let inner = self.inner.clone();
            let pending = self.pending.clone();
            // Dropping the caller must not cancel persistence or rollback after mutation.
            tokio::spawn(async move {
                flush_pending(inner, pending).await;
            });
        }
        let boxed = reply_rx.await.expect("Filesystem transaction panicked")?;
        Ok(*boxed
            .downcast::<T>()
            .expect("Filesystem transaction return type mismatch"))
    }

    pub async fn exists(&self, path: impl AsRef<Path>) -> bool {
        self.stat(path).await.is_ok()
    }

    pub async fn all_block_ids(&self) -> Vec<BlockId> {
        let inner = self.inner.read().await;
        inner
            .fs
            .namespace
            .values()
            .flat_map(|inode| match &inode.kind {
                super::INodeKind::File { blocks, .. } => blocks.as_slice(),
                super::INodeKind::Directory { .. } => &[],
            })
            .copied()
            .collect()
    }

    pub async fn all_blocks_with_replication(&self) -> Vec<(BlockId, Option<u8>)> {
        let inner = self.inner.read().await;
        inner
            .fs
            .namespace
            .values()
            .flat_map(|inode| match &inode.kind {
                super::INodeKind::File {
                    blocks,
                    replication_factor,
                } => blocks
                    .iter()
                    .copied()
                    .map(|block_id| (block_id, *replication_factor))
                    .collect::<Vec<_>>(),
                super::INodeKind::Directory { .. } => Vec::new(),
            })
            .collect()
    }
}

async fn replay_wal(wal: &mut Wal, fs: &mut FileSystem) -> Result<(), FileError> {
    let mut replay_result = Ok(());

    wal.read_all(|op| {
        if replay_result.is_err() {
            return;
        }

        replay_result = replay_op(fs, op.op);
    })
    .await?;

    replay_result
}

fn replay_op(fs: &mut FileSystem, op: Option<Op>) -> Result<(), FileError> {
    match op.ok_or_else(|| FileError::Corrupted("OpEnvelope should have an op".to_string()))? {
        Op::CreateFile(create_file) => {
            let replication_factor = if create_file.replication_factor == 0 {
                None
            } else {
                Some(u8::try_from(create_file.replication_factor).map_err(|_| {
                    FileError::Corrupted(format!(
                        "Invalid replication_factor {} in WAL CreateFile",
                        create_file.replication_factor
                    ))
                })?)
            };
            fs.create_file_with_id_and_replication(
                create_file.path,
                INodeId(uuid::Uuid::from_u64_pair(
                    create_file.id_high,
                    create_file.id_low,
                )),
                replication_factor,
            )
            .map(|_| ())
        }
        Op::CreateDirectory(create_dir) => fs
            .create_directory_with_id(
                create_dir.path,
                INodeId(uuid::Uuid::from_u64_pair(
                    create_dir.id_high,
                    create_dir.id_low,
                )),
            )
            .map(|_| ()),
        Op::Rename(rename) => fs.rename(rename.from, rename.to),
        Op::Delete(delete) => fs.delete(delete.path, delete.recursive).map(|_| ()),
        Op::AllocateBlocks(alloc) => {
            let id = INodeId(uuid::Uuid::from_u64_pair(alloc.id_high, alloc.id_low));
            let mut blocks = Vec::with_capacity(alloc.block_ids.len() / 2);
            for i in (0..alloc.block_ids.len()).step_by(2) {
                let high = alloc.block_ids[i];
                let low = alloc.block_ids[i + 1];
                blocks.push(BlockId(uuid::Uuid::from_u64_pair(high, low)));
            }
            fs.allocate_blocks_to_id(id, blocks).map(|_| ())
        }
        Op::CompleteFile(complete) => {
            let id = INodeId(uuid::Uuid::from_u64_pair(complete.id_high, complete.id_low));
            fs.namespace.get(&id).map(|_| ()).ok_or(FileError::NotFound)
        }
        Op::FailFile(fail) => {
            let id = INodeId(uuid::Uuid::from_u64_pair(fail.id_high, fail.id_low));
            fs.delete_by_id(id).map(|_| ())
        }
    }
}

mod inner {
    use crate::INodeId;
    use crate::storage::wal::OpEnvelope;
    use crate::storage::wal::op_envelope::Op;
    use crate::storage::{FileError, FileSystem, INode, INodeKind, wal};
    use tracing::error;

    #[derive(Debug)]
    pub(super) struct Inner {
        pub(super) fs: FileSystem,
        pub(super) wal: Option<wal::Wal>,
    }

    pub(super) enum Undo {
        None,
        Remove(INodeId),
        Rename {
            id: INodeId,
            parent: INodeId,
            name: String,
        },
        RestoreDeleted {
            root: INodeId,
            nodes: Vec<INode>,
        },
        TruncateBlocks {
            id: INodeId,
            len: usize,
        },
    }

    impl Undo {
        pub(super) fn capture_deleted(
            fs: &FileSystem,
            root: INodeId,
            recursive: bool,
        ) -> Result<Self, FileError> {
            if root == fs.root_id {
                return Err(FileError::CannotDeleteRoot);
            }
            let mut pending = vec![root];
            let mut nodes = Vec::new();
            while let Some(id) = pending.pop() {
                let inode = fs.namespace.get(&id).ok_or(FileError::NotFound)?;
                if recursive && let INodeKind::Directory { children } = &inode.kind {
                    pending.extend(children.values().copied());
                }
                nodes.push(inode.clone());
            }
            Ok(Self::RestoreDeleted { root, nodes })
        }

        pub(super) fn rollback(self, fs: &mut FileSystem) -> Result<(), FileError> {
            match self {
                Self::None => Ok(()),
                Self::Remove(id) => fs.delete_by_id(id),
                Self::TruncateBlocks { id, len } => {
                    let inode = fs.namespace.get_mut(&id).ok_or(FileError::NotFound)?;
                    let INodeKind::File { blocks, .. } = &mut inode.kind else {
                        return Err(FileError::PossibleCorruption);
                    };
                    if blocks.len() < len {
                        return Err(FileError::PossibleCorruption);
                    }
                    blocks.truncate(len);
                    Ok(())
                }
                Self::Rename { id, parent, name } => {
                    let inode = fs.namespace.get(&id).ok_or(FileError::NotFound)?;
                    let current_parent = inode.parent;
                    let current_name = inode.name.clone();
                    if directory_children(fs, parent)?.contains_key(&name)
                        || directory_children(fs, current_parent)?.get(&current_name) != Some(&id)
                    {
                        return Err(FileError::PossibleCorruption);
                    }
                    directory_children(fs, current_parent)?.remove(&current_name);
                    directory_children(fs, parent)?.insert(name.clone(), id);
                    let inode = fs.namespace.get_mut(&id).ok_or(FileError::NotFound)?;
                    inode.parent = parent;
                    inode.name = name;
                    Ok(())
                }
                Self::RestoreDeleted { root, nodes } => {
                    let inode = nodes
                        .iter()
                        .find(|inode| inode.id == root)
                        .ok_or(FileError::PossibleCorruption)?;
                    let parent = inode.parent;
                    let name = inode.name.clone();
                    if nodes
                        .iter()
                        .any(|inode| fs.namespace.contains_key(&inode.id))
                        || directory_children(fs, parent)?.contains_key(&name)
                    {
                        return Err(FileError::PossibleCorruption);
                    }
                    for inode in nodes {
                        fs.namespace.insert(inode.id, inode);
                    }
                    directory_children(fs, parent)?.insert(name, root);
                    Ok(())
                }
            }
        }
    }

    fn directory_children(
        fs: &mut FileSystem,
        id: INodeId,
    ) -> Result<&mut std::collections::HashMap<String, INodeId>, FileError> {
        let inode = fs.namespace.get_mut(&id).ok_or(FileError::NotFound)?;
        match &mut inode.kind {
            INodeKind::Directory { children } => Ok(children),
            INodeKind::File { .. } => Err(FileError::PossibleCorruption),
        }
    }

    impl Inner {
        pub(super) async fn append_batch_to_wal(
            &mut self,
            ops: Vec<Op>,
        ) -> Result<(), std::io::Error> {
            let Some(wal) = &mut self.wal else {
                return Ok(());
            };
            let timestamp_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("now should be after UNIX_EPOCH")
                .as_millis() as u64;
            let envelopes: Vec<OpEnvelope> = ops
                .into_iter()
                .map(|op| OpEnvelope {
                    op_id: wal.next_op_id(),
                    timestamp_ms,
                    op: Some(op),
                })
                .collect();
            wal.append_batch(&envelopes).await.map_err(|e| {
                error!("Failed to append to WAL: {e:?}");
                e
            })
        }
    }
}

struct FlushingGuard {
    pending: Arc<Mutex<PendingQueue>>,
    active: bool,
}

impl Drop for FlushingGuard {
    fn drop(&mut self) {
        if self.active
            && let Ok(mut pending) = self.pending.lock()
        {
            pending.flushing = false;
        }
    }
}

async fn flush_pending(inner: Arc<RwLock<inner::Inner>>, pending: Arc<Mutex<PendingQueue>>) {
    let mut guard_flag = FlushingGuard {
        pending: pending.clone(),
        active: true,
    };
    loop {
        let mut inner_guard = inner.write().await;
        let batch = {
            let mut queue = pending.lock().expect("WAL group-commit queue poisoned");
            if queue.queue.is_empty() {
                queue.flushing = false;
                guard_flag.active = false;
                return;
            }
            std::mem::take(&mut queue.queue)
        };

        let mut ops = Vec::with_capacity(batch.len());
        let mut applied = Vec::with_capacity(batch.len());
        let mut failed_apply = Vec::new();

        for tx in batch {
            match (tx.apply)(&mut inner_guard.fs) {
                Ok((value, undo)) => {
                    ops.push(tx.op);
                    applied.push((value, undo, tx.reply));
                }
                Err(error) => {
                    failed_apply.push((tx.reply, error));
                }
            }
        }

        let wal_result = if ops.is_empty() {
            Ok(())
        } else {
            inner_guard.append_batch_to_wal(ops).await
        };

        if let Err(error) = wal_result {
            let kind = error.kind();
            let message = error.to_string();
            for (_, undo, _) in applied.iter_mut().rev() {
                let undo = std::mem::replace(undo, inner::Undo::None);
                if let Err(rollback_error) = undo.rollback(&mut inner_guard.fs) {
                    tracing::error!(
                        %error,
                        %rollback_error,
                        "Filesystem persistence and rollback failed"
                    );
                    std::process::abort();
                }
            }
            drop(inner_guard);
            for (reply, err) in failed_apply {
                let _ = reply.send(Err(err));
            }
            for (_, _, reply) in applied {
                let _ = reply.send(Err(FileError::WalError(std::io::Error::new(
                    kind,
                    message.clone(),
                ))));
            }
        } else {
            drop(inner_guard);
            for (reply, err) in failed_apply {
                let _ = reply.send(Err(err));
            }
            for (value, _, reply) in applied {
                let _ = reply.send(Ok(value));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FsManager, replay_op};
    use crate::storage::{FileError, FileSystem, INodeKind, wal};

    #[derive(Clone, Copy, Debug)]
    enum Mutation {
        Directory,
        Rename,
        RenameWithinDirectory,
        MoveIntoDirectory,
        DeleteFile,
        DeleteTree,
        Allocate,
        Complete,
        Fail,
    }

    const MUTATIONS: [Mutation; 9] = [
        Mutation::Directory,
        Mutation::Rename,
        Mutation::RenameWithinDirectory,
        Mutation::MoveIntoDirectory,
        Mutation::DeleteFile,
        Mutation::DeleteTree,
        Mutation::Allocate,
        Mutation::Complete,
        Mutation::Fail,
    ];

    async fn fixture(path: &std::path::Path) -> (FsManager, crate::INodeId) {
        let manager = FsManager::new(FileSystem::default(), Some(path)).await;
        manager.create_directory("/tree").await.unwrap();
        manager.create_directory("/tree/nested").await.unwrap();
        manager.create_directory("/destination").await.unwrap();
        let id = manager.create_file("/tree/nested/file").await.unwrap();
        manager
            .allocate_blocks(id, vec![crate::BlockId(uuid::Uuid::now_v7())])
            .await
            .unwrap();
        (manager, id)
    }

    async fn mutate(
        manager: &FsManager,
        id: crate::INodeId,
        mutation: Mutation,
    ) -> Result<(), FileError> {
        match mutation {
            Mutation::Directory => manager.create_directory("/created").await.map(|_| ()),
            Mutation::Rename => manager.rename("/tree/nested/file", "/renamed").await,
            Mutation::RenameWithinDirectory => {
                manager
                    .rename("/tree/nested/file", "/tree/nested/renamed")
                    .await
            }
            Mutation::MoveIntoDirectory => manager.mv("/tree/nested", "/destination").await,
            Mutation::DeleteFile => manager.delete("/tree/nested/file", false).await.map(|_| ()),
            Mutation::DeleteTree => manager.delete("/tree", true).await.map(|_| ()),
            Mutation::Allocate => {
                manager
                    .allocate_blocks(id, vec![crate::BlockId(uuid::Uuid::now_v7())])
                    .await
            }
            Mutation::Complete => manager.complete_file(id).await,
            Mutation::Fail => manager.fail_file(id).await,
        }
    }

    fn assert_namespace_equal(
        fs: &FileSystem,
        expected: &std::collections::HashMap<crate::INodeId, super::super::INode>,
    ) {
        assert_eq!(fs.namespace.len(), expected.len());
        for (id, before) in expected {
            let after = fs.namespace.get(id).unwrap();
            assert_eq!(after.id, before.id);
            assert_eq!(after.parent, before.parent);
            assert_eq!(after.name, before.name);
            assert_eq!(after.created_at, before.created_at);
            assert_eq!(after.modified_at, before.modified_at);
            assert_eq!(after.revision, before.revision);
            match (&after.kind, &before.kind) {
                (
                    INodeKind::File {
                        blocks: after,
                        replication_factor: after_rf,
                    },
                    INodeKind::File {
                        blocks: before,
                        replication_factor: before_rf,
                    },
                ) => {
                    assert_eq!(after, before);
                    assert_eq!(after_rf, before_rf);
                }
                (
                    INodeKind::Directory { children: after },
                    INodeKind::Directory { children: before },
                ) => assert_eq!(after, before),
                _ => panic!("Rollback changed inode kind"),
            }
        }
    }

    #[tokio::test]
    async fn mutations_restore_exact_state_after_failed_appends() {
        for mutation in MUTATIONS {
            for failure in [
                wal::AppendFailure::AfterPayload,
                wal::AppendFailure::BeforeSync,
            ] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("mutations.wal");
                let (manager, id) = fixture(&path).await;
                manager.bump_inode_revision(id).await.unwrap();
                let before = manager.inner.read().await.fs.namespace.clone();
                let previous_len = tokio::fs::metadata(&path).await.unwrap().len();
                manager
                    .inner
                    .write()
                    .await
                    .wal
                    .as_mut()
                    .unwrap()
                    .append_failure = Some(failure);

                assert!(
                    matches!(
                        mutate(&manager, id, mutation).await,
                        Err(FileError::WalError(_))
                    ),
                    "{mutation:?}"
                );
                assert_namespace_equal(&manager.inner.read().await.fs, &before);
                assert_eq!(
                    tokio::fs::metadata(&path).await.unwrap().len(),
                    previous_len
                );
                drop(manager);

                let recovered = FsManager::new(FileSystem::default(), Some(&path)).await;
                assert_eq!(
                    recovered
                        .inner
                        .read()
                        .await
                        .fs
                        .get_inode("/tree/nested/file")
                        .unwrap()
                        .id,
                    id
                );
                assert!(recovered.exists("/destination").await);
                assert!(!recovered.exists("/created").await);
                assert!(!recovered.exists("/renamed").await);
                let inode = recovered.get_inode_by_id(id).await.unwrap();
                let INodeKind::File { blocks, .. } = inode.kind else {
                    panic!("Expected file")
                };
                let INodeKind::File {
                    blocks: previous, ..
                } = &before[&id].kind
                else {
                    panic!("Expected file")
                };
                assert_eq!(&blocks, previous);

                // A failed append must not prevent subsequent successful mutations.
                mutate(&recovered, id, mutation).await.unwrap();
                drop(recovered);
                let recovered = FsManager::new(FileSystem::default(), Some(&path)).await;
                match mutation {
                    Mutation::Directory => assert!(recovered.exists("/created").await),
                    Mutation::Rename => assert!(recovered.exists("/renamed").await),
                    Mutation::RenameWithinDirectory => {
                        assert!(recovered.exists("/tree/nested/renamed").await)
                    }
                    Mutation::MoveIntoDirectory => {
                        assert!(recovered.exists("/destination/nested/file").await)
                    }
                    Mutation::DeleteTree => assert!(!recovered.exists("/tree").await),
                    Mutation::DeleteFile | Mutation::Fail => {
                        assert!(!recovered.exists("/tree/nested/file").await)
                    }
                    Mutation::Allocate => {
                        let inode = recovered.get_inode_by_id(id).await.unwrap();
                        let INodeKind::File { blocks, .. } = inode.kind else {
                            panic!("Expected file")
                        };
                        assert_eq!(blocks.len(), 2);
                    }
                    Mutation::Complete => assert!(recovered.exists("/tree/nested/file").await),
                }
            }
        }
    }

    #[tokio::test]
    async fn mutations_work_without_wal() {
        let manager = FsManager::new(FileSystem::default(), None::<&std::path::Path>).await;
        manager.create_directory("/tree").await.unwrap();
        let id = manager.create_file("/tree/file").await.unwrap();
        let block = crate::BlockId(uuid::Uuid::now_v7());
        manager.allocate_blocks(id, vec![block]).await.unwrap();
        manager.complete_file(id).await.unwrap();
        manager.rename("/tree/file", "/tree/renamed").await.unwrap();
        assert_eq!(
            manager.delete("/tree/renamed", false).await.unwrap(),
            vec![block]
        );
        let failed = manager.create_file("/tree/failed").await.unwrap();
        manager.fail_file(failed).await.unwrap();
        manager.delete("/tree", true).await.unwrap();
        assert!(manager.list_directory("/").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejected_mutations_do_not_change_state_or_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mutations.wal");
        let (manager, id) = fixture(&path).await;
        let before = manager.inner.read().await.fs.namespace.clone();
        let previous_len = tokio::fs::metadata(&path).await.unwrap().len();
        let directory = manager
            .inner
            .read()
            .await
            .fs
            .get_inode("/destination")
            .unwrap()
            .id;
        let missing = crate::INodeId(uuid::Uuid::now_v7());

        assert!(matches!(
            manager.create_directory("/tree").await,
            Err(FileError::AlreadyExists)
        ));
        assert!(manager.create_directory("/missing/child").await.is_err());
        assert!(manager.rename("/missing", "/renamed").await.is_err());
        assert!(manager.rename("/tree", "/tree/nested/child").await.is_err());
        assert!(
            manager
                .rename("/tree/nested/file", "/missing/child")
                .await
                .is_err()
        );
        assert!(manager.delete("/missing", false).await.is_err());
        assert!(manager.delete("/tree", false).await.is_err());
        assert!(manager.delete("/", true).await.is_err());
        assert!(manager.allocate_blocks(directory, vec![]).await.is_err());
        assert!(manager.allocate_blocks(missing, vec![]).await.is_err());
        assert!(manager.complete_file(missing).await.is_err());
        assert!(manager.fail_file(missing).await.is_err());
        assert_namespace_equal(&manager.inner.read().await.fs, &before);
        assert_eq!(
            tokio::fs::metadata(&path).await.unwrap().len(),
            previous_len
        );
        drop(manager);

        let recovered = FsManager::new(FileSystem::default(), Some(&path)).await;
        assert_eq!(
            recovered
                .inner
                .read()
                .await
                .fs
                .get_inode("/tree/nested/file")
                .unwrap()
                .id,
            id
        );
    }

    #[tokio::test]
    async fn cancelled_mutations_still_finish_rollback() {
        for mutation in MUTATIONS {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("mutations.wal");
            let (manager, id) = fixture(&path).await;
            let mut guard = manager.inner.write().await;
            let before = guard.fs.namespace.clone();
            guard.wal.as_mut().unwrap().append_failure = Some(wal::AppendFailure::BeforeSync);
            let mut operation = Box::pin(mutate(&manager, id, mutation));
            std::future::poll_fn(|cx| {
                assert!(operation.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert!(std::sync::Arc::strong_count(&manager.inner) > 1);
            drop(operation);
            drop(guard);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while std::sync::Arc::strong_count(&manager.inner) != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_namespace_equal(&manager.inner.read().await.fs, &before);
            drop(manager);
            let recovered = FsManager::new(FileSystem::default(), Some(&path)).await;
            assert_eq!(
                recovered
                    .inner
                    .read()
                    .await
                    .fs
                    .get_inode("/tree/nested/file")
                    .unwrap()
                    .id,
                id
            );
        }
    }

    #[tokio::test]
    async fn create_file_transaction_survives_caller_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("create.wal");
        let manager = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
        let guard = manager.inner.write().await;
        let mut create = Box::pin(manager.create_file("/created"));

        // Start the owned transaction, but keep it blocked on the write lock.
        std::future::poll_fn(|cx| {
            assert!(create.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        // Dropping the future drops its JoinHandle, not the owned transaction.
        drop(create);
        drop(guard);

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !manager.exists("/created").await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let file_id = manager
            .inner
            .read()
            .await
            .fs
            .get_inode("/created")
            .unwrap()
            .id;
        drop(manager);
        let recovered = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
        assert_eq!(
            recovered.get_inode_by_id(file_id).await.unwrap().id,
            file_id
        );
    }

    #[tokio::test]
    async fn create_file_rolls_back_failed_wal_appends() {
        for failure in [
            wal::AppendFailure::AfterPayload,
            wal::AppendFailure::BeforeSync,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let wal_path = dir.path().join("create.wal");
            let manager = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
            let original_id = manager.create_file("/original").await.unwrap();
            let previous_len = tokio::fs::metadata(&wal_path).await.unwrap().len();

            manager
                .inner
                .write()
                .await
                .wal
                .as_mut()
                .unwrap()
                .append_failure = Some(failure);
            assert!(matches!(
                manager.create_file("/failed").await,
                Err(FileError::WalError(_))
            ));
            assert!(!manager.exists("/failed").await);
            assert_eq!(
                manager.get_inode_by_id(original_id).await.unwrap().id,
                original_id
            );
            assert_eq!(
                tokio::fs::metadata(&wal_path).await.unwrap().len(),
                previous_len
            );

            // Further appends must remain readable after the failed record is removed.
            let retry_id = manager.create_file("/failed").await.unwrap();
            drop(manager);
            let recovered = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
            assert_eq!(
                recovered.get_inode_by_id(original_id).await.unwrap().id,
                original_id
            );
            assert_eq!(
                recovered.get_inode_by_id(retry_id).await.unwrap().id,
                retry_id
            );
            assert_eq!(recovered.list_directory("/").await.unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn rolled_back_create_file_is_absent_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let wal_path = dir.path().join("create.wal");
        let manager = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
        manager
            .inner
            .write()
            .await
            .wal
            .as_mut()
            .unwrap()
            .append_failure = Some(wal::AppendFailure::BeforeSync);
        assert!(matches!(
            manager.create_file("/failed").await,
            Err(FileError::WalError(_))
        ));
        drop(manager);

        let recovered = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
        assert!(!recovered.exists("/failed").await);
        assert!(recovered.list_directory("/").await.unwrap().is_empty());
    }

    #[test]
    fn replay_op_requires_payload() {
        let mut fs = FileSystem::default();
        assert!(matches!(
            replay_op(&mut fs, None),
            Err(FileError::Corrupted(message)) if message.contains("should have an op")
        ));
    }

    #[test]
    fn replay_op_replays_create_file() {
        let mut fs = FileSystem::default();

        replay_op(
            &mut fs,
            Some(wal::op_envelope::Op::CreateFile(wal::CreateFile {
                path: "/demo.txt".to_string(),
                id_high: 0,
                id_low: 0,
                replication_factor: 1,
            })),
        )
        .unwrap();

        let inode = fs.get_inode("/demo.txt").unwrap();
        assert!(matches!(
            inode.kind,
            INodeKind::File {
                replication_factor: Some(1),
                ..
            }
        ));
    }
}
