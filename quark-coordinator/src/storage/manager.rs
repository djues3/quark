use super::DirectoryEntry;
use super::errors::FileError;
use super::path::normalize_path;
use super::wal::Wal;
use super::wal::op_envelope::Op;
use super::{FileSystem, wal};
use crate::{BlockId, INodeId};
use std::path::Path;
use tokio::sync::RwLock;

/// `FsManager` orchestrates the application of namespace operations.
#[derive(Debug)]
pub struct FsManager {
    inner: RwLock<inner::Inner>,
}

impl FsManager {
    pub async fn new(mut fs: FileSystem, wal_path: Option<impl AsRef<Path>>) -> Self {
        let Some(wal_path) = wal_path else {
            let inner = RwLock::new(inner::Inner { fs, wal: None });
            return Self { inner };
        };
        let mut wal = Wal::open(wal_path).await.expect("Failed to open WAL");

        // TODO: load snapshot

        replay_wal(&mut wal, &mut fs)
            .await
            .unwrap_or_else(|e| panic!("Failed to replay WAL: {e}"));
        let inner = RwLock::new(inner::Inner { fs, wal: Some(wal) });
        Self { inner }
    }

    pub async fn create_file(&self, path: impl AsRef<Path>) -> Result<INodeId, FileError> {
        let path = normalize_path(path)?;
        let path_str = path.to_str().unwrap().to_string();
        let now = std::time::SystemTime::now();
        let id = uuid::Uuid::new_v7(now.try_into().expect("Now is after UNIX_EPOCH"));
        let (id_high, id_low) = id.as_u64_pair();

        let mut inner = self.inner.write().await;

        inner
            .append_to_wal(Op::CreateFile(wal::CreateFile {
                path: path_str,
                id_high,
                id_low,
            }))
            .await?;

        inner.fs.create_file_with_id(path, INodeId(id))
    }
    pub async fn create_directory(&self, path: impl AsRef<Path>) -> Result<INodeId, FileError> {
        let path = normalize_path(path)?;
        let path_str = path.to_str().unwrap().to_string();
        let now = std::time::SystemTime::now();
        let id = uuid::Uuid::new_v7(now.try_into().expect("Now is after UNIX_EPOCH"));
        let (id_high, id_low) = id.as_u64_pair();

        let mut inner = self.inner.write().await;

        inner
            .append_to_wal(Op::CreateDirectory(wal::CreateDirectory {
                path: path_str.clone(),
                id_high,
                id_low,
            }))
            .await?;

        inner.fs.create_directory_with_id(path_str, INodeId(id))
    }

    pub async fn rename(
        &self,
        from: impl AsRef<Path>,
        to: impl AsRef<Path>,
    ) -> Result<(), FileError> {
        let from = normalize_path(from)?;
        let to = normalize_path(to)?;

        let mut inner = self.inner.write().await;

        inner
            .append_to_wal(Op::Rename(wal::Rename {
                from: from.to_str().unwrap().to_string(),
                to: to.to_str().unwrap().to_string(),
            }))
            .await?;

        inner.fs.rename(from, to)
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

        let mut inner = self.inner.write().await;

        inner
            .append_to_wal(Op::Delete(wal::Delete {
                path: path.to_str().unwrap().to_string(),
                recursive,
            }))
            .await?;

        inner.fs.delete(path, recursive)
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

        let mut inner = self.inner.write().await;

        inner
            .append_to_wal(Op::AllocateBlocks(wal::AllocateBlocks {
                id_high,
                id_low,
                block_ids: block_id_pairs,
            }))
            .await?;

        inner.fs.allocate_blocks_to_id(file_id, blocks)
    }

    pub async fn complete_file(&self, file_id: INodeId) -> Result<(), FileError> {
        let (id_high, id_low) = file_id.0.as_u64_pair();

        let mut inner = self.inner.write().await;

        inner
            .append_to_wal(Op::CompleteFile(wal::CompleteFile { id_high, id_low }))
            .await?;

        // For now, complete_file is a no-op on the FileSystem state itself,
        // but we might want to check if the file exists.
        inner
            .fs
            .namespace
            .get(&file_id)
            .ok_or(FileError::NotFound)?;

        Ok(())
    }

    pub async fn fail_file(&self, file_id: INodeId) -> Result<(), FileError> {
        let (id_high, id_low) = file_id.0.as_u64_pair();
        let mut inner = self.inner.write().await;

        // don't keep dead files alive if replay happens
        inner
            .append_to_wal(Op::FailFile(wal::FailFile { id_high, id_low }))
            .await?;

        inner.fs.delete_by_id(file_id)
    }

    pub async fn exists(&self, path: impl AsRef<Path>) -> bool {
        self.stat(path).await.is_ok()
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
        Op::CreateFile(create_file) => fs.create_file(create_file.path).map(|_| ()),
        Op::CreateDirectory(create_dir) => fs.create_directory(create_dir.path).map(|_| ()),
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
    use crate::storage::wal::OpEnvelope;
    use crate::storage::wal::op_envelope::Op;
    use crate::storage::{FileError, FileSystem, wal};
    use tracing::error;

    #[derive(Debug)]
    pub(super) struct Inner {
        pub(super) fs: FileSystem,
        pub(super) wal: Option<wal::Wal>,
    }

    impl Inner {
        pub(super) async fn append_to_wal(&mut self, op: Op) -> Result<(), FileError> {
            if let Some(wal) = &mut self.wal {
                // TODO: maybe add timestamp as additional param
                let next_id = wal.next_op_id();
                let now = std::time::SystemTime::now();
                let op = OpEnvelope {
                    op_id: next_id,
                    timestamp_ms: now
                        .duration_since(std::time::UNIX_EPOCH)
                        .expect("now should be after UNIX_EPOCH")
                        .as_millis() as u64,
                    op: Some(op),
                };
                wal.append(&op).await.map_err(|e| {
                    error!("Failed to append to WAL: {e:?}");
                    FileError::from(e)
                })
            } else {
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::replay_op;
    use crate::storage::{FileError, FileSystem, wal};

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
            })),
        )
        .unwrap();

        assert!(fs.get_inode("/demo.txt").is_ok());
    }
}
