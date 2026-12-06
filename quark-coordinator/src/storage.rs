use crate::{BlockId, INodeId};
use std::collections::HashMap;
use std::path::Path;
use std::time::SystemTime;

pub use errors::*;
pub use inode::*;
use path::normalize_path;
use tracing::{debug, error, info, trace};
use uuid::Uuid;

pub mod blocks;
pub mod errors;
pub mod inode;
pub mod lease;
pub mod manager;
mod path;
pub mod wal;

type Result<T> = std::result::Result<T, FileError>;

#[derive(Debug)]
pub struct FileSystem {
    /// Maps every `INodeId` to its corresponding `INode` data.
    pub namespace: HashMap<INodeId, INode>,

    pub root_id: INodeId,
}

#[derive(Debug, Clone)]
pub struct DirectoryEntry {
    pub name: String,
    pub id: INodeId,
    pub created_at: SystemTime,
    pub modified_at: SystemTime,
    pub entry_type: EntryType,
}

#[derive(Debug, Clone)]
pub enum EntryType {
    File { blocks: Vec<BlockId> },
    Directory { child_count: usize },
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum CreateType {
    Directory,
    File { replication_factor: Option<u8> },
}
impl FileSystem {
    /// Creates a new filesystem with a root directory.
    #[must_use]
    pub fn new() -> Self {
        let root = INode::create_root();
        let root_id = root.id;
        let mut namespace = HashMap::new();
        namespace.insert(root_id, root);

        Self { namespace, root_id }
    }
    #[inline]
    /// Creates a new directory at the specified path.
    /// The creation will fail if any part of the path doesn't exist.
    pub fn create_directory(&mut self, path: impl AsRef<Path>) -> Result<INodeId> {
        let id = Uuid::now_v7();
        self.create_inode(path, CreateType::Directory, id)
    }

    #[inline]
    /// Creates a new file at the specified path.
    /// The path must not end with a `/`
    /// The creation will fail if the parent directory, or any part of the path, doesn't exist
    pub fn create_file(&mut self, path: impl AsRef<Path>) -> Result<INodeId> {
        let id = Uuid::now_v7();
        self.create_file_with_id(path, INodeId(id))
    }

    pub fn create_directory_with_id(
        &mut self,
        path: impl AsRef<Path>,
        id: INodeId,
    ) -> Result<INodeId> {
        self.create_inode(path, CreateType::Directory, id.0)
    }

    pub fn create_file_with_id(&mut self, path: impl AsRef<Path>, id: INodeId) -> Result<INodeId> {
        self.create_file_with_id_and_replication(path, id, None)
    }

    pub fn create_file_with_id_and_replication(
        &mut self,
        path: impl AsRef<Path>,
        id: INodeId,
        replication_factor: Option<u8>,
    ) -> Result<INodeId> {
        let path = path.as_ref();

        // TODO: make this nicer?
        if path
            .to_str()
            .ok_or(PathNormalizationError::InvalidUtf8)?
            .ends_with('/')
        {
            return Err(FileError::FileError);
        }
        self.create_inode(path, CreateType::File { replication_factor }, id.0)
    }

    /// Returns the `INode` matching the provided path.
    /// Currently, it clones the `INode` to get around ownership constraints.
    pub fn get_inode(&self, path: impl AsRef<Path>) -> Result<INode> {
        let path = normalize_path(path)?;
        let inode_id = walk_inode_tree(&self.namespace, &self.root_id, path)?;
        let inode = self
            .namespace
            .get(&inode_id)
            .ok_or(FileError::PossibleCorruption)?;
        Ok(inode.clone())
    }

    pub fn get_inode_revision(&self, inode_id: INodeId) -> Result<u64> {
        let inode = self.namespace.get(&inode_id).ok_or(FileError::NotFound)?;
        Ok(inode.revision)
    }

    pub fn bump_inode_revision(&mut self, inode_id: INodeId) -> Result<u64> {
        let inode = self
            .namespace
            .get_mut(&inode_id)
            .ok_or(FileError::NotFound)?;
        inode.revision = inode.revision.saturating_add(1);
        Ok(inode.revision)
    }

    /// Returns a `ls` of the specified directory
    pub fn list_directory(&self, path: impl AsRef<Path>) -> Result<Vec<DirectoryEntry>> {
        let path = normalize_path(path)?;
        let inode_id = walk_inode_tree(&self.namespace, &self.root_id, path)?;
        let inode = self
            .namespace
            .get(&inode_id)
            .ok_or(FileError::PossibleCorruption)?;
        match &inode.kind {
            INodeKind::File { .. } => Err(FileError::DirectoryError),
            INodeKind::Directory { children } => {
                let mut entries = Vec::with_capacity(children.len());
                for (name, id) in children {
                    let child = self
                        .namespace
                        .get(id)
                        .ok_or(FileError::PossibleCorruption)?;
                    entries.push(DirectoryEntry::from_inode(name.clone(), child));
                }
                Ok(entries)
            }
        }
    }

    /// Returns the `DirectoryEntry` matching the provided path.
    pub fn stat(&self, path: impl AsRef<Path>) -> Result<DirectoryEntry> {
        let path = normalize_path(path)?;
        let inode_id = walk_inode_tree(&self.namespace, &self.root_id, path)?;
        let inode = self
            .namespace
            .get(&inode_id)
            .ok_or(FileError::PossibleCorruption)?;

        Ok(DirectoryEntry::from_inode(inode.name.clone(), inode))
    }

    fn create_inode(
        &mut self,
        path: impl AsRef<Path>,
        create_type: CreateType,
        id: Uuid,
    ) -> Result<INodeId> {
        let path = normalize_path(path)?;
        debug!("Creating inode at path: {path:?} with type: {create_type:?}");
        let parent = path.parent().ok_or(FileError::RootForbidden)?;

        let name = path
            .file_name()
            .ok_or(FileError::NotFound)?
            .to_str()
            .ok_or(FileError::NotFound)?
            .to_string();

        let parent_id = walk_inode_tree(&self.namespace, &self.root_id, parent)?;

        let parent_inode = self
            .namespace
            .get_mut(&parent_id)
            .ok_or(FileError::PossibleCorruption)?;
        match &mut parent_inode.kind {
            INodeKind::File { .. } => Err(FileError::FileAsParent),
            INodeKind::Directory { children } => {
                if children.contains_key(&name) {
                    debug!("Tried to create at existing path: {path:?}");
                    return Err(FileError::AlreadyExists);
                }

                let new_inode = match create_type {
                    CreateType::Directory => {
                        INode::create_directory_with_id(name.clone(), id, parent_id.0)
                    }
                    CreateType::File { replication_factor } => {
                        INode::create_file_with_id_and_replication(
                            name.clone(),
                            id,
                            parent_id.0,
                            replication_factor,
                        )
                    }
                };

                let new_inode_id = new_inode.id;

                children.insert(name, new_inode_id);
                self.namespace.insert(new_inode_id, new_inode);
                Ok(new_inode_id)
            }
        }
    }

    /// Deletes the requested `INode`.
    /// Returns the blocks which need to be deleted, if any, or an error.
    pub fn delete(&mut self, path: impl AsRef<Path>, recursive: bool) -> Result<Vec<BlockId>> {
        let path = normalize_path(path)?;

        if path == Path::new("/") {
            error!("Tried to delete root");
            return Err(FileError::CannotDeleteRoot);
        }
        info!("Deleting path: {path:?}");

        let inode_id = walk_inode_tree(&self.namespace, &self.root_id, &path)?;
        trace!("Got inode_id: {inode_id:?}");

        // get reference instead of removing from the map since errors could still occur,
        // so there is no need to handle rolling back transactions.
        let inode = self
            .namespace
            .get(&inode_id)
            .ok_or(FileError::PossibleCorruption)?;

        // DFS stack used to avoid recursion
        let mut stack = Vec::new();

        let mut to_delete = Vec::new();

        stack.push(inode_id);
        let mut block_ids: Vec<BlockId> = Vec::new();
        // The deleting of `INode`s is a two-step process:
        // 1) add all `INodeId`s to delete to the visited set (this also tracks all ids to delete)
        // 2) iterate through the visited set and delete all the `INode`s this also simplifies the code,
        // since there is no need to roll back any deletions on an error
        while let Some(id) = stack.pop() {
            to_delete.push(id);
            trace!("New iterations; stack: {stack:?}, current: {}", id.0);

            let inode = self
                .namespace
                .get(&id)
                .ok_or(FileError::PossibleCorruption)?;
            match &inode.kind {
                // `BlockId` implements `Copy` so this will copy the ids
                INodeKind::File { blocks, .. } => block_ids.extend(blocks.iter()),
                INodeKind::Directory { children } => {
                    // Cannot delete a directory without recursive mode (matches Unix)
                    if !recursive {
                        return Err(FileError::NonRecursiveDelete);
                    }
                    stack.extend(children.values());
                }
            }
        }

        let parent_id = inode.parent;
        // `walk_inode_tree` checked that the parent must exist, so unwrap is fine.
        let parent = self.namespace.get_mut(&parent_id).unwrap();

        // actually deletes the `INode`s from the filesystem
        if let INodeKind::Directory { children } = &mut parent.kind {
            // path is guaranteed to contain at least one component due to root being disallowed
            let name = path.components().next_back().unwrap();
            debug_assert!(!name.as_os_str().is_empty());
            children.remove(&name.as_os_str().to_str().unwrap().to_string());
        }
        for id in to_delete {
            self.namespace.remove(&id);
        }

        Ok(block_ids)
    }
    /// Deletes the inode with the specified id.
    pub(crate) fn delete_by_id(&mut self, id: INodeId) -> Result<()> {
        let inode = self.namespace.get_mut(&id).ok_or(FileError::NotFound)?;
        let name = inode.name.clone();
        let parent_id = inode.parent;

        let parent = self
            .namespace
            .get_mut(&parent_id)
            .ok_or(FileError::NotFound)?;
        match &mut parent.kind {
            INodeKind::File { .. } => {
                return Err(FileError::PossibleCorruption);
            }
            INodeKind::Directory { children } => {
                children.remove(&name);
            }
        }

        self.namespace.remove(&id);

        Ok(())
    }

    pub fn rename(&mut self, src: impl AsRef<Path>, dest: impl AsRef<Path>) -> Result<()> {
        let src_path = normalize_path(src)?;
        let dest_path = normalize_path(dest)?;

        // Cannot move to child (implicitly disallows moving root)
        if dest_path.starts_with(&src_path) {
            return Err(FileError::CannotMoveToChild);
        }

        let src_id = walk_inode_tree(&self.namespace, &self.root_id, &src_path)?;
        let src = get_inode(&self.namespace, &src_id)?;
        let src_parent_id = src.parent;
        let src_name = src.name.clone();

        let (dest_parent_id, new_name) = if dest_path == Path::new("/") {
            (self.root_id, src_name.clone())
        } else {
            let dest_parent_path = dest_path.parent().ok_or(FileError::InvalidPath)?;
            let dest_name = dest_path
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or(FileError::InvalidPath)?
                .to_string();

            let dest_parent_id = walk_inode_tree(&self.namespace, &self.root_id, dest_parent_path)?;
            let dest_parent = get_inode(&self.namespace, &dest_parent_id)?;

            match &dest_parent.kind {
                INodeKind::File { .. } => {
                    return Err(FileError::TraversalError(TraversalError::WalkThroughFile));
                }
                INodeKind::Directory { children } => {
                    if let Some(&dest_id) = children.get(&dest_name) {
                        let dest_inode = get_inode(&self.namespace, &dest_id)?;
                        match &dest_inode.kind {
                            INodeKind::File { .. } => {
                                return Err(FileError::AlreadyExists);
                            }
                            INodeKind::Directory { .. } => (dest_id, src_name.clone()),
                        }
                    } else {
                        (dest_parent_id, dest_name)
                    }
                }
            }
        };

        // Check if target already exists
        let dest_parent = get_inode(&self.namespace, &dest_parent_id)?;
        if let INodeKind::Directory { children } = &dest_parent.kind
            && children.contains_key(&new_name)
        {
            return Err(FileError::AlreadyExists);
        }

        if let INodeKind::Directory { children } =
            &mut get_inode_mut(&mut self.namespace, &src_parent_id)?.kind
        {
            children.remove(src_path.file_name().unwrap().to_str().unwrap());
        }

        if let INodeKind::Directory { children } =
            &mut get_inode_mut(&mut self.namespace, &dest_parent_id)?.kind
        {
            children.insert(new_name.clone(), src_id);
        }

        let src_inode = get_inode_mut(&mut self.namespace, &src_id)?;
        src_inode.parent = dest_parent_id;
        src_inode.name = new_name;

        Ok(())
    }
    #[inline]
    pub fn mv(&mut self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<()> {
        self.rename(from, to)
    }

    pub fn allocate_blocks(
        &mut self,
        path: impl AsRef<Path>,
        blocks: impl IntoIterator<Item = BlockId>,
    ) -> Result<()> {
        let path = normalize_path(path)?;
        let inode_id = walk_inode_tree(&self.namespace, &self.root_id, path)?;
        self.allocate_blocks_to_id(inode_id, blocks)
    }

    pub fn allocate_blocks_to_id(
        &mut self,
        inode_id: INodeId,
        blocks: impl IntoIterator<Item = BlockId>,
    ) -> Result<()> {
        let inode = get_inode_mut(&mut self.namespace, &inode_id)?;
        inode
            .append_blocks(blocks)
            .map_err(|_| FileError::AppendBlocksToDirectory)?;

        Ok(())
    }
}

/// Walks `INode` tree with the provided map.
/// Assumes that the provided `root_id` matches the `root_id` of the provided namespace
fn walk_inode_tree(
    namespace: &HashMap<INodeId, INode>,
    root_id: &INodeId,
    path: impl AsRef<Path>,
) -> Result<INodeId> {
    let path = path.as_ref();
    trace!("Walking inode tree with path: {path:?}");
    if path == Path::new("/") {
        debug!("Root path");
        return Ok(*root_id);
    }

    let mut current = namespace.get(root_id).ok_or(TraversalError::RootError)?;

    for component in path.components().skip(1) {
        // path is all valid UTF-8 as checked by `normalize_path`. so unwrap is ok
        let name = component.as_os_str().to_str().unwrap();

        current = match &current.kind {
            INodeKind::File { .. } => return Err(TraversalError::WalkThroughFile.into()),
            INodeKind::Directory { children } => {
                let child_id = children.get(name).ok_or(FileError::NotFound)?;

                namespace
                    .get(child_id)
                    .ok_or(FileError::PossibleCorruption)?
            }
        }
    }

    Ok(current.id)
}

impl Default for FileSystem {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectoryEntry {
    fn from_inode(name: String, inode: &INode) -> Self {
        Self {
            name,
            id: inode.id,
            created_at: inode.created_at,
            modified_at: inode.modified_at,
            entry_type: match &inode.kind {
                INodeKind::File { blocks, .. } => EntryType::File {
                    blocks: blocks.clone(),
                },
                INodeKind::Directory { children } => EntryType::Directory {
                    child_count: children.len(),
                },
            },
        }
    }
}

fn get_inode<'a>(namespace: &'a HashMap<INodeId, INode>, id: &INodeId) -> Result<&'a INode> {
    namespace.get(id).ok_or(FileError::PossibleCorruption)
}

fn get_inode_mut<'a>(
    namespace: &'a mut HashMap<INodeId, INode>,
    id: &INodeId,
) -> Result<&'a mut INode> {
    namespace.get_mut(id).ok_or(FileError::PossibleCorruption)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn test_delete_nested_directories() {
        let mut fs = FileSystem::default();

        fs.create_directory("/a/").unwrap();
        fs.create_directory("/a/b/").unwrap();
        fs.create_directory("/a/b/c/").unwrap();
        fs.create_file("/a/b/c/file.txt").unwrap();
        fs.create_file("/a/file1.txt").unwrap();

        let id = fs.get_inode("/a/").unwrap().id;

        fs.delete("/a/", true).unwrap();
        // Verify entire tree is gone
        assert!(fs.get_inode("/a/").is_err());
        assert!(fs.get_inode("/a/b/").is_err());
        assert!(fs.get_inode("/a/b/c/").is_err());
        assert!(fs.get_inode("/a/b/c/file.txt").is_err());
        assert!(fs.get_inode("/a/file1.txt").is_err());
        let read = fs.namespace;
        let inode = read.get(&id);
        assert!(inode.is_none());
    }

    #[tokio::test]
    async fn test_delete_returns_correct_blocks() {
        let mut fs = FileSystem::default();

        fs.create_directory("/a/").unwrap();
        fs.create_directory("/a/b/").unwrap();
        fs.create_directory("/a/b/c/").unwrap();
        fs.create_file("/a/b/c/file.txt").unwrap();
        fs.create_file("/a/file1.txt").unwrap();
        let blocks = [
            BlockId(Uuid::now_v7()),
            BlockId(Uuid::now_v7()),
            BlockId(Uuid::now_v7()),
        ];
        fs.allocate_blocks("/a/file1.txt", blocks).unwrap();
        let blocks2 = [
            BlockId(Uuid::now_v7()),
            BlockId(Uuid::now_v7()),
            BlockId(Uuid::now_v7()),
        ];
        fs.allocate_blocks("/a/b/c/file.txt", blocks2).unwrap();

        let id = fs.get_inode("/a/").unwrap().id;

        let returned_blocks = fs.delete("/a/", true).unwrap();
        // verify entire tree is gone
        assert!(fs.get_inode("/a/").is_err());
        assert!(fs.get_inode("/a/b/").is_err());
        assert!(fs.get_inode("/a/b/c/").is_err());
        assert!(fs.get_inode("/a/b/c/file.txt").is_err());
        assert!(fs.get_inode("/a/file1.txt").is_err());

        // verify all blocks are returned by delete so that they can be deallocated
        for b in blocks {
            assert!(returned_blocks.contains(&b));
        }
        for b in blocks2 {
            assert!(returned_blocks.contains(&b));
        }

        // verify deleted `INode` is not in the namsepace
        let read = fs.namespace;
        let inode = read.get(&id);
        assert!(inode.is_none());
    }
    #[tokio::test]
    async fn test_rename_file() {
        let mut fs = FileSystem::default();

        fs.create_file("/old.txt").unwrap();

        fs.rename("/old.txt", "/new.txt").unwrap();

        // Old name shouldn't exist
        assert!(fs.get_inode("/old.txt").is_err());

        // New name should exist
        let inode = fs.get_inode("/new.txt").unwrap();
        assert_eq!(inode.name, "new.txt");
    }

    #[tokio::test]
    async fn test_rename_directory() {
        let mut fs = FileSystem::default();

        fs.create_directory("/olddir/").unwrap();
        fs.create_file("/olddir/file.txt").unwrap();

        fs.rename("/olddir", "/newdir").unwrap();

        // Old path shouldn't exist
        assert!(fs.get_inode("/olddir/").is_err());

        // New path should exist with contents preserved
        assert!(fs.get_inode("/newdir/").is_ok());
        assert!(fs.get_inode("/newdir/file.txt").is_ok());
    }

    #[tokio::test]
    async fn test_move_file_into_directory() {
        let mut fs = FileSystem::default();

        fs.create_file("/file.txt").unwrap();
        fs.create_directory("/docs/").unwrap();

        fs.rename("/file.txt", "/docs").unwrap();

        // Should move INTO the directory
        assert!(fs.get_inode("/file.txt").is_err());
        assert!(fs.get_inode("/docs/file.txt").is_ok());
    }

    #[tokio::test]
    async fn test_move_directory_into_directory() {
        let mut fs = FileSystem::default();

        fs.create_directory("/source/").unwrap();
        fs.create_file("/source/data.txt").unwrap();
        fs.create_directory("/target/").unwrap();

        fs.rename("/source", "/target").unwrap();

        // Should move INTO target
        assert!(fs.get_inode("/source/").is_err());
        assert!(fs.get_inode("/target/source/").is_ok());
        assert!(fs.get_inode("/target/source/data.txt").is_ok());
    }

    #[tokio::test]
    async fn test_move_to_root() {
        let mut fs = FileSystem::default();

        fs.create_directory("/nested/").unwrap();
        fs.create_file("/nested/file.txt").unwrap();

        fs.rename("/nested/file.txt", "/").unwrap();

        // Should move to root with same name
        assert!(fs.get_inode("/nested/file.txt").is_err());
        assert!(fs.get_inode("/file.txt").is_ok());
    }

    #[tokio::test]
    async fn test_cannot_move_to_child() {
        let mut fs = FileSystem::default();

        fs.create_directory("/parent/").unwrap();
        fs.create_directory("/parent/child/").unwrap();

        let result = fs.rename("/parent", "/parent/child/moved");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), FileError::CannotMoveToChild));

        // Verify nothing changed
        assert!(fs.get_inode("/parent/").is_ok());
        assert!(fs.get_inode("/parent/child/").is_ok());
    }

    #[tokio::test]
    async fn test_cannot_move_root() {
        let mut fs = FileSystem::default();

        let result = fs.rename("/", "/newroot");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), FileError::CannotMoveToChild));
    }

    #[tokio::test]
    async fn test_rename_name_collision_in_directory() {
        let mut fs = FileSystem::default();

        fs.create_directory("/dir/").unwrap();
        fs.create_file("/dir/existing.txt").unwrap();
        fs.create_file("/other.txt").unwrap();

        // Try to move other.txt into dir where existing.txt already exists
        // (This would work if we rename, but not if it tries to use the same name)
        fs.rename("/other.txt", "/dir/new.txt").unwrap();
        assert!(fs.get_inode("/dir/new.txt").is_ok());

        // Now try to move another file with colliding name
        fs.create_file("/another.txt").unwrap();
        let result = fs.rename("/another.txt", "/dir/new.txt");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_cannot_rename_to_nonexistent_parent() {
        let mut fs = FileSystem::default();

        fs.create_file("/file.txt").unwrap();

        // /does/not/exist parent doesn't exist
        let result = fs.rename("/file.txt", "/does/not/exist/file.txt");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_move_preserves_siblings() {
        let mut fs = FileSystem::default();

        fs.create_directory("/parent/").unwrap();
        fs.create_file("/parent/file1.txt").unwrap();
        fs.create_file("/parent/file2.txt").unwrap();
        fs.create_directory("/dest/").unwrap();

        fs.rename("/parent/file1.txt", "/dest").unwrap();

        // file1 moved, file2 stays
        assert!(fs.get_inode("/parent/file2.txt").is_ok());
        assert!(fs.get_inode("/parent/file1.txt").is_err());
        assert!(fs.get_inode("/dest/file1.txt").is_ok());
    }

    #[tokio::test]
    async fn test_rename_updates_inode_metadata() {
        let mut fs = FileSystem::default();

        fs.create_file("/old.txt").unwrap();

        fs.rename("/old.txt", "/new.txt").unwrap();

        let inode = fs.get_inode("/new.txt").unwrap();
        assert_eq!(inode.name, "new.txt");
        assert_eq!(inode.parent, fs.root_id);
    }

    #[tokio::test]
    async fn test_move_deep_nested_structure() {
        let mut fs = FileSystem::default();

        fs.create_directory("/a/").unwrap();
        fs.create_directory("/a/b/").unwrap();
        fs.create_directory("/a/b/c/").unwrap();
        fs.create_file("/a/b/c/deep.txt").unwrap();
        fs.create_directory("/target/").unwrap();

        fs.rename("/a", "/target/moved").unwrap();

        // Entire structure moved
        assert!(fs.get_inode("/a/").is_err());
        assert!(fs.get_inode("/target/moved/").is_ok());
        assert!(fs.get_inode("/target/moved/b/c/deep.txt").is_ok());
    }
}
