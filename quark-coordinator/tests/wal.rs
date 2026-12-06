use quark_coordinator::storage::FileError;
use quark_coordinator::storage::FileSystem;
use quark_coordinator::storage::manager::FsManager;
use quark_coordinator::storage::wal::op_envelope::Op;
use quark_coordinator::storage::wal::{CreateDirectory, CreateFile, OpEnvelope, Wal};

#[tokio::test]
async fn rejected_create_file_does_not_poison_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("create.wal");
    let manager = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
    let file_id = manager.create_file("/existing").await.unwrap();
    let previous_len = tokio::fs::metadata(&wal_path).await.unwrap().len();

    assert!(matches!(
        manager.create_file("/existing").await,
        Err(FileError::AlreadyExists)
    ));
    assert!(manager.create_file("/missing/child").await.is_err());
    assert_eq!(
        tokio::fs::metadata(&wal_path).await.unwrap().len(),
        previous_len
    );
    drop(manager);

    let recovered = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
    assert_eq!(
        recovered.get_inode_by_id(file_id).await.unwrap().id,
        file_id
    );
    assert_eq!(recovered.list_directory("/").await.unwrap().len(), 1);
}

#[tokio::test]
async fn wal_roundtrip_append_and_read_all() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");

    // Write a few ops
    let mut wal = Wal::open(&wal_path).await.expect("open wal");
    // Create directory /a/
    let op1 = OpEnvelope {
        op_id: wal.next_op_id(),
        timestamp_ms: 1,
        op: Some(Op::CreateDirectory(CreateDirectory {
            path: "/a/".to_string(),
            id_high: 0,
            id_low: 0,
        })),
    };
    wal.append(&op1).await.expect("append op1");

    // Create file /a/f
    let op2 = OpEnvelope {
        op_id: wal.next_op_id(),
        timestamp_ms: 2,
        op: Some(Op::CreateFile(CreateFile {
            path: "/a/f".to_string(),
            id_high: 0,
            id_low: 0,
            replication_factor: 0,
        })),
    };
    wal.append(&op2).await.expect("append op2");

    drop(wal);

    // Read back
    let mut wal = Wal::open(&wal_path).await.expect("reopen wal");
    let mut seen = Vec::new();
    wal.read_all(|op| seen.push(op)).await.expect("read_all");

    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].op_id, op1.op_id);
    assert!(matches!(seen[0].op, Some(Op::CreateDirectory(_))));
    assert_eq!(seen[1].op_id, op2.op_id);
    assert!(matches!(seen[1].op, Some(Op::CreateFile(_))));
}

#[tokio::test]
async fn wal_truncates_on_corruption_and_keeps_valid_ops() {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal_corrupt.log");

    // Write one valid op
    let mut wal = Wal::open(&wal_path).await.expect("open wal");
    let good = OpEnvelope {
        op_id: wal.next_op_id(),
        timestamp_ms: 1,
        op: Some(Op::CreateDirectory(CreateDirectory {
            path: "/root/".to_string(),
            id_high: 0,
            id_low: 0,
        })),
    };
    wal.append(&good).await.expect("append good");
    drop(wal);

    // Corrupt tail by appending an incomplete record (only length bytes)
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .mode(0o600)
        .open(&wal_path)
        .expect("open std wal");
    // write bogus length for a supposed next record (e.g., 32 bytes)
    f.write_all(&32u64.to_le_bytes()).expect("write len");
    f.flush().expect("flush");
    drop(f);

    // Now read_all should stop at corruption and truncate the file to the last good offset
    let before_len = std::fs::metadata(&wal_path).unwrap().len();
    let mut wal = Wal::open(&wal_path).await.expect("reopen wal");
    let mut seen = Vec::new();
    wal.read_all(|op| seen.push(op)).await.expect("read_all");
    let after_len = std::fs::metadata(&wal_path).unwrap().len();

    // We saw only the good op, and the file was truncated
    assert_eq!(seen.len(), 1);
    assert!(
        after_len < before_len,
        "wal was not truncated after recovery"
    );

    // Re-reading should still see exactly one op
    let mut wal = Wal::open(&wal_path).await.expect("reopen wal 2");
    let mut seen2 = Vec::new();
    wal.read_all(|op| seen2.push(op)).await.expect("read_all 2");
    assert_eq!(seen2.len(), 1);
}

#[tokio::test]
async fn wal_next_op_id_is_monotonic_after_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal_ids.log");

    // Write N ops
    let mut wal = Wal::open(&wal_path).await.expect("open wal");
    let n = 3u64;
    for i in 0..n {
        let env = OpEnvelope {
            op_id: wal.next_op_id(),
            timestamp_ms: i + 1,
            op: Some(Op::CreateDirectory(CreateDirectory {
                path: format!("/d{i}/"),
                id_high: 0,
                id_low: 0,
            })),
        };
        wal.append(&env).await.expect("append");
    }
    drop(wal);

    // Recover and check next_op_id
    let mut wal = Wal::open(&wal_path).await.expect("reopen wal");
    wal.read_all(|_| ()).await.expect("read_all");
    let next = wal.next_op_id();
    // After writing [0, n-1], next should be n
    assert_eq!(next, n, "next_op_id should advance past last recovered id");
}

#[tokio::test]
async fn fsmanager_replays_wal_on_startup() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("fsmanager.wal");

    {
        // First run: perform operations and record to WAL
        let mgr = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
        // Create /a/ then a file and then rename it
        mgr.create_directory("/a/").await.expect("create dir");
        mgr.create_file("/a/f").await.expect("create file");
        mgr.rename("/a/f", "/a/g").await.expect("rename");
        // Drop mgr to flush
        drop(mgr);
    }

    // Second run: start from empty FS but with same WAL; it should replay to the expected state
    let mgr = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
    // /a/ should exist
    let entries = mgr.list_directory("/a/").await.expect("list /a/");
    let names: Vec<_> = entries.iter().map(|e| e.name.clone()).collect();
    assert!(names.contains(&"g".to_string()));
    assert!(!names.contains(&"f".to_string()));
}

#[tokio::test]
async fn wal_roundtrip_allocate_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("wal_blocks.log");

    let mut wal = Wal::open(&wal_path).await.expect("open wal");
    let file_id = uuid::Uuid::now_v7();
    let (id_high, id_low) = file_id.as_u64_pair();
    let block_ids = vec![1, 2, 3];

    let op = OpEnvelope {
        op_id: wal.next_op_id(),
        timestamp_ms: 1,
        op: Some(Op::AllocateBlocks(
            quark_coordinator::storage::wal::AllocateBlocks {
                id_high,
                id_low,
                block_ids: block_ids.clone(),
            },
        )),
    };
    wal.append(&op).await.expect("append op");
    drop(wal);

    let mut wal = Wal::open(&wal_path).await.expect("reopen wal");
    let mut seen = Vec::new();
    wal.read_all(|op| seen.push(op)).await.expect("read_all");

    assert_eq!(seen.len(), 1);
    if let Some(Op::AllocateBlocks(alloc)) = &seen[0].op {
        assert_eq!(alloc.id_high, id_high);
        assert_eq!(alloc.id_low, id_low);
        assert_eq!(alloc.block_ids, block_ids);
    } else {
        panic!("Wrong op type");
    }
}

#[tokio::test]
async fn fsmanager_wal_persists_per_file_replication_factor() {
    use quark_coordinator::storage::inode::INodeKind;

    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().join("replication.wal");

    let (default_id, rf1_id) = {
        let mgr = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
        let default_id = mgr.create_file("/default").await.unwrap();
        let rf1_id = mgr
            .create_file_with_replication("/ephemeral", Some(1))
            .await
            .unwrap();
        (default_id, rf1_id)
    };

    let recovered = FsManager::new(FileSystem::default(), Some(&wal_path)).await;
    assert!(matches!(
        recovered.get_inode_by_id(default_id).await.unwrap().kind,
        INodeKind::File {
            replication_factor: None,
            ..
        }
    ));
    assert!(matches!(
        recovered.get_inode_by_id(rf1_id).await.unwrap().kind,
        INodeKind::File {
            replication_factor: Some(1),
            ..
        }
    ));
}
