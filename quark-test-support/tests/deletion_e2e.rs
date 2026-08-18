use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient};
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
    worker_operator,
};
use quark_worker::worker::{PartFileSweeper, WorkerDaemon};
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_deletion_e2e() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let coord_uri = coordinator.uri.clone();

    let worker_storage = temp_dir.path().join("worker_storage");
    spawn_worker_with_heartbeat(&coordinator, &worker_storage, Duration::from_millis(200))
        .await
        .unwrap();

    let identity = ClientIdentity::new_client(123);
    let writer_config = BlockWriterConfig::default()
        .with_coordinator(coord_uri.clone())
        .with_block_size(1024);

    let mut writer = BlockWriter::new(writer_config, identity).await.unwrap();
    let local_file = temp_dir.path().join("test_del.txt");
    let content = "Delete me!";
    std::fs::write(&local_file, content).unwrap();

    let remote_path = "/test_del.txt";
    writer.upload_file(&local_file, remote_path).await.unwrap();

    // Verify file uploaded
    let mut coord_client = CoordinatorClient::connect(coord_uri, identity)
        .await
        .unwrap();
    coord_client.stat(remote_path).await.unwrap();

    // Wait for heartbeat to sync finalized status
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify block is on worker
    let entries = std::fs::read_dir(&worker_storage).unwrap();
    let block_files = entries
        .filter_map(|e| {
            let e = e.unwrap();
            if e.file_type().unwrap().is_file()
                && !e.file_name().to_str().unwrap().ends_with(".part")
            {
                Some(e.path())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(block_files.len(), 1);

    coord_client.delete(remote_path, false).await.unwrap();

    let mut deleted = false;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let entries = std::fs::read_dir(&worker_storage).unwrap();
        let remaining_blocks = entries
            .filter_map(|e| {
                let e = e.unwrap();
                if e.file_type().unwrap().is_file()
                    && !e.file_name().to_str().unwrap().ends_with(".part")
                {
                    Some(e.path())
                } else {
                    None
                }
            })
            .count();
        if remaining_blocks == 0 {
            deleted = true;
            break;
        }
    }

    assert!(
        deleted,
        "Block was not deleted on worker after file deletion"
    );

    assert!(
        coordinator.state.blocks.blocks.is_empty(),
        "Block still exists in coordinator's block manager"
    );
}

#[tokio::test]
async fn test_part_file_gc() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let worker_storage = temp_dir.path().join("worker_storage_gc");
    let operator = worker_operator(&worker_storage).unwrap();

    // Create a "new" part file and then wait a bit to create another one
    let old_part = "old.part";
    operator.write(old_part, "old data").await.unwrap();

    // Wait for threshold to pass
    tokio::time::sleep(Duration::from_secs(2)).await;

    let new_part = "new.part";
    operator.write(new_part, "new data").await.unwrap();

    let sweeper = PartFileSweeper::new(
        operator.clone(),
        Duration::from_secs(1),
        Duration::from_millis(100),
    );

    let handle = tokio::spawn(sweeper.run(CancellationToken::new()));

    tokio::time::sleep(Duration::from_millis(500)).await;

    let old_part_path = worker_storage.join(old_part);
    let new_part_path = worker_storage.join(new_part);

    assert!(
        !old_part_path.exists(),
        "Old part file should have been deleted"
    );
    assert!(
        new_part_path.exists(),
        "New part file should NOT have been deleted"
    );

    handle.abort();
}
