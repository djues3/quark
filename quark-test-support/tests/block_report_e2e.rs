use quark_coordinator::{BlockId, WorkerId, storage::blocks::BlockInfo};
use quark_core::net;
use quark_test_support::{
    init_tracing, register_worker, spawn_coordinator, test_coordinator_config, worker_operator,
};
use quark_worker::worker::{Heartbeater, WorkerDaemon};
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[tokio::test]
async fn test_block_report_e2e() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();

    let coord_channel = net::connect_grpc(coordinator.uri.clone()).await.unwrap();

    // 1. Prepare Worker storage with some blocks
    let worker_storage = temp_dir.path().join("worker_storage");
    let operator = worker_operator(&worker_storage).unwrap();

    let block_id1 = Uuid::now_v7();
    let block_id2 = Uuid::now_v7();

    std::fs::write(worker_storage.join(block_id1.to_string()), "block1 data").unwrap();
    std::fs::write(worker_storage.join(block_id2.to_string()), "block2 data").unwrap();
    // A part file that should be ignored
    std::fs::write(
        worker_storage.join(format!("{}.uuid.part", Uuid::now_v7())),
        "part data",
    )
    .unwrap();

    // 2. Register Worker with Coordinator
    let worker_addr = "127.0.0.1:50001"; // Dummy addr
    let (worker_id, worker_name) = register_worker(&coordinator, worker_addr).await.unwrap();

    // Manually add block1 to coordinator's block manager so it's "recognized"
    coordinator.state.blocks.blocks.insert(
        BlockId(block_id1),
        BlockInfo {
            locations: vec![],
            size: 11,
            replication_factor: None,
        },
    );

    let (update_tx, update_rx) = tokio::sync::mpsc::channel(1);

    // 3. Start HeartbeatDaemon to trigger block report
    let heartbeat_daemon = Heartbeater::new(
        worker_id,
        worker_name,
        coord_channel,
        Duration::from_secs(1),
        operator,
        update_rx,
        update_tx,
    );

    // We expect the daemon to send the report on startup
    tokio::spawn(heartbeat_daemon.run(CancellationToken::new()));

    // 4. Verify coordinator state
    // Give some time for the report to be sent and processed
    let mut success = false;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(200)).await;

        let block1_info = coordinator.state.blocks.blocks.get(&BlockId(block_id1));
        if let Some(info) = block1_info
            && info.locations.contains(&WorkerId(worker_id))
        {
            success = true;
            break;
        }
    }

    assert!(success, "Block 1 location was not updated by block report");

    // Block 2 should be unrecognized because it wasn't allocated in coordinator
    // Verification: block 2 should not be in coordinator's block manager
    assert!(
        coordinator
            .state
            .blocks
            .blocks
            .get(&BlockId(block_id2))
            .is_none(),
        "Block 2 should not be in blocks manager"
    );
}

#[tokio::test]
async fn test_block_report_multiple_workers() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 2))
        .await
        .unwrap();

    let coord_channel = net::connect_grpc(coordinator.uri.clone()).await.unwrap();

    // 1. Prepare two workers with the same block
    let block_id = Uuid::now_v7();

    coordinator.state.blocks.blocks.insert(
        BlockId(block_id),
        BlockInfo {
            locations: vec![],
            size: 100,
            replication_factor: None,
        },
    );

    let mut worker_daemons = Vec::new();
    for i in 0..2 {
        let worker_storage = temp_dir.path().join(format!("worker_storage_{}", i));
        let operator = worker_operator(&worker_storage).unwrap();
        std::fs::write(worker_storage.join(block_id.to_string()), "same data").unwrap();

        let worker_addr = format!("127.0.0.1:5000{}", i + 2);
        let (worker_id, worker_name) = register_worker(&coordinator, &worker_addr).await.unwrap();

        let (update_tx, update_rx) = tokio::sync::mpsc::channel(1);
        let daemon = Heartbeater::new(
            worker_id,
            worker_name,
            coord_channel.clone(),
            Duration::from_secs(1),
            operator,
            update_rx,
            update_tx,
        );
        worker_daemons.push(daemon);
    }

    // 2. Start daemons
    for daemon in worker_daemons {
        tokio::spawn(daemon.run(CancellationToken::new()));
    }

    // 3. Verify coordinator state
    let mut success = false;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(200)).await;

        let block_info = coordinator.state.blocks.blocks.get(&BlockId(block_id));
        if let Some(info) = block_info
            && info.locations.len() == 2
        {
            success = true;
            break;
        }
    }

    assert!(
        success,
        "Block should have 2 locations after reports from 2 workers"
    );
}

#[tokio::test]
async fn test_coordinator_restart_recovers_blocks_from_wal_and_block_report() {
    use bytes::Bytes;
    use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity};
    use quark_test_support::spawn_worker_with_heartbeat;

    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let worker_storage = temp_dir.path().join("worker_storage");

    // 1. Boot coordinator + worker and upload a multi-block file.
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let _worker =
        spawn_worker_with_heartbeat(&coordinator, &worker_storage, Duration::from_millis(200))
            .await
            .unwrap();

    let payload = Bytes::from(
        (0..20_000usize)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(coordinator.uri.clone())
            .with_block_size(8 * 1024),
        ClientIdentity::new_client(1),
    )
    .await
    .unwrap();
    writer
        .upload_data(payload.clone(), "/persisted.bin")
        .await
        .unwrap();

    // Also drop an unrecognized orphan block file on disk to ensure orphans are still GC'd.
    let orphan_id = Uuid::now_v7();
    let orphan_path = worker_storage.join(orphan_id.to_string());
    std::fs::write(&orphan_path, b"orphan").unwrap();

    // 2. Simulate coordinator restart from the same WAL and worker restart from the same storage dir.
    coordinator.server.abort();
    let restarted = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let _restarted_worker =
        spawn_worker_with_heartbeat(&restarted, &worker_storage, Duration::from_millis(200))
            .await
            .unwrap();

    // 3. Wait for the worker's startup block report to repopulate locations and sizes.
    let mut reader = BlockReader::new(restarted.uri.clone(), ClientIdentity::new_client(2))
        .await
        .unwrap();
    let mut recovered = false;
    for _ in 0..25 {
        let blocks = reader
            .coordinator()
            .clone()
            .get_file_blocks("/persisted.bin")
            .await
            .unwrap();
        if blocks.blocks.len() == 3
            && blocks
                .blocks
                .iter()
                .all(|b| b.size > 0 && !b.workers.is_empty())
        {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recovered,
        "Restarted coordinator did not recover block locations and sizes from WAL + block report"
    );

    // 4. Verify data is intact and readable, and that the orphan block was removed.
    let downloaded = reader.read_to_bytes("/persisted.bin").await.unwrap();
    assert_eq!(downloaded, payload.as_ref());
    assert!(
        !orphan_path.exists(),
        "Orphan block should still be deleted by block report after restart"
    );
}
