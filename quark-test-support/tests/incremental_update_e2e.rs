use quark_coordinator::{BlockId, WorkerId, storage::blocks::BlockInfo};
use quark_core::{net, proto};
use quark_test_support::{
    init_tracing, register_worker, spawn_coordinator, test_coordinator_config, worker_operator,
};
use quark_worker::service::worker::WorkerService;
use quark_worker::worker::{Heartbeater, WorkerDaemon};
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[tokio::test]
async fn test_incremental_update_e2e() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();

    let coord_channel = net::connect_grpc(coordinator.uri.clone()).await.unwrap();

    // 1. Prepare Worker storage
    let worker_storage = temp_dir.path().join("worker_storage");
    let operator = worker_operator(&worker_storage).unwrap();

    // 2. Register Worker with Coordinator
    let (worker_id, worker_name) = register_worker(&coordinator, "127.0.0.1:50001")
        .await
        .unwrap();

    // 3. Start HeartbeatDaemon
    let (update_tx, update_rx) = tokio::sync::mpsc::channel(100);
    let heartbeat_daemon = Heartbeater::new(
        worker_id,
        worker_name,
        coord_channel,
        Duration::from_millis(200), // Short interval for test
        operator.clone(),
        update_rx,
        update_tx.clone(),
    );
    tokio::spawn(heartbeat_daemon.run(CancellationToken::new()));

    // 4. Simulate a block upload in WorkerService
    let worker_service = WorkerService::new(operator.clone(), update_tx);

    let block_id = Uuid::now_v7();
    // Pre-allocate block in coordinator so it's recognized
    coordinator.state.blocks.blocks.insert(
        BlockId(block_id),
        BlockInfo {
            locations: vec![],
            size: 0,
            replication_factor: None,
        },
    );

    // Create a dummy part file
    let part_file = format!("{}.{}.part", block_id, Uuid::now_v7());
    operator.write(&part_file, "some data").await.unwrap();

    // Use WorkerService to "complete" the upload (rename + send update)
    // We can't easily call handle_upload_stream directly without complex mocking,
    // but we can simulate the part that sends the update.
    // Actually, let's just use the logic from handle_upload_stream.

    operator
        .rename(&part_file, &block_id.to_string())
        .await
        .unwrap();
    worker_service
        .update_tx
        .send(proto::BlockStatusUpdate {
            block_id: Some(proto::BlockId::from_uuid(block_id)),
            status: proto::block_status_update::Status::Finalized as i32,
            size: 123,
        })
        .await
        .unwrap();

    // 5. Verify coordinator state
    let mut success = false;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;

        let block_info = coordinator.state.blocks.blocks.get(&BlockId(block_id));
        if let Some(info) = block_info
            && info.locations.contains(&WorkerId(worker_id))
        {
            success = true;
            break;
        }
    }

    assert!(
        success,
        "Block location was not updated by incremental heartbeat update"
    );
}
