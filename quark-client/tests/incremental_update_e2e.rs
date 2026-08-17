use opendal::Operator;
use quark_coordinator::{
    BlockId, CoordinatorConfig, CoordinatorState, WorkerId, service::CoordinatorService,
};
use quark_core::proto;
use quark_worker::service::worker::WorkerService;
use quark_worker::worker::Heartbeater;
use quark_worker::worker::WorkerDaemon;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use uuid::Uuid;

#[tokio::test]
async fn test_incremental_update_e2e() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator.wal");

    // 1. Start Coordinator
    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{}", coord_port);

    let config = CoordinatorConfig {
        default_replication_factor: 1,
        wal_path: Some(wal_path.to_str().unwrap().to_string()),
        ..Default::default()
    };
    let state = Arc::new(CoordinatorState::new(config).await);
    let service = CoordinatorService::new(state.clone());

    let coord_addr_parsed = coord_addr.parse().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(proto::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve(coord_addr_parsed)
            .await
            .unwrap();
    });

    // Wait for coordinator to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    let coord_channel = quark_core::net::connect_grpc(format!("http://{}", coord_addr))
        .await
        .unwrap();

    // 2. Prepare Worker storage
    let worker_storage = temp_dir.path().join("worker_storage");
    std::fs::create_dir(&worker_storage).unwrap();

    let builder = opendal::services::Fs::default().root(worker_storage.to_str().unwrap());
    let operator = Operator::new(builder).unwrap().finish();

    // 3. Register Worker with Coordinator
    let (worker_id, worker_name) = state.cluster.insert_worker("127.0.0.1:50001".to_string());
    state.cluster.handle_heartbeat(worker_id).unwrap(); // Make it live

    // 4. Start HeartbeatDaemon
    let (update_tx, update_rx) = tokio::sync::mpsc::channel(100);
    let heartbeat_daemon = Heartbeater::new(
        worker_id,
        worker_name.clone(),
        coord_channel.clone(),
        Duration::from_millis(200), // Short interval for test
        operator.clone(),
        update_rx,
        update_tx.clone(),
    );
    tokio::spawn(heartbeat_daemon.run(CancellationToken::new()));

    // 5. Simulate a block upload in WorkerService
    let worker_service = WorkerService {
        fs: operator.clone(),
        update_tx,
    };

    let block_id = Uuid::now_v7();
    // Pre-allocate block in coordinator so it's recognized
    state.blocks.blocks.insert(
        BlockId(block_id),
        quark_coordinator::storage::blocks::BlockInfo {
            locations: vec![],
            size: 0,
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

    // 6. Verify coordinator state
    let mut success = false;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;

        let block_info = state.blocks.blocks.get(&BlockId(block_id));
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

fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
