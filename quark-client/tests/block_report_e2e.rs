use opendal::Operator;
use quark_coordinator::{
    BlockId, CoordinatorConfig, CoordinatorState, WorkerId, service::CoordinatorService,
};
use quark_core::proto;
use quark_worker::worker::{Heartbeater, WorkerDaemon};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use uuid::Uuid;

#[tokio::test]
async fn test_block_report_e2e() {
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

    // 2. Prepare Worker storage with some blocks
    let worker_storage = temp_dir.path().join("worker_storage");
    std::fs::create_dir(&worker_storage).unwrap();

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

    let builder = opendal::services::Fs::default().root(worker_storage.to_str().unwrap());
    let operator = Operator::new(builder).unwrap().finish();

    // 3. Register Worker with Coordinator
    let worker_addr = "127.0.0.1:50001"; // Dummy addr
    let (worker_id, worker_name) = state.cluster.insert_worker(worker_addr.to_string());

    // Manually add block1 to coordinator's block manager so it's "recognized"
    state.blocks.blocks.insert(
        BlockId(block_id1),
        quark_coordinator::storage::blocks::BlockInfo {
            locations: vec![],
            size: 11,
        },
    );

    let (update_tx, update_rx) = tokio::sync::mpsc::channel(1);

    // 4. Start HeartbeatDaemon to trigger block report
    let heartbeat_daemon = Heartbeater::new(
        worker_id,
        worker_name.clone(),
        coord_channel,
        Duration::from_secs(1),
        operator.clone(),
        update_rx,
        update_tx,
    );

    // We expect the daemon to send the report on startup
    tokio::spawn(heartbeat_daemon.run(CancellationToken::new()));

    // 5. Verify coordinator state
    // Give some time for the report to be sent and processed
    let mut success = false;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(200)).await;

        let block1_info = state.blocks.blocks.get(&BlockId(block_id1));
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
        state.blocks.blocks.get(&BlockId(block_id2)).is_none(),
        "Block 2 should not be in blocks manager"
    );
}

#[tokio::test]
async fn test_block_report_multiple_workers() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator_multi.wal");

    // 1. Start Coordinator
    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{}", coord_port);

    let config = CoordinatorConfig {
        default_replication_factor: 2,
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

    tokio::time::sleep(Duration::from_millis(100)).await;

    let coord_channel = quark_core::net::connect_grpc(format!("http://{}", coord_addr))
        .await
        .unwrap();

    // 2. Prepare two workers with the same block
    let block_id = Uuid::now_v7();

    state.blocks.blocks.insert(
        BlockId(block_id),
        quark_coordinator::storage::blocks::BlockInfo {
            locations: vec![],
            size: 100,
        },
    );

    let mut worker_daemons = Vec::new();
    for i in 0..2 {
        let worker_storage = temp_dir.path().join(format!("worker_storage_{}", i));
        std::fs::create_dir(&worker_storage).unwrap();
        std::fs::write(worker_storage.join(block_id.to_string()), "same data").unwrap();

        let builder = opendal::services::Fs::default().root(worker_storage.to_str().unwrap());
        let operator = Operator::new(builder).unwrap().finish();

        let worker_addr = format!("127.0.0.1:5000{}", i + 2);
        let (worker_id, worker_name) = state.cluster.insert_worker(worker_addr);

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

    // 3. Start daemons
    for daemon in worker_daemons {
        tokio::spawn(daemon.run(CancellationToken::new()));
    }

    // 4. Verify coordinator state
    let mut success = false;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(200)).await;

        let block_info = state.blocks.blocks.get(&BlockId(block_id));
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

fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
