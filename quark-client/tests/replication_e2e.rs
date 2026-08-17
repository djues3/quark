use opendal::Operator;
use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_coordinator::{
    CoordinatorConfig, CoordinatorState, WorkerId, cluster::ReplicationMonitor,
    service::CoordinatorService,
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

#[tokio::test]
async fn test_replication_e2e() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator.wal");

    // 1. Start Coordinator
    let coord_port = get_free_port();
    let coord_addr = format!("127.0.0.1:{}", coord_port);
    let coord_uri = format!("http://{}", coord_addr);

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

    // Start ReplicationMonitor with a very short interval for testing
    let monitor = ReplicationMonitor::new(
        state.cluster.clone(),
        state.blocks.clone(),
        2,
        Duration::from_secs(1),
    );
    tokio::spawn(monitor.run());

    tokio::time::sleep(Duration::from_millis(200)).await;

    let coord_channel = quark_core::net::connect_grpc(coord_uri.clone())
        .await
        .unwrap();

    // 2. Start Worker 1
    let worker1_port = get_free_port();
    let worker1_addr_str = format!("127.0.0.1:{}", worker1_port);
    let worker1_listen_addr: std::net::SocketAddr = worker1_addr_str.parse().unwrap();

    let worker1_storage = temp_dir.path().join("worker1_storage");
    std::fs::create_dir(&worker1_storage).unwrap();
    let builder1 = opendal::services::Fs::default().root(worker1_storage.to_str().unwrap());
    let operator1 = Operator::new(builder1).unwrap().finish();

    let (worker1_id, worker1_name) = state.cluster.insert_worker(worker1_addr_str);
    state.cluster.handle_heartbeat(worker1_id).unwrap();

    let (update1_tx, update1_rx) = tokio::sync::mpsc::channel(100);
    let heartbeat1 = Heartbeater::new(
        worker1_id,
        worker1_name.clone(),
        coord_channel.clone(),
        Duration::from_millis(100),
        operator1.clone(),
        update1_rx,
        update1_tx.clone(),
    );
    tokio::spawn(heartbeat1.run(CancellationToken::new()));

    let worker1_service = WorkerService {
        fs: operator1.clone(),
        update_tx: update1_tx,
    };
    tokio::spawn(async move {
        Server::builder()
            .add_service(proto::worker_service_server::WorkerServiceServer::new(
                worker1_service,
            ))
            .serve(worker1_listen_addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 3. Upload a file (will be 1 replica)
    let identity = ClientIdentity::new_client(123);
    let writer_config = BlockWriterConfig::default()
        .with_coordinator(coord_uri.clone())
        .with_block_size(1024);
    let mut writer = BlockWriter::new(writer_config, identity).await.unwrap();

    let local_file = temp_dir.path().join("test.txt");
    let content = "Replicate me!";
    std::fs::write(&local_file, content).unwrap();
    let remote_path = "/test.txt";
    writer.upload_file(&local_file, remote_path).await.unwrap();

    // Verify it has 1 location
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stat = writer
        .coordinator()
        .clone()
        .stat(remote_path)
        .await
        .unwrap();
    let file_id = quark_coordinator::INodeId(uuid::Uuid::from_u64_pair(stat.id_high, stat.id_low));
    let inode = state.fs.get_inode_by_id(file_id).await.unwrap();
    let block_id = match inode.kind {
        quark_coordinator::storage::inode::INodeKind::File { blocks } => blocks[0],
        _ => panic!("Expected file"),
    };
    {
        let info = state.blocks.blocks.get(&block_id).unwrap();
        assert_eq!(info.locations.len(), 1);
        assert!(info.locations.contains(&WorkerId(worker1_id)));
    }

    // 4. Start Worker 2
    let worker2_port = get_free_port();
    let worker2_addr_str = format!("127.0.0.1:{}", worker2_port);
    let worker2_listen_addr: std::net::SocketAddr = worker2_addr_str.parse().unwrap();

    let worker2_storage = temp_dir.path().join("worker2_storage");
    std::fs::create_dir(&worker2_storage).unwrap();
    let builder2 = opendal::services::Fs::default().root(worker2_storage.to_str().unwrap());
    let operator2 = Operator::new(builder2).unwrap().finish();

    let (worker2_id, worker2_name) = state.cluster.insert_worker(worker2_addr_str);
    state.cluster.handle_heartbeat(worker2_id).unwrap();

    let (update2_tx, update2_rx) = tokio::sync::mpsc::channel(100);
    let heartbeat2 = Heartbeater::new(
        worker2_id,
        worker2_name.clone(),
        coord_channel.clone(),
        Duration::from_millis(100),
        operator2.clone(),
        update2_rx,
        update2_tx.clone(),
    );
    tokio::spawn(heartbeat2.run(CancellationToken::new()));

    let worker2_service = WorkerService {
        fs: operator2.clone(),
        update_tx: update2_tx,
    };
    tokio::spawn(async move {
        Server::builder()
            .add_service(proto::worker_service_server::WorkerServiceServer::new(
                worker2_service,
            ))
            .serve(worker2_listen_addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 5. Wait for replication
    let mut success = false;
    for _ in 0..60 {
        // Wait up to 30 seconds
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let Some(info) = state.blocks.blocks.get(&block_id)
            && info.locations.len() == 2
            && info.locations.contains(&WorkerId(worker2_id))
        {
            success = true;
            break;
        }
    }

    assert!(
        success,
        "Block was not replicated to Worker 2. Current locations: {:?}",
        state
            .blocks
            .blocks
            .get(&block_id)
            .map(|i| i.locations.clone())
    );

    // Verify file content on worker 2
    let data = std::fs::read(worker2_storage.join(block_id.0.to_string())).unwrap();
    assert_eq!(data, content.as_bytes());
}

fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
