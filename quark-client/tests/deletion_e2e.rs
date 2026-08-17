use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient};
use quark_coordinator::{CoordinatorConfig, CoordinatorState, service::CoordinatorService};
use quark_core::proto;
use quark_worker::service::worker::WorkerService;
use quark_worker::worker::{Heartbeater, PartFileSweeper, WorkerDaemon};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;

#[tokio::test]
async fn test_deletion_e2e() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator_del.wal");

    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{}", coord_port);
    let coord_uri = format!("http://{}", coord_addr);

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

    let worker_port = get_free_port();
    let worker_addr = format!("[::1]:{}", worker_port);
    let worker_storage = temp_dir.path().join("worker_storage_del");
    std::fs::create_dir(&worker_storage).unwrap();

    let builder = opendal::services::Fs::default().root(worker_storage.to_str().unwrap());
    let operator = opendal::Operator::new(builder).unwrap().finish();

    let (update_tx, update_rx) = tokio::sync::mpsc::channel(100);
    let worker_service = WorkerService {
        fs: operator.clone(),
        update_tx: update_tx.clone(),
    };
    let worker_addr_parsed = worker_addr.parse().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(proto::worker_service_server::WorkerServiceServer::new(
                worker_service,
            ))
            .serve(worker_addr_parsed)
            .await
            .unwrap();
    });

    // Give servers a bit of time to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    let coord_channel = quark_core::net::connect_grpc(coord_uri.clone())
        .await
        .unwrap();
    let (worker_id, worker_name) = state.cluster.insert_worker(worker_addr);
    state.cluster.handle_heartbeat(worker_id).unwrap();

    let heartbeat_daemon = Heartbeater::new(
        worker_id,
        worker_name,
        coord_channel,
        Duration::from_millis(200), // Fast heartbeat for test
        operator.clone(),
        update_rx,
        update_tx,
    );
    tokio::spawn(heartbeat_daemon.run(CancellationToken::new()));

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
        state.blocks.blocks.is_empty(),
        "Block still exists in coordinator's block manager"
    );
}

#[tokio::test]
async fn test_part_file_gc() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let worker_storage = temp_dir.path().join("worker_storage_gc");
    std::fs::create_dir(&worker_storage).unwrap();

    let builder = opendal::services::Fs::default().root(worker_storage.to_str().unwrap());
    let operator = opendal::Operator::new(builder).unwrap().finish();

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

fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
