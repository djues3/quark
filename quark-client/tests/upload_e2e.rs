use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_coordinator::{CoordinatorConfig, CoordinatorState, service::CoordinatorService};
use quark_core::proto;
use quark_worker::service::worker::WorkerService;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tonic::transport::Server;

#[tokio::test]
async fn test_upload_e2e() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator.wal");

    // 1. Start Coordinator
    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{}", coord_port);
    let coord_uri = format!("http://{}", coord_addr);

    let config = CoordinatorConfig {
        default_replication_factor: 1,
        heartbeat_interval_secs: 1,
        stale_timeout_secs: 5,
        dead_timeout_secs: 10,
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

    // 2. Start Worker
    let worker_port = get_free_port();
    let worker_addr = format!("[::1]:{}", worker_port);
    let worker_storage = temp_dir.path().join("worker_storage");
    std::fs::create_dir(&worker_storage).unwrap();

    let builder = opendal::services::Fs::default().root(worker_storage.to_str().unwrap());
    let operator = opendal::Operator::new(builder).unwrap().finish();

    let (update_tx, _) = tokio::sync::mpsc::channel(100);
    let worker_service = WorkerService {
        fs: operator.clone(),
        update_tx,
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

    // 3. Register Worker with Coordinator
    let (worker_id, _worker_name) = state.cluster.insert_worker(worker_addr);
    state.cluster.handle_heartbeat(worker_id).unwrap(); // Make it live

    // 4. Use BlockWriter to upload a file
    let identity = ClientIdentity::new_client(123);
    let writer_config = BlockWriterConfig::default()
        .with_coordinator(coord_uri)
        .with_block_size(1024); // Small block size for testing

    let mut writer = BlockWriter::new(writer_config, identity).await.unwrap();

    let local_file = temp_dir.path().join("test_file.txt");
    let content = "Hello Quark! This is an E2E upload test.";
    std::fs::write(&local_file, content).unwrap();

    let remote_path = "/test_file.txt";
    let _file_id = writer
        .upload_file(&local_file, remote_path)
        .await
        .expect("Upload failed");

    // 5. Verify file exists in coordinator
    let mut coord_client = writer.coordinator().clone();
    let stat = coord_client.stat(remote_path).await.unwrap();
    assert_eq!(stat.name, "test_file.txt");

    // 6. Verify data in worker (manually checking storage)
    let entries = std::fs::read_dir(worker_storage).unwrap();
    let mut found = false;
    for entry in entries {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            let data = std::fs::read(entry.path()).unwrap();
            if data == content.as_bytes() {
                found = true;
                break;
            }
        }
    }
    assert!(found, "Uploaded content not found in worker storage");
}

fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
