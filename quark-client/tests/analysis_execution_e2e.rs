use quark_client::prelude::*;
use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_coordinator::{CoordinatorConfig, CoordinatorState, service::CoordinatorService};
use quark_core::proto;
use quark_worker::service::worker::WorkerService;
use quark_worker::worker::AnalysisDaemon;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tonic::transport::Server;

#[tokio::test]
async fn submits_and_executes_text_lines_analysis_job() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator.wal");
    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{coord_port}");
    let coord_uri = format!("http://{coord_addr}");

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

    let worker_port = get_free_port();
    let worker_addr = format!("[::1]:{worker_port}");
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

    tokio::time::sleep(Duration::from_millis(100)).await;

    let (worker_id, _) = state.cluster.insert_worker(worker_addr.clone());
    state.cluster.handle_heartbeat(worker_id).unwrap();

    let channel = quark_core::net::connect_grpc(coord_uri.clone())
        .await
        .unwrap();
    let analysis_daemon = AnalysisDaemon::new(worker_id, channel, operator, coord_uri.clone());
    tokio::spawn(async move {
        let _ = quark_worker::worker::WorkerDaemon::run(analysis_daemon).await;
    });

    let mut setup_coordinator = quark_client::CoordinatorClient::connect(
        coord_uri.clone(),
        ClientIdentity::new_client(122),
    )
    .await
    .unwrap();
    setup_coordinator.create_directory("/logs").await.unwrap();
    setup_coordinator.create_directory("/out").await.unwrap();
    setup_coordinator
        .create_directory("/out/errors")
        .await
        .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(coord_uri.clone())
            .with_block_size(1024),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(
            bytes::Bytes::from_static(b"INFO ok\nERROR broken\nERROR bad\n"),
            "/logs/app.log",
        )
        .await
        .unwrap();

    let ctx =
        QuarkContext::connect_with_identity(coord_uri.clone(), ClientIdentity::new_client(456))
            .await
            .unwrap();
    let submission = ctx
        .text_file("/logs/app.log")
        .lines()
        .unwrap()
        .filter(col("line").contains(lit("ERROR")))
        .unwrap()
        .save("/out/errors", OutputFormat::JsonLines)
        .await
        .unwrap();

    let mut coordinator = writer.coordinator().clone();
    let status = wait_for_job(&mut coordinator, &submission.job_id).await;
    assert_eq!(
        proto::AnalysisJobStatus::try_from(status.status).unwrap(),
        proto::AnalysisJobStatus::Succeeded,
        "analysis job failed: error={:?}, tasks={:?}",
        status.error,
        status.tasks
    );
    assert_eq!(status.completed_tasks, 1);

    let output = read_worker_file_containing(&worker_storage, b"ERROR broken").unwrap();
    assert!(output.contains("ERROR bad"));
}

#[tokio::test]
async fn submits_and_executes_structured_csv_analysis_job() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator.wal");
    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{coord_port}");
    let coord_uri = format!("http://{coord_addr}");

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

    let worker_port = get_free_port();
    let worker_addr = format!("[::1]:{worker_port}");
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

    tokio::time::sleep(Duration::from_millis(100)).await;

    let (worker_id, _) = state.cluster.insert_worker(worker_addr.clone());
    state.cluster.handle_heartbeat(worker_id).unwrap();

    let channel = quark_core::net::connect_grpc(coord_uri.clone())
        .await
        .unwrap();
    let analysis_daemon = AnalysisDaemon::new(worker_id, channel, operator, coord_uri.clone());
    tokio::spawn(async move {
        let _ = quark_worker::worker::WorkerDaemon::run(analysis_daemon).await;
    });

    let mut setup_coordinator = quark_client::CoordinatorClient::connect(
        coord_uri.clone(),
        ClientIdentity::new_client(122),
    )
    .await
    .unwrap();
    setup_coordinator.create_directory("/events").await.unwrap();
    setup_coordinator.create_directory("/out").await.unwrap();
    setup_coordinator
        .create_directory("/out/requests")
        .await
        .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(coord_uri.clone())
            .with_block_size(1024),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(
            bytes::Bytes::from_static(
                b"path,status,region\n/ok,200,eu-west\n/fail,500,eu-west\n/skip,503,us-east\n",
            ),
            "/events/requests.csv",
        )
        .await
        .unwrap();

    let schema = Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ])
    .unwrap();
    let ctx =
        QuarkContext::connect_with_identity(coord_uri.clone(), ClientIdentity::new_client(456))
            .await
            .unwrap();
    let submission = ctx
        .csv("/events/requests.csv", schema)
        .filter(col("region").eq(lit("eu-west")))
        .unwrap()
        .with_column("is_server_error", col("status").gt_eq(lit(500_i64)))
        .unwrap()
        .select([col("path"), col("status"), col("is_server_error")])
        .unwrap()
        .save("/out/requests", OutputFormat::JsonLines)
        .await
        .unwrap();

    let mut coordinator = writer.coordinator().clone();
    let status = wait_for_job(&mut coordinator, &submission.job_id).await;
    assert_eq!(
        proto::AnalysisJobStatus::try_from(status.status).unwrap(),
        proto::AnalysisJobStatus::Succeeded,
        "analysis aggregate job failed: error={:?}, tasks={:?}",
        status.error,
        status.tasks
    );
    assert_eq!(status.completed_tasks, 1);

    let output = read_worker_file_containing(&worker_storage, b"is_server_error").unwrap();
    assert_eq!(
        output,
        "{\"path\":\"/ok\",\"status\":200,\"is_server_error\":false}\n{\"path\":\"/fail\",\"status\":500,\"is_server_error\":true}\n"
    );
}

#[tokio::test]
async fn submits_and_executes_grouped_csv_aggregate_job() {
    let _ = tracing_subscriber::fmt::try_init();

    let temp_dir = TempDir::new().unwrap();
    let wal_path = temp_dir.path().join("coordinator.wal");
    let coord_port = get_free_port();
    let coord_addr = format!("[::1]:{coord_port}");
    let coord_uri = format!("http://{coord_addr}");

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

    let worker_port = get_free_port();
    let worker_addr = format!("[::1]:{worker_port}");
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

    tokio::time::sleep(Duration::from_millis(100)).await;

    let (worker_id, _) = state.cluster.insert_worker(worker_addr.clone());
    state.cluster.handle_heartbeat(worker_id).unwrap();

    let channel = quark_core::net::connect_grpc(coord_uri.clone())
        .await
        .unwrap();
    let analysis_daemon = AnalysisDaemon::new(worker_id, channel, operator, coord_uri.clone());
    tokio::spawn(async move {
        let _ = quark_worker::worker::WorkerDaemon::run(analysis_daemon).await;
    });

    let mut setup_coordinator = quark_client::CoordinatorClient::connect(
        coord_uri.clone(),
        ClientIdentity::new_client(122),
    )
    .await
    .unwrap();
    setup_coordinator.create_directory("/events").await.unwrap();
    setup_coordinator.create_directory("/out").await.unwrap();
    setup_coordinator
        .create_directory("/out/by-region")
        .await
        .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(coord_uri.clone())
            .with_block_size(1024),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(
            bytes::Bytes::from_static(
                b"path,status,region\n/ok,200,eu-west\n/fail,500,eu-west\n/skip,503,us-east\n",
            ),
            "/events/requests.csv",
        )
        .await
        .unwrap();

    let schema = Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ])
    .unwrap();
    let ctx =
        QuarkContext::connect_with_identity(coord_uri.clone(), ClientIdentity::new_client(456))
            .await
            .unwrap();
    let submission = ctx
        .csv("/events/requests.csv", schema)
        .aggregate(
            [col("region")],
            [
                count().alias("requests"),
                avg(col("status")).alias("avg_status"),
            ],
        )
        .unwrap()
        .save("/out/by-region", OutputFormat::JsonLines)
        .await
        .unwrap();

    let mut coordinator = writer.coordinator().clone();
    let status = wait_for_job(&mut coordinator, &submission.job_id).await;
    assert_eq!(
        proto::AnalysisJobStatus::try_from(status.status).unwrap(),
        proto::AnalysisJobStatus::Succeeded,
        "analysis aggregate job failed: error={:?}, tasks={:?}",
        status.error,
        status.tasks
    );

    let (status, total_tasks, completed_tasks) =
        (status.status, status.total_tasks, status.completed_tasks);

    assert_eq!(status, proto::AnalysisJobStatus::Succeeded as i32);
    assert_eq!(completed_tasks, total_tasks);

    let output = read_worker_file_containing(&worker_storage, b"avg_status").unwrap();
    let mut lines = output.lines().map(ToString::to_string).collect::<Vec<_>>();
    lines.sort();
    assert_eq!(
        lines,
        vec![
            "{\"region\":\"eu-west\",\"requests\":2,\"avg_status\":350.0}",
            "{\"region\":\"us-east\",\"requests\":1,\"avg_status\":503.0}",
        ]
    );
}

async fn wait_for_job(
    coordinator: &mut quark_client::CoordinatorClient,
    job_id: &str,
) -> proto::GetAnalysisJobResponse {
    for _ in 0..50 {
        let status = coordinator.get_analysis_job(job_id).await.unwrap();
        if proto::AnalysisJobStatus::try_from(status.status).unwrap()
            == proto::AnalysisJobStatus::Succeeded
        {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    coordinator.get_analysis_job(job_id).await.unwrap()
}

fn read_worker_file_containing(root: &std::path::Path, needle: &[u8]) -> Option<String> {
    for entry in std::fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        if !entry.file_type().unwrap().is_file() {
            continue;
        }
        let data = std::fs::read(entry.path()).unwrap();
        if data.windows(needle.len()).any(|window| window == needle) {
            return Some(String::from_utf8(data).unwrap());
        }
    }
    None
}

fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
