use quark_client::prelude::*;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_coordinator::service::CoordinatorService;
use quark_core::proto;
use quark_test_support::{
    Cluster, init_tracing, read_worker_file_containing, spawn_analysis_worker_with_compute_threads,
    spawn_coordinator, test_coordinator_config, wait_for_terminal_job,
    wait_for_terminal_job_resilient, worker_files_containing,
};
use tempfile::TempDir;
use tonic::transport::Server;

#[tokio::test]
async fn submits_and_executes_text_lines_analysis_job() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();
    let worker_storage = cluster.nodes[0].storage_dir.clone();

    let mut setup_coordinator = cluster
        .connect(ClientIdentity::new_client(122))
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
            .with_coordinator(cluster.coordinator_uri.clone())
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

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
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

    let status = run_job_to_success(&cluster, &submission.job_id).await;
    assert_eq!(status.completed_tasks, 1);

    let output = read_worker_file_containing(&worker_storage, b"ERROR broken").unwrap();
    assert!(output.contains("ERROR bad"));
}

#[tokio::test]
async fn submits_and_executes_structured_csv_analysis_job() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();
    let worker_storage = cluster.nodes[0].storage_dir.clone();

    let mut setup_coordinator = cluster
        .connect(ClientIdentity::new_client(122))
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
            .with_coordinator(cluster.coordinator_uri.clone())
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
    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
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

    run_job_to_success(&cluster, &submission.job_id).await;

    let output = read_worker_file_containing(&worker_storage, b"is_server_error").unwrap();
    assert_eq!(
        output,
        "{\"path\":\"/ok\",\"status\":200,\"is_server_error\":false}\n{\"path\":\"/fail\",\"status\":500,\"is_server_error\":true}\n"
    );
}

#[tokio::test]
async fn submits_and_executes_grouped_csv_aggregate_job() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();
    let worker_storage = cluster.nodes[0].storage_dir.clone();

    let mut setup_coordinator = cluster
        .connect(ClientIdentity::new_client(122))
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
            .with_coordinator(cluster.coordinator_uri.clone())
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
    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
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

    let status = run_job_to_success(&cluster, &submission.job_id).await;
    assert_eq!(status.completed_tasks, status.total_tasks);

    let result_files = worker_files_containing(&worker_storage, b"avg_status");
    let mut lines = result_files
        .iter()
        .flat_map(|file| file.lines())
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    lines.sort();
    assert_eq!(
        lines,
        vec![
            "{\"region\":\"eu-west\",\"requests\":2,\"avg_status\":350.0}",
            "{\"region\":\"us-east\",\"requests\":1,\"avg_status\":503.0}",
        ],
        "unexpected result files: {result_files:#?}"
    );
}

#[tokio::test]
async fn submits_and_executes_global_csv_aggregate_job() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();
    let worker_storage = cluster.nodes[0].storage_dir.clone();

    let mut setup_coordinator = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    setup_coordinator.create_directory("/events").await.unwrap();
    setup_coordinator.create_directory("/out").await.unwrap();
    setup_coordinator
        .create_directory("/out/global")
        .await
        .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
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
    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .csv("/events/requests.csv", schema)
        .aggregate(
            [],
            [
                count().alias("total"),
                avg(col("status")).alias("avg_status"),
            ],
        )
        .unwrap()
        .save("/out/global", OutputFormat::JsonLines)
        .await
        .unwrap();

    let status = run_job_to_success(&cluster, &submission.job_id).await;
    assert_eq!(status.completed_tasks, status.total_tasks);

    let result_files = worker_files_containing(&worker_storage, b"total");
    assert_eq!(
        result_files.len(),
        1,
        "expected exactly one result file, got: {result_files:#?}"
    );
    assert_eq!(result_files[0], "{\"total\":3,\"avg_status\":401.0}\n");

    for data in worker_files_containing(&worker_storage, b"total") {
        assert!(
            !data.contains("\"total\":0") && !data.contains("\"avg_status\":null"),
            "found zero-state rows in result file: {data}"
        );
    }
}

/// Waits for `job_id` to reach a terminal state and asserts it succeeded,
/// returning the final status for further assertions.
async fn run_job_to_success(cluster: &Cluster, job_id: &str) -> proto::GetAnalysisJobResponse {
    let status = wait_for_terminal_job(cluster, job_id).await.unwrap();
    assert_eq!(
        proto::AnalysisJobStatus::try_from(status.status).unwrap(),
        proto::AnalysisJobStatus::Succeeded,
        "analysis job failed: error={:?}, tasks={:?}",
        status.error,
        status.tasks
    );
    status
}

/// Creates a directory, tolerating the second call within one cluster.
async fn ensure_directory(client: &mut quark_client::CoordinatorClient, path: &str) {
    if client.stat(path).await.is_ok() {
        return;
    }
    client.create_directory(path).await.unwrap();
}

/// Reads every file in `/out/{sink}` through the coordinator, returning the
/// sorted output lines. Precise: skips tail/shuffle artifacts that also land
/// in worker storage.
async fn read_sink_output(cluster: &Cluster, sink: &str) -> Vec<String> {
    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    let mut reader = BlockReader::new(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let mut lines = Vec::new();
    for entry in setup.list_directory(&format!("/out/{sink}")).await.unwrap() {
        let path = format!("/out/{sink}/{}", entry.name);
        let data = reader.read_to_bytes(&path).await.unwrap();
        lines.extend(
            String::from_utf8(data)
                .unwrap()
                .lines()
                .map(ToString::to_string),
        );
    }
    lines.sort();
    lines
}

/// Uploads `data` into `/events/{name}` with the given block size and runs a
/// job writing filtered output lines to `/out/{sink}`, returning the sorted
/// result lines.
async fn run_lines_job(
    cluster: &Cluster,
    data: &[u8],
    block_size: usize,
    name: &str,
    sink: &str,
) -> Vec<String> {
    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, &format!("/out/{sink}")).await;

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(block_size),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(
            bytes::Bytes::copy_from_slice(data),
            &format!("/events/{name}"),
        )
        .await
        .unwrap();

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .text_file(format!("/events/{name}"))
        .lines()
        .unwrap()
        .filter(col("line").contains(lit("ERROR")))
        .unwrap()
        .select([col("line").alias("message")])
        .unwrap()
        .save(&format!("/out/{sink}"), OutputFormat::JsonLines)
        .await
        .unwrap();

    run_job_to_success(cluster, &submission.job_id).await;

    read_sink_output(cluster, sink).await
}

#[tokio::test]
async fn multiblock_lines_analysis_job_matches_single_block_run() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();
    let data = b"INFO ok\nERROR broken\nERROR bad\n";

    let single = run_lines_job(&cluster, data, 4096, "single.log", "lines-single").await;
    let multi = run_lines_job(&cluster, data, 6, "multi.log", "lines-multi").await;

    assert_eq!(
        multi, single,
        "multi-block run diverges from single-block run"
    );
    assert_eq!(
        multi,
        vec![
            "{\"message\":\"ERROR bad\"}",
            "{\"message\":\"ERROR broken\"}",
        ]
    );
}

/// Regression test for hop-scoped compute permits: a single worker with one
/// permit must still complete a chained multi-block job. Permits are released
/// during head-context waits, so successor blocks cannot starve the
/// predecessor block they depend on.
#[tokio::test]
async fn multiblock_chain_completes_with_single_compute_permit() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let node = spawn_analysis_worker_with_compute_threads(
        &coordinator,
        &temp_dir.path().join("worker-0"),
        1,
    )
    .await
    .unwrap();
    // Let the spawned servers bind before clients connect.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let cluster = Cluster {
        coordinator_uri: coordinator.uri,
        coordinator_addr: coordinator.addr,
        state: coordinator.state,
        coordinator_server: coordinator.server,
        nodes: vec![node],
    };

    let data = b"INFO ok\nERROR broken\nERROR bad\nINFO fine\nERROR worse\n";
    let single = run_lines_job(&cluster, data, 4096, "permit-single.log", "permit-single").await;
    // Block size 6 splits the file into a long chain of blocks that all land
    // on the single worker.
    let multi = run_lines_job(&cluster, data, 6, "permit-multi.log", "permit-multi").await;

    assert_eq!(
        multi, single,
        "single-permit multi-block output diverged from the single-block run"
    );
}

#[tokio::test]
async fn multiblock_json_lines_analysis_job_matches_single_block_run() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();

    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, "/out/jsonl-multi").await;

    let data = b"{\"path\":\"/a\",\"status\":200}\n{\"path\":\"/b\",\"status\":500}\n{\"path\":\"/c\",\"status\":503}\n";
    let schema = Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
    ])
    .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(7),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(
            bytes::Bytes::copy_from_slice(data),
            "/events/requests.jsonl",
        )
        .await
        .unwrap();

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .json_lines("/events/requests.jsonl", schema)
        .filter(col("status").gt_eq(lit(500_i64)))
        .unwrap()
        .save("/out/jsonl-multi", OutputFormat::JsonLines)
        .await
        .unwrap();

    run_job_to_success(&cluster, &submission.job_id).await;

    // Tail artifacts in worker storage contain partial JSON lines; read the
    // sink directory through the coordinator instead.
    let lines = read_sink_output(&cluster, "jsonl-multi").await;
    assert_eq!(
        lines,
        vec![
            "{\"path\":\"/b\",\"status\":500}",
            "{\"path\":\"/c\",\"status\":503}",
        ]
    );
}

#[tokio::test]
async fn multiblock_csv_analysis_job_with_header_and_quoted_fields() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();

    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, "/out/csv-multi").await;

    // Header order differs from the schema order, the header spans the first
    // block boundary, and a quoted field crosses multiple boundaries.
    let data =
        b"status,path,message\n200,/ok,done\n500,/fail,\"bad, with \"\"quotes\"\"\"\n204,/skip,\n";
    let schema = Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
        Field::new("message", DataType::Utf8, true),
    ])
    .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(8),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(bytes::Bytes::copy_from_slice(data), "/events/requests.csv")
        .await
        .unwrap();

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .csv("/events/requests.csv", schema)
        .filter(col("status").gt_eq(lit(500_i64)))
        .unwrap()
        .select([col("path"), col("status")])
        .unwrap()
        .save("/out/csv-multi", OutputFormat::JsonLines)
        .await
        .unwrap();

    run_job_to_success(&cluster, &submission.job_id).await;

    let lines = read_sink_output(&cluster, "csv-multi").await;
    assert_eq!(lines, vec!["{\"path\":\"/fail\",\"status\":500}"]);
}

#[tokio::test]
async fn multiblock_grouped_csv_aggregate_job() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();

    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, "/out/by-status").await;

    let data = b"status,path,region\n200,/ok,eu-west\n500,/fail,eu-west\n503,/skip,us-east\n200,/again,eu-west\n";
    let schema = Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ])
    .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(9),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(bytes::Bytes::copy_from_slice(data), "/events/requests.csv")
        .await
        .unwrap();

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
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
        .save("/out/by-status", OutputFormat::JsonLines)
        .await
        .unwrap();

    run_job_to_success(&cluster, &submission.job_id).await;

    let lines = read_sink_output(&cluster, "by-status").await;
    assert_eq!(
        lines,
        vec![
            "{\"region\":\"eu-west\",\"requests\":3,\"avg_status\":300.0}",
            "{\"region\":\"us-east\",\"requests\":1,\"avg_status\":503.0}",
        ]
    );
}

#[tokio::test]
async fn multiblock_first_block_failure_fails_job_and_releases_successors() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();
    let worker_storage = cluster.nodes[0].storage_dir.clone();

    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, "/out/fail").await;

    let data = b"INFO ok\nERROR broken\nERROR bad\n";
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(6),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(bytes::Bytes::copy_from_slice(data), "/events/fail.log")
        .await
        .unwrap();

    // Remove the first block's data from worker storage so the first chained
    // task fails to read its partition. Without failure propagation the later
    // tasks would wait on a head context that never arrives and the job would
    // hang forever.
    let first_block = std::fs::read_dir(&worker_storage)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file())
        .find(|path| {
            std::fs::read(path)
                .map(|block| block.starts_with(&data[..6]))
                .unwrap_or(false)
        })
        .expect("first block file should exist in worker storage");
    std::fs::remove_file(&first_block).unwrap();

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .text_file("/events/fail.log")
        .lines()
        .unwrap()
        .save("/out/fail", OutputFormat::JsonLines)
        .await
        .unwrap();

    let status = wait_for_terminal_job(&cluster, &submission.job_id)
        .await
        .unwrap();
    assert_eq!(
        proto::AnalysisJobStatus::try_from(status.status).unwrap(),
        proto::AnalysisJobStatus::Failed,
        "job should fail when its first block task fails: tasks={:?}",
        status.tasks
    );
    assert!(
        status.error.is_some() || status.tasks.iter().any(|task| task.error.is_some()),
        "failed job should expose an error"
    );
    // Every task must reach a terminal state; none may linger Running/Pending
    // while blocked on an undeliverable head context.
    for task in &status.tasks {
        let task_status = proto::AnalysisTaskStatus::try_from(task.status).unwrap();
        assert_ne!(
            task_status,
            proto::AnalysisTaskStatus::Running,
            "task {} stuck running after failure: {task:?}",
            task.task_id
        );
        assert_ne!(
            task_status,
            proto::AnalysisTaskStatus::Pending,
            "task {} stuck pending after failure: {task:?}",
            task.task_id
        );
    }
}

#[tokio::test]
async fn worker_reconnects_after_coordinator_restart_and_job_completes() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let mut cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();

    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, "/out/reconnect").await;

    let data = b"INFO ok\nERROR broken\nERROR bad\n";
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(6),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(bytes::Bytes::copy_from_slice(data), "/events/reconnect.log")
        .await
        .unwrap();

    // Kill the coordinator server, then restart it on the same port with the
    // same in-memory state. The worker's analysis daemon must reconnect (re-
    // sending Init, buffering reports, and receiving flushed commands) for the
    // job to complete.
    cluster.coordinator_server.abort();
    let service = CoordinatorService::new(cluster.state.clone());
    let addr = cluster.coordinator_addr;
    cluster.coordinator_server = tokio::spawn(async move {
        Server::builder()
            .add_service(proto::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve(addr)
            .await
            .unwrap();
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .text_file("/events/reconnect.log")
        .lines()
        .unwrap()
        .filter(col("line").contains(lit("ERROR")))
        .unwrap()
        .select([col("line").alias("message")])
        .unwrap()
        .save("/out/reconnect", OutputFormat::JsonLines)
        .await
        .unwrap();

    run_job_to_success(&cluster, &submission.job_id).await;

    let lines = read_sink_output(&cluster, "reconnect").await;
    assert_eq!(
        lines,
        vec![
            "{\"message\":\"ERROR bad\"}",
            "{\"message\":\"ERROR broken\"}",
        ]
    );
}

#[tokio::test]
async fn worker_completes_job_interrupted_by_coordinator_restart() {
    init_tracing();
    let temp_dir = TempDir::new().unwrap();
    let mut cluster = Cluster::boot(temp_dir.path(), 1).await.unwrap();

    let mut setup = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    ensure_directory(&mut setup, "/events").await;
    ensure_directory(&mut setup, "/out").await;
    ensure_directory(&mut setup, "/out/interrupt").await;

    let data = b"INFO ok\nERROR broken\nERROR bad\n";
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(6),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(bytes::Bytes::copy_from_slice(data), "/events/interrupt.log")
        .await
        .unwrap();

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let submission = ctx
        .text_file("/events/interrupt.log")
        .lines()
        .unwrap()
        .filter(col("line").contains(lit("ERROR")))
        .unwrap()
        .select([col("line").alias("message")])
        .unwrap()
        .save("/out/interrupt", OutputFormat::JsonLines)
        .await
        .unwrap();

    // Interrupt the coordinator while the job is in flight: tasks mid-
    // execution on the worker must buffer their reports, the head context must
    // survive the disconnect, and the restarted coordinator must flush pending
    // messages to the reconnecting worker.
    cluster.coordinator_server.abort();
    let service = CoordinatorService::new(cluster.state.clone());
    let addr = cluster.coordinator_addr;
    cluster.coordinator_server = tokio::spawn(async move {
        Server::builder()
            .add_service(proto::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve(addr)
            .await
            .unwrap();
    });

    let status = wait_for_terminal_job_resilient(&cluster, &submission.job_id)
        .await
        .unwrap();
    assert_eq!(
        proto::AnalysisJobStatus::try_from(status.status).unwrap(),
        proto::AnalysisJobStatus::Succeeded,
        "job failed after mid-flight coordinator restart: error={:?}, tasks={:?}",
        status.error,
        status.tasks
    );

    let lines = read_sink_output(&cluster, "interrupt").await;
    assert_eq!(
        lines,
        vec![
            "{\"message\":\"ERROR bad\"}",
            "{\"message\":\"ERROR broken\"}",
        ]
    );
}
