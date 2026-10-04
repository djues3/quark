//! Real-cluster reconnect coverage with computation held behind a permit.
use super::*;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_coordinator::service::CoordinatorService;
use quark_plan::{OutputFormat, col, count};
use quark_test_support::{
    Cluster, init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
    wait_for_terminal_job,
};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tonic::transport::Server;

const DEADLINE: Duration = Duration::from_secs(10);

#[tokio::test]
async fn aggregate_job_completes_after_analysis_stream_reconnect() {
    init_tracing();
    let temp = tempfile::TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp.path(), 1))
        .await
        .unwrap();
    let node = spawn_worker_with_heartbeat(
        &coordinator,
        &temp.path().join("worker"),
        Duration::from_millis(50),
    )
    .await
    .unwrap();

    // Only the analysis channel uses this server. A response notification means
    // JobExecutionStream has processed Init and registered the worker stream.
    let listener = TcpListener::bind("[::1]:0").await.unwrap();
    let analysis_addr = listener.local_addr().unwrap();
    let (registered_tx, mut registered_rx) = mpsc::unbounded_channel();
    let service = CoordinatorService::new(coordinator.state.clone());
    let analysis_server = tokio::spawn(async move {
        Server::builder()
            .layer(tower::ServiceBuilder::new().map_response(move |response| {
                registered_tx.send(()).unwrap();
                response
            }))
            .add_service(proto::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(async_stream::stream! {
                loop { yield listener.accept().await.map(|(socket, _)| socket); }
            })
            .await
            .unwrap();
    });

    // Drop both sockets of the first connection on demand, then relay the
    // replacement connection. This closes the active HTTP/2 stream itself.
    let listener = TcpListener::bind("[::1]:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let disconnect = CancellationToken::new();
    let cut = disconnect.clone();
    let proxy = tokio::spawn(async move {
        {
            let (mut worker, _) = listener.accept().await.unwrap();
            let mut server = TcpStream::connect(analysis_addr).await.unwrap();
            tokio::select! {
                _ = cut.cancelled() => {},
                result = tokio::io::copy_bidirectional(&mut worker, &mut server) => {
                    panic!("analysis connection closed before fault injection: {result:?}");
                }
            }
        }
        let (mut worker, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(analysis_addr).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut worker, &mut server).await;
    });
    let daemon = AnalysisDaemon::new(
        node.id,
        quark_core::net::connect_grpc(format!("http://{proxy_addr}"))
            .await
            .unwrap(),
        node.operator.clone(),
        coordinator.uri.clone(),
        1,
    );
    let compute_barrier = daemon
        .compute_permits
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let worker = tokio::spawn(daemon.run(shutdown.clone()));
    assert_eq!(
        timeout(DEADLINE, registered_rx.recv()).await.unwrap(),
        Some(())
    );

    let cluster = Cluster {
        coordinator_uri: coordinator.uri,
        coordinator_addr: coordinator.addr,
        state: coordinator.state,
        coordinator_server: coordinator.server,
        nodes: vec![node],
    };
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    client.create_directory("/out").await.unwrap();
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(2),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(bytes::Bytes::from_static(b"a\nb\na\na\nb\n"), "/input")
        .await
        .unwrap();
    let job = QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap()
    .text_file("/input")
    .lines()
    .unwrap()
    .aggregate([col("line")], [count().alias("count")])
    .unwrap()
    .save("/out", OutputFormat::JsonLines)
    .await
    .unwrap();

    // Every producer must have received its command and reported Started before
    // the fault. The held permit prevents any producer from completing.
    timeout(DEADLINE, async {
        loop {
            let state = client.get_analysis_job(&job.job_id).await.unwrap();
            let partials: Vec<_> = state
                .tasks
                .iter()
                .filter(|task| task.task_id.contains("-stage-0-"))
                .collect();
            assert_eq!(partials.len(), 5);
            if partials
                .iter()
                .all(|task| task.status == proto::AnalysisTaskStatus::Running as i32)
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("producers never started");
    disconnect.cancel();
    assert_eq!(
        timeout(DEADLINE, registered_rx.recv())
            .await
            .expect("analysis stream never reconnected"),
        Some(()),
    );
    let state = client.get_analysis_job(&job.job_id).await.unwrap();
    assert_eq!(state.status, proto::AnalysisJobStatus::Running as i32);
    assert!(
        state
            .tasks
            .iter()
            .filter(|task| task.task_id.contains("-stage-1-"))
            .all(|task| task.status == proto::AnalysisTaskStatus::Pending as i32)
    );
    drop(compute_barrier);

    let state = wait_for_terminal_job(&cluster, &job.job_id).await.unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Succeeded as i32,
        "{state:?}"
    );
    let mut reader = BlockReader::new(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let mut rows = Vec::new();
    for entry in client.list_directory("/out").await.unwrap() {
        let bytes = reader
            .read_to_bytes(&format!("/out/{}", entry.name))
            .await
            .unwrap();
        rows.extend(String::from_utf8(bytes).unwrap().lines().map(str::to_owned));
    }
    rows.sort();
    assert_eq!(
        rows,
        vec![
            "{\"line\":\"a\",\"count\":3}",
            "{\"line\":\"b\",\"count\":2}"
        ]
    );
    shutdown.cancel();
    timeout(DEADLINE, worker).await.unwrap().unwrap().unwrap();
    proxy.abort();
    analysis_server.abort();
    cluster.coordinator_server.abort();
}
