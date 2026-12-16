use bytes::Bytes;
use quark_client::{
    BlockWriter, BlockWriterConfig, ClientError, ClientIdentity, CoordinatorClient,
};
use quark_coordinator::{
    INodeId,
    storage::lease::{CoordinatorEpoch, LeaseEpoch, LeaseHolder, WriteLease},
};
use quark_core::proto;
use quark_test_support::{
    get_free_port, init_tracing, spawn_coordinator, spawn_coordinator_with_lease_timeout,
    spawn_worker, test_coordinator_config, worker_operator,
};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;
use tonic::{Code, Request, Response, Status};
use uuid::Uuid;

const LEASE_TIMEOUT: Duration = Duration::from_millis(200);

fn config(uri: &str) -> BlockWriterConfig {
    BlockWriterConfig::default()
        .with_coordinator(uri)
        .with_block_size(1024)
        .with_lease_renewal_interval(Duration::from_millis(30))
        .with_lease_rpc_timeout(Duration::from_secs(1))
}

fn assert_code(error: ClientError, expected: Code) {
    let ClientError::Rpc(status) = error else {
        panic!("expected RPC error, got {error:?}");
    };
    assert_eq!(status.code(), expected);
}

fn stored_bytes(path: &Path) -> Vec<u8> {
    let entries: Vec<_> = std::fs::read_dir(path).unwrap().collect();
    assert_eq!(entries.len(), 1);
    std::fs::read(entries[0].as_ref().unwrap().path()).unwrap()
}

#[tokio::test]
async fn stalled_reader_outlives_lease_and_completion_stops_renewal() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let coordinator = spawn_coordinator_with_lease_timeout(
        test_coordinator_config(temp.path(), 1),
        LEASE_TIMEOUT,
    )
    .await
    .unwrap();
    let worker = spawn_worker(&coordinator, &temp.path().join("worker"))
        .await
        .unwrap();
    let mut writer = BlockWriter::new(config(&coordinator.uri), ClientIdentity::new_client(123))
        .await
        .unwrap();
    let content = b"a slow upload";
    let (reader, mut sender) = tokio::io::duplex(32);
    let supply = async {
        tokio::time::sleep(LEASE_TIMEOUT * 3).await;
        sender.write_all(content).await.unwrap();
    };
    let (upload, _) = tokio::join!(
        writer.upload_from_reader(reader, content.len(), "/slow.txt"),
        supply
    );
    let id = INodeId(Uuid::from_slice(&upload.unwrap()).unwrap());
    assert_eq!(stored_bytes(&worker.storage_dir), content);
    assert!(!coordinator.state.leases.map.contains_key(&id));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!coordinator.state.leases.map.contains_key(&id));
}

struct SlowWorker {
    inner: quark_worker::service::worker::WorkerService,
}

#[tonic::async_trait]
impl proto::worker_service_server::WorkerService for SlowWorker {
    type DownloadBlockStream = <quark_worker::service::worker::WorkerService
        as proto::worker_service_server::WorkerService>::DownloadBlockStream;

    async fn upload_block(
        &self,
        request: Request<tonic::Streaming<proto::UploadBlockRequest>>,
    ) -> Result<Response<proto::UploadBlockResponse>, Status> {
        tokio::time::sleep(LEASE_TIMEOUT * 3).await;
        self.inner.upload_block(request).await
    }

    async fn download_block(
        &self,
        request: Request<proto::DownloadBlockRequest>,
    ) -> Result<Response<Self::DownloadBlockStream>, Status> {
        self.inner.download_block(request).await
    }

    async fn explain_tasks(
        &self,
        request: Request<proto::ExplainTasksRequest>,
    ) -> Result<Response<proto::ExplainTasksResponse>, Status> {
        self.inner.explain_tasks(request).await
    }
}

#[tokio::test]
async fn in_memory_worker_upload_renews_during_slow_block_rpc() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let coordinator = spawn_coordinator_with_lease_timeout(
        test_coordinator_config(temp.path(), 1),
        LEASE_TIMEOUT,
    )
    .await
    .unwrap();
    let storage = temp.path().join("worker");
    let (update_tx, _updates) = tokio::sync::mpsc::channel(16);
    let service = SlowWorker {
        inner: quark_worker::service::worker::WorkerService::new(
            worker_operator(&storage).unwrap(),
            update_tx,
        ),
    };
    let addr = format!("[::1]:{}", get_free_port());
    let listen = addr.parse().unwrap();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(proto::worker_service_server::WorkerServiceServer::new(
                service,
            ))
            .serve(listen)
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (id, _) = coordinator.state.cluster.insert_worker(addr);
    coordinator.state.cluster.handle_heartbeat(id).unwrap();
    // Workers use upload_data for shuffle artifacts; exercise their identity too.
    let mut writer = BlockWriter::new(config(&coordinator.uri), ClientIdentity::new_worker(id))
        .await
        .unwrap();
    let content = Bytes::from_static(b"slow shuffle upload");
    let file_id = writer
        .upload_data(content.clone(), "/shuffle.bin")
        .await
        .unwrap();
    assert_eq!(stored_bytes(&storage), content.as_ref());
    assert!(
        !coordinator
            .state
            .leases
            .map
            .contains_key(&INodeId(Uuid::from_slice(&file_id).unwrap()))
    );
    server.abort();
}

#[tokio::test]
async fn renewal_enforces_identity_revision_epoch_and_expiration_without_workers() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp.path(), 1))
        .await
        .unwrap();
    let mut client = CoordinatorClient::connect(&coordinator.uri, ClientIdentity::new_client(123))
        .await
        .unwrap();
    let mut other = CoordinatorClient::connect(&coordinator.uri, ClientIdentity::new_client(999))
        .await
        .unwrap();
    let created = client.create_file("/lease.txt").await.unwrap();
    let lease = created.write_lease;
    let inode = INodeId(Uuid::from_slice(&created.file_id).unwrap());
    let expiry = coordinator.state.leases.map.get(&inode).unwrap().expiry;
    client.renew_write_lease(lease.clone()).await.unwrap();
    assert!(coordinator.state.leases.map.get(&inode).unwrap().expiry > expiry);
    assert!(
        coordinator
            .state
            .fs
            .get_inode_by_id(inode)
            .await
            .unwrap()
            .is_file()
    );
    assert_code(
        other.renew_write_lease(lease.clone()).await.unwrap_err(),
        Code::PermissionDenied,
    );
    let mut forged = lease.clone();
    forged.holder_id = 999;
    assert_code(
        other.renew_write_lease(forged).await.unwrap_err(),
        Code::PermissionDenied,
    );
    let mut old_epoch = lease.clone();
    old_epoch.coordinator_epoch = Uuid::new_v4().as_bytes().to_vec();
    assert_code(
        client.renew_write_lease(old_epoch).await.unwrap_err(),
        Code::DeadlineExceeded,
    );

    // A newer revision held by the same identity still fences out the old token.
    coordinator
        .state
        .leases
        .release_write(WriteLease {
            coordinator_epoch: CoordinatorEpoch(
                Uuid::from_slice(&lease.coordinator_epoch).unwrap(),
            ),
            inode_id: inode,
            holder: LeaseHolder::Client(123),
            lease_epoch: LeaseEpoch(lease.lease_epoch),
        })
        .unwrap();
    let revision = coordinator
        .state
        .fs
        .bump_inode_revision(inode)
        .await
        .unwrap();
    let replacement = coordinator
        .state
        .leases
        .acquire_write(inode, LeaseHolder::Client(123), LeaseEpoch(revision))
        .unwrap();
    assert_code(
        client.renew_write_lease(lease).await.unwrap_err(),
        Code::PermissionDenied,
    );
    coordinator.state.leases.map.get_mut(&inode).unwrap().expiry =
        Instant::now() - Duration::from_secs(1);
    assert_code(
        client
            .renew_write_lease(replacement.into())
            .await
            .unwrap_err(),
        Code::DeadlineExceeded,
    );
}

#[tokio::test]
async fn lost_lease_aborts_stalled_reader_without_failing_replacement_owners_file() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp.path(), 1))
        .await
        .unwrap();
    spawn_worker(&coordinator, &temp.path().join("worker"))
        .await
        .unwrap();
    let mut writer = BlockWriter::new(config(&coordinator.uri), ClientIdentity::new_client(123))
        .await
        .unwrap();
    let (reader, _sender) = tokio::io::duplex(32);
    let upload = writer.upload_from_reader(reader, 1, "/lost.txt");
    let steal = async {
        loop {
            if !coordinator.state.blocks.blocks.is_empty()
                && let Ok(entry) = coordinator.state.fs.stat("/lost.txt").await
                && let Some(mut lease) = coordinator.state.leases.map.get_mut(&entry.id)
            {
                // Simulate an ownership change while input is stalled.
                lease.writer = Some(LeaseHolder::Client(999));
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let (result, _) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(upload, steal)
    })
    .await
    .unwrap();
    assert_code(result.unwrap_err(), Code::PermissionDenied);
    let entry = coordinator.state.fs.stat("/lost.txt").await.unwrap();
    assert_eq!(
        coordinator.state.leases.map.get(&entry.id).unwrap().writer,
        Some(LeaseHolder::Client(999))
    );
}
