use quark_client::{
    BlockWriter, BlockWriterConfig, ClientError, ClientIdentity, CoordinatorClient,
};
use quark_coordinator::{
    INodeId,
    storage::lease::{CoordinatorEpoch, LeaseEpoch, LeaseHolder, WriteLease},
};
use quark_core::proto::i_node::Info;
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
};
use std::time::Duration;
use tempfile::TempDir;
use tonic::Code;
use uuid::Uuid;

#[tokio::test]
async fn test_upload_e2e() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let coord_uri = coordinator.uri.clone();

    // 1. Start a worker (with a fast heartbeat, so finalized blocks get
    // reported) and register it with the coordinator
    let worker_storage = temp_dir.path().join("worker_storage");
    spawn_worker_with_heartbeat(&coordinator, &worker_storage, Duration::from_millis(100))
        .await
        .unwrap();

    // 2. Use BlockWriter to upload a file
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

    // 3. Verify file exists in coordinator
    let mut coord_client = writer.coordinator().clone();
    let stat = coord_client.stat(remote_path).await.unwrap();
    assert_eq!(stat.name, "test_file.txt");

    // 3b. The file size becomes visible once the worker reports the finalized
    // block (via heartbeat), so poll for it.
    let expected_size = content.len() as u64;
    let mut file_info = None;
    for _ in 0..100 {
        let stat = coord_client.stat(remote_path).await.unwrap();
        if let Some(Info::FileInfo(info)) = stat.info
            && info.size_bytes == expected_size
        {
            file_info = Some(info);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let info = file_info.expect("stat never reported the uploaded size");
    assert_eq!(info.block_count, 1);
    assert!(info.created_at_ms > 0);
    assert!(info.modified_at_ms >= info.created_at_ms);

    // 4. Verify data in worker (manually checking storage)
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

#[tokio::test]
async fn test_stale_write_lease_cannot_fail_file() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let state = coordinator.state.clone();

    let mut client = CoordinatorClient::connect(coordinator.uri, ClientIdentity::new_client(123))
        .await
        .unwrap();
    let created = client.create_file("/stale.txt").await.unwrap();

    let stale_proto_lease = created.write_lease.clone();
    let inode_id = INodeId(Uuid::from_slice(&created.file_id).unwrap());
    let stale_write_lease = WriteLease {
        coordinator_epoch: CoordinatorEpoch(
            Uuid::from_slice(&stale_proto_lease.coordinator_epoch).unwrap(),
        ),
        inode_id,
        holder: LeaseHolder::Client(stale_proto_lease.holder_id),
        lease_epoch: LeaseEpoch(stale_proto_lease.lease_epoch),
    };

    state.leases.release_write(stale_write_lease).unwrap();
    let new_revision = state.fs.bump_inode_revision(inode_id).await.unwrap();
    state
        .leases
        .acquire_write(inode_id, LeaseHolder::Client(999), LeaseEpoch(new_revision))
        .unwrap();

    let err = client.fail_file(stale_proto_lease).await.unwrap_err();
    let ClientError::Rpc(status) = err else {
        panic!("expected rpc error, got {err:?}");
    };
    assert_eq!(status.code(), Code::PermissionDenied);

    let stat = state.fs.stat("/stale.txt").await;
    assert!(stat.is_ok(), "stale fail_file deleted the inode");
}
