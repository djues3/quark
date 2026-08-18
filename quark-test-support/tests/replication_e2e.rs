use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_coordinator::{
    INodeId, WorkerId, cluster::ReplicationMonitor, storage::inode::INodeKind,
};
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
};
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;

#[tokio::test]
async fn test_replication_e2e() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 2))
        .await
        .unwrap();
    let coord_uri = coordinator.uri.clone();

    // Start ReplicationMonitor with a very short interval for testing
    let monitor = ReplicationMonitor::new(
        coordinator.state.cluster.clone(),
        coordinator.state.blocks.clone(),
        2,
        Duration::from_secs(1),
    );
    tokio::spawn(monitor.run());

    // 1. Start Worker 1
    let worker1_storage = temp_dir.path().join("worker1_storage");
    let worker1 =
        spawn_worker_with_heartbeat(&coordinator, &worker1_storage, Duration::from_millis(100))
            .await
            .unwrap();

    // 2. Upload a file (will be 1 replica)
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
    let file_id = INodeId(Uuid::from_u64_pair(stat.id_high, stat.id_low));
    let inode = coordinator.state.fs.get_inode_by_id(file_id).await.unwrap();
    let block_id = match inode.kind {
        INodeKind::File { blocks } => blocks[0],
        _ => panic!("Expected file"),
    };
    {
        let info = coordinator.state.blocks.blocks.get(&block_id).unwrap();
        assert_eq!(info.locations.len(), 1);
        assert!(info.locations.contains(&WorkerId(worker1.id)));
    }

    // 3. Start Worker 2
    let worker2_storage = temp_dir.path().join("worker2_storage");
    let worker2 =
        spawn_worker_with_heartbeat(&coordinator, &worker2_storage, Duration::from_millis(100))
            .await
            .unwrap();

    // 4. Wait for replication
    let mut success = false;
    for _ in 0..60 {
        // Wait up to 30 seconds
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let Some(info) = coordinator.state.blocks.blocks.get(&block_id)
            && info.locations.len() == 2
            && info.locations.contains(&WorkerId(worker2.id))
        {
            success = true;
            break;
        }
    }

    assert!(
        success,
        "Block was not replicated to Worker 2. Current locations: {:?}",
        coordinator
            .state
            .blocks
            .blocks
            .get(&block_id)
            .map(|i| i.locations.clone())
    );

    // Verify file content on worker 2
    let data = std::fs::read(worker2_storage.join(block_id.0.to_string())).unwrap();
    assert_eq!(data, content.as_bytes());
}
