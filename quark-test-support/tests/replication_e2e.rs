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
        INodeKind::File { blocks, .. } => blocks[0],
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

#[tokio::test]
async fn test_per_file_replication_factor_one_is_not_re_replicated() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 3))
        .await
        .unwrap();
    let coord_uri = coordinator.uri.clone();

    let monitor = ReplicationMonitor::new(
        coordinator.state.cluster.clone(),
        coordinator.state.blocks.clone(),
        3,
        Duration::from_millis(200),
    );
    tokio::spawn(monitor.run());

    let mut workers = Vec::new();
    for idx in 0..3 {
        let storage = temp_dir.path().join(format!("worker_{idx}"));
        workers.push(
            spawn_worker_with_heartbeat(&coordinator, &storage, Duration::from_millis(100))
                .await
                .unwrap(),
        );
    }

    let rf1_config = BlockWriterConfig::default()
        .with_coordinator(coord_uri.clone())
        .with_block_size(1024)
        .with_replication_factor(1);
    let mut rf1_writer = BlockWriter::new(rf1_config, ClientIdentity::new_client(201))
        .await
        .unwrap();
    rf1_writer
        .upload_data(bytes::Bytes::from_static(b"ephemeral shuffle"), "/rf1.bin")
        .await
        .unwrap();

    let default_config = BlockWriterConfig::default()
        .with_coordinator(coord_uri)
        .with_block_size(1024);
    let mut default_writer = BlockWriter::new(default_config, ClientIdentity::new_client(202))
        .await
        .unwrap();
    default_writer
        .upload_data(bytes::Bytes::from_static(b"durable data"), "/rf3.bin")
        .await
        .unwrap();

    let mut client = default_writer.coordinator().clone();
    let rf1_stat = client.stat("/rf1.bin").await.unwrap();
    let rf1_inode = coordinator
        .state
        .fs
        .get_inode_by_id(INodeId(Uuid::from_u64_pair(
            rf1_stat.id_high,
            rf1_stat.id_low,
        )))
        .await
        .unwrap();
    let rf1_block = match rf1_inode.kind {
        INodeKind::File {
            blocks,
            replication_factor,
        } => {
            assert_eq!(replication_factor, Some(1));
            blocks[0]
        }
        _ => panic!("expected file"),
    };

    let rf3_stat = client.stat("/rf3.bin").await.unwrap();
    let rf3_inode = coordinator
        .state
        .fs
        .get_inode_by_id(INodeId(Uuid::from_u64_pair(
            rf3_stat.id_high,
            rf3_stat.id_low,
        )))
        .await
        .unwrap();
    let rf3_block = match rf3_inode.kind {
        INodeKind::File {
            blocks,
            replication_factor,
        } => {
            assert_eq!(replication_factor, None);
            blocks[0]
        }
        _ => panic!("expected file"),
    };

    // Wait across multiple ReplicationMonitor ticks.
    tokio::time::sleep(Duration::from_millis(800)).await;

    let rf1_info = coordinator.state.blocks.blocks.get(&rf1_block).unwrap();
    assert_eq!(rf1_info.replication_factor, Some(1));
    assert_eq!(
        rf1_info.locations.len(),
        1,
        "rf=1 block must stay at 1 replica"
    );

    let rf3_info = coordinator.state.blocks.blocks.get(&rf3_block).unwrap();
    assert_eq!(rf3_info.replication_factor, None);
    assert_eq!(rf3_info.locations.len(), 3);
}
