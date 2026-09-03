use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientError, ClientIdentity};
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
};
use std::time::Duration;
use tempfile::TempDir;

#[tokio::test]
async fn downloads_file_ranges_across_blocks() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let worker_storage = temp_dir.path().join("worker_storage");
    let _worker =
        spawn_worker_with_heartbeat(&coordinator, &worker_storage, Duration::from_millis(25))
            .await
            .unwrap();

    let content = b"abcdefghijklmnopqrstuvwxyz";
    let remote_path = "/range-test.txt";
    let local_path = temp_dir.path().join("range-test.txt");
    std::fs::write(&local_path, content).unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(coordinator.uri.clone())
            .with_block_size(8),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer.upload_file(&local_path, remote_path).await.unwrap();

    let mut coordinator_client = writer.coordinator().clone();
    let mut finalized_sizes = None;
    for _ in 0..100 {
        let response = coordinator_client
            .get_file_blocks(remote_path)
            .await
            .unwrap();
        if response.blocks.len() == 4
            && response.blocks.iter().all(|block| block.size > 0)
            && response.blocks.iter().map(|block| block.size).sum::<u64>() == content.len() as u64
        {
            finalized_sizes = Some(
                response
                    .blocks
                    .iter()
                    .map(|block| block.size)
                    .collect::<Vec<_>>(),
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(finalized_sizes, Some(vec![8, 8, 8, 2]));

    let mut reader = BlockReader::new(coordinator.uri.clone(), ClientIdentity::new_client(124))
        .await
        .unwrap();

    assert_eq!(
        reader
            .read_range_to_bytes(remote_path, 6..19)
            .await
            .unwrap(),
        content[6..19]
    );
    assert_eq!(
        reader
            .read_range_to_bytes(remote_path, 8..16)
            .await
            .unwrap(),
        content[8..16]
    );
    assert_eq!(
        reader
            .read_range_to_bytes(remote_path, 20..26)
            .await
            .unwrap(),
        content[20..26]
    );

    let mut downloaded = Vec::new();
    let downloaded_len = reader
        .download_file_range(remote_path, 3..11, &mut downloaded)
        .await
        .unwrap();
    assert_eq!(downloaded_len, 8);
    assert_eq!(downloaded, content[3..11]);

    assert!(
        reader
            .read_range_to_bytes(remote_path, 26..26)
            .await
            .unwrap()
            .is_empty()
    );

    let reversed_start = 10;
    let reversed_end = 9;
    let error = reader
        .read_range_to_bytes(remote_path, reversed_start..reversed_end)
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::InvalidArgument(_)));

    let error = reader
        .read_range_to_bytes(remote_path, 25..27)
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::InvalidArgument(_)));
}
