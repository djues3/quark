use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_test_support::{init_tracing, spawn_coordinator, spawn_worker, test_coordinator_config};
use std::time::Duration;
use tempfile::TempDir;

#[tokio::test]
async fn test_download_e2e() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let coord_uri = coordinator.uri.clone();

    // 1. Start a worker and register it with the coordinator
    let worker_storage = temp_dir.path().join("worker_storage");
    spawn_worker(&coordinator, &worker_storage).await.unwrap();

    // 2. Use BlockWriter to upload a file
    let identity = ClientIdentity::new_client(123);
    let writer_config = BlockWriterConfig::default()
        .with_coordinator(coord_uri.clone())
        .with_block_size(1024); // Small block size for testing

    let mut writer = BlockWriter::new(writer_config, identity).await.unwrap();

    let content = "Hello Quark! This is an E2E upload and download test. ".repeat(100);
    let local_file = temp_dir.path().join("test_file.txt");
    std::fs::write(&local_file, &content).unwrap();

    let remote_path = "/test_file.txt";
    writer
        .upload_file(&local_file, remote_path)
        .await
        .expect("Upload failed");

    // Give a moment for coordinator to finalize everything
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 3. Use BlockReader to download the file
    let mut reader = BlockReader::new(coord_uri, identity).await.unwrap();
    let mut downloaded_content = Vec::new();

    reader
        .download_file(remote_path, &mut downloaded_content)
        .await
        .expect("Download failed");

    // 4. Verify content
    assert_eq!(content.as_bytes(), downloaded_content.as_slice());
    println!("Download successful, content matches!");
}
