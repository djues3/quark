use std::time::Duration;

use opendal_core::{BytesRange, ErrorKind, Operator};
use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_core::proto::i_node::Info;
use quark_opendal::QuarkBuilder;
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
};
use tempfile::TempDir;

#[tokio::test]
async fn reads_full_file_and_ranges() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker"),
        Duration::from_millis(50),
    )
    .await
    .unwrap();

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(coordinator.uri.clone())
            .with_block_size(8),
        ClientIdentity::new_client(1),
    )
    .await
    .unwrap();
    writer
        .coordinator()
        .clone()
        .create_directory("/data")
        .await
        .unwrap();

    let content = b"abcdefghijklmnopqrstuvwxyz";
    let local_path = temp_dir.path().join("alphabet.txt");
    std::fs::write(&local_path, content).unwrap();
    writer
        .upload_file(&local_path, "/data/alphabet.txt")
        .await
        .unwrap();

    let mut coordinator_client = writer.coordinator().clone();
    let mut size_reported = false;
    for _ in 0..100 {
        let inode = coordinator_client.stat("/data/alphabet.txt").await.unwrap();
        if matches!(inode.info, Some(Info::FileInfo(info)) if info.size_bytes == content.len() as u64)
        {
            size_reported = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        size_reported,
        "worker never reported the uploaded file size"
    );

    let operator = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/data"),
    )
    .unwrap();

    assert_eq!(
        operator.read("alphabet.txt").await.unwrap().to_vec(),
        content
    );

    let reader = operator.reader("alphabet.txt").await.unwrap();
    assert_eq!(reader.read(5..19).await.unwrap().to_vec(), &content[5..19]);
    assert_eq!(reader.read(20..).await.unwrap().to_vec(), &content[20..]);
    assert_eq!(
        reader.read(BytesRange::suffix(4)).await.unwrap().to_vec(),
        &content[content.len() - 4..]
    );

    let error = reader.read(20..30).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RangeNotSatisfied);
}
