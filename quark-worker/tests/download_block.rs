use opendal::Operator;
use quark_core::proto;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_test_support::spawn_worker_server;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tonic::transport::{Channel, Uri};
use tonic::{Code, Request};

async fn setup_test_env() -> (TempDir, WorkerServiceClient<Channel>, Operator) {
    let temp_dir = TempDir::new().expect("failed to create temp dir");
    let storage_dir = temp_dir.path().join("storage");
    let server = spawn_worker_server(&storage_dir)
        .await
        .expect("failed to spawn worker server");
    let uri: Uri = format!("http://{}", server.addr).parse().unwrap();
    let client = WorkerServiceClient::connect(uri).await.unwrap();

    (temp_dir, client, server.operator)
}

async fn download(
    client: &mut WorkerServiceClient<Channel>,
    block_id: uuid::Uuid,
    offset: Option<u64>,
    limit: Option<u64>,
) -> Result<Vec<u8>, tonic::Status> {
    let response = client
        .download_block(Request::new(proto::DownloadBlockRequest {
            block_id: Some(proto::BlockId::from_uuid(block_id)),
            offset,
            limit,
        }))
        .await?;
    let mut stream = response.into_inner();
    let mut data = Vec::new();

    while let Some(chunk) = stream.message().await? {
        assert_eq!(chunk.checksum, Sha256::digest(&chunk.data).to_vec());
        data.extend_from_slice(&chunk.data);
    }

    Ok(data)
}

async fn store_block(operator: &Operator, block_id: uuid::Uuid, data: &[u8]) {
    operator
        .write(&block_id.to_string(), data.to_vec())
        .await
        .unwrap();
}

#[tokio::test]
async fn downloads_full_block_and_ranges() {
    let (_temp_dir, mut client, operator) = setup_test_env().await;
    let block_id = uuid::Uuid::now_v7();
    let data = b"0123456789";
    store_block(&operator, block_id, data).await;

    assert_eq!(
        download(&mut client, block_id, None, None).await.unwrap(),
        data
    );
    assert_eq!(
        download(&mut client, block_id, Some(2), Some(4))
            .await
            .unwrap(),
        b"2345"
    );
    assert_eq!(
        download(&mut client, block_id, Some(6), None)
            .await
            .unwrap(),
        b"6789"
    );
    assert!(
        download(&mut client, block_id, Some(data.len() as u64), Some(0))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn rejects_out_of_bounds_and_overflowing_ranges() {
    let (_temp_dir, mut client, operator) = setup_test_env().await;
    let block_id = uuid::Uuid::now_v7();
    store_block(&operator, block_id, b"0123456789").await;

    let status = download(&mut client, block_id, Some(11), None)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::OutOfRange);
    assert_eq!(status.message(), "start offset 11 exceeds block size 10");

    let status = download(&mut client, block_id, Some(8), Some(3))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::OutOfRange);
    assert_eq!(status.message(), "end offset 11 exceeds block size 10");

    let status = download(&mut client, block_id, Some(1), Some(u64::MAX))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::OutOfRange);
    assert_eq!(status.message(), "offset + limit overflows u64");
}

#[tokio::test]
async fn returns_not_found_for_missing_block() {
    let (_temp_dir, mut client, _operator) = setup_test_env().await;

    let status = download(&mut client, uuid::Uuid::now_v7(), None, None)
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::NotFound);
}
