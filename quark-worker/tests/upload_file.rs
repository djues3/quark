use bytes::Bytes;
use quark_core::proto::upload_block_request::Content;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_core::proto::{self, UploadBlockRequest};
use quark_test_support::spawn_worker_server;
use tempfile::TempDir;
use tokio_stream as stream;
use tonic::Request;
use tonic::transport::Uri;

/// A helper function to set up a test environment.
/// It initializes temp storage, starts the gRPC server on a random free port,
/// and returns a connected client, the server address, and the storage operator.
async fn setup_test_env() -> (
    WorkerServiceClient<tonic::transport::Channel>,
    String,
    opendal::Operator,
) {
    let temp_dir = TempDir::new().expect("Failed to create temp_dir");
    let storage_dir = temp_dir.path().join("storage");
    let server = spawn_worker_server(&storage_dir)
        .await
        .expect("Failed to spawn worker server");
    tracing::info!("TempDir: {}", storage_dir.display());

    // Create a client and connect to the server
    let uri: Uri = format!("http://{}", server.addr).parse().unwrap();
    let client = WorkerServiceClient::connect(uri).await.unwrap();

    (client, server.addr, server.operator)
}

#[tokio::test]
async fn test_upload_block_success() {
    let (mut client, _, fs) = setup_test_env().await;

    let block_id = uuid::Uuid::now_v7();
    let proto_block_id = Some(proto::BlockId::from_uuid(block_id));
    let chunk1_data = Bytes::from_static(b"Hello, ");
    let chunk2_data = Bytes::from_static(b"World!");
    let full_content = [chunk1_data.as_ref(), chunk2_data.as_ref()].concat();
    let requests = vec![
        UploadBlockRequest {
            content: Some(Content::Metadata(proto::BlockMetadata {
                block_id: proto_block_id,
                pipeline: vec![],
            })),
        },
        UploadBlockRequest {
            content: Some(Content::Chunk(proto::DataChunk {
                checksum: quark_core::chunk_checksum(&chunk1_data),
                data: chunk1_data,
            })),
        },
        UploadBlockRequest {
            content: Some(Content::Chunk(proto::DataChunk {
                checksum: quark_core::chunk_checksum(&chunk2_data),
                data: chunk2_data,
            })),
        },
    ];

    let request_stream = stream::iter(requests);
    let response = client
        .upload_block(Request::new(request_stream))
        .await
        .unwrap();
    let response = response.into_inner();

    assert_eq!(response.block_id, proto_block_id);
    assert_eq!(response.size, full_content.len() as u64);

    let written_data = fs.read(&block_id.to_string()).await.unwrap();

    assert_eq!(written_data.to_vec(), full_content);
}

#[tokio::test]
async fn test_upload_block_checksum_mismatch() {
    let (mut client, _, fs) = setup_test_env().await;

    let block_id = uuid::Uuid::now_v7();
    let proto_block_id = Some(proto::BlockId::from_uuid(block_id));

    let requests = vec![
        UploadBlockRequest {
            content: Some(Content::Metadata(proto::BlockMetadata {
                block_id: proto_block_id,
                pipeline: vec![],
            })),
        },
        UploadBlockRequest {
            content: Some(Content::Chunk(proto::DataChunk {
                data: Bytes::from_static(b"some data"),
                // Deliberately wrong checksum
                checksum: b"not-the-right-checksum".to_vec(),
            })),
        },
    ];

    let request_stream = stream::iter(requests);
    let result = client.upload_block(Request::new(request_stream)).await;

    let status = result.as_ref().err().unwrap();
    let data = fs.read(&block_id.to_string()).await;

    assert!(result.is_err());
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status
            .message()
            .contains("Data chunk failed checksum verification")
    );
    assert!(data.is_err())
}

#[tokio::test]
async fn test_upload_block_metadata_not_first() {
    let (mut client, _, _) = setup_test_env().await;

    let requests = vec![UploadBlockRequest {
        content: Some(Content::Chunk(proto::DataChunk {
            data: Bytes::from_static(b"some data"),
            checksum: quark_core::chunk_checksum(b"some data"),
        })),
    }];
    let request_stream = stream::iter(requests);

    let result = client.upload_block(Request::new(request_stream)).await;

    assert!(result.is_err());
    let status = result.err().unwrap();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(
        status
            .message()
            .contains("Metadata must be the first message")
    );
}
