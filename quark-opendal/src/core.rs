use opendal_core::{
    Capability,
    raw::{ServiceInfo, build_rooted_abs_path, normalize_root},
};
use quark_client::{BlockReader, ClientError, ClientIdentity, CoordinatorClient};
use quark_core::proto;

use crate::QuarkError;
use crate::config::QuarkConfig;
use crate::error::Result;

#[derive(Debug, Clone)]
pub struct QuarkCore {
    pub root: String,
    pub info: ServiceInfo,
    pub capability: Capability,
    pub client: CoordinatorClient,
}

impl QuarkCore {
    pub fn new(info: ServiceInfo, capability: Capability, config: &QuarkConfig) -> Result<Self> {
        let endpoint = tonic::transport::Endpoint::new(config.coordinator_url.clone())?;
        let client = CoordinatorClient::from_channel(
            endpoint.connect_lazy(),
            ClientIdentity::new_random_client(),
        );

        Ok(Self {
            root: normalize_root(&config.root),
            info,
            capability,
            client,
        })
    }

    pub fn resolve_path(&self, path: &str) -> String {
        build_rooted_abs_path(&self.root, path)
    }

    // FIXME: Return a stream instead of reading into a Vec
    pub async fn read_file(&self, path: &str, offset: u64, length: u64) -> Result<Vec<u8>> {
        let end = offset.checked_add(length).ok_or_else(|| {
            QuarkError::QuarkClientError(ClientError::InvalidArgument(
                "read range end overflows u64".to_string(),
            ))
        })?;
        let mut block_reader = BlockReader::from_coordinator_client(self.client.clone());
        let mut buf = Vec::new();
        block_reader
            .download_file_range(path, offset..end, &mut buf)
            .await
            .map_err(QuarkError::from)?;
        Ok(buf)
    }

    pub async fn read_file_all(&self, path: &str) -> Result<Vec<u8>> {
        let mut block_reader = BlockReader::from_coordinator_client(self.client.clone());
        block_reader.read_to_bytes(path).await.map_err(Into::into)
    }

    pub async fn stat(&self, path: &str) -> Result<proto::INode> {
        self.client
            .clone()
            .stat(self.resolve_path(path))
            .await
            .map_err(Into::into)
    }

    pub async fn file_size(&self, path: &str) -> Result<u64> {
        let inode = self.client.clone().stat(path).await?;
        match inode.info {
            Some(proto::i_node::Info::FileInfo(info)) => Ok(info.size_bytes),
            _ => Err(QuarkError::QuarkClientError(ClientError::InvalidArgument(
                format!("path is not a file: {path}"),
            ))),
        }
    }

    pub async fn list_directory(&self, path: &str) -> Result<Vec<proto::INode>> {
        self.client
            .clone()
            .list_directory(self.resolve_path(path))
            .await
            .map_err(Into::into)
    }
}
