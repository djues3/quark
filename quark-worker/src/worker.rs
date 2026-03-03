use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_core::proto::{BlockReportRequest, HeartbeatRequest};
use quark_core::tracing::grpc::send_trace;
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::service::InterceptorLayer;
use tonic::Request;
use tower::ServiceBuilder;
use tracing::{debug, info, warn, Instrument};
use uuid::Uuid;

pub struct HeartbeatDaemon {
    worker_id: u64,
    worker_name: String,
    channel: tonic::transport::Channel,
    interval: Duration,
    fs: opendal::Operator,
    update_rx: tokio::sync::mpsc::Receiver<proto::BlockStatusUpdate>,
    update_tx: tokio::sync::mpsc::Sender<proto::BlockStatusUpdate>,
}

impl HeartbeatDaemon {
    #[must_use]
    pub fn new(
        worker_id: u64,
        worker_name: String,
        channel: tonic::transport::Channel,
        interval: Duration,
        fs: opendal::Operator,
        update_rx: tokio::sync::mpsc::Receiver<proto::BlockStatusUpdate>,
        update_tx: tokio::sync::mpsc::Sender<proto::BlockStatusUpdate>,
    ) -> Self {
        Self {
            worker_id,
            worker_name,
            channel,
            interval,
            fs,
            update_rx,
            update_tx,
        }
    }

    pub async fn run(self) {
        let name_token = MetadataValue::try_from(&self.worker_name).expect("Name should be ASCII");
        let id_token = MetadataValue::from(self.worker_id);

        let mut client = CoordinatorServiceClient::new(self.channel.clone());

        // Initial block report
        if let Err(e) = self.send_block_report(&mut client).await {
            warn!("Failed to send initial block report: {e}");
        }

        let channel = ServiceBuilder::new()
            .layer(InterceptorLayer::new(send_trace))
            .layer(InterceptorLayer::new(move |mut req: Request<()>| {
                let meta = req.metadata_mut();
                meta.insert("x-worker-name", name_token.clone());
                meta.insert("x-worker-id", id_token.clone());
                Ok(req)
            }))
            .service(self.channel.clone());

        let mut client = CoordinatorServiceClient::new(channel);
        let mut interval = tokio::time::interval(self.interval);
        let mut update_rx = self.update_rx;

        loop {
            interval.tick().await;

            let mut incremental_updates = Vec::new();
            while let Ok(update) = update_rx.try_recv() {
                incremental_updates.push(update);
            }

            async {
                debug!("Sending heartbeat to coordinator...");
                let res = client
                    .heartbeat(Request::new(HeartbeatRequest {
                        incremental_updates,
                    }))
                    .await;
                match res {
                    Ok(res) => {
                        debug!("Heartbeat ok");
                        let inner = res.into_inner();
                        for command in inner.commands {
                            if let Some(command) = command.command {
                                match command {
                                    proto::worker_command::Command::Delete(delete) => {
                                        if let Some(block_id) = delete.block_id {
                                            let uuid = block_id.to_uuid();
                                            info!("Deleting block {} per coordinator command", uuid);
                                            if let Err(e) = self.fs.delete(&uuid.to_string()).await {
                                                warn!("Failed to delete block {}: {}", uuid, e);
                                            }
                                        }
                                    }
                                    proto::worker_command::Command::Replicate(replicate) => {
                                        let block_id = replicate.block_id;
                                        let sources = replicate.source_workers;
                                        let fs = self.fs.clone();
                                        let update_tx = self.update_tx.clone();

                                        tokio::spawn(async move {
                                            if let Some(block_id) = block_id {
                                                let uuid = block_id.to_uuid();
                                                info!("Starting replication for block {} from {} sources", uuid, sources.len());
                                                match Self::download_and_save(fs, block_id, sources).await {
                                                    Ok(size) => {
                                                        info!("Successfully replicated block {}, size: {}", uuid, size);
                                                        let _ = update_tx.send(proto::BlockStatusUpdate {
                                                            block_id: Some(block_id),
                                                            status: proto::block_status_update::Status::Finalized as i32,
                                                            size,
                                                        }).await;
                                                    }
                                                    Err(e) => {
                                                        warn!("Failed to replicate block {}: {}", uuid, e);
                                                    }
                                                }
                                            }
                                        });
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => warn!("Error while sending heartbeat to coordinator: {err}"),
                }
            }
                .instrument(tracing::info_span!("heartbeat"))
                .await;
        }
    }

    async fn send_block_report(
        &self,
        client: &mut CoordinatorServiceClient<tonic::transport::Channel>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let entries = self.fs.list("").await?;
        let mut blocks = Vec::new();

        for entry in entries {
            let name = entry.name();
            if name.ends_with(".part") {
                continue;
            }
            if let Ok(uuid) = Uuid::parse_str(name) {
                let meta = self.fs.stat(name).await?;
                blocks.push(proto::ReportedBlock {
                    block_id: Some(proto::BlockId::from_uuid(uuid)),
                    size: meta.content_length(),
                });
            }
        }

        info!("Sending block report with {} blocks", blocks.len());
        let mut request = Request::new(BlockReportRequest { blocks });
        let name_token = MetadataValue::try_from(&self.worker_name)?;
        let id_token = MetadataValue::from(self.worker_id);
        request.metadata_mut().insert("x-worker-name", name_token);
        request.metadata_mut().insert("x-worker-id", id_token);

        let res = client.block_report(request).await?;
        let inner = res.into_inner();
        for block_id in inner.unrecognized_blocks {
            let uuid = block_id.to_uuid();
            info!(
                "Deleting unrecognized block {} per coordinator response",
                uuid
            );
            if let Err(e) = self.fs.delete(&uuid.to_string()).await {
                warn!("Failed to delete unrecognized block {}: {}", uuid, e);
            }
        }
        Ok(())
    }

    async fn download_and_save(
        fs: opendal::Operator,
        block_id: proto::BlockId,
        sources: Vec<proto::WorkerInfo>,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let uuid = block_id.to_uuid();
        let mut last_error = None;

        for source in sources {
            match Self::download_from_worker(fs.clone(), block_id, &source.advertise_addr).await {
                Ok(size) => return Ok(size),
                Err(e) => {
                    warn!(
                        "Failed to replicate block {} from {}: {}",
                        uuid, source.advertise_addr, e
                    );
                    last_error = Some(e);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| "No sources available".into()))
    }

    async fn download_from_worker(
        fs: opendal::Operator,
        block_id: proto::BlockId,
        addr: &str,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let channel = quark_core::net::connect_grpc(addr.to_string()).await?;
        let mut client = WorkerServiceClient::new(channel);
        let mut stream = client
            .download_block(proto::DownloadBlockRequest {
                block_id: Some(block_id),
            })
            .await?
            .into_inner();

        let uuid = block_id.to_uuid();
        let part_file = format!("{}.{}.replicate.part", uuid, Uuid::now_v7());
        let mut total_size = 0;

        while let Some(res) = stream.next().await {
            let chunk = res?;
            // Verify checksum
            let actual_checksum = Sha256::digest(&chunk.data).to_vec();
            if actual_checksum != chunk.checksum {
                return Err("Checksum mismatch during replication".into());
            }

            let data_len = chunk.data.len() as u64;
            fs.write_with(&part_file, chunk.data).append(true).await?;
            total_size += data_len;
        }

        fs.rename(&part_file, &uuid.to_string()).await?;
        Ok(total_size)
    }
}

pub struct PartFileSweeper {
    fs: opendal::Operator,
    threshold: Duration,
    interval: Duration,
}

impl PartFileSweeper {
    #[must_use]
    pub fn new(fs: opendal::Operator, threshold: Duration, interval: Duration) -> Self {
        Self {
            fs,
            threshold,
            interval,
        }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(self.interval);
        loop {
            interval.tick().await;
            if let Err(e) = self.sweep().await {
                warn!("Failed to sweep part files: {e}");
            }
        }
    }

    async fn sweep(&self) -> Result<(), Box<dyn std::error::Error>> {
        let entries = self.fs.list("").await?;
        let now = std::time::SystemTime::now();

        for entry in entries {
            let name = entry.name();
            if name.ends_with(".part") {
                let meta = self.fs.stat(name).await?;
                if let Some(last_modified) = meta.last_modified() {
                    let last_modified: std::time::SystemTime = last_modified.into();
                    if let Ok(elapsed) = now.duration_since(last_modified)
                        && elapsed > self.threshold
                    {
                        info!("Deleting abandoned part file: {}", name);
                        self.fs.delete(name).await?;
                    }
                }
            }
        }
        Ok(())
    }
}
