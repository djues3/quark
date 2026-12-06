use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_core::proto::{BlockReportRequest, HeartbeatRequest};
use quark_core::tracing::grpc::send_trace;
use std::time::Duration;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::service::InterceptorLayer;
use tonic::{Request, async_trait};
use tower::ServiceBuilder;
use tracing::{Instrument, debug, info, warn};
use uuid::Uuid;

use tokio_util::sync::CancellationToken;

use crate::worker::WorkerDaemon;

pub struct Heartbeater {
    worker_id: u64,
    worker_name: String,
    channel: tonic::transport::Channel,
    interval: Duration,
    fs: opendal::Operator,
    update_rx: tokio::sync::mpsc::Receiver<proto::BlockStatusUpdate>,
    update_tx: tokio::sync::mpsc::Sender<proto::BlockStatusUpdate>,
}

#[async_trait]
impl WorkerDaemon for Heartbeater {
    fn name(&self) -> &'static str {
        "heartbeat_daemon"
    }

    async fn run(self, shutdown: CancellationToken) -> anyhow::Result<()> {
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
        let mut pending_updates = Vec::new();
        let mut flush_deadline: Option<tokio::time::Instant> = None;
        const UPDATE_FLUSH_DEBOUNCE: Duration = Duration::from_millis(25);

        loop {
            let flush = async {
                match flush_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Heartbeat daemon shutting down");
                    return Ok(());
                }
                _ = interval.tick() => {
                    flush_deadline = None;
                    let updates = std::mem::take(&mut pending_updates);
                    Self::send_heartbeat_with_updates(&self.fs, &self.update_tx, &mut client, updates).await;
                }
                _ = flush => {
                    flush_deadline = None;
                    let updates = std::mem::take(&mut pending_updates);
                    if !updates.is_empty() {
                        Self::send_heartbeat_with_updates(&self.fs, &self.update_tx, &mut client, updates).await;
                    }
                }
                update = update_rx.recv() => {
                    match update {
                        Some(update) => {
                            pending_updates.push(update);
                            if flush_deadline.is_none() {
                                flush_deadline = Some(tokio::time::Instant::now() + UPDATE_FLUSH_DEBOUNCE);
                            }
                        }
                        None => {
                            info!("Block status update channel closed; stopping heartbeat");
                            return Ok(());
                        }
                    }
                }
            }
        }
    }
}

impl Heartbeater {
    async fn send_heartbeat_with_updates<T>(
        fs: &opendal::Operator,
        update_tx: &tokio::sync::mpsc::Sender<proto::BlockStatusUpdate>,
        client: &mut CoordinatorServiceClient<T>,
        updates: Vec<proto::BlockStatusUpdate>,
    ) where
        T: tonic::client::GrpcService<tonic::body::Body>,
        T::Error: Into<tonic::codegen::StdError>,
        T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
        <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
    {
        async {
            debug!("Sending heartbeat to coordinator...");
            let res = client
                .heartbeat(Request::new(HeartbeatRequest {
                    incremental_updates: updates,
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
                                        if let Err(e) = fs.delete(&uuid.to_string()).await {
                                            warn!("Failed to delete block {}: {}", uuid, e);
                                        }
                                    }
                                }
                                proto::worker_command::Command::Replicate(replicate) => {
                                    let block_id = replicate.block_id;
                                    let sources = replicate.source_workers;
                                    let fs = fs.clone();
                                    let update_tx = update_tx.clone();

                                    tokio::spawn(async move {
                                        if let Some(block_id) = block_id {
                                            let uuid = block_id.to_uuid();
                                            info!(
                                                "Starting replication for block {} from {} sources",
                                                uuid,
                                                sources.len()
                                            );
                                            match Self::download_and_save(fs, block_id, sources)
                                                .await
                                            {
                                                Ok(size) => {
                                                    info!(
                                                        "Successfully replicated block {}, size: {}",
                                                        uuid, size
                                                    );
                                                    let _ = update_tx
                                                        .send(proto::BlockStatusUpdate {
                                                            block_id: Some(block_id),
                                                            status: proto::block_status_update::Status::Finalized
                                                                as i32,
                                                            size,
                                                        })
                                                        .await;
                                                }
                                                Err(e) => {
                                                    warn!(
                                                        "Failed to replicate block {}: {}",
                                                        uuid, e
                                                    );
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

    async fn send_block_report(
        &self,
        client: &mut CoordinatorServiceClient<tonic::transport::Channel>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let entries = self.fs.list("").await?;
        let mut blocks = Vec::new();

        for entry in entries {
            let name = entry.name();
            if std::path::Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("part"))
            {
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
                limit: None,
                offset: None,
            })
            .await?
            .into_inner();

        let uuid = block_id.to_uuid();
        let part_file = format!("{}.{}.replicate.part", uuid, Uuid::now_v7());
        let mut writer = fs.writer(&part_file).await?;
        let mut total_size = 0;

        while let Some(res) = stream.next().await {
            let chunk = res?;
            // Verify checksum
            if !quark_core::verify_chunk_checksum(&chunk.data, &chunk.checksum) {
                drop(writer);
                fs.delete(&part_file).await.ok();
                return Err("Checksum mismatch during replication".into());
            }

            let data_len = chunk.data.len() as u64;
            writer.write(chunk.data).await?;
            total_size += data_len;
        }

        writer.close().await?;
        fs.rename(&part_file, &uuid.to_string()).await?;
        Ok(total_size)
    }
}
