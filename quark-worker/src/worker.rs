use std::time::Duration;
use tonic::metadata::MetadataValue;
use tonic::Request;
use tonic::service::InterceptorLayer;
use tower::ServiceBuilder;
use tracing::{debug, info, warn, Instrument};
use uuid::Uuid;
use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::{BlockReportRequest, HeartbeatRequest};
use quark_core::tracing::grpc::send_trace;

pub struct HeartbeatDaemon {
    worker_id: u64,
    worker_name: String,
    channel: tonic::transport::Channel,
    interval: Duration,
    fs: opendal::Operator,
    update_rx: tokio::sync::mpsc::Receiver<proto::BlockStatusUpdate>,
}

impl HeartbeatDaemon {
    pub fn new(
        worker_id: u64,
        worker_name: String,
        channel: tonic::transport::Channel,
        interval: Duration,
        fs: opendal::Operator,
        update_rx: tokio::sync::mpsc::Receiver<proto::BlockStatusUpdate>,
    ) -> Self {
        Self {
            worker_id,
            worker_name,
            channel,
            interval,
            fs,
            update_rx,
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
                                    proto::worker_command::Command::Replicate(_) => {
                                        // TODO: Implement replication
                                        warn!("Replication command received but not yet implemented");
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

    async fn send_block_report(&self, client: &mut CoordinatorServiceClient<tonic::transport::Channel>) -> Result<(), Box<dyn std::error::Error>> {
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
}

pub struct PartFileSweeper {
    fs: opendal::Operator,
    threshold: Duration,
    interval: Duration,
}

impl PartFileSweeper {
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
                    if let Ok(elapsed) = now.duration_since(last_modified) {
                        if elapsed > self.threshold {
                            info!("Deleting abandoned part file: {}", name);
                            self.fs.delete(name).await?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
