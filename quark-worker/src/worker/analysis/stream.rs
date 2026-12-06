//! Persistent outbound queue and reconnecting analysis command stream.
use super::reporting::worker_message;
use quark_core::proto::{self, coordinator_service_client::CoordinatorServiceClient};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, mpsc};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{Request, transport::Channel};
use tracing::{info, instrument, warn};

#[derive(Clone)]
pub(super) struct SharedOutbound {
    inner: Arc<Inner>,
}
struct Inner {
    queue: Mutex<VecDeque<proto::WorkerToCoordinator>>,
    notify: Notify,
}
impl SharedOutbound {
    pub(super) fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                queue: Mutex::new(VecDeque::new()),
                notify: Notify::new(),
            }),
        }
    }
    pub(super) fn push(&self, message: proto::WorkerToCoordinator) {
        self.inner.queue.lock().unwrap().push_back(message);
        self.inner.notify.notify_one();
    }
    fn init(&self, worker_id: u64) {
        self.inner.queue.lock().unwrap().push_front(worker_message(
            proto::worker_to_coordinator::Message::Init(proto::WorkerStreamInit { worker_id }),
        ));
        self.inner.notify.notify_one();
    }
    fn into_stream(self) -> impl tokio_stream::Stream<Item = proto::WorkerToCoordinator> {
        async_stream::stream! {
            loop {
                let message = self.inner.queue.lock().unwrap().pop_front();
                match message {
                    Some(message) => yield message,
                    None => self.inner.notify.notified().await,
                }
            }
        }
    }
}

#[instrument(name = "analysis_stream", skip_all, fields(worker_id))]
pub(super) async fn run(
    worker_id: u64,
    channel: Channel,
    outbound: SharedOutbound,
    inbound: mpsc::Sender<proto::CoordinatorToWorker>,
    shutdown: CancellationToken,
) {
    let mut delay = Duration::from_millis(200);
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let mut client = CoordinatorServiceClient::new(channel.clone())
            .max_decoding_message_size(quark_core::net::MAX_GRPC_MESSAGE_SIZE)
            .max_encoding_message_size(quark_core::net::MAX_GRPC_MESSAGE_SIZE);
        outbound.init(worker_id);
        let connection = tokio::select! {
            _ = shutdown.cancelled() => return,
            result = client.job_execution_stream(Request::new(outbound.clone().into_stream())) => result,
        };
        match connection {
            Ok(response) => {
                info!("Analysis command stream connected");
                let mut stream = response.into_inner();
                loop {
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        message = stream.next() => match message {
                            Some(Ok(message)) => {
                                if inbound.send(message).await.is_err() { return; }
                            }
                            Some(Err(error)) => { warn!(%error, "Analysis stream failed; reconnecting"); break; }
                            None => { info!("Coordinator closed analysis stream; reconnecting"); break; }
                        }
                    }
                }
            }
            Err(error) => warn!(%error, "Failed to open analysis stream; reconnecting"),
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(5));
    }
}
