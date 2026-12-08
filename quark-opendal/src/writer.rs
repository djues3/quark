use std::sync::{Arc, Mutex};

use bytes::{Buf, Bytes, BytesMut};
use opendal_core::{
    Buffer, Error, ErrorKind, Metadata, MetadataBuilder,
    raw::{OpWrite, oio},
};
use quark_client::ClientError;
use quark_core::proto;
use tokio::task::JoinHandle;
use tonic::Code;
use tracing::warn;
use uuid::Uuid;

use crate::{QuarkCore, QuarkError, core::strip_trailing_slash};

/// Aborts the background lease-renewal task whenever the writer is dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct OpenWrite {
    write_path: String,
    staging_overwrite: bool,
    lease: proto::LeaseToken,
    buffer: BytesMut,
    total_bytes: u64,
    lease_error: Arc<Mutex<Option<ClientError>>>,
    keepalive: AbortOnDrop,
}

enum WriterState {
    Unopened,
    Open(OpenWrite),
    Finished,
}

pub struct QuarkWriter {
    core: Arc<QuarkCore>,
    target_path: String,
    if_not_exists: bool,
    state: WriterState,
}

impl QuarkWriter {
    pub fn new(core: Arc<QuarkCore>, path: &str, args: OpWrite) -> Self {
        let target_path = core.resolve_path(path);
        Self {
            core,
            target_path,
            if_not_exists: args.if_not_exists(),
            state: WriterState::Unopened,
        }
    }

    async fn ensure_open(&mut self) -> opendal_core::Result<&mut OpenWrite> {
        if matches!(self.state, WriterState::Finished) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "writer is already closed or aborted",
            ));
        }
        if matches!(self.state, WriterState::Unopened) {
            let open = self.open_upload().await?;
            self.state = WriterState::Open(open);
        }
        match &mut self.state {
            WriterState::Open(open) => Ok(open),
            _ => unreachable!("state was just set to Open"),
        }
    }

    async fn open_upload(&self) -> opendal_core::Result<OpenWrite> {
        if self.target_path == "/" || self.target_path.ends_with('/') {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                format!("cannot write to directory path: {}", self.target_path),
            ));
        }

        let initial = match self
            .core
            .client
            .clone()
            .create_file_with_replication(&self.target_path, self.core.replication_factor)
            .await
        {
            Err(ClientError::Rpc(status)) if status.code() == Code::NotFound => {
                self.core.ensure_parent_dir_abs(&self.target_path).await?;
                self.core
                    .client
                    .clone()
                    .create_file_with_replication(&self.target_path, self.core.replication_factor)
                    .await
            }
            other => other,
        };

        let (write_path, staging_overwrite, created) = match initial {
            Ok(created) => (self.target_path.clone(), false, created),
            Err(ClientError::Rpc(status)) if status.code() == Code::AlreadyExists => {
                if self.if_not_exists {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("file already exists: {}", self.target_path),
                    ));
                }

                let existing = self.core.stat_abs(&self.target_path).await?;
                if existing.is_directory {
                    return Err(Error::new(
                        ErrorKind::IsADirectory,
                        format!("cannot overwrite directory with file: {}", self.target_path),
                    ));
                }

                let staging = staging_path_for(&self.target_path);
                let created = self
                    .core
                    .client
                    .clone()
                    .create_file_with_replication(&staging, self.core.replication_factor)
                    .await
                    .map_err(QuarkError::from)?;
                (staging, true, created)
            }
            Err(err) => return Err(QuarkError::from(err).into()),
        };

        let lease_error = Arc::new(Mutex::new(None));
        let keepalive = spawn_lease_keepalive(
            self.core.clone(),
            created.write_lease.clone(),
            lease_error.clone(),
        );

        Ok(OpenWrite {
            write_path,
            staging_overwrite,
            lease: created.write_lease,
            buffer: BytesMut::new(),
            total_bytes: 0,
            lease_error,
            keepalive,
        })
    }

    async fn abandon_open(&self, open: OpenWrite) {
        drop(open.keepalive);
        let timeout = self.core.lease_rpc_timeout;
        let mut client = self.core.client.clone();
        match tokio::time::timeout(timeout, client.fail_file(open.lease)).await {
            Ok(Ok(())) => {}
            cleanup => warn!(
                path = %open.write_path,
                ?cleanup,
                "Failed to abandon Quark OpenDAL upload"
            ),
        }
    }
}

impl oio::Write for QuarkWriter {
    async fn write(&mut self, mut bs: Buffer) -> opendal_core::Result<()> {
        let block_size = self.core.block_size;
        let core = self.core.clone();
        let open = self.ensure_open().await?;
        check_lease_error(&open.lease_error)?;

        while bs.has_remaining() {
            if open.buffer.is_empty() && bs.remaining() >= block_size {
                let block = bs.copy_to_bytes(block_size);
                open.total_bytes += block.len() as u64;
                core.upload_block(&open.lease, block).await?;
                check_lease_error(&open.lease_error)?;
                continue;
            }

            let needed = block_size - open.buffer.len();
            let take = bs.remaining().min(needed);
            let slice = bs.copy_to_bytes(take);
            open.buffer.extend_from_slice(&slice);
            open.total_bytes += take as u64;

            if open.buffer.len() == block_size {
                let block = open.buffer.split_to(block_size).freeze();
                core.upload_block(&open.lease, block).await?;
                check_lease_error(&open.lease_error)?;
            }
        }

        Ok(())
    }

    async fn close(&mut self) -> opendal_core::Result<Metadata> {
        let _ = self.ensure_open().await?;
        let open = match std::mem::replace(&mut self.state, WriterState::Finished) {
            WriterState::Open(open) => open,
            _ => unreachable!("ensure_open guarantees Open state"),
        };

        self.finish_open(open).await
    }

    async fn abort(&mut self) -> opendal_core::Result<()> {
        match std::mem::replace(&mut self.state, WriterState::Finished) {
            WriterState::Open(open) => {
                self.abandon_open(open).await;
                Ok(())
            }
            WriterState::Unopened | WriterState::Finished => Ok(()),
        }
    }
}

impl QuarkWriter {
    async fn finish_open(&self, mut open: OpenWrite) -> opendal_core::Result<Metadata> {
        if let Err(err) = check_lease_error(&open.lease_error) {
            self.abandon_open(open).await;
            return Err(err);
        }

        if !open.buffer.is_empty() {
            let tail: Bytes = open.buffer.split().freeze();
            if let Err(err) = self.core.upload_block(&open.lease, tail).await {
                self.abandon_open(open).await;
                return Err(err.into());
            }
        }

        open.keepalive.0.abort();
        if let Err(err) = check_lease_error(&open.lease_error) {
            self.abandon_open(open).await;
            return Err(err);
        }

        if let Err(err) = self
            .core
            .client
            .clone()
            .complete_file(open.lease.clone())
            .await
        {
            self.abandon_open(open).await;
            return Err(QuarkError::from(err).into());
        }

        if open.staging_overwrite
            && let Err(err) = self
                .core
                .rename_abs(&open.write_path, &self.target_path, false)
                .await
        {
            let _ = self.core.delete_abs(&open.write_path, false).await;
            return Err(err);
        }

        self.core.block_cache.invalidate(&self.target_path);

        Ok(MetadataBuilder::file(open.total_bytes).build())
    }
}

fn check_lease_error(slot: &Mutex<Option<ClientError>>) -> opendal_core::Result<()> {
    let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(err) = guard.as_ref() {
        return Err(Error::new(
            ErrorKind::Unexpected,
            format!("write lease renewal failed: {err}"),
        ));
    }
    Ok(())
}

fn spawn_lease_keepalive(
    core: Arc<QuarkCore>,
    lease: proto::LeaseToken,
    lease_error: Arc<Mutex<Option<ClientError>>>,
) -> AbortOnDrop {
    let interval = core.lease_renewal_interval;
    let rpc_timeout = core.lease_rpc_timeout;
    let mut client = core.client.clone();

    let handle = tokio::spawn(async move {
        let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            timer.tick().await;
            let failure =
                match tokio::time::timeout(rpc_timeout, client.renew_write_lease(lease.clone()))
                    .await
                {
                    Ok(Ok(())) => None,
                    Ok(Err(err)) => Some(err),
                    Err(_) => Some(ClientError::Rpc(tonic::Status::deadline_exceeded(
                        "write lease renewal timed out",
                    ))),
                };

            if let Some(err) = failure {
                let mut guard = lease_error.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some(err);
                return;
            }
        }
    });

    AbortOnDrop(handle)
}

fn staging_path_for(target_abs_path: &str) -> String {
    let clean = strip_trailing_slash(target_abs_path);
    let id = Uuid::now_v7();
    match clean.rsplit_once('/') {
        Some(("", name)) => format!("/.{name}.{id}.quark-opendal-tmp"),
        Some((parent, name)) => format!("{parent}/.{name}.{id}.quark-opendal-tmp"),
        None => format!("/.{clean}.{id}.quark-opendal-tmp"),
    }
}
