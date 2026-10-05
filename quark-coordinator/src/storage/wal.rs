use super::FileError;
use prost::Message;
use std::path::Path;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{debug, error, info, warn};

#[derive(Debug)]
pub struct Wal {
    f: File,
    op_id: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub(crate) append_failure: Option<AppendFailure>,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AppendFailure {
    AfterPayload,
    BeforeSync,
}

impl Wal {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, FileError> {
        info!("Initializing WAL at {:?}", path.as_ref());
        let f = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)
            .await?;
        let zero = std::sync::atomic::AtomicU64::new(0);
        Ok(Self {
            f,
            op_id: zero,
            #[cfg(test)]
            append_failure: None,
        })
    }

    pub async fn append(&mut self, msg: &OpEnvelope) -> std::io::Result<()> {
        let previous_len = self.f.metadata().await?.len();
        if let Err(error) = self.write_record(msg).await {
            let cleanup = async {
                self.f.set_len(previous_len).await?;
                self.f.sync_all().await
            }
            .await;

            if let Err(cleanup_error) = cleanup {
                error!(%error, %cleanup_error, "WAL append and restoration failed");
                std::process::abort();
            }
            return Err(error);
        }
        Ok(())
    }

    async fn write_record(&mut self, msg: &OpEnvelope) -> std::io::Result<()> {
        let mut payload = Vec::with_capacity(msg.encoded_len());
        msg.encode(&mut payload)?;
        let len = payload.len() as u64;
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&payload);
        let checksum = hasher.finalize();
        self.f.write_all(&len.to_le_bytes()).await?;
        self.f.write_all(&payload).await?;
        #[cfg(test)]
        self.fail_append_at(AppendFailure::AfterPayload)?;
        self.f.write_all(&checksum.to_le_bytes()).await?;
        self.f.flush().await?;
        #[cfg(test)]
        self.fail_append_at(AppendFailure::BeforeSync)?;
        debug!(
            "Wrote op to WAL: {:?}, length: {len:x}, checksum: {checksum:x}",
            msg
        );
        self.f.sync_all().await
    }

    #[cfg(test)]
    fn fail_append_at(&mut self, point: AppendFailure) -> std::io::Result<()> {
        if self.append_failure == Some(point) {
            self.append_failure = None;
            return Err(std::io::Error::other("Injected WAL append failure"));
        }
        Ok(())
    }

    /// Returns the next
    pub fn next_op_id(&self) -> u64 {
        // we don't care about reordering here since the value is guaranteed to be monotonically increasing
        // even if the threads can observe a different order.
        self.op_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Reads all valid `OpEnvelopes` from the WAL file, then calls `on_op` for each one.
    /// Stops at the first sign of corruption (incomplete read, checksum mismatch, decode error).
    pub async fn read_all<F, R>(&mut self, mut on_op: F) -> Result<(), FileError>
    where
        F: FnMut(OpEnvelope) -> R,
    {
        let mut offset = 0;
        self.f.seek(std::io::SeekFrom::Start(0)).await?;
        let mut last_good = 0; // the last good offset
        let mut last_op_id = 0;
        loop {
            let mut len_bytes = [0u8; 8];
            if let Err(e) = self.f.read_exact(&mut len_bytes).await {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    break;
                }
                warn!("Failed to read length at offset{offset:x}: {e:?}");
                return Err(e.into());
            }
            offset += 8;
            let len = u64::from_le_bytes(len_bytes) as usize;
            if len > 1024 * 1024 {
                warn!("OpEnvelope length {len:x} is too large");
                break;
            }
            let mut payload = vec![0u8; len];
            if let Err(e) = self.f.read_exact(&mut payload).await {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    break;
                }
                warn!("Failed to read OpEnvelope at offset {offset:x}: {e:?}");
                return Err(e.into());
            }
            offset += len;
            let mut checksum_bytes = [0u8; 4];
            if let Err(e) = self.f.read_exact(&mut checksum_bytes).await {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    break;
                }
                warn!("Failed to read checksum at offset {offset:x}: {e:?}");
                return Err(e.into());
            }
            offset += 4;
            let checksum = u32::from_le_bytes(checksum_bytes);
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&payload);
            let computed_checksum = hasher.finalize();
            if checksum != computed_checksum {
                warn!("Checksum mismatch at offset {offset:x}, last good op_id: {last_good:x}");
                error!(
                    "Checksum mismatch detected, aborting WAL recovery. Filesystem will be corrupted."
                );
                break;
            }
            let op = OpEnvelope::decode(payload.as_slice()).map_err(|e| {
                FileError::Corrupted(format!(
                    "Failed to decode OpEnvelope at offset {offset:x}: {e}"
                ))
            })?;
            info!(
                "Read op from WAL: {:?}, length: {len:x}, checksum: {checksum:x}",
                op
            );
            last_op_id = op.op_id;
            last_good = offset;
            on_op(op);
        }
        self.f.set_len(last_good as u64).await?;
        // make sure that write is immediately visible to other readers
        self.op_id.store(
            last_op_id.saturating_add(1),
            std::sync::atomic::Ordering::SeqCst,
        );
        Ok(())
    }
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpEnvelope {
    /// Monotonic index assigned at commit time
    #[prost(uint64, tag = "1")]
    pub op_id: u64,
    /// Optional timestamp (ms since epoch)
    #[prost(uint64, tag = "2")]
    pub timestamp_ms: u64,
    /// The operation payload
    #[prost(oneof = "op_envelope::Op", tags = "10, 11, 12, 13, 14, 15, 16")]
    pub op: Option<op_envelope::Op>,
}

pub mod op_envelope {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Op {
        #[prost(message, tag = "10")]
        CreateFile(super::CreateFile),
        #[prost(message, tag = "11")]
        CreateDirectory(super::CreateDirectory),
        #[prost(message, tag = "12")]
        Rename(super::Rename),
        #[prost(message, tag = "13")]
        Delete(super::Delete),
        #[prost(message, tag = "14")]
        AllocateBlocks(super::AllocateBlocks),
        #[prost(message, tag = "15")]
        CompleteFile(super::CompleteFile),
        #[prost(message, tag = "16")]
        FailFile(super::FailFile),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateFile {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(fixed64, tag = "2")]
    pub id_high: u64,
    #[prost(fixed64, tag = "3")]
    pub id_low: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateDirectory {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(fixed64, tag = "2")]
    pub id_high: u64,
    #[prost(fixed64, tag = "3")]
    pub id_low: u64,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Rename {
    #[prost(string, tag = "1")]
    pub from: String,
    #[prost(string, tag = "2")]
    pub to: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Delete {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(bool, tag = "2")]
    pub recursive: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AllocateBlocks {
    #[prost(fixed64, tag = "1")]
    pub id_high: u64,
    #[prost(fixed64, tag = "2")]
    pub id_low: u64,
    #[prost(uint64, repeated, tag = "3")]
    pub block_ids: Vec<u64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CompleteFile {
    #[prost(fixed64, tag = "1")]
    pub id_high: u64,
    #[prost(fixed64, tag = "2")]
    pub id_low: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct FailFile {
    #[prost(fixed64, tag = "1")]
    pub id_high: u64,
    #[prost(fixed64, tag = "2")]
    pub id_low: u64,
}
