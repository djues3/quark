use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use opendal_core::{
    Buffer, BytesRange, Error, ErrorKind, MetadataBuilder, Operator, Result,
    raw::{
        RpRead,
        oio::{self, ReadStream as _},
    },
};
use quark_client::CoordinatorClient;
use tracing::debug;

use crate::{BlockMapCache, CachedBlockMap, reader::resolve_range};

use super::{log_local_fallback, stream::LocalBlockReadStream};

pub(super) enum ReadSegment {
    Local {
        block_uuid: String,
        local_range: Range<u64>,
        file_range: Range<u64>,
    },
    Remote {
        file_range: Range<u64>,
    },
}

enum ReadPlan {
    Empty(RpRead),
    Provisional,
    Segments(RpRead, Vec<ReadSegment>),
}

pub(super) struct LocalBlockReader {
    inner: Arc<oio::Reader>,
    abs_path: String,
    local_fs: Operator,
    coordinator: CoordinatorClient,
    worker_id: Option<u64>,
    block_cache: BlockMapCache,
}

impl LocalBlockReader {
    pub(super) fn new(
        inner: Arc<oio::Reader>,
        abs_path: String,
        local_fs: Operator,
        coordinator: CoordinatorClient,
        worker_id: Option<u64>,
        block_cache: BlockMapCache,
    ) -> Self {
        Self {
            inner,
            abs_path,
            local_fs,
            coordinator,
            worker_id,
            block_cache,
        }
    }

    async fn prepare_read(&self, range: BytesRange) -> Result<ReadPlan> {
        if range.size() == Some(0) {
            return Ok(ReadPlan::Empty(RpRead::default()));
        }

        let Some(map) = self
            .block_cache
            .get_or_fetch(&self.abs_path, &self.coordinator)
            .await
            .map_err(Error::from)?
        else {
            return Ok(ReadPlan::Provisional);
        };

        let file_size = map.file_size();
        let (offset, length) = resolve_range(range, file_size)?;
        let rp = RpRead::new(MetadataBuilder::file(file_size).build());
        if length == 0 {
            return Ok(ReadPlan::Empty(rp));
        }

        let segments = self.plan_segments(&map, offset..(offset + length))?;
        Ok(ReadPlan::Segments(rp, segments))
    }

    fn plan_segments(&self, map: &CachedBlockMap, range: Range<u64>) -> Result<Vec<ReadSegment>> {
        let covered = map.offsets.cover(range).ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                format!(
                    "resolved range is not covered by blocks for {}",
                    self.abs_path
                ),
            )
        })?;

        let mut segments: Vec<ReadSegment> = Vec::new();
        for (block_idx, local_range) in covered {
            let block = map.response.blocks.get(block_idx).ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "block index {block_idx} out of bounds for {}",
                        self.abs_path
                    ),
                )
            })?;
            let block_range = map.offsets.block_range(block_idx).ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "block index {block_idx} missing from offset index for {}",
                        self.abs_path
                    ),
                )
            })?;
            let file_range =
                (block_range.start + local_range.start)..(block_range.start + local_range.end);

            let is_local = match self.worker_id {
                Some(id) => block.workers.iter().any(|w| w.id == id),
                None => true,
            };

            if is_local && let Some(block_id) = block.block_id {
                segments.push(ReadSegment::Local {
                    block_uuid: block_id.to_uuid().to_string(),
                    local_range,
                    file_range,
                });
            } else if let Some(ReadSegment::Remote {
                file_range: prev_range,
            }) = segments.last_mut()
                && prev_range.end == file_range.start
            {
                prev_range.end = file_range.end;
            } else {
                segments.push(ReadSegment::Remote { file_range });
            }
        }

        Ok(segments)
    }

    async fn read_local_segment(
        &self,
        block_uuid: &str,
        local_range: Range<u64>,
    ) -> Result<Buffer> {
        let expected = local_range.end - local_range.start;
        let reader = self.local_fs.reader(block_uuid).await?;
        let buf = reader.read(local_range).await?;
        if buf.len() as u64 != expected {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "local block {block_uuid} returned {} bytes, expected {expected}",
                    buf.len()
                ),
            ));
        }
        Ok(buf)
    }
}

impl oio::Read for LocalBlockReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        match self.prepare_read(range).await? {
            ReadPlan::Empty(rp) => Ok((rp, Box::new(Buffer::new()))),
            ReadPlan::Provisional => {
                debug!(
                    path = %self.abs_path,
                    "Provisional zero-size block metadata; delegating stream open to inner service"
                );
                self.inner.open(range).await
            }
            ReadPlan::Segments(rp, segments) => Ok((
                rp,
                Box::new(LocalBlockReadStream::new(
                    VecDeque::from(segments),
                    self.inner.clone(),
                    self.local_fs.clone(),
                    self.worker_id.is_none(),
                )),
            )),
        }
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let (rp, segments) = match self.prepare_read(range).await? {
            ReadPlan::Empty(rp) => return Ok((rp, Buffer::new())),
            ReadPlan::Provisional => {
                debug!(
                    path = %self.abs_path,
                    "Provisional zero-size block metadata; delegating bounded read to inner service"
                );
                return if range.size().is_some() {
                    self.inner.read(range).await
                } else {
                    let (rp, mut stream) = self.inner.open(range).await?;
                    let buf = stream.read_all().await?;
                    Ok((rp, buf))
                };
            }
            ReadPlan::Segments(rp, segments) => (rp, segments),
        };

        let mut bufs = Vec::with_capacity(segments.len());

        for segment in segments {
            match segment {
                ReadSegment::Local {
                    block_uuid,
                    local_range,
                    file_range,
                } => {
                    let expected = file_range.end - file_range.start;
                    match self.read_local_segment(&block_uuid, local_range).await {
                        Ok(buf) => {
                            crate::metrics::record_local(buf.len());
                            debug!(
                                block_id = %block_uuid,
                                range_start = file_range.start,
                                range_end = file_range.end,
                                "Read range slice from local block replica"
                            );
                            bufs.push(buf);
                        }
                        Err(err) => {
                            log_local_fallback(
                                self.worker_id.is_none(),
                                &block_uuid,
                                &file_range,
                                &err,
                            );
                            let (_, buf) = self
                                .inner
                                .read(BytesRange::new(file_range.start, Some(expected)))
                                .await?;
                            bufs.push(buf);
                        }
                    }
                }
                ReadSegment::Remote { file_range } => {
                    let len = file_range.end - file_range.start;
                    debug!(
                        range_start = file_range.start,
                        range_end = file_range.end,
                        "Reading non-local range from inner service"
                    );
                    let (_, buf) = self
                        .inner
                        .read(BytesRange::new(file_range.start, Some(len)))
                        .await?;
                    bufs.push(buf);
                }
            }
        }

        let combined = if bufs.len() == 1 {
            bufs.into_iter().next().unwrap_or_default()
        } else {
            bufs.into_iter().flatten().collect()
        };
        Ok((rp, combined))
    }
}
