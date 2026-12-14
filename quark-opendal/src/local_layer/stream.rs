use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use opendal_core::{
    Buffer, BytesRange, Operator, Result,
    raw::{
        OpRead, Service as _,
        oio::{self, Read as _},
    },
};
use tracing::{debug, warn};

use super::{log_local_fallback, reader::ReadSegment};

enum ActiveStream {
    Local {
        block_uuid: String,
        file_range: Range<u64>,
        yielded: u64,
        stream: Box<dyn oio::ReadStreamDyn>,
    },
    Remote {
        stream: Box<dyn oio::ReadStreamDyn>,
    },
}

pub(super) struct LocalBlockReadStream {
    segments: VecDeque<ReadSegment>,
    active: Option<ActiveStream>,
    inner: Arc<oio::Reader>,
    local_fs: Operator,
    probing_without_worker_id: bool,
}

impl LocalBlockReadStream {
    pub(super) fn new(
        segments: VecDeque<ReadSegment>,
        inner: Arc<oio::Reader>,
        local_fs: Operator,
        probing_without_worker_id: bool,
    ) -> Self {
        Self {
            segments,
            active: None,
            inner,
            local_fs,
            probing_without_worker_id,
        }
    }

    async fn open_next_segment(&mut self, segment: ReadSegment) -> Result<()> {
        match segment {
            ReadSegment::Local {
                block_uuid,
                local_range,
                file_range,
            } => {
                let expected = local_range.end - local_range.start;
                let local_open = async {
                    let reader = self.local_fs.service().read(
                        self.local_fs.context(),
                        &block_uuid,
                        OpRead::new(),
                    )?;
                    reader
                        .open(BytesRange::new(local_range.start, Some(expected)))
                        .await
                }
                .await;

                match local_open {
                    Ok((_, stream)) => {
                        debug!(
                            block_id = %block_uuid,
                            range_start = file_range.start,
                            range_end = file_range.end,
                            "Opened local block replica stream"
                        );
                        self.active = Some(ActiveStream::Local {
                            block_uuid,
                            file_range,
                            yielded: 0,
                            stream,
                        });
                    }
                    Err(err) => {
                        log_local_fallback(
                            self.probing_without_worker_id,
                            &block_uuid,
                            &file_range,
                            &err,
                        );
                        let (_, fallback) = self
                            .inner
                            .open(BytesRange::new(file_range.start, Some(expected)))
                            .await?;
                        self.active = Some(ActiveStream::Remote { stream: fallback });
                    }
                }
            }
            ReadSegment::Remote { file_range } => {
                let len = file_range.end - file_range.start;
                debug!(
                    range_start = file_range.start,
                    range_end = file_range.end,
                    "Opening remote range stream from inner service"
                );
                let (_, stream) = self
                    .inner
                    .open(BytesRange::new(file_range.start, Some(len)))
                    .await?;
                self.active = Some(ActiveStream::Remote { stream });
            }
        }
        Ok(())
    }
}

impl oio::ReadStream for LocalBlockReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        loop {
            if let Some(active) = self.active.as_mut() {
                match active {
                    ActiveStream::Remote { stream } => {
                        let buf = stream.read_dyn().await?;
                        if !buf.is_empty() {
                            return Ok(buf);
                        }
                        self.active = None;
                        continue;
                    }
                    ActiveStream::Local {
                        block_uuid,
                        file_range,
                        yielded,
                        stream,
                    } => {
                        let expected = file_range.end - file_range.start;
                        match stream.read_dyn().await {
                            Ok(buf) if !buf.is_empty() => {
                                let remaining = expected.saturating_sub(*yielded);
                                if remaining == 0 {
                                    self.active = None;
                                    continue;
                                }
                                let buf = if (buf.len() as u64) > remaining {
                                    buf.slice(..remaining as usize)
                                } else {
                                    buf
                                };
                                *yielded += buf.len() as u64;
                                crate::metrics::record_local(buf.len());
                                return Ok(buf);
                            }
                            Ok(_) => {
                                if *yielded == expected {
                                    self.active = None;
                                    continue;
                                }
                                let rem_start = file_range.start + *yielded;
                                let rem_len = expected - *yielded;
                                warn!(
                                    block_id = %block_uuid,
                                    expected,
                                    actual = *yielded,
                                    fallback_start = rem_start,
                                    fallback_end = file_range.end,
                                    "Local block stream returned fewer bytes than expected; falling back to remote read"
                                );
                                let (_, fallback) = self
                                    .inner
                                    .open(BytesRange::new(rem_start, Some(rem_len)))
                                    .await?;
                                self.active = Some(ActiveStream::Remote { stream: fallback });
                                continue;
                            }
                            Err(err) => {
                                let rem_start = file_range.start + *yielded;
                                let rem_len = expected - *yielded;
                                log_local_fallback(
                                    self.probing_without_worker_id,
                                    block_uuid,
                                    &(rem_start..file_range.end),
                                    &err,
                                );
                                let (_, fallback) = self
                                    .inner
                                    .open(BytesRange::new(rem_start, Some(rem_len)))
                                    .await?;
                                self.active = Some(ActiveStream::Remote { stream: fallback });
                                continue;
                            }
                        }
                    }
                }
            }

            let Some(segment) = self.segments.pop_front() else {
                return Ok(Buffer::new());
            };
            self.open_next_segment(segment).await?;
        }
    }
}
