use std::sync::Arc;

use opendal_core::{
    Buffer, BytesRange, Error, ErrorKind, Metadata, MetadataBuilder,
    raw::{RpRead, oio},
};
use quark_client::ClientError;

use crate::{QuarkCore, QuarkError};

#[derive(Debug, Clone)]
pub struct QuarkReader {
    core: Arc<QuarkCore>,
    path: String,
}

impl QuarkReader {
    pub fn new(core: Arc<QuarkCore>, path: &str) -> Self {
        let path = core.resolve_path(path);
        Self { core, path }
    }

    async fn read_range(&self, range: BytesRange) -> opendal_core::Result<(RpRead, Buffer)> {
        if range.is_full() {
            let bytes = self
                .core
                .read_file_all(&self.path)
                .await
                .map_err(read_error)?;
            let metadata = file_metadata(bytes.len() as u64);
            return Ok((RpRead::new(metadata), Buffer::from(bytes)));
        }

        if range.size() == Some(0) {
            return Ok((RpRead::default(), Buffer::new()));
        }

        let (offset, length, content_length) = if let Some(length) = range.size()
            && !range.is_suffix()
        {
            (range.offset(), length, None)
        } else {
            let content_length = self.core.file_size(&self.path).await.map_err(read_error)?;
            let (offset, length) = resolve_range(range, content_length)?;
            (offset, length, Some(content_length))
        };

        let bytes = self
            .core
            .read_file(&self.path, offset, length)
            .await
            .map_err(read_error)?;
        let response = content_length
            .map(file_metadata)
            .map_or_else(RpRead::default, RpRead::new);
        Ok((response, Buffer::from(bytes)))
    }
}

impl oio::StreamRead for QuarkReader {
    async fn open(
        &self,
        range: BytesRange,
    ) -> opendal_core::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (response, buffer) = self.read_range(range).await?;
        crate::metrics::record_remote(buffer.len());
        Ok((response, Box::new(buffer)))
    }
}

pub(crate) fn resolve_range(
    range: BytesRange,
    content_length: u64,
) -> opendal_core::Result<(u64, u64)> {
    let (offset, end) = match range {
        BytesRange::Range { offset, size: None } => (offset.min(content_length), content_length),
        BytesRange::Range {
            offset,
            size: Some(size),
        } => {
            let end = offset.checked_add(size).ok_or_else(|| {
                Error::new(ErrorKind::RangeNotSatisfied, "range end overflows u64")
            })?;
            if end > content_length {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range exceeds content length",
                )
                .with_context("offset", offset)
                .with_context("size", size)
                .with_context("content_length", content_length));
            }
            (offset, end)
        }
        BytesRange::Suffix { size } => (content_length.saturating_sub(size), content_length),
    };

    Ok((offset, end - offset))
}

fn file_metadata(content_length: u64) -> Metadata {
    MetadataBuilder::file(content_length).build()
}

fn read_error(error: QuarkError) -> Error {
    let kind = match &error {
        QuarkError::QuarkClientError(ClientError::InvalidArgument(_)) => {
            ErrorKind::RangeNotSatisfied
        }
        _ => return error.into(),
    };
    Error::new(kind, error.to_string())
}
