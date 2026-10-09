//! Shared progress-bar wrappers for CLI uploads/downloads and workload binaries.

use std::pin::Pin;
use std::task::{Context, Poll};

use indicatif::{ProgressBar, ProgressStyle};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A byte-transfer progress bar (`put`/`get`).
///
/// Renders to stderr, so piped stdout (e.g. `cat`) stays clean.
pub fn transfer_bar(total_bytes: u64, message: &'static str) -> ProgressBar {
    let bar = ProgressBar::new(total_bytes);
    bar.set_style(
        ProgressStyle::with_template(
            "{msg} [{bar:40}] {bytes}/{total_bytes} ({bytes_per_sec}, eta {eta})",
        )
        .expect("static template is valid")
        .progress_chars("=> "),
    );
    bar.set_message(message);
    bar
}

/// An [`AsyncRead`] adapter that advances a [`ProgressBar`] as bytes are read.
pub struct ProgressReader<R> {
    inner: R,
    bar: ProgressBar,
}

impl<R> ProgressReader<R> {
    pub fn new(inner: R, bar: ProgressBar) -> Self {
        Self { inner, bar }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for ProgressReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            self.bar.inc((buf.filled().len() - before) as u64);
        }
        poll
    }
}

/// An [`AsyncWrite`] adapter that advances a [`ProgressBar`] as bytes are written.
pub struct ProgressWriter<W> {
    inner: W,
    bar: ProgressBar,
}

impl<W> ProgressWriter<W> {
    pub fn new(inner: W, bar: ProgressBar) -> Self {
        Self { inner, bar }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for ProgressWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(written)) = &poll {
            self.bar.inc(*written as u64);
        }
        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn reader_counts_bytes_across_reads_without_counting_eof() {
        let bar = ProgressBar::hidden();
        let mut reader = ProgressReader::new(&b"upload data"[..], bar.clone());
        let mut prefix = [0; 3];
        reader.read_exact(&mut prefix).await.unwrap();
        assert_eq!(&prefix, b"upl");
        assert_eq!(bar.position(), 3);
        let mut remaining = Vec::new();
        reader.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b"oad data");
        assert_eq!(bar.position(), 11);
        assert_eq!(reader.read(&mut prefix).await.unwrap(), 0);
        assert_eq!(bar.position(), 11);
    }

    #[tokio::test]
    async fn reader_counts_bytes_when_transfer_exceeds_buffer_capacity() {
        let bar = ProgressBar::hidden();
        let (source, mut sink) = tokio::io::duplex(2);
        let task = tokio::spawn(async move {
            sink.write_all(b"upload data").await.unwrap();
        });
        let mut reader = ProgressReader::new(source, bar.clone());
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await.unwrap();
        task.await.unwrap();
        assert_eq!(data, b"upload data");
        assert_eq!(bar.position(), data.len() as u64);
    }
}
