//! Attribute reads to the future doing the scan, even with a shared operator.
use std::cell::Cell;

#[derive(Clone, Copy, Default, Debug)]
pub struct ReadMetrics {
    pub local_bytes: u64,
    pub remote_bytes: u64,
}

tokio::task_local! {
    static READS: Cell<ReadMetrics>;
}

/// Count delivered bytes in this future. Independently spawned tasks (such
/// as shuffle downloads) do not inherit the scope.
pub async fn measure_reads<T>(future: impl Future<Output = T>) -> (T, ReadMetrics) {
    READS
        .scope(Cell::default(), async {
            let result = future.await;
            (result, READS.with(Cell::get))
        })
        .await
}

pub(crate) fn record_local(len: usize) {
    let _ = READS.try_with(|reads| {
        let mut current = reads.get();
        current.local_bytes += len as u64;
        reads.set(current);
    });
}

pub(crate) fn record_remote(len: usize) {
    let _ = READS.try_with(|reads| {
        let mut current = reads.get();
        current.remote_bytes += len as u64;
        reads.set(current);
    });
}
