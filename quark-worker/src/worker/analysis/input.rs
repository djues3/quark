//! Independent scan acquisition. Nominal block bytes remain local; only the
//! preceding byte and necessary suffix ranges are downloaded from the file.
use super::{execution::run_blocking, storage};
use anyhow::{Context, ensure};
use bytes::Bytes;
use opendal::Operator;
use quark_compute::{
    exec::source::BatchSource,
    input::{FormatFramer, Framing, Partition, structured::StructuredFormat, text::TextFormat},
    physical::CsvScanProjection,
};
use quark_plan::{LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleInput};
use std::{num::NonZero, sync::Arc, time::Instant};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument};
use uuid::Uuid;

const EXTENSION_SIZE: u64 = 64 * 1024;

fn source_plan(plan: &LogicalPlan) -> anyhow::Result<&LogicalPlan> {
    match plan {
        LogicalPlan::TextFile { .. } | LogicalPlan::JsonLines { .. } | LogicalPlan::Csv { .. } => {
            Ok(plan)
        }
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. } => source_plan(input),
        _ => anyhow::bail!("Unsupported scan source"),
    }
}

#[instrument(name = "analysis_scan_input", skip_all, fields(
    block_id = tracing::field::Empty, source_path = tracing::field::Empty,
))]
pub(super) async fn scan(
    fs: &Operator,
    addr: &str,
    worker: u64,
    task: &PhysicalTaskPlan,
    projection: Option<&CsvScanProjection>,
    permits: &Arc<Semaphore>,
    cancel: &CancellationToken,
) -> anyhow::Result<Box<dyn BatchSource>> {
    let (logical, source) = match &task.kind {
        PhysicalTaskKind::ScanWrite { input, source, .. }
        | PhysicalTaskKind::PartialAggregate { input, source, .. } => (input, source),
        _ => anyhow::bail!("Expected a scan task"),
    };
    tracing::Span::current().record("block_id", &source.block_id);
    tracing::Span::current().record("source_path", &source.source_path);
    let started = Instant::now();
    let logical_source = source_plan(logical)?.clone();
    let mut reader = storage::reader(addr, worker).await?;
    // Upload completion can precede the heartbeat publishing finalized sizes.
    // Zero sizes cannot define file offsets; wait boundedly, without a compute
    // permit, instead of treating provisional registry metadata as EOF.
    let mut coordinator = reader.coordinator().clone();
    let mut metadata = coordinator.get_file_blocks(&source.source_path).await?;
    for _ in 0..50 {
        if metadata.blocks.iter().all(|block| block.size > 0) {
            break;
        }
        tokio::select! {
            _ = cancel.cancelled() => anyhow::bail!("Task cancelled while awaiting block sizes"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
        }
        metadata = coordinator.get_file_blocks(&source.source_path).await?;
    }
    ensure!(
        metadata.blocks.iter().all(|block| block.size > 0),
        "Finalized source block sizes were not published"
    );
    let index = source.partition_index as usize;
    let block = metadata
        .blocks
        .get(index)
        .context("Source partition no longer exists")?;
    let block_id = Uuid::parse_str(&source.block_id)?;
    ensure!(
        block.block_id == Some(quark_core::proto::BlockId::from_uuid(block_id)),
        "Source block changed after planning"
    );
    let start = metadata.blocks[..index]
        .iter()
        .try_fold(0u64, |offset, b| {
            offset.checked_add(b.size).context("File offset overflow")
        })?;
    let file_size = metadata.blocks.iter().try_fold(0u64, |offset, b| {
        offset.checked_add(b.size).context("File size overflow")
    })?;
    // Header lookup is independent of source partition ownership. It can span
    // multiple blocks, and no worker waits for another scan's header context.
    let mut header = Vec::new();
    if matches!(&logical_source, LogicalPlan::Csv { options, .. } if options.has_header) {
        loop {
            ensure!(
                !cancel.is_cancelled(),
                "Task cancelled while reading CSV header"
            );
            if let Some(end) =
                StructuredFormat::csv_header_end(&header, header.len() as u64 == file_size)
            {
                header.truncate(end);
                break;
            }
            let start = header.len() as u64;
            let end = start.saturating_add(EXTENSION_SIZE).min(file_size);
            header.extend(
                reader
                    .read_range_to_bytes(&source.source_path, start..end)
                    .await?,
            );
        }
    }
    let header_bytes = header.len();
    let projection = projection.cloned();
    let format: Arc<dyn FormatFramer> = run_blocking(permits, cancel, move || {
        let size = NonZero::new(2048).unwrap();
        let format: Arc<dyn FormatFramer> = match logical_source {
            LogicalPlan::TextFile { .. } => Arc::new(TextFormat::new(size)),
            LogicalPlan::JsonLines { schema, .. } => Arc::new(StructuredFormat::json_lines(
                quark_compute::schema::to_arrow_schema(&schema),
                size,
            )),
            LogicalPlan::Csv {
                schema, options, ..
            } => Arc::new(StructuredFormat::csv_projected(
                quark_compute::schema::to_arrow_schema(
                    projection.as_ref().map_or(&schema, |p| &p.schema),
                ),
                projection
                    .as_ref()
                    .map_or_else(|| (0..schema.fields.len()).collect(), |p| p.columns.clone()),
                &options,
                &header,
                size,
            )?),
            _ => unreachable!("source_plan returns only sources"),
        };
        Ok(format)
    })
    .await?;
    let end = start
        .checked_add(block.size)
        .context("Partition end overflow")?;
    let prefix = u64::from(start > 0);
    let data_start = start - prefix;
    let mut bytes = if prefix > 0 {
        reader
            .read_range_to_bytes(&source.source_path, data_start..start)
            .await?
    } else {
        Vec::new()
    };
    let local = fs
        .read(&block_id.to_string())
        .await
        .context("Failed to read local analysis block")?
        .to_vec();
    ensure!(
        local.len() as u64 == block.size,
        "Local analysis block size differs from file metadata"
    );
    bytes.extend(local);
    let nominal_start = prefix as usize;
    let nominal_end = bytes.len();
    let mut read_end = end;
    let mut extension_reads = 0;
    loop {
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled during scan acquisition"
        );
        let partition = Partition::new(
            Bytes::from(bytes),
            data_start,
            std::range::Range {
                start: nominal_start,
                end: nominal_end,
            },
            file_size,
        );
        let retry = partition.clone();
        let format = format.clone();
        let framed = run_blocking(permits, cancel, move || Ok(format.frame(&partition)?)).await?;
        match framed {
            Framing::Complete(source) => {
                info!(
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    local_bytes = block.size,
                    prefix_bytes = prefix,
                    header_bytes,
                    extension_bytes = read_end - end,
                    extension_reads,
                    "Analysis scan input acquired and framed"
                );
                return Ok(source);
            }
            Framing::NeedsMoreData(_) => {
                ensure!(read_end < file_size, "Framer requested data beyond EOF");
                let next_end = read_end.saturating_add(EXTENSION_SIZE).min(file_size);
                debug!(
                    range_start = read_end,
                    range_end = next_end,
                    "Extending analysis partition to complete a record"
                );
                let suffix = reader
                    .read_range_to_bytes(&source.source_path, read_end..next_end)
                    .await?;
                bytes = retry.data().to_vec();
                bytes.extend(suffix);
                read_end = next_end;
                extension_reads += 1;
            }
        }
    }
}

#[instrument(name = "analysis_shuffle_input", skip_all, fields(artifacts = inputs.len()))]
pub(super) async fn shuffle(
    addr: &str,
    worker: u64,
    inputs: &[ShuffleInput],
) -> anyhow::Result<Vec<Bytes>> {
    let started = Instant::now();
    let mut total_bytes = 0u64;
    let mut reader = storage::reader(addr, worker).await?;
    let mut artifacts = Vec::with_capacity(inputs.len());
    for input in inputs {
        let download_started = Instant::now();
        ensure!(
            input.format == quark_plan::BATCH_SHUFFLE_FORMAT,
            "Unsupported shuffle format {} for batch execution",
            input.format
        );
        let bytes = reader.read_to_bytes(&input.path).await?;
        ensure!(
            bytes.len() as u64 == input.size_bytes,
            "Shuffle artifact {} has incorrect size",
            input.path
        );
        total_bytes = total_bytes.saturating_add(bytes.len() as u64);
        debug!(path = %input.path, bytes = bytes.len(),
            elapsed_ms = download_started.elapsed().as_secs_f64() * 1000.0,
            "Analysis shuffle artifact downloaded");
        artifacts.push(Bytes::from(bytes));
    }
    info!(
        bytes = total_bytes,
        elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        "Analysis shuffle input acquired"
    );
    Ok(artifacts)
}
