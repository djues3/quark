//! Independent scan acquisition. Nominal block bytes remain local; preceding
//! bytes, CSV headers, and suffix ranges also read directly from local replicas
//! when present, falling back to remote block reads otherwise.
use super::storage::{CachedSourceMetadata, SharedStorage};
use anyhow::{Context, ensure};
use bytes::{Bytes, BytesMut};
use opendal::Operator;
use quark_compute::{
    exec::source::BatchSource,
    input::{FormatFramer, Framing, Partition, structured::StructuredFormat, text::TextFormat},
    physical::CsvScanProjection,
};
use quark_plan::{LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleInput};
use std::{future::Future, num::NonZero, ops::Range, sync::Arc, time::Instant};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;

const EXTENSION_SIZE: u64 = 64 * 1024;
const MAX_CONCURRENT_SHUFFLE_READS: usize = 16;

fn source_plan(plan: &LogicalPlan) -> anyhow::Result<&LogicalPlan> {
    match plan {
        LogicalPlan::TextFile { .. } | LogicalPlan::JsonLines { .. } | LogicalPlan::Csv { .. } => {
            Ok(plan)
        }
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => source_plan(input),
        _ => anyhow::bail!("Unsupported scan source"),
    }
}

async fn read_local_block_range(
    fs: &Operator,
    block_uuid_str: &str,
    local_range: Range<u64>,
) -> anyhow::Result<opendal::Buffer> {
    let expected = local_range.end - local_range.start;
    let reader = fs.reader(block_uuid_str).await?;
    let buffer = reader.read(local_range).await?;
    ensure!(
        buffer.len() as u64 == expected,
        "Local block {block_uuid_str} returned {} bytes, expected {expected}",
        buffer.len()
    );
    Ok(buffer)
}

pub(super) async fn read_source_range_with_fallback<F, Fut>(
    fs: &Operator,
    worker_id: u64,
    metadata: &CachedSourceMetadata,
    range: Range<u64>,
    mut remote_read: F,
) -> anyhow::Result<Vec<u8>>
where
    F: FnMut(Range<u64>) -> Fut,
    Fut: Future<Output = anyhow::Result<Vec<u8>>>,
{
    ensure!(
        range.start <= range.end,
        "Invalid source range {}..{}",
        range.start,
        range.end
    );
    let file_size = metadata.offsets.file_end();
    ensure!(
        range.end <= file_size,
        "Source range {}..{} exceeds file size {file_size}",
        range.start,
        range.end
    );
    if range.is_empty() {
        return Ok(Vec::new());
    }

    let expected_len = usize::try_from(range.end - range.start)
        .context("Source range length exceeds addressable memory")?;
    let mut out = Vec::with_capacity(expected_len);

    let covered = metadata
        .offsets
        .cover(range.clone())
        .context("Source range is not covered by file blocks")?;

    for (block_index, local_range) in covered {
        let block = &metadata.response.blocks[block_index];
        let block_file_range = metadata
            .offsets
            .block_range(block_index)
            .context("Covered block missing from offset index")?;
        let sub_start = block_file_range.start + local_range.start;
        let sub_end = block_file_range.start + local_range.end;
        let expected_slice_len = local_range.end - local_range.start;

        let is_local = block.workers.iter().any(|worker| worker.id == worker_id);
        if is_local && let Some(block_id) = block.block_id {
            let block_uuid_str = block_id.to_uuid().to_string();
            match read_local_block_range(fs, &block_uuid_str, local_range).await {
                Ok(buffer) => {
                    debug!(
                        block_id = %block_uuid_str,
                        range_start = sub_start,
                        range_end = sub_end,
                        "Read source range slice from local block replica"
                    );
                    for chunk in buffer {
                        out.extend_from_slice(chunk.as_ref());
                    }
                    continue;
                }
                Err(error) => {
                    warn!(
                        block_id = %block_uuid_str,
                        range_start = sub_start,
                        range_end = sub_end,
                        %error,
                        "Local replica range read failed; falling back to remote read"
                    );
                }
            }
        } else {
            debug!(
                block_index,
                range_start = sub_start,
                range_end = sub_end,
                "Source block not held locally; reading range remotely"
            );
        }

        let remote_bytes = remote_read(sub_start..sub_end).await?;
        ensure!(
            remote_bytes.len() as u64 == expected_slice_len,
            "Remote range read {sub_start}..{sub_end} returned {} bytes, expected {expected_slice_len}",
            remote_bytes.len()
        );
        out.extend_from_slice(&remote_bytes);
    }

    Ok(out)
}

async fn read_source_range(
    fs: &Operator,
    storage: &SharedStorage,
    source_path: &str,
    metadata: &CachedSourceMetadata,
    range: Range<u64>,
) -> anyhow::Result<Vec<u8>> {
    read_source_range_with_fallback(
        fs,
        storage.worker_id(),
        metadata,
        range,
        |sub_range| async move {
            let mut reader = storage.reader().await?;
            Ok(reader
                .read_range_to_bytes_with_blocks(source_path, &metadata.response, sub_range)
                .await?)
        },
    )
    .await
}

#[instrument(name = "analysis_scan_input", skip_all, fields(
    block_id = tracing::field::Empty, source_path = tracing::field::Empty,
))]
pub(super) async fn scan(
    fs: &Operator,
    storage: &SharedStorage,
    task: &PhysicalTaskPlan,
    projection: Option<&CsvScanProjection>,
    cancel: &CancellationToken,
) -> anyhow::Result<Box<dyn BatchSource>> {
    let (logical, source) = match &task.kind {
        PhysicalTaskKind::ScanWrite { input, source, .. }
        | PhysicalTaskKind::PartialAggregate { input, source, .. }
        | PhysicalTaskKind::PartialLimit { input, source, .. } => (input, source),
        _ => anyhow::bail!("Expected a scan task"),
    };
    tracing::Span::current().record("block_id", &source.block_id);
    tracing::Span::current().record("source_path", &source.source_path);
    let started = Instant::now();
    let logical_source = source_plan(logical)?.clone();
    let metadata = storage
        .scan_source_metadata(&task.job_id, &source.source_path, cancel)
        .await?;
    let index = source.partition_index as usize;
    let block = metadata
        .response
        .blocks
        .get(index)
        .context("Source partition no longer exists")?;
    let block_id = Uuid::parse_str(&source.block_id)?;
    ensure!(
        block.block_id == Some(quark_core::proto::BlockId::from_uuid(block_id)),
        "Source block changed after planning"
    );
    let block_range = metadata
        .offsets
        .block_range(index)
        .context("Source partition no longer exists")?;
    let start = block_range.start;
    let end = block_range.end;
    let file_size = metadata.offsets.file_end();
    // Header lookup is independent of source partition ownership. It can span
    // multiple blocks, and is coalesced per (job_id, source_path) on this worker.
    let header = if matches!(&logical_source, LogicalPlan::Csv { options, .. } if options.has_header)
    {
        storage
            .scan_csv_header(&task.job_id, &source.source_path, cancel, || async {
                let mut header = Vec::new();
                loop {
                    if let Some(end) =
                        StructuredFormat::csv_header_end(&header, header.len() as u64 == file_size)
                    {
                        header.truncate(end);
                        return Ok(Bytes::from(header));
                    }
                    let start = header.len() as u64;
                    let end = start.saturating_add(EXTENSION_SIZE).min(file_size);
                    header.extend(
                        read_source_range(fs, storage, &source.source_path, &metadata, start..end)
                            .await?,
                    );
                }
            })
            .await?
    } else {
        Bytes::new()
    };
    let header_bytes = header.len();
    let size = NonZero::new(8192).unwrap();
    let format: Box<dyn FormatFramer> = match logical_source {
        LogicalPlan::TextFile { .. } => Box::new(TextFormat::new(size)),
        LogicalPlan::JsonLines { schema, .. } => Box::new(StructuredFormat::json_lines(
            quark_compute::schema::to_arrow_schema(&schema),
            size,
        )),
        LogicalPlan::Csv {
            schema, options, ..
        } => Box::new(StructuredFormat::csv_projected(
            quark_compute::schema::to_arrow_schema(projection.map_or(&schema, |p| &p.schema)),
            projection.map_or_else(|| (0..schema.fields.len()).collect(), |p| p.columns.clone()),
            &options,
            &header,
            size,
        )?),
        _ => unreachable!("source_plan returns only sources"),
    };
    let prefix = u64::from(start > 0);
    let data_start = start - prefix;
    let extra_reserve = if end < file_size {
        EXTENSION_SIZE as usize
    } else {
        0
    };
    let mut buf = BytesMut::with_capacity(
        (prefix as usize)
            .saturating_add(block.size as usize)
            .saturating_add(extra_reserve),
    );
    if prefix > 0 {
        let prefix_bytes = read_source_range(
            fs,
            storage,
            &source.source_path,
            &metadata,
            data_start..start,
        )
        .await?;
        buf.extend_from_slice(&prefix_bytes);
    }
    let local = fs
        .read(&block_id.to_string())
        .await
        .context("Failed to read local analysis block")?;
    ensure!(
        local.len() as u64 == block.size,
        "Local analysis block size differs from file metadata"
    );
    for chunk in local {
        buf.extend_from_slice(chunk.as_ref());
    }
    let nominal_start = prefix as usize;
    let nominal_end = buf.len();
    let mut read_end = end;
    let mut extension_reads = 0;
    loop {
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled during scan acquisition"
        );
        let partition = Partition::new(
            buf.freeze(),
            data_start,
            std::range::Range {
                start: nominal_start,
                end: nominal_end,
            },
            file_size,
        );
        match format.frame(&partition)? {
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
                let suffix = read_source_range(
                    fs,
                    storage,
                    &source.source_path,
                    &metadata,
                    read_end..next_end,
                )
                .await?;
                buf = partition
                    .into_data()
                    .try_into_mut()
                    .unwrap_or_else(|b| BytesMut::from(b.as_ref()));
                buf.extend_from_slice(&suffix);
                read_end = next_end;
                extension_reads += 1;
            }
        }
    }
}

#[instrument(name = "analysis_shuffle_input", skip_all, fields(artifacts = inputs.len()))]
pub(super) async fn shuffle(
    storage: &SharedStorage,
    inputs: &[ShuffleInput],
    cancel: &CancellationToken,
) -> anyhow::Result<Vec<Bytes>> {
    let started = Instant::now();
    for input in inputs {
        ensure!(
            input.format == quark_plan::BATCH_SHUFFLE_FORMAT,
            "Unsupported shuffle format {} for batch execution",
            input.format
        );
    }
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    ensure!(
        !cancel.is_cancelled(),
        "Task cancelled during shuffle input"
    );

    let mut total_bytes = 0u64;
    let mut inline_artifacts = 0usize;
    let mut ordered: Vec<Option<Bytes>> = vec![None; inputs.len()];
    let mut remote_indices = Vec::new();

    for (index, input) in inputs.iter().enumerate() {
        if let Some(inline_bytes) = &input.inline_data {
            ensure!(
                inline_bytes.len() as u64 == input.size_bytes,
                "Inline shuffle artifact {} has incorrect size",
                input.path
            );
            total_bytes = total_bytes.saturating_add(inline_bytes.len() as u64);
            inline_artifacts += 1;
            ordered[index] = Some(Bytes::from(inline_bytes.clone()));
        } else {
            remote_indices.push(index);
        }
    }

    if !remote_indices.is_empty() {
        let base_reader = storage.reader().await?;
        let concurrency = Arc::new(Semaphore::new(MAX_CONCURRENT_SHUFFLE_READS));
        let mut join_set = JoinSet::new();
        for index in remote_indices {
            let input = &inputs[index];
            let mut reader = base_reader.clone();
            let path = input.path.clone();
            let expected_size = input.size_bytes;
            let concurrency = concurrency.clone();
            let cancel = cancel.clone();
            join_set.spawn(async move {
                let _permit = tokio::select! {
                    _ = cancel.cancelled() => anyhow::bail!("Task cancelled during shuffle download"),
                    permit = concurrency.acquire_owned() => permit.context("shuffle read semaphore closed")?,
                };
                let download_started = Instant::now();
                let bytes = reader.read_to_bytes(&path).await?;
                ensure!(
                    bytes.len() as u64 == expected_size,
                    "Shuffle artifact {path} has incorrect size"
                );
                debug!(
                    path = %path,
                    bytes = bytes.len(),
                    elapsed_ms = download_started.elapsed().as_secs_f64() * 1000.0,
                    "Analysis shuffle artifact downloaded"
                );
                Ok::<_, anyhow::Error>((index, Bytes::from(bytes)))
            });
        }

        while let Some(res) = join_set.join_next().await {
            let (index, bytes) = res.context("shuffle download task panicked")??;
            total_bytes = total_bytes.saturating_add(bytes.len() as u64);
            ordered[index] = Some(bytes);
        }
    }

    let artifacts: Vec<Bytes> = ordered
        .into_iter()
        .map(|item| item.expect("all shuffle download indices populated"))
        .collect();

    info!(
        bytes = total_bytes,
        inline_artifacts,
        remote_artifacts = inputs.len() - inline_artifacts,
        elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        "Analysis shuffle input acquired"
    );
    Ok(artifacts)
}
