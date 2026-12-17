//! Independent scan acquisition. Nominal block bytes remain local; preceding
//! bytes, CSV headers, suffix ranges, and shuffle artifacts are read through the
//! layered Quark OpenDAL operator (`LocalBlockLayer`), serving local replicas
//! directly from `local_fs` and falling back to remote block reads otherwise.
use super::storage::{SharedStorage, opendal_path};
use anyhow::{Context, ensure};
use bytes::{Bytes, BytesMut};
use quark_compute::{
    exec::source::BatchSource,
    input::{
        FormatFramer, Framing, Partition,
        parquet::{
            ParquetBatchSource, SparseChunkReader, evaluate_parquet_row_filter,
            row_group_projected_byte_ranges, subtract_byte_ranges,
        },
        structured::StructuredFormat,
        text::TextFormat,
    },
    physical::ScanProjection,
};
use quark_plan::{LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleInput};
use std::{num::NonZero, ops::Range, time::Instant};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument};
use uuid::Uuid;

const EXTENSION_SIZE: u64 = 64 * 1024;
const PARQUET_BATCH_SIZE: usize = 8192;

#[derive(Default)]
pub(super) struct ScanStats {
    pub rows: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub direct_local_bytes: u64,
    pub filter_compute_time_us: u64,
}

async fn fetch_parquet_ranges(
    qfs: &opendal::Operator,
    source_key: &str,
    ranges: &[Range<u64>],
    cancel: &CancellationToken,
) -> anyhow::Result<(Vec<(u64, Bytes)>, u64)> {
    let mut chunks = Vec::with_capacity(ranges.len());
    let mut fetched_bytes = 0u64;
    for range in ranges {
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled during Parquet scan acquisition"
        );
        let bytes = qfs
            .read_with(source_key)
            .range(range.clone())
            .await?
            .to_bytes();
        let expected = range.end - range.start;
        ensure!(
            bytes.len() as u64 == expected,
            "Parquet range {range:?} returned {} bytes, expected {expected}",
            bytes.len()
        );
        fetched_bytes = fetched_bytes.saturating_add(bytes.len() as u64);
        chunks.push((range.start, bytes));
    }
    Ok((chunks, fetched_bytes))
}

fn source_plan(plan: &LogicalPlan) -> anyhow::Result<&LogicalPlan> {
    match plan {
        LogicalPlan::TextFile { .. }
        | LogicalPlan::JsonLines { .. }
        | LogicalPlan::Csv { .. }
        | LogicalPlan::Parquet { .. } => Ok(plan),
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => source_plan(input),
        _ => anyhow::bail!("Unsupported scan source"),
    }
}

#[instrument(name = "analysis_scan_input", skip_all, fields(
    block_id = tracing::field::Empty, source_path = tracing::field::Empty,
))]
pub(super) async fn scan(
    stats: &mut ScanStats,
    storage: &SharedStorage,
    task: &PhysicalTaskPlan,
    projection: Option<&ScanProjection>,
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
    let qfs = storage.qfs().await?;
    let source_key = opendal_path(&source.source_path);
    let file_size = metadata.offsets.file_end();
    if let LogicalPlan::Parquet { schema, .. } = logical_source {
        let row_group_index = source
            .row_group_index
            .context("Parquet scan task missing row_group_index")?;
        let arrow_metadata = storage
            .scan_parquet_metadata(&task.job_id, &source.source_path, file_size, cancel)
            .await?;
        let total_rg_rows = arrow_metadata
            .metadata()
            .row_group(row_group_index)
            .num_rows();
        // Count candidates before pushed filters, even for metadata-only COUNT(*).
        stats.rows.store(
            total_rg_rows.try_into()?,
            std::sync::atomic::Ordering::Relaxed,
        );
        // `prepare_scan` already pruned `LogicalPlan::Parquet.schema` in-place to the
        // exact required output columns (including an empty schema for `COUNT(*)`).
        let col_names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        let projected_columns = col_names.len();

        if let Some(proj) = projection.filter(|p| !p.pushed_filters.is_empty()) {
            // Phase A: fetch only filter columns and evaluate pushed conjuncts into a RowSelection.
            let filter_col_names: Vec<&str> = proj
                .filter_schema
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect();
            let filter_ranges = row_group_projected_byte_ranges(
                arrow_metadata.metadata(),
                row_group_index,
                &filter_col_names,
            )?;
            let (mut chunks, filter_fetched_bytes) =
                fetch_parquet_ranges(&qfs, source_key, &filter_ranges, cancel).await?;
            let filter_reader = SparseChunkReader::try_new(file_size, chunks.clone())?;

            ensure!(
                !cancel.is_cancelled(),
                "Task cancelled before Parquet row filter evaluation"
            );
            let eval_reader = filter_reader.clone();
            let eval_metadata = arrow_metadata.clone();
            let eval_filter_schema = proj.filter_schema.clone();
            let eval_pushed_filters = proj.pushed_filters.clone();
            let span = tracing::Span::current();
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            let (selection, filter_compute_time_us) = tokio::task::spawn_blocking(move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    span.in_scope(|| {
                        let started = Instant::now();
                        let selection = evaluate_parquet_row_filter(
                            eval_reader,
                            eval_metadata,
                            row_group_index,
                            &eval_filter_schema,
                            &eval_pushed_filters,
                            PARQUET_BATCH_SIZE,
                        )?;
                        Ok::<_, anyhow::Error>((selection, started.elapsed().as_micros() as u64))
                    })
                })
            })
            .await
            .context("Parquet row filter evaluation task panicked")??;
            stats.filter_compute_time_us = stats
                .filter_compute_time_us
                .saturating_add(filter_compute_time_us);

            let selected_rows = selection.row_count();
            if !selection.selects_any() || schema.fields.is_empty() {
                let batch_source = ParquetBatchSource::try_new_with_selection(
                    filter_reader,
                    arrow_metadata,
                    row_group_index,
                    schema,
                    PARQUET_BATCH_SIZE,
                    Some(selection),
                )?;
                info!(
                    row_group_index,
                    projected_columns,
                    filter_columns = filter_col_names.len(),
                    filter_fetched_ranges = filter_ranges.len(),
                    filter_fetched_bytes,
                    payload_fetched_ranges = 0usize,
                    payload_fetched_bytes = 0u64,
                    selected_rows,
                    total_rg_rows,
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    "Parquet scan input acquired"
                );
                return Ok(Box::new(batch_source));
            }

            // Phase B: fetch only payload column byte ranges not already loaded in Phase A.
            let needed_payload_ranges = row_group_projected_byte_ranges(
                arrow_metadata.metadata(),
                row_group_index,
                &col_names,
            )?;
            let payload_ranges = subtract_byte_ranges(needed_payload_ranges, &filter_ranges);
            let (payload_chunks, payload_fetched_bytes) =
                fetch_parquet_ranges(&qfs, source_key, &payload_ranges, cancel).await?;
            chunks.extend(payload_chunks);
            let reader = SparseChunkReader::try_new(file_size, chunks)?;
            let batch_source = ParquetBatchSource::try_new_with_selection(
                reader,
                arrow_metadata,
                row_group_index,
                schema,
                PARQUET_BATCH_SIZE,
                Some(selection),
            )?;
            info!(
                row_group_index,
                projected_columns,
                filter_columns = filter_col_names.len(),
                filter_fetched_ranges = filter_ranges.len(),
                filter_fetched_bytes,
                payload_fetched_ranges = payload_ranges.len(),
                payload_fetched_bytes,
                selected_rows,
                total_rg_rows,
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                "Parquet scan input acquired"
            );
            return Ok(Box::new(batch_source));
        }

        let ranges = row_group_projected_byte_ranges(
            arrow_metadata.metadata(),
            row_group_index,
            &col_names,
        )?;
        let (chunks, fetched_bytes) =
            fetch_parquet_ranges(&qfs, source_key, &ranges, cancel).await?;
        let reader = SparseChunkReader::try_new(file_size, chunks)?;
        let batch_source = ParquetBatchSource::try_new(
            reader,
            arrow_metadata,
            row_group_index,
            schema,
            PARQUET_BATCH_SIZE,
        )?;
        info!(
            row_group_index,
            projected_columns,
            fetched_ranges = ranges.len(),
            fetched_bytes,
            total_rg_rows,
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "Parquet scan input acquired"
        );
        return Ok(Box::new(batch_source));
    }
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
                    let range_buf = qfs.read_with(source_key).range(start..end).await?;
                    for chunk in range_buf {
                        header.extend_from_slice(chunk.as_ref());
                    }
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
        LogicalPlan::Parquet { .. } => {
            unreachable!("Parquet sources are handled above")
        }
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
        let prefix_bytes = qfs.read_with(source_key).range(data_start..start).await?;
        for chunk in prefix_bytes {
            buf.extend_from_slice(chunk.as_ref());
        }
    }
    let local = storage
        .local_fs()
        .read(&block_id.to_string())
        .await
        .context("Failed to read local analysis block")?;
    ensure!(
        local.len() as u64 == block.size,
        "Local analysis block size differs from file metadata"
    );
    stats.direct_local_bytes = block.size;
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
                return Ok(Box::new(quark_compute::exec::source::CountingSource {
                    inner: source,
                    rows: stats.rows.clone(),
                }));
            }
            Framing::NeedsMoreData(_) => {
                ensure!(read_end < file_size, "Framer requested data beyond EOF");
                let next_end = read_end.saturating_add(EXTENSION_SIZE).min(file_size);
                debug!(
                    range_start = read_end,
                    range_end = next_end,
                    "Extending analysis partition to complete a record"
                );
                let suffix = qfs.read_with(source_key).range(read_end..next_end).await?;
                buf = partition
                    .into_data()
                    .try_into_mut()
                    .unwrap_or_else(|b| BytesMut::from(b.as_ref()));
                for chunk in suffix {
                    buf.extend_from_slice(chunk.as_ref());
                }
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
        let base_qfs = storage.qfs().await?;
        let concurrency = storage.download_permits();
        let mut join_set = JoinSet::new();
        for index in remote_indices {
            let input = &inputs[index];
            let qfs = base_qfs.clone();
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
                let bytes = qfs.read(opendal_path(&path)).await?.to_bytes();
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
                Ok::<_, anyhow::Error>((index, bytes))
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

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::Compression;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
    use quark_compute::physical::prepare_scan;
    use quark_plan::{
        DataType, Field, LogicalPlan, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan, Schema,
        ShuffleSpec, Sink, SourcePartition, col, count,
    };
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field as TracingField, Visit};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    #[derive(Default)]
    struct FieldRecorder(HashMap<String, u64>);

    impl Visit for FieldRecorder {
        fn record_u64(&mut self, field: &TracingField, value: u64) {
            self.0.insert(field.name().to_string(), value);
        }
        fn record_i64(&mut self, field: &TracingField, value: i64) {
            if let Ok(v) = u64::try_from(value) {
                self.0.insert(field.name().to_string(), v);
            }
        }
        fn record_debug(&mut self, _field: &TracingField, _value: &dyn std::fmt::Debug) {}
    }

    struct CaptureEvents(Arc<Mutex<Vec<HashMap<String, u64>>>>);

    impl<S> Layer<S> for CaptureEvents
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            let mut rec = FieldRecorder::default();
            event.record(&mut rec);
            if rec.0.contains_key("filter_fetched_bytes") {
                self.0.lock().unwrap().push(rec.0);
            }
        }
    }

    fn build_wide_two_rg_parquet() -> Vec<u8> {
        // 2 filter columns + 16 large uncompressed payload columns (>128 KiB per RG)
        // so payload columns are separated from filter columns by well over 64 KiB.
        let mut msg = String::from(
            "message schema {\n  REQUIRED INT64 adv_engine_id;\n  REQUIRED BYTE_ARRAY url (UTF8);\n",
        );
        for i in 0..16 {
            msg.push_str(&format!("  REQUIRED BYTE_ARRAY payload_{i:02} (UTF8);\n"));
        }
        msg.push('}');
        let schema = Arc::new(parse_message_type(&msg).unwrap());
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .build(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();

        // RG 0: 10 rows, none contain "google", 4 have adv_engine_id != 0.
        // RG 1: 10 rows, 2 contain "google", 5 have adv_engine_id != 0.
        for rg in 0..2 {
            let mut rg_writer = writer.next_row_group().unwrap();
            let adv_vals: Vec<i64> = (0..10)
                .map(|r| {
                    if rg == 0 {
                        i64::from(r < 4)
                    } else {
                        i64::from(r % 2 == 0)
                    }
                })
                .collect();
            let urls: Vec<ByteArray> = (0..10)
                .map(|r| {
                    let s = if rg == 1 && (r == 2 || r == 7) {
                        format!("https://www.google.com/search?q={r}")
                    } else {
                        format!("https://example.org/page/{rg}/{r}")
                    };
                    ByteArray::from(s.as_str())
                })
                .collect();

            {
                let mut col_writer = rg_writer.next_column().unwrap().unwrap();
                match col_writer.untyped() {
                    ColumnWriter::Int64ColumnWriter(w) => {
                        w.write_batch(&adv_vals, None, None).unwrap();
                    }
                    _ => unreachable!(),
                }
                col_writer.close().unwrap();
            }
            {
                let mut col_writer = rg_writer.next_column().unwrap().unwrap();
                match col_writer.untyped() {
                    ColumnWriter::ByteArrayColumnWriter(w) => {
                        w.write_batch(&urls, None, None).unwrap();
                    }
                    _ => unreachable!(),
                }
                col_writer.close().unwrap();
            }
            for i in 0..16 {
                let mut col_writer = rg_writer.next_column().unwrap().unwrap();
                let vals: Vec<ByteArray> = (0..10)
                    .map(|r| {
                        let s = format!("rg{rg}-c{i:02}-r{r}-{}", "X".repeat(1024));
                        ByteArray::from(s.as_str())
                    })
                    .collect();
                match col_writer.untyped() {
                    ColumnWriter::ByteArrayColumnWriter(w) => {
                        w.write_batch(&vals, None, None).unwrap();
                    }
                    _ => unreachable!(),
                }
                col_writer.close().unwrap();
            }
            rg_writer.close().unwrap();
        }
        writer.close().unwrap();
        buf
    }

    fn wide_quark_schema() -> Schema {
        let mut fields = vec![
            Field::new("adv_engine_id", DataType::Int64, false),
            Field::new("url", DataType::Utf8, false),
        ];
        for i in 0..16 {
            fields.push(Field::new(format!("payload_{i:02}"), DataType::Utf8, false));
        }
        Schema::new(fields).unwrap()
    }

    #[tokio::test]
    async fn parquet_two_phase_io_skips_payload_on_zero_match_and_filtered_count_star() {
        let temp = tempfile::TempDir::new().unwrap();
        let cluster = quark_test_support::Cluster::boot(temp.path(), 1)
            .await
            .unwrap();
        let mut client = cluster
            .connect(ClientIdentity::new_client(122))
            .await
            .unwrap();
        client.create_directory("/events").await.unwrap();

        let pq_bytes = build_wide_two_rg_parquet();
        let mut writer = BlockWriter::new(
            BlockWriterConfig::default()
                .with_coordinator(cluster.coordinator_uri.clone())
                .with_block_size(32 * 1024),
            ClientIdentity::new_client(123),
        )
        .await
        .unwrap();
        writer
            .upload_data(Bytes::from(pq_bytes), "/events/wide.parquet")
            .await
            .unwrap();

        let shared_storage = SharedStorage::new(
            cluster.nodes[0].id,
            cluster.nodes[0].operator.clone(),
            cluster.coordinator_uri.clone(),
        );
        let cancel = CancellationToken::new();

        let events = Arc::new(Mutex::new(Vec::new()));
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(CaptureEvents(events.clone())),
        );

        // 1. SELECT * WHERE url.contains("google") on RG 0 (0 matches):
        //    Phase A reads ONLY `url`, finds 0 matches, Phase B fetches 0 payload bytes!
        let mut rg0_select_star = PhysicalTaskPlan {
            job_id: "job-late-mat".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/events/wide.parquet".into(),
                        schema: wide_quark_schema(),
                    }),
                    predicate: col("url").contains("google"),
                },
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "/events/wide.parquet".into(),
                    block_id: "rg-0".into(),
                    is_last_block: false,
                    row_group_index: Some(0),
                },
            },
        };
        let proj0 = prepare_scan(&mut rg0_select_star).unwrap().unwrap();
        let src0 = scan(
            &mut Default::default(),
            &shared_storage,
            &rg0_select_star,
            Some(&proj0),
            &cancel,
        )
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
        let rows0: usize = src0.open().unwrap().map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(rows0, 0);

        // 2. SELECT * WHERE url.contains("google") on RG 1 (2 matches):
        //    Phase A reads `url`, Phase B reads remaining 17 payload columns.
        let mut rg1_select_star = PhysicalTaskPlan {
            job_id: "job-late-mat".into(),
            stage_id: 0,
            task_id: "t1".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/events/wide.parquet".into(),
                        schema: wide_quark_schema(),
                    }),
                    predicate: col("url").contains("google"),
                },
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: SourcePartition {
                    partition_index: 1,
                    source_path: "/events/wide.parquet".into(),
                    block_id: "rg-1".into(),
                    is_last_block: true,
                    row_group_index: Some(1),
                },
            },
        };
        let proj1 = prepare_scan(&mut rg1_select_star).unwrap().unwrap();
        let src1 = scan(
            &mut Default::default(),
            &shared_storage,
            &rg1_select_star,
            Some(&proj1),
            &cancel,
        )
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
        let rows1: usize = src1.open().unwrap().map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(rows1, 2);

        // 3. COUNT(*) WHERE adv_engine_id != 0 on RG 0 (4 matches):
        //    Phase A reads ONLY `adv_engine_id`, Phase B fetches 0 payload bytes!
        let mut rg0_count_star = PhysicalTaskPlan {
            job_id: "job-late-mat".into(),
            stage_id: 0,
            task_id: "t2".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/events/wide.parquet".into(),
                        schema: wide_quark_schema(),
                    }),
                    predicate: col("adv_engine_id").not_eq(0),
                },
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("n")],
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "/events/wide.parquet".into(),
                    block_id: "rg-0".into(),
                    is_last_block: false,
                    row_group_index: Some(0),
                },
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let proj2 = prepare_scan(&mut rg0_count_star).unwrap().unwrap();
        let src2 = scan(
            &mut Default::default(),
            &shared_storage,
            &rg0_count_star,
            Some(&proj2),
            &cancel,
        )
        .with_subscriber(dispatch)
        .await
        .unwrap();
        assert!(src2.schema().fields().is_empty());
        let rows2: usize = src2.open().unwrap().map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(rows2, 4);

        let recorded = events.lock().unwrap();
        assert_eq!(recorded.len(), 3);

        // RG 0 SELECT * (0 matches): filter fetched > 0, payload fetched == 0!
        assert!(recorded[0]["filter_fetched_bytes"] > 0);
        assert_eq!(recorded[0]["payload_fetched_bytes"], 0);
        assert_eq!(recorded[0]["selected_rows"], 0);
        assert_eq!(recorded[0]["total_rg_rows"], 10);

        // RG 1 SELECT * (2 matches): both filter and payload fetched > 0 (payload > 100 KiB).
        assert!(recorded[1]["filter_fetched_bytes"] > 0);
        assert!(recorded[1]["payload_fetched_bytes"] > 100_000);
        assert_eq!(recorded[1]["selected_rows"], 2);
        assert_eq!(recorded[1]["total_rg_rows"], 10);

        // RG 0 COUNT(*) WHERE adv_engine_id != 0 (4 matches): filter fetched > 0, payload fetched == 0!
        assert!(recorded[2]["filter_fetched_bytes"] > 0);
        assert_eq!(recorded[2]["payload_fetched_bytes"], 0);
        assert_eq!(recorded[2]["selected_rows"], 4);
        assert_eq!(recorded[2]["total_rg_rows"], 10);

        cluster.coordinator_server.abort();
    }
}
