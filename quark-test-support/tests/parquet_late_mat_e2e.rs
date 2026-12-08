//! End-to-end tests for Parquet Late Materialization (`RowFilter` + two-phase I/O)
//! over wide multi-row-group Parquet datasets.
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use quark_client::prelude::*;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_compute::exec::source::BatchSource;
use quark_compute::input::parquet::{
    ParquetBatchSource, SparseChunkReader, evaluate_parquet_row_filter,
    row_group_projected_byte_ranges,
};
use quark_core::proto;
use quark_test_support::{Cluster, init_tracing, wait_for_terminal_job};
use tempfile::TempDir;

const PAYLOAD_COLS: usize = 20;

fn wide_arrow_schema() -> Arc<ArrowSchema> {
    let mut fields = vec![
        ArrowField::new("adv_engine_id", ArrowDataType::Int64, false),
        ArrowField::new("counter_id", ArrowDataType::Int64, true),
        ArrowField::new("event_date", ArrowDataType::Utf8, false),
        ArrowField::new("url", ArrowDataType::Utf8, true),
    ];
    for i in 0..PAYLOAD_COLS {
        fields.push(ArrowField::new(
            format!("payload_{i:02}"),
            ArrowDataType::Utf8,
            false,
        ));
    }
    Arc::new(ArrowSchema::new(fields))
}

fn wide_quark_schema() -> Schema {
    let mut fields = vec![
        Field::new("adv_engine_id", DataType::Int64, false),
        Field::new("counter_id", DataType::Int64, true),
        Field::new("event_date", DataType::Utf8, false),
        Field::new("url", DataType::Utf8, true),
    ];
    for i in 0..PAYLOAD_COLS {
        fields.push(Field::new(format!("payload_{i:02}"), DataType::Utf8, false));
    }
    Schema::new(fields).unwrap()
}

/// Builds a 4-row-group, 24-column wide dataset (with large string payloads)
/// alongside an exact CSV mirror for parity verification:
/// - RG 0 (12 rows): 0 rows match `url.contains("google")`, `counter_id` spans `[1, 100]`
///   (bracketing 62 without ever equaling 62), `adv_engine_id == 0` for all rows.
/// - RG 1 (12 rows): 3 rows match `url.contains("google")`, includes NULL `url` and NULL
///   `counter_id`, 6 rows have `adv_engine_id != 0`, 2 rows match full Q37 multi-conjunct.
/// - RG 2 (12 rows): 0 rows match `url.contains("google")`, `counter_id` spans `[10, 90]`
///   (never 62), all 12 rows have `adv_engine_id != 0`.
/// - RG 3 (12 rows): mixed matches, NULLs, and July 2013 boundary dates.
fn build_wide_dataset() -> (Vec<RecordBatch>, String) {
    let schema = wide_arrow_schema();
    let mut header = String::from("adv_engine_id,counter_id,event_date,url");
    for i in 0..PAYLOAD_COLS {
        header.push_str(&format!(",payload_{i:02}"));
    }
    header.push('\n');
    let mut csv = header;

    let rows_per_rg = 12usize;
    let mut batches = Vec::with_capacity(4);
    let pad = "P".repeat(256);

    for rg in 0..4usize {
        let mut adv_col = Vec::with_capacity(rows_per_rg);
        let mut cnt_col: Vec<Option<i64>> = Vec::with_capacity(rows_per_rg);
        let mut date_col = Vec::with_capacity(rows_per_rg);
        let mut url_col: Vec<Option<String>> = Vec::with_capacity(rows_per_rg);
        let mut payloads: Vec<Vec<String>> = (0..PAYLOAD_COLS)
            .map(|_| Vec::with_capacity(rows_per_rg))
            .collect();

        for r in 0..rows_per_rg {
            let (adv, cnt, date, url): (i64, Option<i64>, &str, Option<String>) = match rg {
                0 => {
                    // Bracketing counter_id [1..100] without 62; no google URLs; adv=0.
                    let c = if r % 2 == 0 {
                        1 + (r as i64) * 5
                    } else {
                        70 + (r as i64) * 3
                    };
                    (
                        0,
                        Some(c),
                        "2013-07-10",
                        Some(format!("https://example.org/rg0/{r}")),
                    )
                }
                1 => {
                    let adv = if r % 2 == 0 { (r as i64) + 1 } else { 0 };
                    let cnt = match r {
                        0 | 3 | 6 => Some(62),
                        4 => None,
                        _ => Some(15 + r as i64),
                    };
                    let date = match r {
                        0 => "2013-07-05",
                        3 => "2013-07-20",
                        6 => "2013-08-05",
                        _ => "2013-07-15",
                    };
                    let url = match r {
                        0 => Some("https://www.google.com/rg1/0".into()),
                        3 => Some("https://maps.google.com/rg1/3".into()),
                        6 => Some("https://news.google.com/rg1/6".into()),
                        5 => None,
                        7 => Some(String::new()),
                        _ => Some(format!("https://other.example/rg1/{r}")),
                    };
                    (adv, cnt, date, url)
                }
                2 => {
                    // All adv != 0, counter_id in [10, 90] skipping 62, no google URLs.
                    let c = if r < 6 {
                        10 + (r as i64) * 4
                    } else {
                        65 + (r as i64) * 2
                    };
                    (
                        (r as i64) + 2,
                        Some(c),
                        "2013-07-18",
                        Some(format!("https://cdn.example/rg2/{r}")),
                    )
                }
                3 => {
                    let adv = if r % 3 == 0 { 5 } else { 0 };
                    let cnt = match r {
                        1 | 2 | 8 | 9 => Some(62),
                        10 => None,
                        _ => Some(40 + r as i64),
                    };
                    let date = match r {
                        1 => "2013-06-30", // just before July
                        2 => "2013-07-01", // lower boundary inclusive
                        8 => "2013-07-31", // upper boundary inclusive
                        9 => "2013-08-01", // just after July
                        _ => "2013-07-12",
                    };
                    let url = match r {
                        1 => Some("https://google.com/june".into()),
                        2 => Some("https://google.com/july-start".into()),
                        8 => Some("https://google.com/july-end".into()),
                        9 => Some("https://google.com/august".into()),
                        11 => None,
                        _ => Some(format!("https://site.example/rg3/{r}")),
                    };
                    (adv, cnt, date, url)
                }
                _ => unreachable!(),
            };

            adv_col.push(adv);
            cnt_col.push(cnt);
            date_col.push(date.to_string());
            url_col.push(url.clone());

            let cnt_csv = cnt.map(|v| v.to_string()).unwrap_or_default();
            let url_csv = url.unwrap_or_default();
            csv.push_str(&format!("{adv},{cnt_csv},{date},{url_csv}"));

            for (p_idx, p_col) in payloads.iter_mut().enumerate() {
                let val = format!("rg{rg}-r{r:02}-c{p_idx:02}-{pad}");
                csv.push(',');
                csv.push_str(&val);
                p_col.push(val);
            }
            csv.push('\n');
        }

        let mut arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::with_capacity(4 + PAYLOAD_COLS);
        arrays.push(Arc::new(Int64Array::from(adv_col)));
        arrays.push(Arc::new(Int64Array::from(cnt_col)));
        arrays.push(Arc::new(StringArray::from(date_col)));
        arrays.push(Arc::new(StringArray::from(url_col)));
        for p_col in payloads {
            arrays.push(Arc::new(StringArray::from(p_col)));
        }
        batches.push(RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap());
    }

    (batches, csv)
}

fn write_parquet_uncompressed(batches: &[RecordBatch]) -> Vec<u8> {
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_max_row_group_row_count(Some(12))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, wide_arrow_schema(), Some(props)).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    buf
}

async fn upload_bytes(cluster: &Cluster, name: &str, data: &[u8], block_size: usize) {
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    for path in ["/events", "/out"] {
        if client.stat(path).await.is_err() {
            client.create_directory(path).await.unwrap();
        }
    }
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(block_size),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(Bytes::copy_from_slice(data), &format!("/events/{name}"))
        .await
        .unwrap();
}

async fn ensure_out_dir(cluster: &Cluster, out_name: &str) -> String {
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    let path = format!("/out/{out_name}");
    for dir in ["/out", &path] {
        if client.stat(dir).await.is_err() {
            client.create_directory(dir).await.unwrap();
        }
    }
    path
}

async fn context(cluster: &Cluster) -> QuarkContext {
    QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap()
}

async fn wait_success(cluster: &Cluster, job_id: &str) -> proto::GetAnalysisJobResponse {
    let state = wait_for_terminal_job(cluster, job_id).await.unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Succeeded as i32,
        "{state:?}"
    );
    state
}

async fn read_output_lines(cluster: &Cluster, out_dir: &str, sort: bool) -> Vec<String> {
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    let mut reader = BlockReader::new(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap();
    let mut entries = client.list_directory(out_dir).await.unwrap();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let mut lines = Vec::new();
    for entry in entries {
        let bytes = reader
            .read_to_bytes(&format!("{out_dir}/{}", entry.name))
            .await
            .unwrap();
        lines.extend(String::from_utf8(bytes).unwrap().lines().map(str::to_owned));
    }
    if sort {
        lines.sort();
    }
    lines
}

#[tokio::test]
async fn parquet_late_mat_wide_table_select_star_count_star_and_multi_conjunct_parity() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();

    let (batches, csv_data) = build_wide_dataset();
    let pq_bytes = write_parquet_uncompressed(&batches);

    // Use 32 KiB blocks so the wide Parquet file spans many Quark blocks across all 3 workers.
    upload_bytes(&cluster, "wide_hits.parquet", &pq_bytes, 32 * 1024).await;
    upload_bytes(&cluster, "wide_hits.csv", csv_data.as_bytes(), 32 * 1024).await;

    let ctx = context(&cluster).await;

    // 1. Q24 shape: `SELECT * WHERE url.contains("google")`
    //    RG 0 and RG 2 have 0 matches (skip all 20 payload columns!); RG 1 has 3, RG 3 has 4 => 7 rows.
    let q24_pq_out = ensure_out_dir(&cluster, "q24_pq").await;
    let q24_csv_out = ensure_out_dir(&cluster, "q24_csv").await;
    let q24_pq = ctx
        .parquet("/events/wide_hits.parquet", wide_quark_schema())
        .filter(col("url").contains("google"))
        .unwrap()
        .save(&q24_pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let q24_csv = ctx
        .csv("/events/wide_hits.csv", wide_quark_schema())
        .filter(col("url").contains("google"))
        .unwrap()
        .save(&q24_csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &q24_pq.job_id).await;
    wait_success(&cluster, &q24_csv.job_id).await;
    let q24_pq_lines = read_output_lines(&cluster, &q24_pq_out, true).await;
    let q24_csv_lines = read_output_lines(&cluster, &q24_csv_out, true).await;
    assert_eq!(q24_pq_lines.len(), 7);
    assert_eq!(q24_pq_lines, q24_csv_lines);

    // 2. Q2 shape: `WHERE adv_engine_id != 0 -> COUNT(*)`
    //    RG 0: 0, RG 1: 6, RG 2: 12, RG 3: 4 => total 22.
    let q2_pq_out = ensure_out_dir(&cluster, "q2_pq").await;
    let q2_csv_out = ensure_out_dir(&cluster, "q2_csv").await;
    let q2_pq = ctx
        .parquet("/events/wide_hits.parquet", wide_quark_schema())
        .filter(col("adv_engine_id").not_eq(0))
        .unwrap()
        .aggregate([], [count().alias("cnt")])
        .unwrap()
        .save(&q2_pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let q2_csv = ctx
        .csv("/events/wide_hits.csv", wide_quark_schema())
        .filter(col("adv_engine_id").not_eq(0))
        .unwrap()
        .aggregate([], [count().alias("cnt")])
        .unwrap()
        .save(&q2_csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &q2_pq.job_id).await;
    wait_success(&cluster, &q2_csv.job_id).await;
    let q2_pq_lines = read_output_lines(&cluster, &q2_pq_out, true).await;
    let q2_csv_lines = read_output_lines(&cluster, &q2_csv_out, true).await;
    assert_eq!(q2_pq_lines, vec!["{\"cnt\":22}"]);
    assert_eq!(q2_pq_lines, q2_csv_lines);

    // 3. Q37/Q28 multi-conjunct shape with chained `.filter(...).filter(...)` in expensive-first order:
    //    `url.contains("google") AND event_date >= '2013-07-01' AND event_date <= '2013-07-31' AND counter_id == 62 AND url != ''`
    //    Matches: RG1 r0 (2013-07-05, adv=1), RG1 r3 (2013-07-20, adv=0),
    //             RG3 r2 (2013-07-01, adv=0), RG3 r8 (2013-07-31, adv=0).
    let build_q37 = |ds: Dataset| {
        ds.filter(
            col("url")
                .contains("google")
                .and(col("event_date").gt_eq("2013-07-01")),
        )
        .unwrap()
        .filter(
            col("event_date")
                .lt_eq("2013-07-31")
                .and(col("counter_id").eq(62))
                .and(col("url").not_eq("")),
        )
        .unwrap()
        .aggregate(
            [col("event_date"), col("counter_id")],
            [
                count().alias("n"),
                sum(col("adv_engine_id")).alias("sum_adv"),
            ],
        )
        .unwrap()
    };
    let q37_pq_out = ensure_out_dir(&cluster, "q37_pq").await;
    let q37_csv_out = ensure_out_dir(&cluster, "q37_csv").await;
    let q37_pq = build_q37(ctx.parquet("/events/wide_hits.parquet", wide_quark_schema()))
        .save(&q37_pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let q37_csv = build_q37(ctx.csv("/events/wide_hits.csv", wide_quark_schema()))
        .save(&q37_csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &q37_pq.job_id).await;
    wait_success(&cluster, &q37_csv.job_id).await;
    let q37_pq_lines = read_output_lines(&cluster, &q37_pq_out, true).await;
    let q37_csv_lines = read_output_lines(&cluster, &q37_csv_out, true).await;
    assert_eq!(q37_pq_lines.len(), 4);
    assert_eq!(q37_pq_lines, q37_csv_lines);

    // 4. Zero-total-matches SELECT *: succeeds cleanly with 0 output rows.
    let zero_out = ensure_out_dir(&cluster, "zero_pq").await;
    let zero_job = ctx
        .parquet("/events/wide_hits.parquet", wide_quark_schema())
        .filter(col("url").contains("definitely-absent-needle"))
        .unwrap()
        .save(&zero_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &zero_job.job_id).await;
    assert!(
        read_output_lines(&cluster, &zero_out, true)
            .await
            .is_empty()
    );

    // 5. Mixed pushed filter + WithColumn + residual filter above WithColumn:
    let build_mixed = |ds: Dataset| {
        ds.filter(col("counter_id").gt(20))
            .unwrap()
            .with_column("doubled", col("adv_engine_id") * lit(2))
            .unwrap()
            .filter(col("doubled").gt_eq(10))
            .unwrap()
            .select([col("counter_id"), col("doubled"), col("payload_00")])
            .unwrap()
    };
    let mixed_pq_out = ensure_out_dir(&cluster, "mixed_pq").await;
    let mixed_csv_out = ensure_out_dir(&cluster, "mixed_csv").await;
    let mixed_pq = build_mixed(ctx.parquet("/events/wide_hits.parquet", wide_quark_schema()))
        .save(&mixed_pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let mixed_csv = build_mixed(ctx.csv("/events/wide_hits.csv", wide_quark_schema()))
        .save(&mixed_csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &mixed_pq.job_id).await;
    wait_success(&cluster, &mixed_csv.job_id).await;
    let mixed_pq_lines = read_output_lines(&cluster, &mixed_pq_out, true).await;
    let mixed_csv_lines = read_output_lines(&cluster, &mixed_csv_out, true).await;
    assert!(!mixed_pq_lines.is_empty());
    assert_eq!(mixed_pq_lines, mixed_csv_lines);

    // 6. Partial pushdown (Q37 shape: int conjuncts pushed to Phase A, `url` conjuncts residual)
    //    and all-residual (Q28 shape: overlapping `url` filter with cheap int payload):
    let build_partial = |ds: Dataset| {
        ds.filter(
            col("counter_id")
                .eq(62)
                .and(col("event_date").gt_eq("2013-07-01"))
                .and(col("event_date").lt_eq("2013-07-31"))
                .and(col("url").is_not_null())
                .and(col("url").not_eq("")),
        )
        .unwrap()
        .aggregate([col("url")], [count().alias("page_views")])
        .unwrap()
    };
    let partial_pq_out = ensure_out_dir(&cluster, "partial_pq").await;
    let partial_csv_out = ensure_out_dir(&cluster, "partial_csv").await;
    let partial_pq = build_partial(ctx.parquet("/events/wide_hits.parquet", wide_quark_schema()))
        .save(&partial_pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let partial_csv = build_partial(ctx.csv("/events/wide_hits.csv", wide_quark_schema()))
        .save(&partial_csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &partial_pq.job_id).await;
    wait_success(&cluster, &partial_csv.job_id).await;
    let partial_pq_lines = read_output_lines(&cluster, &partial_pq_out, true).await;
    let partial_csv_lines = read_output_lines(&cluster, &partial_csv_out, true).await;
    assert_eq!(partial_pq_lines.len(), 4);
    assert_eq!(partial_pq_lines, partial_csv_lines);

    let build_residual = |ds: Dataset| {
        ds.filter(col("url").is_not_null().and(col("url").not_eq("")))
            .unwrap()
            .aggregate(
                [col("counter_id")],
                [min(col("url")).alias("min_url"), count().alias("c")],
            )
            .unwrap()
    };
    let residual_pq_out = ensure_out_dir(&cluster, "residual_pq").await;
    let residual_csv_out = ensure_out_dir(&cluster, "residual_csv").await;
    let residual_pq = build_residual(ctx.parquet("/events/wide_hits.parquet", wide_quark_schema()))
        .save(&residual_pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let residual_csv = build_residual(ctx.csv("/events/wide_hits.csv", wide_quark_schema()))
        .save(&residual_csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &residual_pq.job_id).await;
    wait_success(&cluster, &residual_csv.job_id).await;
    let residual_pq_lines = read_output_lines(&cluster, &residual_pq_out, true).await;
    let residual_csv_lines = read_output_lines(&cluster, &residual_csv_out, true).await;
    assert!(!residual_pq_lines.is_empty());
    assert_eq!(residual_pq_lines, residual_csv_lines);

    cluster.coordinator_server.abort();
}

#[test]
fn wide_zero_match_row_group_and_filtered_count_star_never_read_payload_columns() {
    let (batches, _) = build_wide_dataset();
    let file_bytes = Bytes::from(write_parquet_uncompressed(&batches));
    let arrow_metadata =
        ArrowReaderMetadata::load(&file_bytes, ArrowReaderOptions::default()).unwrap();
    assert_eq!(arrow_metadata.metadata().num_row_groups(), 4);

    // 1. SELECT * WHERE url.contains("google") on RG 0 (0 matches):
    //    Load ONLY `url` byte ranges into SparseChunkReader — none of the 20 payload columns!
    let url_filter_schema = Schema::new([Field::new("url", DataType::Utf8, true)]).unwrap();
    let filter_ranges =
        row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &["url"]).unwrap();
    let filter_bytes: u64 = filter_ranges.iter().map(|r| r.end - r.start).sum();
    let all_cols: Vec<String> = wide_quark_schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect();
    let all_col_refs: Vec<&str> = all_cols.iter().map(String::as_str).collect();
    let full_ranges =
        row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &all_col_refs).unwrap();
    let full_bytes: u64 = full_ranges.iter().map(|r| r.end - r.start).sum();
    assert!(
        filter_bytes * 20 < full_bytes,
        "expected filter column ({filter_bytes} B) to be tiny vs full wide row group ({full_bytes} B)"
    );

    let filter_chunks: Vec<(u64, Bytes)> = filter_ranges
        .iter()
        .map(|r| (r.start, file_bytes.slice(r.start as usize..r.end as usize)))
        .collect();
    let filter_only_reader =
        SparseChunkReader::try_new(file_bytes.len() as u64, filter_chunks).unwrap();

    let sel = evaluate_parquet_row_filter(
        filter_only_reader.clone(),
        arrow_metadata.clone(),
        0,
        &url_filter_schema,
        &[col("url").contains("google")],
        8192,
    )
    .unwrap();
    assert_eq!(sel.row_count(), 0);

    // ParquetBatchSource with wide 24-column target schema succeeds using `filter_only_reader`
    // (which has ZERO payload column chunks loaded!).
    let source = ParquetBatchSource::try_new_with_selection(
        filter_only_reader,
        arrow_metadata.clone(),
        0,
        wide_quark_schema(),
        8192,
        Some(sel),
    )
    .unwrap();
    assert!(source.open().unwrap().next().is_none());

    // 2. COUNT(*) WHERE adv_engine_id != 0 on RG 1 (6 matches):
    //    Target schema is empty (0 payload columns); ONLY `adv_engine_id` is loaded!
    let adv_filter_schema =
        Schema::new([Field::new("adv_engine_id", DataType::Int64, false)]).unwrap();
    let adv_ranges =
        row_group_projected_byte_ranges(arrow_metadata.metadata(), 1, &["adv_engine_id"]).unwrap();
    let adv_chunks: Vec<(u64, Bytes)> = adv_ranges
        .iter()
        .map(|r| (r.start, file_bytes.slice(r.start as usize..r.end as usize)))
        .collect();
    let adv_only_reader = SparseChunkReader::try_new(file_bytes.len() as u64, adv_chunks).unwrap();

    let count_sel = evaluate_parquet_row_filter(
        adv_only_reader.clone(),
        arrow_metadata.clone(),
        1,
        &adv_filter_schema,
        &[col("adv_engine_id").not_eq(0)],
        8192,
    )
    .unwrap();
    assert_eq!(count_sel.row_count(), 6);

    let count_source = ParquetBatchSource::try_new_with_selection(
        adv_only_reader,
        arrow_metadata,
        1,
        Schema::empty(),
        4,
        Some(count_sel),
    )
    .unwrap();
    let row_counts: Vec<usize> = count_source
        .open()
        .unwrap()
        .map(|b| b.unwrap().num_rows())
        .collect();
    assert_eq!(row_counts, vec![4, 2]);
}
