//! End-to-end tests for coordinator Parquet row-group min/max pruning (zone maps).
use std::sync::Arc;

use arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray, UInt16Array};
use arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use quark_client::prelude::*;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_core::proto;
use quark_test_support::{Cluster, init_tracing, wait_for_terminal_job};
use tempfile::TempDir;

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

fn stage0_task_count(status: &proto::GetAnalysisJobResponse) -> usize {
    status
        .tasks
        .iter()
        .filter(|task| task.task_id.contains("-stage-0-"))
        .count()
}

fn zone_map_arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("CounterID", ArrowDataType::Int32, false),
        ArrowField::new("EventDate", ArrowDataType::UInt16, false),
        ArrowField::new("Category", ArrowDataType::Utf8, false),
        ArrowField::new("Tag", ArrowDataType::Utf8, true),
        ArrowField::new("Value", ArrowDataType::Int64, false),
    ]))
}

fn zone_map_quark_schema() -> Schema {
    Schema::new([
        Field::new("CounterID", DataType::Int64, false),
        Field::new("EventDate", DataType::Int64, false),
        Field::new("Category", DataType::Utf8, false),
        Field::new("Tag", DataType::Utf8, true),
        Field::new("Value", DataType::Int64, false),
    ])
    .unwrap()
}

fn build_six_row_group_parquet() -> Vec<u8> {
    let schema = zone_map_arrow_schema();
    let make_batch = |counter_ids: Vec<i32>,
                      event_dates: Vec<u16>,
                      categories: Vec<&str>,
                      tags: Vec<Option<&str>>,
                      values: Vec<i64>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(counter_ids)),
                Arc::new(UInt16Array::from(event_dates)),
                Arc::new(StringArray::from(categories)),
                Arc::new(StringArray::from(tags)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap()
    };

    let batches = vec![
        // RG 0: CounterID [10..20], EventDate [15850..15870], Category "alpha", 1 null Tag
        make_batch(
            vec![10, 12, 15, 18, 20],
            vec![15_850, 15_855, 15_860, 15_865, 15_870],
            vec!["alpha"; 5],
            vec![Some("t0"), Some("t0"), None, Some("t0"), Some("t0")],
            vec![1, 2, 3, 4, 5],
        ),
        // RG 1: CounterID [50..70] (contains 62), EventDate [15880..15925] (overlaps 15887..=15917), 0 nulls
        make_batch(
            vec![50, 62, 62, 65, 70],
            vec![15_880, 15_887, 15_900, 15_917, 15_925],
            vec!["beta"; 5],
            vec![Some("t1"), Some("t1"), Some("t1"), Some("t1"), Some("t1")],
            vec![10, 20, 30, 40, 50],
        ),
        // RG 2: CounterID [60..70] (contains 62), EventDate [15920..15940] (> 15917), Tag ALL NULL
        make_batch(
            vec![60, 62, 62, 68, 70],
            vec![15_920, 15_925, 15_930, 15_935, 15_940],
            vec!["gamma"; 5],
            vec![None, None, None, None, None],
            vec![100, 200, 300, 400, 500],
        ),
        // RG 3: CounterID [100..140], EventDate [15890..15910] (inside 15887..=15917), 1 null Tag
        make_batch(
            vec![100, 110, 120, 130, 140],
            vec![15_890, 15_895, 15_900, 15_905, 15_910],
            vec!["delta"; 5],
            vec![Some("t3"), None, Some("t3"), Some("t3"), Some("t3")],
            vec![1_000, 2_000, 3_000, 4_000, 5_000],
        ),
        // RG 4: CounterID [200..240], EventDate [16000..16020], Category "epsilon", 0 nulls
        make_batch(
            vec![200, 210, 220, 230, 240],
            vec![16_000, 16_005, 16_010, 16_015, 16_020],
            vec!["epsilon"; 5],
            vec![Some("t4"), Some("t4"), Some("t4"), Some("t4"), Some("t4")],
            vec![7, 8, 9, 10, 11],
        ),
        // RG 5: CounterID [300..340], EventDate [16100..16120], Category "zeta", 2 null Tags
        make_batch(
            vec![300, 310, 320, 330, 340],
            vec![16_100, 16_105, 16_110, 16_115, 16_120],
            vec!["zeta"; 5],
            vec![Some("t5"), None, None, Some("t5"), Some("t5")],
            vec![11, 12, 13, 14, 15],
        ),
    ];

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(5))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
    for batch in &batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    buf
}

#[tokio::test]
async fn parquet_zone_map_prunes_disjoint_zero_match_or_and_null_row_groups() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();

    let parquet_bytes = build_six_row_group_parquet();
    upload_bytes(&cluster, "zone_map_hits.parquet", &parquet_bytes, 512).await;

    let ctx = context(&cluster).await;
    let schema = zone_map_quark_schema();

    // Baseline: unfiltered COUNT(*) schedules all 6 stage-0 tasks + 1 global reducer.
    let base_out = ensure_out_dir(&cluster, "zm_baseline").await;
    let base_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .aggregate([], [count().alias("cnt")])
        .unwrap()
        .save(&base_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let base_status = wait_success(&cluster, &base_job.job_id).await;
    assert_eq!(stage0_task_count(&base_status), 6);
    assert_eq!(base_status.tasks.len(), 7);
    let metrics = base_status.metrics.as_ref().unwrap();
    assert_eq!(metrics.total_row_groups, 6);
    assert_eq!(metrics.pruned_row_groups, 0);
    assert_eq!(metrics.retries, 0);
    assert!(metrics.elapsed_us > 0);
    let totals = metrics.totals.unwrap();
    assert_eq!(totals.scan_rows, 30);
    assert_eq!(totals.output_rows, 7);
    assert_eq!(totals.shuffle_rows_read, 6);
    assert_eq!(totals.shuffle_rows_written, 6);
    assert!(totals.shuffle_bytes_written > 0);
    assert_eq!(totals.shuffle_bytes_read, totals.shuffle_bytes_written);
    assert_eq!(
        metrics
            .workers
            .iter()
            .map(|w| w.completed_tasks)
            .sum::<u32>(),
        7
    );
    assert_eq!(
        metrics
            .workers
            .iter()
            .map(|w| w.totals.unwrap().execution_time_us)
            .sum::<u64>(),
        totals.execution_time_us
    );
    assert_eq!(
        metrics
            .workers
            .iter()
            .map(|w| w.totals.unwrap().compute_time_us)
            .sum::<u64>(),
        totals.compute_time_us
    );
    assert_eq!(
        metrics
            .workers
            .iter()
            .map(|w| w.totals.unwrap().queue_time_us)
            .sum::<u64>(),
        totals.queue_time_us
    );
    assert!(totals.compute_time_us <= totals.execution_time_us);
    assert!(
        base_status
            .tasks
            .iter()
            .all(|t| t.attempts == 1 && t.metrics.is_some())
    );
    let again = wait_success(&cluster, &base_job.job_id).await;
    assert_eq!(again.metrics, base_status.metrics);
    assert_eq!(
        read_output_lines(&cluster, &base_out, true).await,
        vec!["{\"cnt\":30}"]
    );

    // 1. Compound AND with UInt16 EventDate: matches ONLY RG 1 (5 of 6 row groups pruned!).
    let and_predicate = col("CounterID")
        .eq(62)
        .and(col("EventDate").gt_eq(15_887))
        .and(col("EventDate").lt_eq(15_917));

    let and_scan_out = ensure_out_dir(&cluster, "zm_and_scan").await;
    let and_scan_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .filter(and_predicate.clone())
        .unwrap()
        .select([col("CounterID"), col("EventDate"), col("Value")])
        .unwrap()
        .save(&and_scan_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let and_scan_status = wait_success(&cluster, &and_scan_job.job_id).await;
    assert_eq!(
        stage0_task_count(&and_scan_status),
        1,
        "expected only 1 surviving row group out of 6, got tasks: {:?}",
        and_scan_status.tasks
    );
    assert_eq!(and_scan_status.tasks.len(), 1);
    let metrics = and_scan_status.metrics.as_ref().unwrap();
    assert_eq!(metrics.pruned_row_groups, 5);
    let totals = metrics.totals.unwrap();
    assert_eq!(totals.scan_rows, 5);
    assert_eq!(totals.output_rows, 2);
    assert!(totals.local_bytes_read + totals.remote_bytes_read > 0);
    assert_eq!(
        read_output_lines(&cluster, &and_scan_out, true).await,
        vec![
            "{\"CounterID\":62,\"EventDate\":15887,\"Value\":20}",
            "{\"CounterID\":62,\"EventDate\":15900,\"Value\":30}",
        ]
    );

    // Also verify chained .filter().filter().filter() + aggregate schedules only 1 stage-0 task.
    let and_agg_out = ensure_out_dir(&cluster, "zm_and_agg").await;
    let and_agg_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .filter(col("CounterID").eq(62))
        .unwrap()
        .filter(col("EventDate").gt_eq(15_887))
        .unwrap()
        .filter(col("EventDate").lt_eq(15_917))
        .unwrap()
        .aggregate([], [count().alias("cnt"), sum(col("Value")).alias("total")])
        .unwrap()
        .save(&and_agg_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let and_agg_status = wait_success(&cluster, &and_agg_job.job_id).await;
    assert_eq!(stage0_task_count(&and_agg_status), 1);
    assert_eq!(
        and_agg_status.tasks.len(),
        2,
        "1 surviving stage-0 scan task + 1 stage-1 global reducer"
    );
    assert_eq!(
        read_output_lines(&cluster, &and_agg_out, true).await,
        vec!["{\"cnt\":2,\"total\":50}"]
    );

    // 2. Zero-match query (CounterID = 9999): 0 stage-0 tasks scheduled, COUNT(*) returns 0.
    let zero_count_out = ensure_out_dir(&cluster, "zm_zero_count").await;
    let zero_count_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .filter(col("CounterID").eq(9_999))
        .unwrap()
        .aggregate([], [count().alias("cnt")])
        .unwrap()
        .save(&zero_count_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let zero_count_status = wait_success(&cluster, &zero_count_job.job_id).await;
    assert_eq!(
        stage0_task_count(&zero_count_status),
        0,
        "expected 0 stage-0 tasks when all row groups are pruned"
    );
    assert_eq!(
        zero_count_status.tasks.len(),
        1,
        "only stage-1 global reducer should run"
    );
    assert_eq!(
        read_output_lines(&cluster, &zero_count_out, true).await,
        vec!["{\"cnt\":0}"]
    );

    // Zero-match ScanWrite: 0 total tasks scheduled, succeeds with empty output.
    let zero_scan_out = ensure_out_dir(&cluster, "zm_zero_scan").await;
    let zero_scan_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .filter(col("CounterID").eq(9_999))
        .unwrap()
        .save(&zero_scan_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let zero_scan_status = wait_success(&cluster, &zero_scan_job.job_id).await;
    assert_eq!(zero_scan_status.tasks.len(), 0);
    let metrics = zero_scan_status.metrics.as_ref().unwrap();
    assert_eq!(metrics.pruned_row_groups, 6);
    assert_eq!(metrics.totals, Some(proto::TaskMetrics::default()));
    assert!(metrics.workers.is_empty());
    assert!(
        read_output_lines(&cluster, &zero_scan_out, true)
            .await
            .is_empty()
    );

    // 3. OR query matching 2 of 6 row groups (RG 0 via Category="alpha", RG 5 via CounterID>=300).
    let or_out = ensure_out_dir(&cluster, "zm_or_agg").await;
    let or_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .filter(col("Category").eq("alpha").or(col("CounterID").gt_eq(300)))
        .unwrap()
        .aggregate([], [count().alias("cnt"), sum(col("Value")).alias("total")])
        .unwrap()
        .save(&or_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let or_status = wait_success(&cluster, &or_job.job_id).await;
    assert_eq!(
        stage0_task_count(&or_status),
        2,
        "expected only 2 surviving row groups for OR predicate, got tasks: {:?}",
        or_status.tasks
    );
    assert_eq!(or_status.tasks.len(), 3);
    assert_eq!(
        read_output_lines(&cluster, &or_out, true).await,
        vec!["{\"cnt\":10,\"total\":80}"]
    );

    // 4. IS NOT NULL on Tag: RG 2 is all-null and must be pruned (5 surviving stage-0 tasks).
    let not_null_out = ensure_out_dir(&cluster, "zm_is_not_null").await;
    let not_null_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema.clone())
        .filter(col("Tag").is_not_null())
        .unwrap()
        .aggregate([], [count().alias("cnt")])
        .unwrap()
        .save(&not_null_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let not_null_status = wait_success(&cluster, &not_null_job.job_id).await;
    assert_eq!(
        stage0_task_count(&not_null_status),
        5,
        "expected all-null RG 2 to be pruned for IS NOT NULL, got tasks: {:?}",
        not_null_status.tasks
    );
    assert_eq!(not_null_status.tasks.len(), 6);
    assert_eq!(
        read_output_lines(&cluster, &not_null_out, true).await,
        vec!["{\"cnt\":21}"]
    );

    // 5. IS NULL on Tag: RG 1 and RG 4 have zero nulls and must be pruned (4 surviving stage-0 tasks).
    let is_null_out = ensure_out_dir(&cluster, "zm_is_null").await;
    let is_null_job = ctx
        .parquet("/events/zone_map_hits.parquet", schema)
        .filter(col("Tag").is_null())
        .unwrap()
        .aggregate([], [count().alias("cnt")])
        .unwrap()
        .save(&is_null_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let is_null_status = wait_success(&cluster, &is_null_job.job_id).await;
    assert_eq!(
        stage0_task_count(&is_null_status),
        4,
        "expected zero-null RG 1 & RG 4 to be pruned for IS NULL, got tasks: {:?}",
        is_null_status.tasks
    );
    assert_eq!(is_null_status.tasks.len(), 5);
    assert_eq!(
        read_output_lines(&cluster, &is_null_out, true).await,
        vec!["{\"cnt\":9}"]
    );

    cluster.coordinator_server.abort();
}
