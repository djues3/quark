//! End-to-end distributed Parquet analysis tests over real in-process clusters.
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow::array::{
    BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, RecordBatch, StringArray, TimestampSecondArray,
};
use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit,
};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use quark_client::prelude::*;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_core::{block_offset::BlockOffsetIndex, proto};
use quark_test_support::{Cluster, init_tracing, wait_for_terminal_job};
use tempfile::TempDir;

async fn upload_bytes(cluster: &Cluster, name: &str, data: &[u8], block_size: usize) {
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    for path in ["/events", "/out", &format!("/out/{name}")] {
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

fn write_parquet_batches(
    arrow_schema: Arc<ArrowSchema>,
    batches: &[RecordBatch],
    compression: Compression,
    max_row_group_rows: usize,
) -> Vec<u8> {
    let props = WriterProperties::builder()
        .set_compression(compression)
        .set_max_row_group_row_count(Some(max_row_group_rows))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    buf
}

fn sales_arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("region", ArrowDataType::Utf8, false),
        ArrowField::new("category", ArrowDataType::Utf8, false),
        ArrowField::new("amount", ArrowDataType::Int64, false),
        ArrowField::new("score", ArrowDataType::Float64, true),
        ArrowField::new("active", ArrowDataType::Boolean, false),
    ]))
}

fn sales_quark_schema() -> Schema {
    Schema::new([
        Field::new("region", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("score", DataType::Float64, true),
        Field::new("active", DataType::Boolean, false),
    ])
    .unwrap()
}

fn build_sales_dataset(num_row_groups: usize, rows_per_group: usize) -> (Vec<RecordBatch>, String) {
    let schema = sales_arrow_schema();
    let regions = ["us", "eu", "ap", "sa"];
    let categories = ["books", "games", "music"];
    let mut batches = Vec::with_capacity(num_row_groups);
    let mut csv = String::from("region,category,amount,score,active\n");

    for rg in 0..num_row_groups {
        let mut reg_col = Vec::with_capacity(rows_per_group);
        let mut cat_col = Vec::with_capacity(rows_per_group);
        let mut amt_col = Vec::with_capacity(rows_per_group);
        let mut scr_col = Vec::with_capacity(rows_per_group);
        let mut act_col = Vec::with_capacity(rows_per_group);

        for row in 0..rows_per_group {
            let global_idx = rg * rows_per_group + row;
            let region = regions[global_idx % regions.len()];
            let category = categories[(global_idx / 2) % categories.len()];
            let amount = ((global_idx as i64) * 7 + 10) % 100 + 1;
            let score = if global_idx.is_multiple_of(5) {
                None
            } else {
                Some(((global_idx % 9) as f64) * 1.5 + 0.5)
            };
            let active = !global_idx.is_multiple_of(3);

            reg_col.push(region);
            cat_col.push(category);
            amt_col.push(amount);
            scr_col.push(score);
            act_col.push(active);

            let score_csv = score.map(|s| format!("{s}")).unwrap_or_default();
            csv.push_str(&format!(
                "{region},{category},{amount},{score_csv},{active}\n"
            ));
        }

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(reg_col)),
                Arc::new(StringArray::from(cat_col)),
                Arc::new(Int64Array::from(amt_col)),
                Arc::new(Float64Array::from(scr_col)),
                Arc::new(BooleanArray::from(act_col)),
            ],
        )
        .unwrap();
        batches.push(batch);
    }

    (batches, csv)
}

#[tokio::test]
async fn parquet_snappy_and_zstd_scan_filter_project_with_column() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();

    let (batches, csv_data) = build_sales_dataset(4, 15);
    upload_bytes(&cluster, "sales_ref.csv", csv_data.as_bytes(), 256).await;

    let ctx = context(&cluster).await;
    let csv_out = ensure_out_dir(&cluster, "scan_ref_csv").await;
    let csv_job = ctx
        .csv("/events/sales_ref.csv", sales_quark_schema())
        .filter(col("active").eq(true).and(col("amount").gt(30)))
        .unwrap()
        .with_column("doubled", col("amount") * lit(2))
        .unwrap()
        .select([col("region"), col("category"), col("doubled"), col("score")])
        .unwrap()
        .save(&csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &csv_job.job_id).await;
    let expected = read_output_lines(&cluster, &csv_out, true).await;
    assert!(!expected.is_empty());

    let csv_full_out = ensure_out_dir(&cluster, "scan_full_ref_csv").await;
    let csv_full_job = ctx
        .csv("/events/sales_ref.csv", sales_quark_schema())
        .save(&csv_full_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &csv_full_job.job_id).await;
    let expected_full = read_output_lines(&cluster, &csv_full_out, true).await;
    assert_eq!(expected_full.len(), 60);

    for (label, compression) in [
        ("snappy", Compression::SNAPPY),
        ("zstd", Compression::ZSTD(ZstdLevel::default())),
    ] {
        let parquet_bytes = write_parquet_batches(sales_arrow_schema(), &batches, compression, 15);
        let file_name = format!("sales_{label}.parquet");
        // Small block size ensures the Parquet file spans multiple Quark blocks across workers.
        upload_bytes(&cluster, &file_name, &parquet_bytes, 512).await;

        let full_out = ensure_out_dir(&cluster, &format!("full_{label}")).await;
        let full_job = ctx
            .parquet(format!("/events/{file_name}"), sales_quark_schema())
            .save(&full_out, OutputFormat::JsonLines)
            .await
            .unwrap();
        let full_status = wait_success(&cluster, &full_job.job_id).await;
        assert_eq!(full_status.tasks.len(), 4, "expected 1 task per row group");
        assert_eq!(
            read_output_lines(&cluster, &full_out, true).await,
            expected_full
        );

        let proj_out = ensure_out_dir(&cluster, &format!("proj_{label}")).await;
        let proj_job = ctx
            .parquet(format!("/events/{file_name}"), sales_quark_schema())
            .filter(col("active").eq(true).and(col("amount").gt(30)))
            .unwrap()
            .with_column("doubled", col("amount") * lit(2))
            .unwrap()
            .select([col("region"), col("category"), col("doubled"), col("score")])
            .unwrap()
            .save(&proj_out, OutputFormat::JsonLines)
            .await
            .unwrap();
        let proj_status = wait_success(&cluster, &proj_job.job_id).await;
        assert_eq!(proj_status.tasks.len(), 4);
        assert_eq!(read_output_lines(&cluster, &proj_out, true).await, expected);
    }

    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn parquet_count_star_zero_column_projection_and_empty_file() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();

    let (batches, _) = build_sales_dataset(5, 17);
    let parquet_bytes =
        write_parquet_batches(sales_arrow_schema(), &batches, Compression::SNAPPY, 17);
    upload_bytes(&cluster, "count_star.parquet", &parquet_bytes, 512).await;

    let ctx = context(&cluster).await;
    let out = ensure_out_dir(&cluster, "count_star_out").await;
    let job = ctx
        .parquet("/events/count_star.parquet", sales_quark_schema())
        .aggregate([], [count().alias("total_rows")])
        .unwrap()
        .save(&out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let status = wait_success(&cluster, &job.job_id).await;
    // 5 stage-0 row-group tasks + 1 stage-1 global reducer task.
    assert_eq!(status.tasks.len(), 6);
    assert_eq!(
        read_output_lines(&cluster, &out, true).await,
        vec!["{\"total_rows\":85}"]
    );

    // 0-row-group Parquet file: COUNT(*) must still succeed with 0.
    let empty_parquet = write_parquet_batches(sales_arrow_schema(), &[], Compression::SNAPPY, 10);
    upload_bytes(&cluster, "empty.parquet", &empty_parquet, 512).await;
    let empty_out = ensure_out_dir(&cluster, "count_empty_out").await;
    let empty_job = ctx
        .parquet("/events/empty.parquet", sales_quark_schema())
        .aggregate([], [count().alias("total_rows")])
        .unwrap()
        .save(&empty_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &empty_job.job_id).await;
    assert_eq!(
        read_output_lines(&cluster, &empty_out, true).await,
        vec!["{\"total_rows\":0}"]
    );

    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn parquet_group_by_aggregates_having_and_top_k_match_csv_exactly() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();

    let (batches, csv_data) = build_sales_dataset(6, 20);
    let parquet_bytes =
        write_parquet_batches(sales_arrow_schema(), &batches, Compression::SNAPPY, 20);

    upload_bytes(&cluster, "parity.csv", csv_data.as_bytes(), 384).await;
    upload_bytes(&cluster, "parity.parquet", &parquet_bytes, 512).await;

    let ctx = context(&cluster).await;

    // 1. GROUP BY + SUM / AVG / MIN / MAX + COUNT + HAVING
    let build_agg = |source: Dataset| {
        source
            .filter(col("active").eq(true))
            .unwrap()
            .aggregate(
                [col("region"), col("category")],
                [
                    count().alias("n"),
                    sum(col("amount")).alias("sum_amt"),
                    avg(col("score")).alias("avg_score"),
                    min(col("amount")).alias("min_amt"),
                    max(col("amount")).alias("max_amt"),
                ],
            )
            .unwrap()
            .filter(col("n").gt_eq(3))
            .unwrap()
    };

    let csv_agg_out = ensure_out_dir(&cluster, "parity_agg_csv").await;
    let pq_agg_out = ensure_out_dir(&cluster, "parity_agg_pq").await;
    let csv_job = build_agg(ctx.csv("/events/parity.csv", sales_quark_schema()))
        .save(&csv_agg_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let pq_job = build_agg(ctx.parquet("/events/parity.parquet", sales_quark_schema()))
        .save(&pq_agg_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &csv_job.job_id).await;
    wait_success(&cluster, &pq_job.job_id).await;

    let csv_agg_rows = read_output_lines(&cluster, &csv_agg_out, true).await;
    let pq_agg_rows = read_output_lines(&cluster, &pq_agg_out, true).await;
    assert!(!csv_agg_rows.is_empty());
    assert_eq!(pq_agg_rows, csv_agg_rows);

    // 2. GROUP BY + HAVING + Top-K (Sort + Limit + Offset) + post-projection
    let build_topk = |source: Dataset| {
        source
            .aggregate(
                [col("region"), col("category")],
                [sum(col("amount")).alias("sum_amt"), count().alias("cnt")],
            )
            .unwrap()
            .filter(col("cnt").gt(0))
            .unwrap()
            .sort([
                desc(col("sum_amt")),
                asc(col("region")),
                asc(col("category")),
            ])
            .unwrap()
            .limit_with_offset(5, 2)
            .unwrap()
            .select([col("region"), col("category"), col("sum_amt")])
            .unwrap()
    };

    let csv_topk_out = ensure_out_dir(&cluster, "parity_topk_csv").await;
    let pq_topk_out = ensure_out_dir(&cluster, "parity_topk_pq").await;
    let csv_topk_job = build_topk(ctx.csv("/events/parity.csv", sales_quark_schema()))
        .save(&csv_topk_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let pq_topk_job = build_topk(ctx.parquet("/events/parity.parquet", sales_quark_schema()))
        .save(&pq_topk_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &csv_topk_job.job_id).await;
    wait_success(&cluster, &pq_topk_job.job_id).await;

    // Preserve order from MergeLimit for exact Top-K + offset ordering parity.
    let csv_topk_rows = read_output_lines(&cluster, &csv_topk_out, false).await;
    let pq_topk_rows = read_output_lines(&cluster, &pq_topk_out, false).await;
    assert_eq!(csv_topk_rows.len(), 5);
    assert_eq!(pq_topk_rows, csv_topk_rows);

    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn parquet_narrow_and_mixed_types_coercion_and_nulls() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id16", ArrowDataType::Int16, false),
        ArrowField::new("qty32", ArrowDataType::Int32, true),
        ArrowField::new("ratio32", ArrowDataType::Float32, true),
        ArrowField::new("event_date", ArrowDataType::Date32, false),
        ArrowField::new(
            "event_ts",
            ArrowDataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            true,
        ),
        ArrowField::new("raw_label", ArrowDataType::Binary, true),
    ]));

    // Date32 days since 1970-01-01: 15887 = 2013-07-01, 15888 = 2013-07-02
    let rg0 = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(Int16Array::from(vec![10i16, 20i16])),
            Arc::new(Int32Array::from(vec![Some(100), None])),
            Arc::new(Float32Array::from(vec![Some(1.5f32), Some(2.5f32)])),
            Arc::new(Date32Array::from(vec![15_887, 15_888])),
            Arc::new(
                TimestampSecondArray::from(vec![Some(1_372_636_800), None]).with_timezone("UTC"),
            ),
            Arc::new(BinaryArray::from(vec![
                Some(b"alpha".as_slice()),
                Some(b"bad-\xff-utf8".as_slice()),
            ])),
        ],
    )
    .unwrap();

    let rg1 = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(Int16Array::from(vec![30i16, 40i16])),
            Arc::new(Int32Array::from(vec![Some(250), Some(50)])),
            Arc::new(Float32Array::from(vec![None, Some(4.0f32)])),
            Arc::new(Date32Array::from(vec![15_887, 15_889])),
            Arc::new(
                TimestampSecondArray::from(vec![Some(1_372_723_200), Some(1_372_809_600)])
                    .with_timezone("UTC"),
            ),
            Arc::new(BinaryArray::from(vec![None, Some(b"beta".as_slice())])),
        ],
    )
    .unwrap();

    let parquet_bytes = write_parquet_batches(
        arrow_schema,
        &[rg0, rg1],
        Compression::ZSTD(ZstdLevel::default()),
        2,
    );
    upload_bytes(&cluster, "mixed_types.parquet", &parquet_bytes, 512).await;

    let quark_schema = Schema::new([
        Field::new("id16", DataType::Int64, false),
        Field::new("qty32", DataType::Int64, true),
        Field::new("ratio32", DataType::Float64, true),
        Field::new("event_date", DataType::Utf8, false),
        Field::new("event_ts", DataType::Timestamp, true),
        Field::new("raw_label", DataType::Utf8, true),
    ])
    .unwrap();

    let ctx = context(&cluster).await;

    // 1. Project & filter over coerced Date32 -> Utf8, Binary -> Utf8, Int16 -> Int64, Timestamp -> Timestamp
    let proj_out = ensure_out_dir(&cluster, "mixed_proj").await;
    let proj_job = ctx
        .parquet("/events/mixed_types.parquet", quark_schema.clone())
        .filter(
            col("event_date")
                .gt_eq("2013-07-01")
                .and(col("event_date").lt_eq("2013-07-02")),
        )
        .unwrap()
        .select([
            col("id16"),
            col("qty32"),
            col("ratio32"),
            col("event_date"),
            col("raw_label"),
        ])
        .unwrap()
        .save(&proj_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &proj_job.job_id).await;
    let proj_rows = read_output_lines(&cluster, &proj_out, true).await;
    assert_eq!(
        proj_rows,
        vec![
            "{\"id16\":10,\"qty32\":100,\"ratio32\":1.5,\"event_date\":\"2013-07-01\",\"raw_label\":\"alpha\"}",
            "{\"id16\":20,\"qty32\":null,\"ratio32\":2.5,\"event_date\":\"2013-07-02\",\"raw_label\":\"bad-\u{fffd}-utf8\"}",
            "{\"id16\":30,\"qty32\":250,\"ratio32\":null,\"event_date\":\"2013-07-01\",\"raw_label\":null}",
        ]
    );

    // 2. Aggregate over widened Int16, nullable Int32, nullable Float32, and coerced Timestamp
    let agg_out = ensure_out_dir(&cluster, "mixed_agg").await;
    let agg_job = ctx
        .parquet("/events/mixed_types.parquet", quark_schema)
        .filter(col("event_ts").is_not_null())
        .unwrap()
        .aggregate(
            [],
            [
                count().alias("cnt"),
                sum(col("id16")).alias("sum_id16"),
                sum(col("qty32")).alias("sum_qty32"),
                avg(col("ratio32")).alias("avg_ratio32"),
            ],
        )
        .unwrap()
        .save(&agg_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &agg_job.job_id).await;
    assert_eq!(
        read_output_lines(&cluster, &agg_out, true).await,
        vec!["{\"cnt\":3,\"sum_id16\":80,\"sum_qty32\":400,\"avg_ratio32\":2.75}"]
    );

    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn parquet_rf1_straddling_row_groups_across_two_workers_locality_and_fallback() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    // Cluster::boot configures replication_factor = 1.
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();

    // Create a large enough multi-row-group Parquet file (~20+ KiB) with small 512-byte
    // Quark blocks so blocks are distributed across BOTH workers with RF = 1 and row groups
    // straddle multiple blocks across both workers.
    let (batches, csv_data) = build_sales_dataset(8, 80);
    let parquet_bytes =
        write_parquet_batches(sales_arrow_schema(), &batches, Compression::SNAPPY, 80);
    assert!(
        parquet_bytes.len() > 4096,
        "expected multi-block Parquet file, got {} bytes",
        parquet_bytes.len()
    );

    upload_bytes(&cluster, "straddle.parquet", &parquet_bytes, 512).await;
    upload_bytes(&cluster, "straddle.csv", csv_data.as_bytes(), 512).await;

    // Verify RF = 1 and that blocks actually span both workers.
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    let file_blocks = loop {
        let resp = client
            .get_file_blocks("/events/straddle.parquet")
            .await
            .unwrap();
        if resp.blocks.iter().all(|b| b.size > 0) {
            break resp.blocks;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert!(
        file_blocks.len() >= 8,
        "expected many small blocks, got {}",
        file_blocks.len()
    );
    let mut block_owner: HashMap<String, u64> = HashMap::new();
    let mut owners_seen = BTreeSet::new();
    for block in &file_blocks {
        assert_eq!(block.workers.len(), 1, "expected RF = 1 per block");
        let owner = block.workers[0].id;
        let uuid = block.block_id.unwrap().to_uuid().to_string();
        block_owner.insert(uuid, owner);
        owners_seen.insert(owner);
    }
    assert_eq!(
        owners_seen.len(),
        2,
        "expected RF=1 blocks to be spread across both workers"
    );

    let ctx = context(&cluster).await;

    // Run GROUP BY + SUM + Top-K on both Parquet and CSV and check exact parity + locality.
    let pq_out = ensure_out_dir(&cluster, "straddle_pq_agg").await;
    let csv_out = ensure_out_dir(&cluster, "straddle_csv_agg").await;

    let build_query = |ds: Dataset| {
        ds.filter(col("amount").gt(20))
            .unwrap()
            .aggregate(
                [col("region"), col("category")],
                [count().alias("cnt"), sum(col("amount")).alias("sum_amt")],
            )
            .unwrap()
            .sort([
                desc(col("sum_amt")),
                asc(col("region")),
                asc(col("category")),
            ])
            .unwrap()
            .limit(8)
            .unwrap()
    };

    let pq_job = build_query(ctx.parquet("/events/straddle.parquet", sales_quark_schema()))
        .save(&pq_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let csv_job = build_query(ctx.csv("/events/straddle.csv", sales_quark_schema()))
        .save(&csv_out, OutputFormat::JsonLines)
        .await
        .unwrap();

    let pq_status = wait_success(&cluster, &pq_job.job_id).await;
    wait_success(&cluster, &csv_job.job_id).await;

    let totals = pq_status.metrics.as_ref().unwrap().totals.unwrap();
    assert!(totals.local_bytes_read > 0);
    assert!(totals.remote_bytes_read > 0);
    assert_eq!(totals.scan_rows, 8 * 80);
    assert_eq!(totals.shuffle_bytes_read, totals.shuffle_bytes_written);
    assert_eq!(totals.shuffle_rows_read, totals.shuffle_rows_written);

    // Verify locality: every stage-0 Parquet task was scheduled on the worker holding its
    // row group's largest-overlap primary block.
    let offsets = BlockOffsetIndex::new(file_blocks.iter().map(|b| b.size));
    let pq_meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&parquet_bytes))
        .unwrap();
    assert_eq!(pq_meta.num_row_groups(), 8);

    let stage0_tasks: HashMap<&str, Option<u64>> = pq_status
        .tasks
        .iter()
        .filter(|t| t.task_id.contains("-stage-0-"))
        .map(|t| (t.task_id.as_str(), t.assigned_worker_id))
        .collect();
    assert_eq!(stage0_tasks.len(), 8, "expected 8 row-group scan tasks");
    for rg_idx in 0..pq_meta.num_row_groups() {
        let rg = pq_meta.row_group(rg_idx);
        let mut min_start = u64::MAX;
        let mut max_end = 0u64;
        for col in rg.columns() {
            let (start, len) = col.byte_range();
            min_start = min_start.min(start);
            max_end = max_end.max(start + len);
        }
        let primary_block_idx = offsets
            .cover(min_start..max_end)
            .unwrap()
            .max_by(|(idx_a, range_a), (idx_b, range_b)| {
                let len_a = range_a.end - range_a.start;
                let len_b = range_b.end - range_b.start;
                len_a.cmp(&len_b).then_with(|| idx_b.cmp(idx_a))
            })
            .unwrap()
            .0;
        let primary_uuid = file_blocks[primary_block_idx]
            .block_id
            .unwrap()
            .to_uuid()
            .to_string();
        let expected_owner = block_owner[&primary_uuid];
        let task_id = format!("{}-stage-0-task-{rg_idx}", pq_job.job_id);
        assert_eq!(
            stage0_tasks.get(task_id.as_str()).copied().flatten(),
            Some(expected_owner),
            "stage-0 task {task_id} must be assigned to the worker owning primary block {primary_uuid}"
        );
    }

    let pq_rows = read_output_lines(&cluster, &pq_out, false).await;
    let csv_rows = read_output_lines(&cluster, &csv_out, false).await;
    assert_eq!(pq_rows, csv_rows);

    // Also run COUNT(*) over the RF=1 multi-block straddling file.
    let count_out = ensure_out_dir(&cluster, "straddle_pq_count").await;
    let count_job = ctx
        .parquet("/events/straddle.parquet", sales_quark_schema())
        .aggregate([], [count().alias("n")])
        .unwrap()
        .save(&count_out, OutputFormat::JsonLines)
        .await
        .unwrap();
    wait_success(&cluster, &count_job.job_id).await;
    assert_eq!(
        read_output_lines(&cluster, &count_out, true).await,
        vec!["{\"n\":640}"]
    );

    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn parquet_large_footer_exceeding_prefetch_window_reads_prefix() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();

    let (batches, _) = build_sales_dataset(3, 10);
    // Attach > 70 KiB of key-value metadata so the Parquet footer exceeds the 64 KiB
    // initial suffix prefetch on both coordinator and worker, exercising prefix fetching.
    let large_padding = "x".repeat(72 * 1024);
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(10))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "test_large_footer_padding".to_string(),
            Some(large_padding),
        )]))
        .build();
    let mut parquet_bytes = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut parquet_bytes, sales_arrow_schema(), Some(props)).unwrap();
    for batch in &batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    assert!(parquet_bytes.len() > 72 * 1024);

    // 16 KiB blocks so the >72 KiB footer spans multiple Quark blocks across both workers.
    upload_bytes(&cluster, "large_footer.parquet", &parquet_bytes, 16 * 1024).await;

    let ctx = context(&cluster).await;
    let out = ensure_out_dir(&cluster, "large_footer_out").await;
    let job = ctx
        .parquet("/events/large_footer.parquet", sales_quark_schema())
        .aggregate(
            [],
            [count().alias("cnt"), sum(col("amount")).alias("total")],
        )
        .unwrap()
        .save(&out, OutputFormat::JsonLines)
        .await
        .unwrap();
    let status = wait_success(&cluster, &job.job_id).await;
    assert_eq!(status.tasks.len(), 4, "3 row-group tasks + 1 final reducer");

    let expected_sum: i64 = (0..30i64).map(|i| (i * 7 + 10) % 100 + 1).sum();
    assert_eq!(
        read_output_lines(&cluster, &out, true).await,
        vec![format!("{{\"cnt\":30,\"total\":{expected_sum}}}")]
    );

    cluster.coordinator_server.abort();
}
