//! End-to-end demo of Quark's distributed analysis pipeline.
//!
//! Uses the `quark_test_support` harness to boot a full cluster in-process —
//! one coordinator plus `N` workers — then runs analysis jobs over data
//! ingested through the `BlockWriter`. Input data lives in `examples/data/`
//! (CSV web-request logs) and is embedded at compile time with `include_str!`.
//!
//! 1. **Scan / filter / project jobs** (single stage). Each job is executed by
//!    whichever worker holds the source block.
//! 2. **Grouped aggregate job** (two stages). Per-block partial aggregates
//!    shuffle records into 4 keyed partitions, then a final reduce task per
//!    partition writes the output file back into the coordinator filesystem.
//!
//! Job progress is polled via `GetAnalysisJob` (printed as it transitions
//! PENDING → RUNNING → SUCCEEDED, along with per-task execution details) and
//! the result files are read back from the coordinator FS with `BlockReader`.
//!
//! Run it with:
//!
//! ```sh
//! cargo run --release -p quark-examples --example analysis_pipeline -- 4
//! ```

use bytes::Bytes;
use quark_client::prelude::*;
use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_test_support::{Cluster, print_tasks, read_sink, wait_for_job};
use tempfile::TempDir;

const DEFAULT_WORKERS: u64 = 4;

const REQUESTS_A: &str = include_str!("data/requests-a.csv");
const REQUESTS_B: &str = include_str!("data/requests-b.csv");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt::try_init();

    let worker_count = std::env::args()
        .nth(1)
        .and_then(|arg| arg.parse().ok())
        .unwrap_or(DEFAULT_WORKERS);
    if worker_count == 0 {
        anyhow::bail!("worker count must be at least 1");
    }

    let temp_dir = TempDir::new()?;
    println!("\n=== booting cluster ({worker_count} workers) ===");
    let cluster = Cluster::boot(temp_dir.path(), worker_count).await?;
    cluster.print_topology();

    let mut admin = cluster.connect(ClientIdentity::new_client(100)).await?;
    for dir in [
        "/events",
        "/out",
        "/out/requests-a",
        "/out/requests-b",
        "/out/by-region",
    ] {
        admin.create_directory(dir).await?;
        println!("  created {dir}");
    }

    println!("\n=== ingesting data ===");
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default().with_coordinator(cluster.coordinator_uri()),
        ClientIdentity::new_client(101),
    )
    .await?;
    for (name, data) in [
        ("requests-a.csv", REQUESTS_A),
        ("requests-b.csv", REQUESTS_B),
    ] {
        let remote_path = format!("/events/{name}");
        writer
            .upload_data(Bytes::from_static(data.as_bytes()), &remote_path)
            .await?;
        println!("  wrote {} bytes -> {remote_path}", data.len());
    }

    let schema = Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("response_time_ms", DataType::Int64, true),
    ])?;

    let ctx = QuarkContext::connect_with_identity(
        cluster.coordinator_uri(),
        ClientIdentity::new_client(102),
    )
    .await?;

    run_scan_job(
        &cluster,
        &ctx,
        &schema,
        "/events/requests-a.csv",
        "/out/requests-a",
    )
    .await?;
    run_scan_job(
        &cluster,
        &ctx,
        &schema,
        "/events/requests-b.csv",
        "/out/requests-b",
    )
    .await?;
    run_aggregate_job(&cluster, &ctx, &schema).await?;

    println!("\n=== done ===");
    Ok(())
}

async fn run_scan_job(
    cluster: &Cluster,
    ctx: &QuarkContext,
    schema: &Schema,
    csv_path: &str,
    sink: &str,
) -> anyhow::Result<()> {
    println!("\n=== scan/filter job: {csv_path} -> {sink} ===");
    println!("  select rows with status >= 500 and add an `is_error` column");
    let submission = ctx
        .csv(csv_path, schema.clone())
        .filter(col("status").gt_eq(lit(500_i64)))?
        .with_column("is_error", col("status").gt_eq(lit(500_i64)))?
        .select([col("path"), col("region"), col("is_error")])?
        .save(sink, OutputFormat::JsonLines)
        .await?;
    println!("  submitted job {}", submission.job_id);

    let status = wait_for_job(cluster, &submission.job_id).await?;
    print_tasks(cluster, &status);
    read_sink(cluster, sink).await?;
    Ok(())
}

async fn run_aggregate_job(
    cluster: &Cluster,
    ctx: &QuarkContext,
    schema: &Schema,
) -> anyhow::Result<()> {
    println!("\n=== grouped aggregate: /events/requests-a.csv -> /out/by-region ===");
    println!("  partial aggregates shuffle records into 4 partitions; a final");
    println!("  reduce task per partition writes the grouped result");
    let submission = ctx
        .csv("/events/requests-a.csv", schema.clone())
        .aggregate(
            [col("region")],
            [
                count().alias("requests"),
                avg(col("response_time_ms")).alias("avg_response_time_ms"),
            ],
        )?
        .save("/out/by-region", OutputFormat::JsonLines)
        .await?;
    println!("  submitted job {}", submission.job_id);

    let status = wait_for_job(cluster, &submission.job_id).await?;
    print_tasks(cluster, &status);
    read_sink(cluster, "/out/by-region").await?;
    Ok(())
}
