//! Upload a local NYC taxi CSV and aggregate it using real server processes.
//! See quark-examples/README.md for build/run commands and cleanup behavior.
#[path = "support/process_cluster.rs"]
mod process_cluster;

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use process_cluster::{ProcessCluster, binary_directory, reserve_address};
use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient, QuarkContext,
    WorkerClient, prelude::*,
};
use quark_core::proto;
use std::{
    num::{NonZeroU8, NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader, ReadBuf};

const INPUT: &str = "/taxi/trips.csv";
const OUTPUT: &str = "/taxi/by-payment";

#[derive(Parser)]
#[command(
    about = "Upload NYC taxi CSV, analyze it on child server processes, then remove cluster storage"
)]
struct Args {
    /// CSV file; defaults to datasets/yellow_tripdata_2026-05.csv in the workspace
    #[arg(long)]
    dataset: Option<PathBuf>,
    #[arg(long, default_value = "3")]
    workers: NonZeroU8,
    /// Copies of each block (one avoids tripling local disk usage)
    #[arg(long, default_value = "1")]
    replicas: NonZeroU8,
    #[arg(long, default_value = "8")]
    block_size_mib: NonZeroUsize,
    #[arg(long, default_value = "2")]
    compute_threads: NonZeroUsize,
    /// Upload only the first N data records, plus the header
    #[arg(long)]
    rows: Option<NonZeroUsize>,
    /// Existing directory in which to create disposable cluster storage
    #[arg(long)]
    storage_parent: Option<PathBuf>,
    /// Save the small aggregate result as local JSONL before cleanup
    #[arg(long)]
    output: Option<PathBuf>,
    /// Directory containing prebuilt quark-coordinator and quark-worker binaries
    #[arg(long)]
    bin_dir: Option<PathBuf>,
    /// Overall startup/upload/analysis deadline
    #[arg(long, default_value = "3600")]
    timeout_secs: NonZeroU64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.replicas <= args.workers,
        "--replicas must not exceed --workers"
    );
    let dataset = args
        .dataset
        .clone()
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../datasets/yellow_tripdata_2026-05.csv")
        })
        .canonicalize()
        .context("locate the NYC taxi CSV (use --dataset PATH)")?;
    ensure!(dataset.is_file(), "dataset must be a CSV file");
    let binaries = args
        .bin_dir
        .clone()
        .map(Ok)
        .unwrap_or_else(binary_directory)?;
    let binaries = binaries.canonicalize()?;
    for name in ["quark-coordinator", "quark-worker"] {
        ensure!(
            binaries.join(name).is_file(),
            "Missing {name} in {}. Build the server binaries with the same profile as this example; see quark-examples/README.md",
            binaries.display()
        );
    }
    if let Some(output) = &args.output {
        ensure!(
            !output.exists(),
            "output already exists: {}",
            output.display()
        );
    }
    // Install handlers before starting children so cleanup also covers startup.
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let interrupted = async {
        #[cfg(unix)]
        tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    let mut cluster = ProcessCluster::new(args.storage_parent.as_deref())?;
    let result = tokio::select! {
        result = run(&args, &dataset, &binaries, &mut cluster) => result,
        _ = interrupted => Err(anyhow::anyhow!("Interrupted")),
        _ = tokio::time::sleep(Duration::from_secs(args.timeout_secs.get())) => Err(anyhow::anyhow!("Example timed out")),
    };
    if result.is_err() {
        cluster.print_log_tails();
    }
    let cleanup = cluster.shutdown();
    // Report cleanup failures even if the workload also failed.
    if let Err(error) = &cleanup {
        eprintln!("Cleanup failed: {error:#}");
    }
    result.and(cleanup)
}

async fn run(
    args: &Args,
    dataset: &Path,
    binaries: &Path,
    cluster: &mut ProcessCluster,
) -> Result<()> {
    let (reservation, addr) = reserve_address()?;
    cluster.uri = format!("http://{addr}");
    drop(reservation);
    cluster.spawn(
        "coordinator",
        &binaries.join("quark-coordinator"),
        &[
            "--listen-addr".into(),
            addr.to_string(),
            "--default-replication-factor".into(),
            args.replicas.to_string(),
            "--wal-path".into(),
            cluster.path().join("coordinator.wal").display().to_string(),
        ],
    )?;
    let mut client = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            cluster.check()?;
            if let Ok(Ok(mut client)) = tokio::time::timeout(
                Duration::from_secs(1),
                CoordinatorClient::connect(cluster.uri.clone(), ClientIdentity::new_client(100)),
            )
            .await
                && client.stat("/").await.is_ok()
            {
                break Ok::<_, anyhow::Error>(client);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("coordinator did not become ready")??;

    for index in 0..args.workers.get() {
        let (reservation, addr) = reserve_address()?;
        drop(reservation);
        cluster.spawn(
            &format!("worker-{index}"),
            &binaries.join("quark-worker"),
            &[
                "--listen-addr".into(),
                addr.to_string(),
                "--advertise-addr".into(),
                addr.to_string(),
                "--coordinator-addr".into(),
                cluster.uri.clone(),
                "--data-dir".into(),
                cluster
                    .path()
                    .join(format!("worker-{index}"))
                    .display()
                    .to_string(),
                "--compute-threads".into(),
                args.compute_threads.to_string(),
                "--log-name".into(),
                format!("quark-worker-{index}"),
            ],
        )?;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                cluster.check()?;
                let ready = tokio::time::timeout(Duration::from_secs(1), async {
                    let mut worker = WorkerClient::connect(format!("http://{addr}")).await?;
                    worker.download_block(proto::BlockId::default()).await
                }).await;
                if matches!(ready, Ok(Err(quark_client::ClientError::Rpc(status))) if status.code() == tonic::Code::NotFound) { break; }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok::<_, anyhow::Error>(())
        }).await.context("worker did not become ready")??;
    }
    client.create_directory("/taxi").await?;
    client.create_directory(OUTPUT).await?;
    let upload_path = if let Some(rows) = args.rows {
        let sample = cluster.path().join("sample.csv");
        let actual = sample_csv(dataset, &sample, rows.get()).await?;
        println!("Selected {actual} data rows from {}", dataset.display());
        sample
    } else {
        dataset.to_owned()
    };
    let file = tokio::fs::File::open(&upload_path).await?;
    let bytes = file.metadata().await?.len();
    let block_size = args
        .block_size_mib
        .get()
        .checked_mul(1024 * 1024)
        .context("block size overflow")?;
    println!(
        "Uploading {:.1} MiB in {} MiB blocks, {} replica(s)",
        bytes as f64 / 1048576.0,
        args.block_size_mib,
        args.replicas
    );
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(&cluster.uri)
            .with_block_size(block_size),
        ClientIdentity::new_client(101),
    )
    .await?;
    let progress = Arc::new(AtomicU64::new(0));
    let reader = CountingReader {
        inner: file,
        bytes: progress.clone(),
    };
    let upload = writer.upload_from_reader(reader, usize::try_from(bytes)?, INPUT);
    tokio::pin!(upload);
    let start = Instant::now();
    let mut ticker = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            result = &mut upload => { result.context("upload taxi data")?; break; }
            _ = ticker.tick() => {
                cluster.check()?;
                println!("  read {:.1}/{:.1} MiB for upload ({:.1}s)",
                    progress.load(Ordering::Relaxed) as f64 / 1048576.0,
                    bytes as f64 / 1048576.0, start.elapsed().as_secs_f64());
            }
        }
    }
    println!("Upload completed in {:?}", start.elapsed());
    // Final block sizes arrive via heartbeats. Wait before dispatching scans.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            cluster.check()?;
            let blocks = client.get_file_blocks(INPUT).await?;
            if blocks.blocks.iter().map(|block| block.size).sum::<u64>() == bytes {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("source block sizes were not published")??;

    let schema = Schema::new([
        Field::new("payment_type", DataType::Int64, true),
        Field::new("trip_distance", DataType::Float64, true),
        Field::new("fare_amount", DataType::Float64, true),
        Field::new("tip_amount", DataType::Float64, true),
        Field::new("total_amount", DataType::Float64, true),
    ])?;
    let ctx =
        QuarkContext::connect_with_identity(&cluster.uri, ClientIdentity::new_client(102)).await?;
    let start = Instant::now();
    let job = ctx
        .csv(INPUT, schema)
        .aggregate(
            [col("payment_type")],
            [
                count().alias("trips"),
                sum(col("trip_distance")).alias("total_distance_miles"),
                avg(col("trip_distance")).alias("avg_distance_miles"),
                avg(col("fare_amount")).alias("avg_fare"),
                sum(col("tip_amount")).alias("total_tips"),
                sum(col("total_amount")).alias("total_amount"),
            ],
        )?
        .save(OUTPUT, OutputFormat::JsonLines)
        .await?;
    println!(
        "Analysis job {}: all trips grouped by payment_type (including refunds/negative amounts)",
        job.job_id
    );
    let mut previous = None;
    loop {
        cluster.check()?;
        let status = client.get_analysis_job(&job.job_id).await?;
        let progress = (status.status, status.completed_tasks, status.failed_tasks);
        if previous != Some(progress) {
            println!(
                "  {}/{} tasks complete, {} failed ({:?})",
                status.completed_tasks,
                status.total_tasks,
                status.failed_tasks,
                start.elapsed(),
            );
            previous = Some(progress);
        }
        match proto::AnalysisJobStatus::try_from(status.status)? {
            proto::AnalysisJobStatus::Succeeded => break,
            proto::AnalysisJobStatus::Failed => {
                bail!("analysis failed: {}", status.error.unwrap_or_default())
            }
            _ => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
    let mut reader = BlockReader::new(cluster.uri.clone(), ClientIdentity::new_client(103)).await?;
    let mut rows = Vec::new();
    for entry in client.list_directory(OUTPUT).await? {
        let bytes = reader
            .read_to_bytes(&format!("{OUTPUT}/{}", entry.name))
            .await?;
        for line in std::str::from_utf8(&bytes)?.lines() {
            rows.push(serde_json::from_str::<serde_json::Value>(line)?);
        }
    }
    rows.sort_by_key(|row| row["payment_type"].as_i64());
    println!("\nResults (payment codes are preserved from the dataset):");
    let mut jsonl = String::new();
    let mut trips = 0;
    for row in rows {
        trips += row["trips"].as_u64().context("invalid trip count")?;
        println!("{}", serde_json::to_string_pretty(&row)?);
        jsonl.push_str(&serde_json::to_string(&row)?);
        jsonl.push('\n');
    }
    println!(
        "Analyzed {trips} trips in {:?}",
        start.elapsed().as_secs_f64()
    );
    if let Some(output) = &args.output {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(output)
            .await?;
        file.write_all(jsonl.as_bytes()).await?;
        file.flush().await?;
        println!("Saved results to {}", output.display());
    }
    Ok(())
}

async fn sample_csv(input: &Path, output: &Path, rows: usize) -> Result<usize> {
    let mut input = BufReader::new(tokio::fs::File::open(input).await?);
    let mut output = tokio::fs::File::create(output).await?;
    let mut line = Vec::new();
    ensure!(
        input.read_until(b'\n', &mut line).await? > 0,
        "CSV is missing its header"
    );
    output.write_all(&line).await?;
    let mut actual = 0;
    for _ in 0..rows {
        line.clear();
        if input.read_until(b'\n', &mut line).await? == 0 {
            break;
        }
        output.write_all(&line).await?;
        actual += 1;
    }
    output.flush().await?;
    Ok(actual)
}

struct CountingReader<R> {
    inner: R,
    bytes: Arc<AtomicU64>,
}
impl<R: AsyncRead + Unpin> AsyncRead for CountingReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.bytes
            .fetch_add((buf.filled().len() - before) as u64, Ordering::Relaxed);
        result
    }
}
