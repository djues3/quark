//! Client-only version of quark-examples/examples/nyc_taxi.rs.
//! Upload once, then analyze repeatedly on an existing cluster.
use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient, QuarkContext,
    prelude::*,
};
use quark_core::proto;
use std::{
    num::{NonZeroU64, NonZeroUsize},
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

#[derive(Parser)]
#[command(about = "Upload or analyze NYC taxi CSV on an existing Quark cluster")]
struct Args {
    #[arg(
        long,
        global = true,
        env = "QUARK_COORDINATOR",
        default_value = "http://[::1]:50000"
    )]
    coordinator: String,
    #[arg(long, global = true, default_value = "3600")]
    timeout_secs: NonZeroU64,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Upload CSV and print its remote path for subsequent analysis
    Upload(UploadArgs),
    /// Analyze an already uploaded CSV (does not need the local dataset)
    Analyze(AnalyzeArgs),
}

#[derive(clap::Args)]
struct UploadArgs {
    /// Defaults to datasets/yellow_tripdata_2026-05.csv in the workspace
    #[arg(long)]
    dataset: Option<PathBuf>,
    #[arg(long, default_value = "8")]
    block_size_mib: NonZeroUsize,
    /// Upload only the first N data records, plus the header (no embedded newlines)
    #[arg(long)]
    rows: Option<NonZeroUsize>,
}

#[derive(clap::Args)]
struct AnalyzeArgs {
    /// Remote CSV path printed by upload, or a CSV uploaded with quark-cli put
    #[arg(long)]
    input: String,
    /// Save the small aggregate result as local JSONL; never overwrite
    #[arg(long)]
    output: Option<PathBuf>,
    /// Delete this run's results and shuffle artifacts after successful completion;
    /// the uploaded input is always preserved
    #[arg(long)]
    cleanup: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tokio::time::timeout(Duration::from_secs(args.timeout_secs.get()), async {
        match &args.command {
            Command::Upload(options) => upload(&args, options).await,
            Command::Analyze(options) => analyze(&args, options).await,
        }
    }).await.context("NYC taxi client timed out (input is preserved; a submitted job may still be running and result cleanup may be incomplete)")?
}

async fn create_run_directory(client: &mut CoordinatorClient) -> Result<String> {
    // Concurrent uploads/analyses may create the shared parent simultaneously.
    if let Err(error) = client.create_directory("/taxi").await {
        match error {
            quark_client::ClientError::Rpc(status)
                if status.code() == tonic::Code::AlreadyExists => {}
            error => return Err(error.into()),
        }
    }
    let root = format!("/taxi/{}", uuid::Uuid::now_v7());
    client.create_directory(&root).await?;
    Ok(root)
}

async fn upload(args: &Args, options: &UploadArgs) -> Result<()> {
    let dataset = options
        .dataset
        .clone()
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../datasets/yellow_tripdata_2026-05.csv")
        })
        .canonicalize()
        .context("locate the NYC taxi CSV (use --dataset PATH)")?;
    ensure!(dataset.is_file(), "dataset must be a CSV file");
    let identity = ClientIdentity::new_client(u64::from(std::process::id()));
    let mut client = CoordinatorClient::connect(args.coordinator.clone(), identity).await?;
    let root = create_run_directory(&mut client).await?;
    let input = format!("{root}/trips.csv");
    println!("Uploading input to {input}");

    let sample_dir = options.rows.map(|_| tempfile::tempdir()).transpose()?;
    let upload_path = if let Some(rows) = options.rows {
        let sample = sample_dir.as_ref().unwrap().path().join("sample.csv");
        let actual = sample_csv(&dataset, &sample, rows.get()).await?;
        println!("Selected {actual} data rows from {}", dataset.display());
        sample
    } else {
        dataset.to_owned()
    };
    let file = tokio::fs::File::open(&upload_path).await?;
    let bytes = file.metadata().await?.len();
    let block_size = options
        .block_size_mib
        .get()
        .checked_mul(1024 * 1024)
        .context("block size overflow")?;
    println!(
        "Uploading {:.1} MiB in {} MiB blocks (replication is configured by the coordinator)",
        bytes as f64 / 1048576.0,
        options.block_size_mib
    );
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(&args.coordinator)
            .with_block_size(block_size),
        identity,
    )
    .await?;
    let progress = Arc::new(AtomicU64::new(0));
    let reader = CountingReader {
        inner: file,
        bytes: progress.clone(),
    };
    let upload = writer.upload_from_reader(reader, usize::try_from(bytes)?, &input);
    tokio::pin!(upload);
    let start = Instant::now();
    let mut ticker = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            result = &mut upload => { result.context("upload taxi data")?; break; }
            _ = ticker.tick() => {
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
            let blocks = client.get_file_blocks(&input).await?;
            if blocks.blocks.iter().map(|block| block.size).sum::<u64>() == bytes {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("source block sizes were not published")??;

    println!("Uploaded input: {input}");
    println!(
        "Analyze with: nyc_taxi --coordinator '{}' analyze --input '{input}'",
        args.coordinator
    );
    Ok(())
}

async fn analyze(args: &Args, options: &AnalyzeArgs) -> Result<()> {
    if let Some(output) = &options.output {
        ensure!(
            !output.exists(),
            "output already exists: {}",
            output.display()
        );
    }
    let identity = ClientIdentity::new_client(u64::from(std::process::id()));
    let mut client = CoordinatorClient::connect(args.coordinator.clone(), identity).await?;
    let inode = client.stat(&options.input).await?;
    ensure!(
        matches!(inode.info, Some(proto::i_node::Info::FileInfo(_))),
        "--input must be a remote CSV file"
    );
    // Own only this fresh result namespace, never the reused input directory.
    let root = create_run_directory(&mut client).await?;
    let output = format!("{root}/by-payment");
    client.create_directory(&output).await?;
    println!("Analysis results: {output}");

    let schema = Schema::new([
        Field::new("payment_type", DataType::Int64, true),
        Field::new("trip_distance", DataType::Float64, true),
        Field::new("fare_amount", DataType::Float64, true),
        Field::new("tip_amount", DataType::Float64, true),
        Field::new("total_amount", DataType::Float64, true),
    ])?;
    let ctx = QuarkContext::connect_with_identity(&args.coordinator, identity).await?;
    let start = Instant::now();
    let job = ctx
        .csv(&options.input, schema)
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
        .save(&output, OutputFormat::JsonLines)
        .await?;
    println!(
        "Analysis job {}: all trips grouped by payment_type (including refunds/negative amounts)",
        job.job_id
    );
    let mut previous = None;
    let terminal = loop {
        let status = client.get_analysis_job(&job.job_id).await?;
        let progress = (status.status, status.completed_tasks, status.failed_tasks);
        if previous != Some(progress) {
            println!(
                "  {}/{} tasks complete, {} failed ({:?})",
                status.completed_tasks,
                status.total_tasks,
                status.failed_tasks,
                start.elapsed()
            );
            previous = Some(progress);
        }
        match proto::AnalysisJobStatus::try_from(status.status)? {
            proto::AnalysisJobStatus::Succeeded | proto::AnalysisJobStatus::Failed => break status,
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    };
    // Success means all task uploads have finished. A failed job can still have
    // workers processing cancellation, so preserve its data for diagnostics.
    if terminal.status == proto::AnalysisJobStatus::Failed as i32 {
        anyhow::bail!(
            "analysis failed: {} (remote data preserved)",
            terminal.error.unwrap_or_default()
        );
    }
    // Also preserve results if downloading or saving the summary fails.
    read_results(args, options, &mut client, identity, &output, start).await?;
    if options.cleanup {
        let artifacts = format!("/_quark/analysis/{}", job.job_id);
        let mut cleanup = Ok(());
        for path in [&root, &artifacts] {
            match client.delete(path, true).await {
                Ok(()) => println!("Deleted {path}"),
                Err(error) => {
                    eprintln!("Cleanup failed for {path}: {error}");
                    if cleanup.is_ok() {
                        cleanup = Err(anyhow::Error::from(error));
                    }
                }
            }
        }
        cleanup
    } else {
        Ok(())
    }
}

async fn read_results(
    args: &Args,
    options: &AnalyzeArgs,
    client: &mut CoordinatorClient,
    identity: ClientIdentity,
    output: &str,
    start: Instant,
) -> Result<()> {
    let mut reader = BlockReader::new(args.coordinator.clone(), identity).await?;
    let mut rows = Vec::new();
    for entry in client.list_directory(output).await? {
        let bytes = reader
            .read_to_bytes(&format!("{output}/{}", entry.name))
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
    println!("Analyzed {trips} trips in {:?}", start.elapsed());
    if let Some(output) = &options.output {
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
