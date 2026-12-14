//! Client-only ClickBench subset. Upload once, then benchmark an existing cluster.
//! See quark-cli/HITS.md for query numbers, schema choices, and timing semantics.
#[path = "hits/mod.rs"]
mod hits;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use quark_cli::progress::{ProgressReader, transfer_bar};
use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient, QuarkContext,
    prelude::OutputFormat,
};
use quark_core::proto;
use std::{
    num::{NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader,
};

#[derive(Parser)]
#[command(about = "Upload or benchmark ClickBench Hits CSV/Parquet on an existing Quark cluster")]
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
    /// Upload ClickBench CSV (105 columns, headerless) or Parquet dataset
    Upload(UploadArgs),
    /// Run supported queries against a previously uploaded CSV or Parquet dataset
    Analyze(AnalyzeArgs),
}

#[derive(clap::Args)]
struct UploadArgs {
    /// Defaults to datasets/hits.csv in the workspace
    #[arg(long)]
    dataset: Option<PathBuf>,
    #[arg(long, default_value = "8")]
    block_size_mib: NonZeroUsize,
    /// Upload only the first N physical records; the CSV must be headerless
    #[arg(long)]
    rows: Option<NonZeroUsize>,
}

#[derive(clap::Args)]
struct AnalyzeArgs {
    #[arg(long)]
    input: String,
    /// Read five-column dataset: EventDate, UserID, URL, ResolutionWidth, AdvEngineID
    #[arg(long)]
    pruned: bool,
    /// Read Parquet input instead of headerless CSV (auto-enabled when --input ends with .parquet)
    #[arg(long)]
    parquet: bool,
    /// One-based query numbers in the supplied ClickBench list.
    /// Defaults to all pruned-supported queries with `--pruned`, or all supported queries otherwise.
    #[arg(long, value_delimiter = ',', value_parser = hits::queries::parse_query)]
    queries: Option<Vec<u8>>,
    #[arg(long, default_value = "1")]
    repetitions: NonZeroUsize,
    /// Untimed/reported-separately runs before measured runs of each query
    #[arg(long, default_value = "0")]
    warmups: usize,
    /// Completion detection adds up to approximately this interval to timing
    #[arg(long, default_value = "25")]
    poll_ms: NonZeroU64,
    /// Write measured runs, timings, and query results as JSONL; never overwrite
    #[arg(long)]
    output: Option<PathBuf>,
    /// Delete only this suite's results/artifacts, after all runs succeed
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
    })
    .await
    .context(
        "Hits client timed out (remote data preserved; a submitted job may still be running)",
    )?
}

async fn create_run_directory(client: &mut CoordinatorClient) -> Result<String> {
    if let Err(error) = client.create_directory("/hits").await {
        match error {
            quark_client::ClientError::Rpc(status)
                if status.code() == tonic::Code::AlreadyExists => {}
            error => return Err(error.into()),
        }
    }
    let root = format!("/hits/{}", uuid::Uuid::now_v7());
    client.create_directory(&root).await?;
    Ok(root)
}

fn is_parquet_path(path: impl AsRef<Path>) -> bool {
    path.as_ref()
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
}

async fn upload(args: &Args, options: &UploadArgs) -> Result<()> {
    let dataset = options
        .dataset
        .clone()
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../datasets/hits.csv"))
        .canonicalize()
        .context("locate the Hits dataset (use --dataset PATH)")?;
    ensure!(dataset.is_file(), "dataset must be a file");
    let is_parquet = is_parquet_path(&dataset);
    if is_parquet {
        ensure!(
            options.rows.is_none(),
            "--rows is only supported for CSV datasets, not Parquet"
        );
    }

    let block_size = options
        .block_size_mib
        .get()
        .checked_mul(1024 * 1024)
        .context("block size overflow")?;
    let identity = ClientIdentity::new_client(u64::from(std::process::id()));
    let mut client = CoordinatorClient::connect(args.coordinator.clone(), identity).await?;
    let root = create_run_directory(&mut client).await?;
    let input = if is_parquet {
        format!("{root}/hits.parquet")
    } else {
        format!("{root}/hits.csv")
    };
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(&args.coordinator)
            .with_block_size(block_size),
        identity,
    )
    .await?;

    let bytes = if is_parquet {
        let bytes = tokio::fs::metadata(&dataset).await?.len();
        ensure!(bytes > 0, "dataset must not be empty");
        println!(
            "Uploading Parquet {:.1} MiB to {input} in {} MiB blocks",
            bytes as f64 / 1048576.0,
            options.block_size_mib
        );
        let start = Instant::now();
        writer
            .upload_file(&dataset, &input)
            .await
            .context("upload Hits Parquet data")?;
        let elapsed = start.elapsed();
        println!(
            "Upload completed in {elapsed:?} ({:.2} MiB/s average)",
            bytes as f64 / 1048576.0 / elapsed.as_secs_f64().max(f64::EPSILON)
        );
        bytes
    } else {
        let mut file = tokio::fs::File::open(&dataset).await?;
        let bytes = if let Some(rows) = options.rows {
            // BlockWriter requires the exact byte count before allocating blocks.
            // Scan with bounded memory, then upload directly from the same file.
            println!("Locating the end of the first {rows} data rows...");
            let (bytes, actual) = prefix_size(&mut BufReader::new(&mut file), rows.get()).await?;
            file.rewind().await?;
            println!("Selected {actual} data rows from {}", dataset.display());
            bytes
        } else {
            file.metadata().await?.len()
        };
        ensure!(bytes > 0, "dataset must not be empty");
        println!(
            "Uploading {:.1} MiB to {input} in {} MiB blocks",
            bytes as f64 / 1048576.0,
            options.block_size_mib
        );
        let upload_size = usize::try_from(bytes)?;
        let bar = transfer_bar(bytes, "uploading");
        bar.enable_steady_tick(Duration::from_millis(250));
        let reader = ProgressReader::new(file.take(bytes), bar.clone());
        let start = Instant::now();
        let result = writer.upload_from_reader(reader, upload_size, &input).await;
        let elapsed = start.elapsed();
        // Clear on failure as well, before printing the error.
        bar.finish_and_clear();
        result.context("upload Hits data")?;
        println!(
            "Upload completed in {elapsed:?} ({:.2} MiB/s average)",
            bytes as f64 / 1048576.0 / elapsed.as_secs_f64().max(f64::EPSILON)
        );
        bytes
    };
    // Scans need final block sizes, which are published by worker heartbeats.
    println!("Waiting for workers to publish source block sizes...");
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
        "Analyze with: hits --coordinator '{}' analyze --input '{input}'",
        args.coordinator
    );
    Ok(())
}

async fn analyze(args: &Args, options: &AnalyzeArgs) -> Result<()> {
    let queries = match &options.queries {
        Some(queries) => {
            if options.pruned {
                for &query in queries {
                    ensure!(
                        hits::queries::PRUNED_SUPPORTED.contains(&query),
                        "query {query} requires full-width Hits CSV and is not supported with --pruned (pruned queries: {:?})",
                        hits::queries::PRUNED_SUPPORTED
                    );
                }
            }
            queries.clone()
        }
        None if options.pruned => hits::queries::PRUNED_SUPPORTED.to_vec(),
        None => hits::queries::SUPPORTED.to_vec(),
    };
    let mut local = if let Some(path) = &options.output {
        Some(
            tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .await
                .with_context(|| {
                    format!(
                        "create measurement file {} (never overwrite)",
                        path.display()
                    )
                })?,
        )
    } else {
        None
    };
    let identity = ClientIdentity::new_client(u64::from(std::process::id()));
    let mut client = CoordinatorClient::connect(args.coordinator.clone(), identity).await?;
    let inode = client.stat(&options.input).await?;
    ensure!(
        matches!(inode.info, Some(proto::i_node::Info::FileInfo(_))),
        "--input must be a remote file"
    );
    let use_parquet = options.parquet || is_parquet_path(&options.input);
    let root = create_run_directory(&mut client).await?;
    println!("Analysis results: {root}");
    let ctx = QuarkContext::connect_with_identity(&args.coordinator, identity).await?;
    let mut reader = BlockReader::new(args.coordinator.clone(), identity).await?;
    let mut artifacts = Vec::new();
    for (selection, &query) in queries.iter().enumerate() {
        for (warmup, runs) in [(true, options.warmups), (false, options.repetitions.get())] {
            for run in 1..=runs {
                let output = format!(
                    "{root}/selection-{selection}-q{query}-{}-{run}",
                    if warmup { "warmup" } else { "run" }
                );
                client.create_directory(&output).await?;
                let dataset =
                    hits::queries::build(&ctx, &options.input, query, options.pruned, use_parquet)?;
                let start = Instant::now();
                let job = dataset.save(&output, OutputFormat::JsonLines).await?;
                println!(
                    "Analysis job {}: query {query}, {} {run}",
                    job.job_id,
                    if warmup { "warmup" } else { "run" }
                );
                let metrics = loop {
                    let status = client.get_analysis_job(&job.job_id).await?;
                    match proto::AnalysisJobStatus::try_from(status.status)? {
                        proto::AnalysisJobStatus::Succeeded => break status.metrics,
                        proto::AnalysisJobStatus::Failed => anyhow::bail!(
                            "query {query} failed: {} (remote data preserved at {root})",
                            status.error.unwrap_or_default()
                        ),
                        _ => tokio::time::sleep(Duration::from_millis(options.poll_ms.get())).await,
                    }
                };
                let query_seconds = start.elapsed().as_secs_f64();
                let download = Instant::now();
                let rows = read_results(&mut client, &mut reader, &output).await?;
                let download_seconds = download.elapsed().as_secs_f64();
                if !warmup {
                    let measurement = serde_json::json!({
                        "query": query, "run": run, "job_id": job.job_id,
                        "input": options.input, "output": output,
                        "coordinator": args.coordinator, "poll_ms": options.poll_ms.get(),
                        "query_seconds": query_seconds, "download_seconds": download_seconds,
                        "metrics": metrics,
                        "result_rows": rows.len(), "results": rows,
                    });
                    let json = serde_json::to_string(&measurement)?;
                    println!("Measurement: {json}");
                    if let Some(file) = &mut local {
                        file.write_all(json.as_bytes()).await?;
                        file.write_all(b"\n").await?;
                        file.flush().await?;
                    }
                } else {
                    println!("Warmup query {query}: {query_seconds:.6}s (not a measured run)");
                }
                // Q20 is scan-only and does not create shuffle directories.
                if query != 20 {
                    artifacts.push(format!("/_quark/analysis/{}", job.job_id));
                }
            }
        }
    }
    // Never clean up failed jobs or touch the uploaded input / another suite.
    if options.cleanup {
        for path in artifacts.iter().chain(std::iter::once(&root)) {
            client
                .delete(path, true)
                .await
                .with_context(|| format!("cleanup {path}"))?;
        }
    }
    Ok(())
}

async fn read_results(
    client: &mut CoordinatorClient,
    reader: &mut BlockReader,
    output: &str,
) -> Result<Vec<serde_json::Value>> {
    let mut entries = client.list_directory(output).await?;
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let mut rows = Vec::new();
    for entry in entries {
        let bytes = reader
            .read_to_bytes(&format!("{output}/{}", entry.name))
            .await?;
        for line in std::str::from_utf8(&bytes)?.lines() {
            rows.push(serde_json::from_str(line)?);
        }
    }
    Ok(rows)
}

/// Find a physical-line prefix without buffering whole lines or writing files.
/// Includes row N's newline when present and counts an unterminated final row.
async fn prefix_size<R: AsyncBufRead + Unpin>(input: &mut R, rows: usize) -> Result<(u64, usize)> {
    let mut bytes = 0_u64;
    let mut actual = 0;
    let mut last_byte = None;
    while actual < rows {
        let buffer = input.fill_buf().await?;
        if buffer.is_empty() {
            if last_byte.is_some_and(|byte| byte != b'\n') {
                actual += 1;
            }
            break;
        }
        let mut consumed = buffer.len();
        for (index, &byte) in buffer.iter().enumerate() {
            if byte == b'\n' {
                actual += 1;
                if actual == rows {
                    consumed = index + 1;
                    break;
                }
            }
        }
        last_byte = Some(buffer[consumed - 1]);
        bytes = bytes
            .checked_add(consumed as u64)
            .context("CSV prefix size overflow")?;
        input.consume(consumed);
    }
    Ok((bytes, actual))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prefix_handles_boundaries_crlf_and_unterminated_eof() {
        for capacity in 1..=16 {
            for (data, limit, expected, actual) in [
                (&b"first\r\nsecond\nthird"[..], 1, &b"first\r\n"[..], 1),
                (
                    &b"first\r\nsecond\nthird"[..],
                    2,
                    &b"first\r\nsecond\n"[..],
                    2,
                ),
                (
                    &b"first\r\nsecond\nthird"[..],
                    9,
                    &b"first\r\nsecond\nthird"[..],
                    3,
                ),
                (&b"first\nsecond\n"[..], 9, &b"first\nsecond\n"[..], 2),
                (&b""[..], 1, &b""[..], 0),
                (&b"\n\nlast"[..], 2, &b"\n\n"[..], 2),
            ] {
                let mut input = BufReader::with_capacity(capacity, data);
                assert_eq!(
                    prefix_size(&mut input, limit).await.unwrap(),
                    (expected.len() as u64, actual)
                );
            }
        }
    }

    #[tokio::test]
    async fn prefix_handles_a_row_much_larger_than_the_scan_buffer() {
        let mut data = vec![b'x'; 100_000];
        data.extend_from_slice(b"\nnot uploaded\n");
        let mut input = BufReader::with_capacity(32, data.as_slice());
        assert_eq!(prefix_size(&mut input, 1).await.unwrap(), (100_001, 1));
    }

    #[test]
    fn parquet_extension_detection_is_case_insensitive() {
        assert!(is_parquet_path("/hits/data.parquet"));
        assert!(is_parquet_path("/hits/DATA.PARQUET"));
        assert!(is_parquet_path("hits.Parquet"));
        assert!(!is_parquet_path("/hits/hits.csv"));
        assert!(!is_parquet_path("/hits/parquet"));
    }
}
