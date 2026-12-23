use anyhow::bail;
use clap::Parser;
use colored::{Color, Colorize};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

const TEMP_DIR: &str = "/tmp/quark";
const DEFAULT_WORKERS: u32 = 4;

#[derive(Debug, Parser)]
struct CliArgs {
    /// Number of workers to start
    #[arg(short, long, default_value_t = DEFAULT_WORKERS)]
    workers: u32,

    /// Use release builds
    #[arg(long)]
    release: bool,

    #[arg(long, default_value_t = TEMP_DIR.to_string())]
    temp_dir: String,
}

struct ProcessConfig {
    name: String,
    bin_name: &'static str,
    args: Vec<String>,
    color: Color,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = CliArgs::parse();

    let _ = std::fs::remove_dir_all(&args.temp_dir);

    // Pre-build binaries to avoid cargo lock contention during startup
    println!("{}", "Building binaries...".bold().yellow());
    let mut build_args = vec![
        "build",
        "--bin",
        "quark-coordinator",
        "--bin",
        "quark-worker",
    ];
    if args.release {
        build_args.push("--release");
    }

    let status = Command::new("cargo").args(build_args).status().await?;

    if !status.success() {
        bail!("Build failed");
    }

    println!("{}", "Starting Cluster...".bold().green());

    // Build process configurations
    let mut processes = vec![ProcessConfig {
        name: "COORDINATOR".into(),
        bin_name: "quark-coordinator",
        args: vec![
            "--wal-path".into(),
            format!("{}/coordinator/coordinator.wal", args.temp_dir),
        ],
        color: Color::Cyan,
    }];

    for i in 1..=args.workers {
        processes.push(ProcessConfig {
            name: format!("WORKER-{i}"),
            bin_name: "quark-worker",
            args: vec![
                "--listen-addr".into(),
                "127.0.0.1:0".into(),
                "--data-dir".into(),
                format!("{}/node_{i}", args.temp_dir),
                "--log-name".into(),
                format!("quark-worker-{i}"),
            ],
            color: worker_color(i),
        });
    }

    let name_width = processes.iter().map(|p| p.name.len()).max().unwrap_or(0);

    let (tx, mut rx) = mpsc::channel::<(String, String, Color)>(400);

    let profile = if args.release { "release" } else { "debug" };

    spawn_process(&processes[0], name_width, tx.clone(), profile);
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    // Start workers
    for process in &processes[1..] {
        spawn_process(process, name_width, tx.clone(), profile);
    }

    drop(tx);

    while let Some((name, line, color)) = rx.recv().await {
        println!("{} | {}", name.color(color).bold(), line);
    }

    Ok(())
}

fn spawn_process(
    config: &ProcessConfig,
    name_width: usize,
    tx: mpsc::Sender<(String, String, Color)>,
    profile: &str,
) {
    let name = format!("{:width$}", config.name, width = name_width);
    let bin_name = format!("target/{profile}/{}", config.bin_name);
    let args = config.args.clone();
    let color = config.color;

    tokio::spawn(async move {
        let mut child = match Command::new(&bin_name)
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env(
                "RUST_LOG",
                std::env::var("RUST_LOG").unwrap_or_else(|_|
                "quark_coordinator=debug,quark_worker=debug,quark_core=debug,opentelemetry_sdk=off,info".into()))
            .kill_on_drop(true)
            .spawn()
        {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Failed to spawn {}: {e}", name.trim());
                return;
            }
        };

        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();

        stream_output(stdout, name.clone(), color, tx.clone());
        stream_output(stderr, name.clone(), Color::Red, tx.clone());

        let _ = child.wait().await;
        let _ = tx.send((name, "Process exited".into(), Color::Red)).await;
    });
}

fn stream_output<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
    reader: R,
    name: String,
    color: Color,
    tx: mpsc::Sender<(String, String, Color)>,
) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let _ = tx.send((name.clone(), line, color)).await;
        }
    });
}

fn worker_color(index: u32) -> Color {
    const COLORS: &[Color] = &[
        Color::Green,
        Color::Yellow,
        Color::Blue,
        Color::Magenta,
        Color::BrightGreen,
        Color::BrightYellow,
        Color::BrightBlue,
        Color::BrightMagenta,
        Color::BrightCyan,
        Color::BrightWhite,
    ];
    COLORS[(index as usize - 1) % COLORS.len()]
}
