use colored::*;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

const WORKER_COUNT: usize = 3;
const COLORS: [Color; WORKER_COUNT] = [Color::Magenta, Color::Green, Color::Red];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::path::Path::new("/tmp/quark").exists() {
        let _ = std::fs::remove_dir_all("/tmp/quark");
    }

    // 1. Pre-build binaries to avoid cargo lock contention during startup
    println!("{}", "Building binaries...".bold().yellow());
    let status = Command::new("cargo")
        .args([
            "build",
            "--bin",
            "quark-coordinator",
            "--bin",
            "quark-worker",
        ])
        .status()
        .await?;

    if !status.success() {
        eprintln!("Build failed");
        return Ok(());
    }

    println!("{}", "Starting Cluster...".bold().green());

    // Channel for log messages: (Process Name, Log Line, Color)
    let (tx, mut rx) = mpsc::channel::<(String, String, Color)>(100);

    // 2. Start Coordinator
    spawn_process(
        "COORDINATOR",
        "quark-coordinator",
        vec![], // Add args if needed
        Color::Cyan,
        tx.clone(),
    );

    // Wait for coordinator to be ready (naive sleep, better to check for "Listening" log)
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    // 3. Start Workers
    for i in 1..=WORKER_COUNT {
        spawn_process(
            &format!("WORKER-{}   ", i),
            "quark-worker",
            vec![
                "--listen-addr".to_string(),
                "127.0.0.1:0".to_string(),
                "--data-dir".to_string(),
                format!("/tmp/quark/node_{}", i),
            ],
            COLORS[i - 1],
            tx.clone(),
        );
    }

    // Drop our sender so the channel closes when all children die (optional)
    drop(tx);

    // 4. Log Loop
    while let Some((name, line, color)) = rx.recv().await {
        println!("{} | {}", name.color(color).bold(), line);
    }

    Ok(())
}

fn spawn_process(
    name: &str,
    bin_name: &str,
    args: Vec<String>,
    color: Color,
    tx: mpsc::Sender<(String, String, Color)>,
) {
    let name = name.to_string();
    let bin_name = bin_name.to_string();

    tokio::spawn(async move {
        // IMPORTANT: kill_on_drop(true) ensures that if this task is cancelled
        // (e.g. main panics or we implement Ctrl+C handling), the child process dies.
        let mut cmd = Command::new("cargo");
        cmd.arg("run")
            .arg("--quiet") // Don't print "Running `target/...`"
            .arg("--bin")
            .arg(&bin_name)
            .arg("--")
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("RUST_LOG", "quark_coordinator=debug,quark_worker=debug")
            .kill_on_drop(true);

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Failed to spawn {}: {}", name, e);
                return;
            }
        };

        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();

        // Stream STDOUT
        let tx_out = tx.clone();
        let name_out = name.clone();
        tokio::spawn(async move {
            let reader = BufReader::new(stdout);
            let mut lines = reader.lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let _ = tx_out.send((name_out.clone(), line, color)).await;
            }
        });

        // Stream STDERR (Red text)
        let tx_err = tx.clone();
        let name_err = name.clone();
        tokio::spawn(async move {
            let reader = BufReader::new(stderr);
            let mut lines = reader.lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let _ = tx_err.send((name_err.clone(), line, Color::Red)).await;
            }
        });

        let _ = child.wait().await;

        let _ = tx
            .send((name, "Process exited".to_string(), Color::Red))
            .await;
    });
}
