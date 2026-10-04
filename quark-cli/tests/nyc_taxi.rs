//! Client upload/analysis separation and ownership-scoped cleanup.
use quark_client::ClientIdentity;
use quark_test_support::{Cluster, init_tracing};
use std::process::Output;
use tempfile::TempDir;

async fn invoke(cluster: &Cluster, args: &[&str]) -> Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_nyc_taxi"))
        .args([
            "--coordinator",
            &cluster.coordinator_uri,
            "--timeout-secs",
            "20",
        ])
        .args(args)
        .output()
        .await
        .unwrap()
}

fn successful(output: Output) -> String {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn value_after<'a>(output: &'a str, prefix: &str) -> &'a str {
    output
        .lines()
        .find_map(|line| line.strip_prefix(prefix))
        .unwrap()
}

fn analysis_paths(output: &str) -> (&str, String) {
    let results = value_after(output, "Analysis results: ");
    let root = results.strip_suffix("/by-payment").unwrap();
    let job = value_after(output, "Analysis job ")
        .split(':')
        .next()
        .unwrap();
    (root, format!("/_quark/analysis/{job}"))
}

#[tokio::test]
async fn upload_once_analyze_repeatedly_and_cleanup_only_owned_results() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let dataset = temp.path().join("trips.csv");
    std::fs::write(
        &dataset,
        concat!(
            "payment_type,trip_distance,fare_amount,tip_amount,total_amount\n",
            "1,2.0,10.0,2.0,12.0\n",
            "2,3.0,15.0,0.0,15.0\n",
            "1,4.0,20.0,4.0,24.0\n",
            "1,6.0,30.0,6.0,36.0\n",
        ),
    )
    .unwrap();
    let uploaded = successful(
        invoke(
            &cluster,
            &[
                "upload",
                "--dataset",
                dataset.to_str().unwrap(),
                "--rows",
                "3",
                "--block-size-mib",
                "1",
            ],
        )
        .await,
    );
    let input = value_after(&uploaded, "Uploaded input: ");
    assert!(!uploaded.contains("Analysis job "));
    // Analysis must no longer depend on the local CSV.
    std::fs::remove_file(&dataset).unwrap();
    let mut client = cluster
        .connect(ClientIdentity::new_client(789))
        .await
        .unwrap();
    client.stat(input).await.unwrap();

    let kept = successful(invoke(&cluster, &["analyze", "--input", input]).await);
    assert!(kept.contains("Analyzed 3 trips"));
    let (kept_root, kept_artifacts) = analysis_paths(&kept);
    client.stat(kept_root).await.unwrap();
    client.stat(&kept_artifacts).await.unwrap();

    for index in 0..2 {
        let local = temp.path().join(format!("summary-{index}.jsonl"));
        let cleaned = successful(
            invoke(
                &cluster,
                &[
                    "analyze",
                    "--input",
                    input,
                    "--cleanup",
                    "--output",
                    local.to_str().unwrap(),
                ],
            )
            .await,
        );
        assert!(cleaned.contains("Analyzed 3 trips"));
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(local)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows.iter()
                .map(|row| row["trips"].as_u64().unwrap())
                .sum::<u64>(),
            3
        );
        let (root, artifacts) = analysis_paths(&cleaned);
        assert_ne!(root, kept_root);
        assert!(client.stat(root).await.is_err());
        assert!(client.stat(artifacts).await.is_err());
        // Cleanup must preserve the shared input and another run's results.
        client.stat(input).await.unwrap();
        client.stat(kept_root).await.unwrap();
        client.stat(&kept_artifacts).await.unwrap();
    }
}

#[tokio::test]
async fn failed_analysis_preserves_input_and_diagnostics_even_with_cleanup() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    let dataset = temp.path().join("bad.csv");
    std::fs::write(
        &dataset,
        concat!(
            "payment_type,trip_distance,fare_amount,tip_amount,total_amount\n",
            "1,not-a-number,10,2,12\n",
        ),
    )
    .unwrap();
    let uploaded = successful(
        invoke(
            &cluster,
            &["upload", "--dataset", dataset.to_str().unwrap()],
        )
        .await,
    );
    let input = value_after(&uploaded, "Uploaded input: ");
    let failed = invoke(&cluster, &["analyze", "--input", input, "--cleanup"]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("remote data preserved"));
    let stdout = String::from_utf8(failed.stdout).unwrap();
    let (root, artifacts) = analysis_paths(&stdout);
    let mut client = cluster
        .connect(ClientIdentity::new_client(789))
        .await
        .unwrap();
    client.stat(input).await.unwrap();
    client.stat(root).await.unwrap();
    client.stat(artifacts).await.unwrap();
}
