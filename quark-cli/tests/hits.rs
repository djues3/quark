//! External-cluster CLI, headerless schema, supported results, and safe cleanup.
#[path = "../src/bin/hits/schema.rs"]
mod schema;

use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, prelude::DataType,
};
use quark_test_support::{Cluster, init_tracing};
use std::{process::Output, time::Duration};
use tempfile::TempDir;

async fn invoke(cluster: &Cluster, args: &[&str]) -> Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_hits"))
        .args([
            "--coordinator",
            &cluster.coordinator_uri,
            "--timeout-secs",
            "60",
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

fn fixture() -> String {
    let schema = schema::schema();
    assert_eq!(schema.fields.len(), 105);
    assert_eq!(schema.fields[9].name, "UserID");
    assert_eq!(schema.fields[20].name, "ResolutionWidth");
    assert_eq!(schema.fields[25].name, "FlashMinor2");
    assert_eq!(schema.fields[40].name, "AdvEngineID");
    assert_eq!(schema.fields[104].name, "CLID");
    fixture_with_schema(schema)
}

fn fixture_with_schema(schema: quark_client::prelude::Schema) -> String {
    let mut csv = String::new();
    for row in 0..7 {
        let fields: Vec<String> = schema
            .fields
            .iter()
            .map(|field| match field.name.as_str() {
                "WatchID" => ["10", "20", "30", "10", "20", "10", "99"][row].into(),
                "EventDate" => [
                    "2013-07-15",
                    "2013-07-01",
                    "2013-07-31",
                    "2013-07-10",
                    "2013-07-20",
                    "2013-07-25",
                    "2014-01-01",
                ][row]
                    .into(),
                "EventTime" | "ClientEventTime" | "LocalEventTime" => [
                    "2013-07-15 12:00:00",
                    "2013-07-01 08:00:00",
                    "2013-07-31 18:00:00",
                    "2013-07-10 09:00:00",
                    "2013-07-20 14:00:00",
                    "2013-07-25 16:00:00",
                    "2014-01-01 00:00:00",
                ][row]
                    .into(),
                "CounterID" => "62".into(),
                "ClientIP" => ["100", "200", "300", "100", "200", "100", "999"][row].into(),
                "UserID" => [
                    "435090932899640449",
                    "435090932899640449",
                    "7",
                    "435090932899640449",
                    "7",
                    "42",
                    "999",
                ][row]
                    .into(),
                "IsRefresh" => ["0", "0", "1", "0", "0", "1", "0"][row].into(),
                "SearchEngineID" => ["1", "2", "3", "1", "2", "1", "9"][row].into(),
                "SearchPhrase" => {
                    ["rust", "quark", "", "rust", "quark", "rust", "ignored"][row].into()
                }
                "AdvEngineID" => ["0", "3", "5", "0", "2", "10", "99"][row].into(),
                "ResolutionWidth" => ((row + 1) * 100).to_string(),
                "Title" => "\"a comma, and \"\"quotes\"\"\"".into(),
                "URL" => [
                    "https://google.example",
                    "https://Google.example",
                    "",
                    "https://google.example",
                    "https://google.example",
                    "https://Google.example",
                    "google",
                ][row]
                    .into(),
                "Referer" => [
                    "https://www.google.example/search?q=1",
                    "http://news.example/story",
                    "",
                    "https://www.google.example/search?q=2",
                    "https://docs.rs/arrow",
                    "",
                    "",
                ][row]
                    .into(),
                // Empty text includes UserAgentMinor/HitColor; numeric FlashMinor2
                // values must still decode as text, not a sniffed double.
                "FlashMinor2" => "1.5".into(),
                _ if field.data_type == DataType::Utf8 => String::new(),
                _ => "0".into(),
            })
            .collect();
        csv.push_str(&fields.join(","));
        csv.push('\n');
    }
    csv
}

#[tokio::test]
async fn pruned_input_matches_full_input_for_every_query() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let full_schema = schema::schema();
    let pruned_schema = schema::pruned_schema();
    assert_eq!(
        pruned_schema.fields,
        [5, 9, 13, 20, 40].map(|index| full_schema.fields[index].clone())
    );
    let mut results = Vec::new();
    for pruned in [false, true] {
        let csv = if pruned {
            fixture_with_schema(pruned_schema.clone())
        } else {
            fixture()
        };
        let dataset = temp.path().join(format!("hits-{pruned}.csv"));
        std::fs::write(&dataset, csv).unwrap();
        let uploaded = successful(
            invoke(
                &cluster,
                &[
                    "upload",
                    "--dataset",
                    dataset.to_str().unwrap(),
                    "--rows",
                    "6",
                ],
            )
            .await,
        );
        let input = value_after(&uploaded, "Uploaded input: ");
        let mut args = vec![
            "analyze",
            "--input",
            input,
            "--poll-ms",
            "5",
            "--warmups",
            "1",
            "--repetitions",
            "1",
            "--cleanup",
        ];
        if pruned {
            // Omitting --queries with --pruned defaults to PRUNED_SUPPORTED (11 queries).
            args.push("--pruned");
        } else {
            args.extend(["--queries", "1,2,3,4,7,16,20,21,30,34,35"]);
        }
        let analyzed = successful(invoke(&cluster, &args).await);
        assert_eq!(
            analyzed
                .lines()
                .filter(|line| line.starts_with("Warmup query "))
                .count(),
            11
        );
        let measurements: Vec<serde_json::Value> = analyzed
            .lines()
            .filter_map(|line| line.strip_prefix("Measurement: "))
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(measurements.len(), 11);
        results.push(
            measurements
                .iter()
                .map(|m| (m["query"].clone(), m["run"].clone(), m["results"].clone()))
                .collect::<Vec<_>>(),
        );
        let mut client = cluster
            .connect(ClientIdentity::new_client(988))
            .await
            .unwrap();
        client.stat(input).await.unwrap();
        assert!(
            client
                .stat(value_after(&analyzed, "Analysis results: "))
                .await
                .is_err()
        );
    }
    assert_eq!(results[0], results[1]);
}

#[tokio::test]
async fn supported_queries_sampling_repetitions_and_owned_cleanup() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let csv = fixture();
    let dataset = temp.path().join("hits.csv");
    std::fs::write(&dataset, &csv).unwrap();
    let uploaded = successful(
        invoke(
            &cluster,
            &[
                "upload",
                "--dataset",
                dataset.to_str().unwrap(),
                "--rows",
                "6",
            ],
        )
        .await,
    );
    let input = value_after(&uploaded, "Uploaded input: ");
    assert!(uploaded.contains("Selected 6 data rows"));
    assert!(uploaded.contains("MiB/s average"));
    assert!(uploaded.contains("Waiting for workers to publish source block sizes"));
    assert!(!uploaded.contains("Analysis job "));
    std::fs::remove_file(&dataset).unwrap();
    let identity = ClientIdentity::new_client(987);
    let mut client = cluster.connect(identity).await.unwrap();
    let mut reader = BlockReader::new(cluster.coordinator_uri.clone(), identity)
        .await
        .unwrap();
    let prefix = csv
        .lines()
        .take(6)
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    assert_eq!(
        reader.read_to_bytes(input).await.unwrap().as_slice(),
        prefix.as_bytes()
    );

    // Exercise records split over storage blocks, with multiple scan tasks.
    let multi = "/hits/multiblock.csv";
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(&cluster.coordinator_uri)
            .with_block_size(600),
        identity,
    )
    .await
    .unwrap();
    writer
        .upload_from_reader(prefix.as_bytes(), prefix.len(), multi)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let blocks = client.get_file_blocks(multi).await.unwrap();
            assert!(blocks.blocks.len() > 1);
            if blocks.blocks.iter().map(|block| block.size).sum::<u64>() == prefix.len() as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    let local = temp.path().join("measurements.jsonl");
    let kept = successful(
        invoke(
            &cluster,
            &[
                "analyze",
                "--input",
                multi,
                "--poll-ms",
                "5",
                "--output",
                local.to_str().unwrap(),
            ],
        )
        .await,
    );
    let kept_root = value_after(&kept, "Analysis results: ");
    let measurements: Vec<serde_json::Value> = std::fs::read_to_string(&local)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(measurements.len(), 34);
    for measurement in &measurements {
        assert!(measurement["query_seconds"].as_f64().unwrap() >= 0.0);
        assert!(measurement["download_seconds"].as_f64().unwrap() >= 0.0);
        assert_eq!(measurement["run"], 1);
        let rows = measurement["results"].as_array().unwrap();
        match measurement["query"].as_u64().unwrap() {
            1 => assert_eq!(rows[0]["count"], 6),
            2 => assert_eq!(rows[0]["count"], 4),
            3 => {
                assert_eq!(rows[0]["count"], 6);
                assert_eq!(rows[0]["sum_adv_engine_id"], 20);
                assert_eq!(rows[0]["avg_resolution_width"], 350.0);
            }
            4 => {
                let expected = (435090932899640449_i128 * 3 + 7 + 7 + 42) as f64 / 6.0;
                let actual = rows[0]["avg_user_id"].as_f64().unwrap();
                assert!((actual - expected).abs() <= expected * 1e-12);
            }
            7 => {
                assert_eq!(rows[0]["min_event_date"], "2013-07-01");
                assert_eq!(rows[0]["max_event_date"], "2013-07-31");
            }
            13 => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["SearchPhrase"], "rust");
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["SearchPhrase"], "quark");
                assert_eq!(rows[1]["count"], 2);
            }
            15 => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["SearchEngineID"], 1);
                assert_eq!(rows[0]["SearchPhrase"], "rust");
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["SearchEngineID"], 2);
                assert_eq!(rows[1]["SearchPhrase"], "quark");
                assert_eq!(rows[1]["count"], 2);
            }
            16 => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0]["UserID"], 435090932899640449_i64);
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["UserID"], 7);
                assert_eq!(rows[1]["count"], 2);
                assert_eq!(rows[2]["UserID"], 42);
                assert_eq!(rows[2]["count"], 1);
            }
            17 => {
                assert_eq!(rows.len(), 5);
                assert_eq!(rows[0]["UserID"], 435090932899640449_i64);
                assert_eq!(rows[0]["SearchPhrase"], "rust");
                assert_eq!(rows[0]["count"], 2);
                let mut rest: Vec<(i64, Option<String>, i64)> = rows[1..]
                    .iter()
                    .map(|r| {
                        (
                            r["UserID"].as_i64().unwrap(),
                            r["SearchPhrase"].as_str().map(str::to_owned),
                            r["count"].as_i64().unwrap(),
                        )
                    })
                    .collect();
                rest.sort();
                assert_eq!(
                    rest,
                    vec![
                        (7, None, 1),
                        (7, Some("quark".into()), 1),
                        (42, Some("rust".into()), 1),
                        (435090932899640449, Some("quark".into()), 1),
                    ]
                );
            }
            18 => {
                assert_eq!(rows.len(), 5);
                let total: i64 = rows.iter().map(|r| r["count"].as_i64().unwrap()).sum();
                assert_eq!(total, 6);
            }
            19 => {
                assert_eq!(rows.len(), 5);
                assert_eq!(rows[0]["UserID"], 435090932899640449_i64);
                assert_eq!(rows[0]["m"], 0);
                assert_eq!(rows[0]["SearchPhrase"], "rust");
                assert_eq!(rows[0]["count"], 2);
            }
            20 => {
                assert_eq!(rows.len(), 3);
                for row in rows {
                    assert_eq!(row["UserID"], 435090932899640449_i64);
                }
            }
            21 => assert_eq!(rows[0]["count"], 3),
            22 => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["SearchPhrase"], "rust");
                assert_eq!(rows[0]["min_url"], "https://google.example");
                assert_eq!(rows[0]["count"], 2);
                assert_eq!(rows[1]["SearchPhrase"], "quark");
                assert_eq!(rows[1]["min_url"], "https://google.example");
                assert_eq!(rows[1]["count"], 1);
            }
            24 => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0].as_object().unwrap().len(), 105);
                assert_eq!(rows[0]["EventTime"], "2013-07-10 09:00:00");
                assert_eq!(rows[1]["EventTime"], "2013-07-15 12:00:00");
                assert_eq!(rows[2]["EventTime"], "2013-07-20 14:00:00");
            }
            25 | 27 => {
                assert_eq!(rows.len(), 5);
                for row in rows {
                    assert_eq!(row.as_object().unwrap().len(), 1);
                }
                let phrases: Vec<&str> = rows
                    .iter()
                    .map(|r| r["SearchPhrase"].as_str().unwrap())
                    .collect();
                assert_eq!(phrases, vec!["quark", "rust", "rust", "quark", "rust"]);
            }
            26 => {
                assert_eq!(rows.len(), 5);
                let phrases: Vec<&str> = rows
                    .iter()
                    .map(|r| r["SearchPhrase"].as_str().unwrap())
                    .collect();
                assert_eq!(phrases, vec!["quark", "quark", "rust", "rust", "rust"]);
            }
            28 | 29 => {
                // HAVING c > 100000 filters out all groups on the 6-row fixture.
                assert!(rows.is_empty());
            }
            30 => {
                assert_eq!(rows[0].as_object().unwrap().len(), 90);
                for offset in 0..90 {
                    assert_eq!(
                        rows[0][format!("sum_resolution_width_plus_{offset}")],
                        2100 + 6 * offset
                    );
                }
            }
            31 => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["SearchEngineID"], 1);
                assert_eq!(rows[0]["ClientIP"], 100);
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[0]["sum_is_refresh"], 1);
                assert!(
                    (rows[0]["avg_resolution_width"].as_f64().unwrap() - 1100.0 / 3.0).abs() < 1e-9
                );
                assert_eq!(rows[1]["SearchEngineID"], 2);
                assert_eq!(rows[1]["ClientIP"], 200);
                assert_eq!(rows[1]["count"], 2);
                assert_eq!(rows[1]["sum_is_refresh"], 0);
                assert_eq!(rows[1]["avg_resolution_width"], 350.0);
            }
            32 => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["WatchID"], 10);
                assert_eq!(rows[0]["ClientIP"], 100);
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[0]["sum_is_refresh"], 1);
                assert!(
                    (rows[0]["avg_resolution_width"].as_f64().unwrap() - 1100.0 / 3.0).abs() < 1e-9
                );
                assert_eq!(rows[1]["WatchID"], 20);
                assert_eq!(rows[1]["ClientIP"], 200);
                assert_eq!(rows[1]["count"], 2);
                assert_eq!(rows[1]["sum_is_refresh"], 0);
                assert_eq!(rows[1]["avg_resolution_width"], 350.0);
            }
            33 => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0]["WatchID"], 10);
                assert_eq!(rows[0]["ClientIP"], 100);
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["WatchID"], 20);
                assert_eq!(rows[1]["ClientIP"], 200);
                assert_eq!(rows[1]["count"], 2);
                assert_eq!(rows[2]["WatchID"], 30);
                assert_eq!(rows[2]["ClientIP"], 300);
                assert_eq!(rows[2]["count"], 1);
            }
            34 => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0]["URL"], "https://google.example");
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["URL"], "https://Google.example");
                assert_eq!(rows[1]["count"], 2);
                assert!(rows[2]["URL"].is_null());
                assert_eq!(rows[2]["count"], 1);
            }
            35 => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0]["const_1"], 1);
                assert_eq!(rows[0]["URL"], "https://google.example");
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["const_1"], 1);
                assert_eq!(rows[1]["URL"], "https://Google.example");
                assert_eq!(rows[1]["count"], 2);
                assert_eq!(rows[2]["const_1"], 1);
                assert!(rows[2]["URL"].is_null());
                assert_eq!(rows[2]["count"], 1);
            }
            36 => {
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0]["ClientIP"], 100);
                assert_eq!(rows[0]["client_ip_minus_1"], 99);
                assert_eq!(rows[0]["client_ip_minus_2"], 98);
                assert_eq!(rows[0]["client_ip_minus_3"], 97);
                assert_eq!(rows[0]["count"], 3);
                assert_eq!(rows[1]["ClientIP"], 200);
                assert_eq!(rows[1]["count"], 2);
                assert_eq!(rows[2]["ClientIP"], 300);
                assert_eq!(rows[2]["count"], 1);
            }
            37 => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["URL"], "https://google.example");
                assert_eq!(rows[0]["page_views"], 3);
                assert_eq!(rows[1]["URL"], "https://Google.example");
                assert_eq!(rows[1]["page_views"], 1);
            }
            38 => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["Title"], "a comma, and \"quotes\"");
                assert_eq!(rows[0]["page_views"], 4);
            }
            39..=43 => {
                // High OFFSET (100..10000) returns empty output on the 6-row fixture.
                assert!(rows.is_empty());
            }
            query => panic!("unexpected query {query}"),
        }
        if measurement["query"] != 20 {
            client
                .stat(&format!(
                    "/_quark/analysis/{}",
                    measurement["job_id"].as_str().unwrap()
                ))
                .await
                .unwrap();
        }
    }

    let repeated = temp.path().join("repeated.jsonl");
    let cleaned = successful(
        invoke(
            &cluster,
            &[
                "analyze",
                "--input",
                input,
                "--poll-ms",
                "5",
                "--queries",
                "1",
                "--warmups",
                "1",
                "--repetitions",
                "2",
                "--output",
                repeated.to_str().unwrap(),
                "--cleanup",
            ],
        )
        .await,
    );
    assert!(cleaned.contains("Warmup query 1:"));
    let runs: Vec<serde_json::Value> = std::fs::read_to_string(repeated)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["run"], 1);
    assert_eq!(runs[1]["run"], 2);
    assert!(
        client
            .stat(value_after(&cleaned, "Analysis results: "))
            .await
            .is_err()
    );
    for line in cleaned
        .lines()
        .filter_map(|line| line.strip_prefix("Analysis job "))
    {
        let job = line.split(':').next().unwrap();
        assert!(
            client
                .stat(&format!("/_quark/analysis/{job}"))
                .await
                .is_err()
        );
    }
    client.stat(input).await.unwrap();
    client.stat(multi).await.unwrap();
    client.stat(kept_root).await.unwrap();
    // Scan-only jobs have no shuffle namespace; cleanup must still succeed.
    let scan = successful(
        invoke(
            &cluster,
            &[
                "analyze",
                "--input",
                multi,
                "--poll-ms",
                "5",
                "--queries",
                "20",
                "--cleanup",
            ],
        )
        .await,
    );
    assert!(
        client
            .stat(value_after(&scan, "Analysis results: "))
            .await
            .is_err()
    );
    client.stat(multi).await.unwrap();
    let before = std::fs::read(&local).unwrap();
    let failed = invoke(
        &cluster,
        &[
            "analyze",
            "--input",
            input,
            "--output",
            local.to_str().unwrap(),
        ],
    )
    .await;
    assert!(!failed.status.success());
    assert!(!String::from_utf8_lossy(&failed.stdout).contains("Analysis job "));
    assert_eq!(std::fs::read(local).unwrap(), before);
}

#[tokio::test]
async fn failed_query_preserves_input_results_and_artifacts() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    let dataset = temp.path().join("bad.csv");
    std::fs::write(&dataset, "not,105,columns\n").unwrap();
    let uploaded = successful(
        invoke(
            &cluster,
            &["upload", "--dataset", dataset.to_str().unwrap()],
        )
        .await,
    );
    let input = value_after(&uploaded, "Uploaded input: ");
    let failed = invoke(
        &cluster,
        &["analyze", "--input", input, "--queries", "1", "--cleanup"],
    )
    .await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("remote data preserved"));
    let stdout = String::from_utf8(failed.stdout).unwrap();
    let root = value_after(&stdout, "Analysis results: ");
    let job = value_after(&stdout, "Analysis job ")
        .split(':')
        .next()
        .unwrap();
    let mut client = cluster
        .connect(ClientIdentity::new_client(986))
        .await
        .unwrap();
    client.stat(input).await.unwrap();
    client.stat(root).await.unwrap();
    client
        .stat(&format!("/_quark/analysis/{job}"))
        .await
        .unwrap();
}

#[test]
fn unsupported_queries_are_rejected_before_connecting() {
    for query in ["5", "6", "8", "12", "14", "23", "0", "44", "abc"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_hits"))
            .args(["analyze", "--input", "/unused", "--queries", query])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("invalid value"));
    }

    // Full-width-only query with --pruned is rejected before connecting.
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_hits"))
        .args([
            "analyze",
            "--input",
            "/unused",
            "--pruned",
            "--queries",
            "13",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("not supported with --pruned"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn row_limited_upload_uses_original_file_without_intermediate_files() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    let dataset = temp.path().join("prefix.csv");
    let original = b"first\r\nsecond\nunterminated";
    std::fs::write(&dataset, original).unwrap();
    let missing_tmp = temp.path().join("nonexistent-tmpdir");
    let mut reader = BlockReader::new(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(985),
    )
    .await
    .unwrap();
    for (rows, expected, actual) in [
        ("1", &b"first\r\n"[..], 1),
        ("2", &b"first\r\nsecond\n"[..], 2),
        ("3", &original[..], 3),
        ("9", &original[..], 3),
    ] {
        // Tempfile creation would fail with this nonexistent TMPDIR.
        let uploaded = successful(
            tokio::process::Command::new(env!("CARGO_BIN_EXE_hits"))
                .env("TMPDIR", &missing_tmp)
                .args([
                    "--coordinator",
                    &cluster.coordinator_uri,
                    "--timeout-secs",
                    "60",
                    "upload",
                    "--dataset",
                    dataset.to_str().unwrap(),
                    "--rows",
                    rows,
                ])
                .output()
                .await
                .unwrap(),
        );
        assert!(uploaded.contains(&format!("Selected {actual} data rows")));
        let input = value_after(&uploaded, "Uploaded input: ");
        assert_eq!(reader.read_to_bytes(input).await.unwrap(), expected);
        assert_eq!(std::fs::read(&dataset).unwrap(), original);
        assert!(!missing_tmp.exists());
    }
}
