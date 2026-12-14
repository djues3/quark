//! Batch execution over real storage and independent file partitions.
use quark_client::prelude::*;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, QuarkContext};
use quark_coordinator::service::CoordinatorService;
use quark_core::proto;
use quark_test_support::{
    Cluster, init_tracing, spawn_analysis_worker_with_compute_threads, spawn_coordinator,
    test_coordinator_config, wait_for_terminal_job, wait_for_terminal_job_resilient,
};
use tempfile::TempDir;
use tonic::transport::Server;

async fn upload(cluster: &Cluster, name: &str, data: &[u8], size: usize) {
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
            .with_block_size(size),
        ClientIdentity::new_client(123),
    )
    .await
    .unwrap();
    writer
        .upload_data(
            bytes::Bytes::copy_from_slice(data),
            &format!("/events/{name}"),
        )
        .await
        .unwrap();
}
async fn context(cluster: &Cluster) -> QuarkContext {
    QuarkContext::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(456),
    )
    .await
    .unwrap()
}
async fn success(cluster: &Cluster, job: &str) -> proto::GetAnalysisJobResponse {
    let state = wait_for_terminal_job(cluster, job).await.unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Succeeded as i32,
        "{state:?}"
    );
    state
}
async fn output(cluster: &Cluster, name: &str) -> Vec<String> {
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
    let mut lines = Vec::new();
    for entry in client
        .list_directory(&format!("/out/{name}"))
        .await
        .unwrap()
    {
        let bytes = reader
            .read_to_bytes(&format!("/out/{name}/{}", entry.name))
            .await
            .unwrap();
        lines.extend(String::from_utf8(bytes).unwrap().lines().map(str::to_owned));
    }
    lines.sort();
    lines
}
async fn scan(cluster: &Cluster, name: &str, data: &[u8], size: usize) -> Vec<String> {
    upload(cluster, name, data, size).await;
    let job = context(cluster)
        .await
        .text_file(format!("/events/{name}"))
        .lines()
        .unwrap()
        .select([col("line").alias("message")])
        .unwrap()
        .save(format!("/out/{name}"), OutputFormat::JsonLines)
        .await
        .unwrap();
    success(cluster, &job.job_id).await;
    output(cluster, name).await
}

fn structured_schema() -> Schema {
    Schema::new([
        Field::new("key", DataType::Utf8, false),
        Field::new("n", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, true),
    ])
    .unwrap()
}

#[tokio::test]
async fn csv_scan_prunes_unused_columns_before_decoding() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let schema = Schema::new([
        Field::new("unused", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
        Field::new("keep", DataType::Int64, false),
    ])
    .unwrap();
    for has_header in [false, true] {
        // Invalid integers in unused fields prove that pruning reaches the
        // decoder, rather than discarding arrays after decoding them.
        let data = if has_header {
            &b"keep,unused,x\n1,bad,2\n0,bad,4\n1,bad,6"[..]
        } else {
            &b"bad,2,1\nbad,4,0\nbad,6,1"[..]
        };
        for query in ["count", "sum", "select"] {
            let name = format!("pruned-{has_header}-{query}");
            upload(&cluster, &name, data, 5).await;
            let ctx = context(&cluster).await;
            let dataset = ctx.csv_with_options(
                format!("/events/{name}"),
                schema.clone(),
                CsvOptions {
                    has_header,
                    ..Default::default()
                },
            );
            let (dataset, expected) = match query {
                "count" => (
                    dataset.aggregate([], [count().alias("count")]).unwrap(),
                    vec!["{\"count\":3}"],
                ),
                "sum" => (
                    dataset
                        .filter(col("keep").eq(1))
                        .unwrap()
                        .with_column("unused", col("x") + lit(10))
                        .unwrap()
                        .select([col("unused").alias("renamed")])
                        .unwrap()
                        .aggregate([], [sum(col("renamed")).alias("sum")])
                        .unwrap(),
                    vec!["{\"sum\":28}"],
                ),
                _ => (
                    dataset.select([col("x")]).unwrap(),
                    vec!["{\"x\":2}", "{\"x\":4}", "{\"x\":6}"],
                ),
            };
            let job = dataset
                .save(format!("/out/{name}"), OutputFormat::JsonLines)
                .await
                .unwrap();
            let status = success(&cluster, &job.job_id).await;
            let totals = status.metrics.unwrap().totals.unwrap();
            assert_eq!(totals.scan_rows, 3);
            assert!(totals.local_bytes_read >= data.len() as u64);
            assert_eq!(output(&cluster, &name).await, expected);
        }
    }
}

#[tokio::test]
async fn structured_readers_support_transforms_and_distributed_aggregates() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let cases = [
        (
            "jsonl",
            "{\"key\":\"α\",\"n\":2,\"flag\":true}\r\n{\"key\":\"α\",\"n\":4,\"flag\":false}\n{\"key\":\"β\",\"n\":null}\n{\"key\":\"α\",\"n\":12,\"flag\":true}",
        ),
        (
            "csv",
            "\r\nflag;ignored;n;key\r\ntrue;x;2;α\r\nfalse;y;4;α\n;z;;β\ntrue;q;12;α",
        ),
        ("headerless", "α,2,true\r\nα,4,false\nβ,,\nα,12,true"),
    ];
    for (format, data) in cases {
        for block_size in [3, 4096] {
            let name = format!("{format}-{block_size}");
            upload(&cluster, &name, data.as_bytes(), block_size).await;
            let ctx = context(&cluster).await;
            let path = format!("/events/{name}");
            let dataset = match format {
                "jsonl" => ctx.json_lines(path, structured_schema()),
                "csv" => ctx.csv_with_options(
                    path,
                    structured_schema(),
                    CsvOptions {
                        delimiter: b';',
                        ..Default::default()
                    },
                ),
                _ => ctx.csv_with_options(
                    path,
                    structured_schema(),
                    CsvOptions {
                        has_header: false,
                        ..Default::default()
                    },
                ),
            };
            let scan_name = format!("{name}-scan");
            cluster
                .connect(ClientIdentity::new_client(122))
                .await
                .unwrap()
                .create_directory(&format!("/out/{scan_name}"))
                .await
                .unwrap();
            let job = dataset
                .clone()
                .filter(col("key").eq(lit("α")))
                .unwrap()
                .with_column("incremented", col("n") + lit(1))
                .unwrap()
                .select([col("key"), col("incremented")])
                .unwrap()
                .save(format!("/out/{scan_name}"), OutputFormat::JsonLines)
                .await
                .unwrap();
            success(&cluster, &job.job_id).await;
            assert_eq!(
                output(&cluster, &scan_name).await,
                vec![
                    "{\"key\":\"α\",\"incremented\":13}",
                    "{\"key\":\"α\",\"incremented\":3}",
                    "{\"key\":\"α\",\"incremented\":5}",
                ]
            );
            let job = dataset
                .aggregate(
                    [col("key")],
                    [
                        count().alias("count"),
                        sum(col("n")).alias("sum"),
                        avg(col("n")).alias("avg"),
                        min(col("n")).alias("min"),
                        max(col("n")).alias("max"),
                        count_if(col("flag")).alias("true_count"),
                    ],
                )
                .unwrap()
                .save(format!("/out/{name}"), OutputFormat::JsonLines)
                .await
                .unwrap();
            success(&cluster, &job.job_id).await;
            assert_eq!(
                output(&cluster, &name).await,
                vec![
                    "{\"key\":\"α\",\"count\":3,\"sum\":18,\"avg\":6.0,\"min\":2,\"max\":12,\"true_count\":2}",
                    "{\"key\":\"β\",\"count\":1,\"sum\":null,\"avg\":null,\"min\":null,\"max\":null,\"true_count\":0}",
                ],
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn structured_empty_sources_and_header_only_csv_aggregate_once() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    for (name, data) in [
        ("json-empty", ""),
        ("json-blank", "\n \r\n"),
        ("csv-empty", ""),
        ("csv-header", "key,n,flag"),
    ] {
        upload(&cluster, name, data.as_bytes(), 2).await;
        let ctx = context(&cluster).await;
        let path = format!("/events/{name}");
        let dataset = if name.starts_with("csv") {
            ctx.csv(path, structured_schema())
        } else {
            ctx.json_lines(path, structured_schema())
        };
        let job = dataset
            .aggregate([], [count().alias("count"), sum(col("n")).alias("sum")])
            .unwrap()
            .save(format!("/out/{name}"), OutputFormat::JsonLines)
            .await
            .unwrap();
        success(&cluster, &job.job_id).await;
        assert_eq!(
            output(&cluster, name).await,
            vec!["{\"count\":0,\"sum\":null}"]
        );
    }
}

#[tokio::test]
async fn structured_headers_and_records_extend_beyond_one_range() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let long = "x".repeat(150_000);
    for (name, data) in [
        (
            "long-json",
            format!("{{\"ignored\":\"{long}\",\"key\":\"a\",\"n\":7,\"flag\":true}}"),
        ),
        ("long-csv", format!("{long},key,n,flag\r\nunused,a,7,true")),
    ] {
        upload(&cluster, name, data.as_bytes(), 32 * 1024).await;
        let ctx = context(&cluster).await;
        let path = format!("/events/{name}");
        let dataset = if name.ends_with("csv") {
            ctx.csv(path, structured_schema())
        } else {
            ctx.json_lines(path, structured_schema())
        };
        let job = dataset
            .save(format!("/out/{name}"), OutputFormat::JsonLines)
            .await
            .unwrap();
        success(&cluster, &job.job_id).await;
        assert_eq!(
            output(&cluster, name).await,
            vec!["{\"key\":\"a\",\"n\":7,\"flag\":true}"]
        );
    }
}

#[tokio::test]
async fn malformed_structured_sources_fail_before_final_output() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    for (name, data) in [
        ("json-type", "{\"key\":\"a\",\"n\":\"bad\"}\n"),
        ("json-missing", "{\"n\":1}\n"),
        ("json-shape", "[]\n"),
        ("csv-type", "key,n,flag\na,bad,true\n"),
        ("csv-width", "key,n,flag\na,1,true,extra\n"),
        ("csv-header", "key,flag\na,true\n"),
        ("csv-newline", "key,n,flag\n\"a\nb\",1,true\n"),
    ] {
        upload(&cluster, name, data.as_bytes(), 3).await;
        let ctx = context(&cluster).await;
        let path = format!("/events/{name}");
        let dataset = if name.starts_with("csv") {
            ctx.csv(path, structured_schema())
        } else {
            ctx.json_lines(path, structured_schema())
        };
        let job = dataset
            // Type/header failures must involve selected columns: COUNT(*)
            // intentionally no longer decodes unused CSV values.
            .aggregate([], [count().alias("count"), sum(col("n")).alias("sum")])
            .unwrap()
            .save(format!("/out/{name}"), OutputFormat::JsonLines)
            .await
            .unwrap();
        let state = wait_for_terminal_job(&cluster, &job.job_id).await.unwrap();
        assert_eq!(
            state.status,
            proto::AnalysisJobStatus::Failed as i32,
            "{name}: {state:?}"
        );
        assert!(output(&cluster, name).await.is_empty());
    }
}

#[tokio::test]
async fn partition_extension_matches_single_block_at_all_boundaries() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let data = "first\n\nβeta\r\nlast-without-newline".as_bytes();
    let expected = scan(&cluster, "single", data, 4096).await;
    assert_eq!(expected.len(), 4);
    for size in [1, 2, 5, 6, 7, 11] {
        assert_eq!(
            scan(&cluster, &format!("block-{size}"), data, size).await,
            expected
        );
    }
}
#[tokio::test]
async fn record_extends_across_multiple_ranges_and_blocks() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let data = format!("{}\nend", "x".repeat(140_000));
    let expected = scan(&cluster, "long-single", data.as_bytes(), 200_000).await;
    assert_eq!(
        scan(&cluster, "long-multi", data.as_bytes(), 32_000).await,
        expected
    );
}
#[tokio::test]
async fn independent_scans_complete_with_one_compute_permit() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let coord = spawn_coordinator(test_coordinator_config(temp.path(), 1))
        .await
        .unwrap();
    let node = spawn_analysis_worker_with_compute_threads(&coord, &temp.path().join("worker"), 1)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let cluster = Cluster {
        coordinator_uri: coord.uri,
        coordinator_addr: coord.addr,
        state: coord.state,
        coordinator_server: coord.server,
        nodes: vec![node],
    };
    let data = b"first record\nsecond record\nlast";
    assert_eq!(
        scan(&cluster, "one-permit", data, 2).await,
        scan(&cluster, "single-permit", data, 4096).await
    );
}
#[tokio::test]
async fn multi_producer_aggregate_uses_ipc_and_matches_single_block() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let mut expected = Vec::new();
    for (name, size) in [("aggregate-single", 4096), ("aggregate-multi", 3)] {
        upload(&cluster, name, b"a\nb\na\na\nb\nc", size).await;
        let job = context(&cluster)
            .await
            .text_file(format!("/events/{name}"))
            .lines()
            .unwrap()
            .with_column("n", lit(2))
            .unwrap()
            .aggregate(
                [col("line")],
                [
                    count().alias("count"),
                    sum(col("n")).alias("sum"),
                    avg(col("n")).alias("avg"),
                ],
            )
            .unwrap()
            .save(format!("/out/{name}"), OutputFormat::JsonLines)
            .await
            .unwrap();
        success(&cluster, &job.job_id).await;
        let rows = output(&cluster, name).await;
        assert_eq!(
            rows,
            vec![
                "{\"line\":\"a\",\"count\":3,\"sum\":6,\"avg\":2.0}",
                "{\"line\":\"b\",\"count\":2,\"sum\":4,\"avg\":2.0}",
                "{\"line\":\"c\",\"count\":1,\"sum\":2,\"avg\":2.0}",
            ]
        );
        if expected.is_empty() {
            expected = rows;
        } else {
            assert_eq!(rows, expected);
        }
        let mut client = cluster
            .connect(ClientIdentity::new_client(122))
            .await
            .unwrap();
        // Small shuffle payloads (<= 64 KiB) are inlined through the coordinator
        // rather than uploaded to DFS; shuffle partition directories remain empty
        // and job cleanup deletes the namespace cleanly.
        let base = format!("/_quark/analysis/{}/shuffle/stage-0", job.job_id);
        let mut dfs_shuffle_files = 0;
        for partition in client.list_directory(&base).await.unwrap() {
            let dir = format!("{base}/{}", partition.name);
            dfs_shuffle_files += client.list_directory(&dir).await.unwrap().len();
        }
        assert_eq!(
            dfs_shuffle_files, 0,
            "small shuffle payloads must be inlined without DFS files"
        );
        client
            .delete(&format!("/_quark/analysis/{}", job.job_id), true)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn large_spilled_shuffle_uses_replication_one_and_is_not_re_replicated() {
    use quark_coordinator::{INodeId, cluster::ReplicationMonitor, storage::inode::INodeKind};
    use quark_test_support::{spawn_analysis_worker, spawn_coordinator, test_coordinator_config};
    use std::time::Duration;
    use uuid::Uuid;

    init_tracing();
    let temp = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp.path(), 3))
        .await
        .unwrap();
    let monitor = ReplicationMonitor::new(
        coordinator.state.cluster.clone(),
        coordinator.state.blocks.clone(),
        3,
        Duration::from_millis(200),
    );
    tokio::spawn(monitor.run());

    let mut nodes = Vec::new();
    for index in 0..3 {
        let storage_dir = temp.path().join(format!("worker-{index}"));
        nodes.push(
            spawn_analysis_worker(&coordinator, &storage_dir)
                .await
                .unwrap(),
        );
    }
    tokio::time::sleep(Duration::from_millis(250)).await;

    let cluster = Cluster {
        coordinator_uri: coordinator.uri,
        coordinator_addr: coordinator.addr,
        state: coordinator.state,
        coordinator_server: coordinator.server,
        nodes,
    };

    // Generate enough distinct long keys across multiple blocks so each grouped
    // shuffle partition's Arrow IPC artifact exceeds the 64 KiB inline threshold.
    let group_count = 12_000usize;
    let mut payload = String::with_capacity(group_count * 48);
    for i in 0..group_count {
        payload.push_str(&format!(
            "group-{i:05}-padding-payload-to-force-dfs-spill\n"
        ));
    }
    upload(&cluster, "spilled-shuffle", payload.as_bytes(), 200 * 1024).await;

    let job = context(&cluster)
        .await
        .text_file("/events/spilled-shuffle")
        .lines()
        .unwrap()
        .aggregate([col("line")], [count().alias("count")])
        .unwrap()
        .save("/out/spilled-shuffle", OutputFormat::JsonLines)
        .await
        .unwrap();
    let status = success(&cluster, &job.job_id).await;
    let totals = status.metrics.unwrap().totals.unwrap();
    assert_eq!(totals.scan_rows, group_count as u64);
    assert_eq!(totals.shuffle_rows_read, group_count as u64);
    assert_eq!(totals.shuffle_bytes_read, totals.shuffle_bytes_written);
    assert!(totals.shuffle_bytes_read > 64 * 1024);

    let rows = output(&cluster, "spilled-shuffle").await;
    let expected: Vec<String> = (0..group_count)
        .map(|i| {
            format!("{{\"line\":\"group-{i:05}-padding-payload-to-force-dfs-spill\",\"count\":1}}")
        })
        .collect();
    assert_eq!(rows, expected);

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
    let base = format!("/_quark/analysis/{}/shuffle/stage-0", job.job_id);
    let mut spilled_block_ids = Vec::new();
    for partition in client.list_directory(&base).await.unwrap() {
        let dir = format!("{base}/{}", partition.name);
        for artifact in client.list_directory(&dir).await.unwrap() {
            assert!(artifact.name.ends_with(".arrow"));
            let full_path = format!("{dir}/{}", artifact.name);
            let bytes = reader.read_to_bytes(&full_path).await.unwrap();
            assert!(
                bytes.len() > 64 * 1024,
                "spilled shuffle artifact {} should exceed 64 KiB, got {} bytes",
                full_path,
                bytes.len()
            );
            let source = quark_compute::ipc::IpcBatchSource::try_new(bytes.into()).unwrap();
            use quark_compute::exec::source::BatchSource;
            let batches = source
                .open()
                .unwrap()
                .collect::<quark_compute::Result<Vec<_>>>()
                .unwrap();
            assert!(batches.iter().any(|b| b.num_rows() > 0));

            let file_id = INodeId(Uuid::from_u64_pair(artifact.id_high, artifact.id_low));
            let inode = cluster.state.fs.get_inode_by_id(file_id).await.unwrap();
            let INodeKind::File {
                blocks,
                replication_factor,
            } = inode.kind
            else {
                panic!("expected file inode for spilled shuffle artifact");
            };
            assert_eq!(replication_factor, Some(1));
            assert!(!blocks.is_empty());
            for block_id in blocks {
                let info = cluster.state.blocks.blocks.get(&block_id).unwrap();
                assert_eq!(info.replication_factor, Some(1));
                assert_eq!(info.locations.len(), 1);
                spilled_block_ids.push(block_id);
            }
        }
    }
    assert!(
        !spilled_block_ids.is_empty(),
        "expected spilled shuffle artifacts on DFS"
    );

    // Final user sink outputs must retain cluster default replication (3).
    let out_entries = client.list_directory("/out/spilled-shuffle").await.unwrap();
    assert!(!out_entries.is_empty());
    for entry in out_entries {
        let file_id = INodeId(Uuid::from_u64_pair(entry.id_high, entry.id_low));
        let inode = cluster.state.fs.get_inode_by_id(file_id).await.unwrap();
        let INodeKind::File {
            blocks,
            replication_factor,
        } = inode.kind
        else {
            panic!("expected file inode for sink output");
        };
        assert_eq!(replication_factor, None);
        for block_id in blocks {
            let info = cluster.state.blocks.blocks.get(&block_id).unwrap();
            assert_eq!(info.replication_factor, None);
            assert_eq!(info.locations.len(), 3);
        }
    }

    // Let ReplicationMonitor run several ticks and verify spilled shuffle blocks
    // are NOT re-replicated back up to 3.
    tokio::time::sleep(Duration::from_millis(900)).await;
    for block_id in spilled_block_ids {
        let info = cluster.state.blocks.blocks.get(&block_id).unwrap();
        assert_eq!(
            info.locations.len(),
            1,
            "spilled shuffle block {block_id} was unexpectedly re-replicated: {:?}",
            info.locations
        );
    }
}
#[tokio::test]
async fn empty_global_aggregation_has_one_reducer_and_one_result() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    for (name, data, filter, expected) in [
        ("empty", &b""[..], "absent", "{\"count\":0}"),
        ("filtered", &b"a\nb\na\n"[..], "absent", "{\"count\":0}"),
        ("nonempty", &b"a\nb\na\n"[..], "a", "{\"count\":2}"),
    ] {
        upload(&cluster, name, data, 2).await;
        let job = context(&cluster)
            .await
            .text_file(format!("/events/{name}"))
            .lines()
            .unwrap()
            .filter(col("line").eq(lit(filter)))
            .unwrap()
            .aggregate([], [count().alias("count")])
            .unwrap()
            .save(format!("/out/{name}"), OutputFormat::JsonLines)
            .await
            .unwrap();
        let state = success(&cluster, &job.job_id).await;
        assert_eq!(
            state
                .tasks
                .iter()
                .filter(|task| task.task_id.contains("-stage-1-"))
                .count(),
            1
        );
        assert_eq!(output(&cluster, name).await, vec![expected]);
    }
}
#[tokio::test]
async fn empty_grouped_aggregation_completes_without_groups() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    for (name, data) in [
        ("empty-grouped", &b""[..]),
        ("filtered-grouped", &b"a\nb\n"[..]),
    ] {
        upload(&cluster, name, data, 2).await;
        let job = context(&cluster)
            .await
            .text_file(format!("/events/{name}"))
            .lines()
            .unwrap()
            .filter(col("line").eq(lit("absent")))
            .unwrap()
            .aggregate([col("line")], [count().alias("count")])
            .unwrap()
            .save(format!("/out/{name}"), OutputFormat::JsonLines)
            .await
            .unwrap();
        success(&cluster, &job.job_id).await;
        assert!(output(&cluster, name).await.is_empty());
    }
}

#[tokio::test]
async fn failed_aggregate_partial_never_runs_final_tasks() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    upload(&cluster, "aggregate-error", b"a\nb\na\n", 2).await;
    let job = context(&cluster)
        .await
        .text_file("/events/aggregate-error")
        .lines()
        .unwrap()
        .with_column("bad", lit(1) / lit(0))
        .unwrap()
        .aggregate([col("line")], [sum(col("bad")).alias("sum")])
        .unwrap()
        .save("/out/aggregate-error", OutputFormat::JsonLines)
        .await
        .unwrap();
    let state = wait_for_terminal_job(&cluster, &job.job_id).await.unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Failed as i32,
        "{state:?}"
    );
    assert!(
        state
            .tasks
            .iter()
            .filter(|task| task.task_id.contains("-stage-1-"))
            .all(
                |task| task.status == proto::AnalysisTaskStatus::Failed as i32
                    && task.result_size_bytes == 0
            )
    );
}

#[tokio::test]
async fn missing_partition_fails_job_without_predecessor_waits() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    upload(&cluster, "missing", b"first\nsecond\n", 3).await;
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    let blocks = client.get_file_blocks("/events/missing").await.unwrap();
    let id = blocks.blocks[0].block_id.unwrap().to_uuid().to_string();
    std::fs::remove_file(cluster.nodes[0].storage_dir.join(id)).unwrap();
    let job = context(&cluster)
        .await
        .text_file("/events/missing")
        .lines()
        .unwrap()
        .save("/out/missing", OutputFormat::JsonLines)
        .await
        .unwrap();
    let state = wait_for_terminal_job(&cluster, &job.job_id).await.unwrap();
    assert_eq!(state.status, proto::AnalysisJobStatus::Failed as i32);
    assert!(state.tasks.iter().all(|t| {
        [
            proto::AnalysisTaskStatus::Failed as i32,
            proto::AnalysisTaskStatus::Succeeded as i32,
        ]
        .contains(&t.status)
    }));
}
#[tokio::test]
async fn worker_reconnects_during_partition_extension_job() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let mut cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    upload(&cluster, "restart", b"first\nsecond\nlast", 3).await;
    let job = context(&cluster)
        .await
        .text_file("/events/restart")
        .lines()
        .unwrap()
        .save("/out/restart", OutputFormat::JsonLines)
        .await
        .unwrap();
    cluster.coordinator_server.abort();
    let _ = (&mut cluster.coordinator_server).await;
    let service = CoordinatorService::new(cluster.state.clone());
    let addr = cluster.coordinator_addr;
    cluster.coordinator_server = tokio::spawn(async move {
        Server::builder()
            .add_service(proto::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve(addr)
            .await
            .unwrap();
    });
    let state = wait_for_terminal_job_resilient(&cluster, &job.job_id)
        .await
        .unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Succeeded as i32,
        "{state:?}"
    );
    assert_eq!(
        output(&cluster, "restart").await,
        vec![
            "{\"line\":\"first\"}",
            "{\"line\":\"last\"}",
            "{\"line\":\"second\"}"
        ]
    );
}

#[tokio::test]
async fn compute_and_upload_errors_report_failure_not_success() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 1).await.unwrap();
    upload(&cluster, "errors", b"first\nsecond\n", 3).await;
    let ctx = context(&cluster).await;
    let compute = ctx
        .text_file("/events/errors")
        .lines()
        .unwrap()
        .with_column("bad", lit(1) / lit(0))
        .unwrap()
        .save("/out/errors", OutputFormat::JsonLines)
        .await
        .unwrap();
    let state = wait_for_terminal_job(&cluster, &compute.job_id)
        .await
        .unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Failed as i32,
        "{state:?}"
    );
    // Saving beneath an existing regular file must fail during artifact upload.
    let upload = ctx
        .text_file("/events/errors")
        .lines()
        .unwrap()
        .save("/events/errors/results", OutputFormat::JsonLines)
        .await
        .unwrap();
    let state = wait_for_terminal_job(&cluster, &upload.job_id)
        .await
        .unwrap();
    assert_eq!(
        state.status,
        proto::AnalysisJobStatus::Failed as i32,
        "{state:?}"
    );
}

async fn ordered_output(cluster: &Cluster, name: &str) -> Vec<String> {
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
    let mut entries = client
        .list_directory(&format!("/out/{name}"))
        .await
        .unwrap();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let mut lines = Vec::new();
    for entry in entries {
        let bytes = reader
            .read_to_bytes(&format!("/out/{name}/{}", entry.name))
            .await
            .unwrap();
        lines.extend(String::from_utf8(bytes).unwrap().lines().map(str::to_owned));
    }
    lines
}

#[tokio::test]
async fn distributed_scan_top_k_with_offset_and_null_order() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let csv = concat!(
        "key,n,flag\n",
        "e,50,true\n",
        "b,20,false\n",
        "z,,true\n",
        "d,40,true\n",
        "a,10,false\n",
        "c,30,true\n",
        "f,60,false\n",
    );
    // Small block size forces multi-block scan across workers
    upload(&cluster, "scan_topk", csv.as_bytes(), 24).await;

    let ctx = context(&cluster).await;
    let job = ctx
        .csv("/events/scan_topk", structured_schema())
        .sort([desc(col("n"))])
        .unwrap()
        .limit_with_offset(3, 1)
        .unwrap()
        .save("/out/scan_topk", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &job.job_id).await;

    // n DESC NULLS LAST: 60, 50, 40, 30, 20, 10, null -> offset 1, limit 3 -> 50, 40, 30
    assert_eq!(
        ordered_output(&cluster, "scan_topk").await,
        vec![
            r#"{"key":"e","n":50,"flag":true}"#,
            r#"{"key":"d","n":40,"flag":true}"#,
            r#"{"key":"c","n":30,"flag":true}"#,
        ]
    );

    // NULLS FIRST puts the null row at the front
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    client.create_directory("/out/scan_topk_nf").await.unwrap();
    let job_nf = ctx
        .csv("/events/scan_topk", structured_schema())
        .top_k([asc(col("n")).nulls_first()], 2)
        .unwrap()
        .save("/out/scan_topk_nf", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &job_nf.job_id).await;
    assert_eq!(
        ordered_output(&cluster, "scan_topk_nf").await,
        vec![
            r#"{"key":"z","n":null,"flag":true}"#,
            r#"{"key":"a","n":10,"flag":false}"#,
        ]
    );
}

#[tokio::test]
async fn distributed_group_by_top_k_three_stage_execution() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let csv = concat!(
        "key,n,flag\n",
        "alpha,1,true\n",
        "beta,2,true\n",
        "alpha,3,true\n",
        "gamma,4,true\n",
        "alpha,5,true\n",
        "beta,6,true\n",
        "delta,7,true\n",
        "alpha,8,true\n",
        "gamma,9,true\n",
        "gamma,10,true\n",
    );
    // Counts: alpha=4, gamma=3, beta=2, delta=1
    upload(&cluster, "agg_topk", csv.as_bytes(), 24).await;

    let ctx = context(&cluster).await;
    let job = ctx
        .csv("/events/agg_topk", structured_schema())
        .aggregate(
            [col("key")],
            [count().alias("cnt"), sum(col("n")).alias("total")],
        )
        .unwrap()
        .sort([desc(col("cnt"))])
        .unwrap()
        .limit_with_offset(2, 1)
        .unwrap()
        .save("/out/agg_topk", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &job.job_id).await;

    // Ordered DESC by cnt: alpha(4), gamma(3), beta(2), delta(1) -> offset 1, limit 2 -> gamma(3), beta(2)
    assert_eq!(
        ordered_output(&cluster, "agg_topk").await,
        vec![
            r#"{"key":"gamma","cnt":3,"total":23}"#,
            r#"{"key":"beta","cnt":2,"total":8}"#,
        ]
    );
}

#[tokio::test]
async fn distributed_bare_limit_over_scan_and_aggregate_and_bare_sort_rejected() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let csv = concat!(
        "key,n,flag\n",
        "k1,1,true\n",
        "k2,2,true\n",
        "k3,3,true\n",
        "k4,4,true\n",
        "k5,5,true\n",
        "k1,6,true\n",
        "k2,7,true\n",
    );
    upload(&cluster, "bare_limit", csv.as_bytes(), 20).await;

    let ctx = context(&cluster).await;

    // Bare limit over scan
    let scan_limit = ctx
        .csv("/events/bare_limit", structured_schema())
        .limit(3)
        .unwrap()
        .save("/out/bare_limit", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &scan_limit.job_id).await;
    let rows = ordered_output(&cluster, "bare_limit").await;
    assert_eq!(rows.len(), 3);

    // Bare limit over GROUP BY aggregate
    let mut client = cluster
        .connect(ClientIdentity::new_client(122))
        .await
        .unwrap();
    client
        .create_directory("/out/bare_limit_agg")
        .await
        .unwrap();
    let agg_limit = ctx
        .csv("/events/bare_limit", structured_schema())
        .aggregate([col("key")], [count().alias("cnt")])
        .unwrap()
        .limit(2)
        .unwrap()
        .save("/out/bare_limit_agg", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &agg_limit.job_id).await;
    let agg_rows = ordered_output(&cluster, "bare_limit_agg").await;
    assert_eq!(agg_rows.len(), 2);

    // Bare limit(0) emits 0 rows cleanly
    client
        .create_directory("/out/bare_limit_zero")
        .await
        .unwrap();
    let zero_limit = ctx
        .csv("/events/bare_limit", structured_schema())
        .limit(0)
        .unwrap()
        .save("/out/bare_limit_zero", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &zero_limit.job_id).await;
    let zero_rows = ordered_output(&cluster, "bare_limit_zero").await;
    assert!(zero_rows.is_empty());

    // Bare sort without limit fails cleanly
    client.create_directory("/out/bare_sort").await.unwrap();
    let bare_sort = ctx
        .csv("/events/bare_limit", structured_schema())
        .sort([asc(col("n"))])
        .unwrap()
        .save("/out/bare_sort", OutputFormat::JsonLines)
        .await
        .unwrap();
    let state = wait_for_terminal_job(&cluster, &bare_sort.job_id)
        .await
        .unwrap();
    assert_eq!(state.status, proto::AnalysisJobStatus::Failed as i32);
    assert!(
        state
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Unbounded sort is not yet supported; follow sort() with limit()"),
        "{state:?}"
    );
}

#[tokio::test]
async fn distributed_timestamp_csv_jsonl_temporal_functions_aggregates_and_top_k() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();

    let ts_schema = Schema::new([
        Field::new("epoch", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp, true),
    ])
    .unwrap();

    // 1373834327 = 2013-07-14T20:38:47Z
    // 1373834300 = 2013-07-14T20:38:20Z
    // 1373834345 = 2013-07-14T20:39:05Z
    // 1373832000 = 2013-07-14T20:00:00Z (filtered out by > 2013-07-14 20:00:00)
    let csv = concat!(
        "epoch,ts\n",
        "1373834327,2013-07-14 20:38:47\n",
        "1373834300,2013-07-14 20:38:20\n",
        "1373834345,2013-07-14 20:39:05\n",
        "1373832000,2013-07-14 20:00:00\n",
    );
    upload(&cluster, "ts_csv", csv.as_bytes(), 40).await;

    let ctx = context(&cluster).await;
    let job = ctx
        .csv("/events/ts_csv", ts_schema.clone())
        .filter(col("ts").gt(lit("2013-07-14 20:00:00")))
        .unwrap()
        .aggregate(
            [
                date_trunc(DatePartUnit::Minute, to_timestamp_seconds(col("epoch")))
                    .alias("bucket"),
                extract(DatePartUnit::Minute, col("ts")).alias("minute"),
            ],
            [
                count().alias("cnt"),
                min(col("ts")).alias("min_ts"),
                max(col("ts")).alias("max_ts"),
            ],
        )
        .unwrap()
        .top_k([asc(col("bucket"))], 10)
        .unwrap()
        .save("/out/ts_csv", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &job.job_id).await;

    assert_eq!(
        ordered_output(&cluster, "ts_csv").await,
        vec![
            r#"{"bucket":"2013-07-14T20:38:00","minute":38,"cnt":2,"min_ts":"2013-07-14T20:38:20","max_ts":"2013-07-14T20:38:47"}"#,
            r#"{"bucket":"2013-07-14T20:39:00","minute":39,"cnt":1,"min_ts":"2013-07-14T20:39:05","max_ts":"2013-07-14T20:39:05"}"#,
        ]
    );

    // Also verify JSONL input + CSV output with Timestamp columns.
    let jsonl = concat!(
        r#"{"epoch":1373834327,"ts":"2013-07-14T20:38:47"}"#,
        "\n",
        r#"{"epoch":1373834345,"ts":"2013-07-14T20:39:05"}"#,
        "\n",
    );
    upload(&cluster, "ts_jsonl", jsonl.as_bytes(), 60).await;
    let jsonl_job = ctx
        .json_lines("/events/ts_jsonl", ts_schema)
        .top_k([desc(col("ts"))], 1)
        .unwrap()
        .save("/out/ts_jsonl", OutputFormat::Csv)
        .await
        .unwrap();
    success(&cluster, &jsonl_job.job_id).await;

    assert_eq!(
        ordered_output(&cluster, "ts_jsonl").await,
        vec!["epoch,ts", "1373834345,2013-07-14T20:39:05"]
    );
}

#[tokio::test]
async fn distributed_avg_i64_no_overflow_and_post_topk_project() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let schema = Schema::new([
        Field::new("phrase", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, false),
        Field::new("big", DataType::Int64, false),
    ])
    .unwrap();
    let max = i64::MAX;
    let csv = format!(
        "phrase,ts,big\ncharlie,30,{max}\nalpha,10,{max}\ndelta,40,{max}\nbravo,20,{max}\n"
    );
    upload(&cluster, "big_topk", csv.as_bytes(), 40).await;

    let ctx = context(&cluster).await;
    // AVG over four i64::MAX values must not overflow i64 during distributed partial/final merge.
    let avg_job = ctx
        .csv("/events/big_topk", schema.clone())
        .aggregate([], [avg(col("big")).alias("avg_big")])
        .unwrap()
        .save("/out/big_topk", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &avg_job.job_id).await;
    let avg_rows = ordered_output(&cluster, "big_topk").await;
    assert_eq!(avg_rows.len(), 1);
    let actual: f64 = avg_rows[0]
        .strip_prefix(r#"{"avg_big":"#)
        .and_then(|s| s.strip_suffix('}'))
        .unwrap()
        .parse()
        .unwrap();
    assert!((actual - (i64::MAX as f64)).abs() <= (i64::MAX as f64) * 1e-12);

    // Post-TopK Project: ORDER BY ts ASC LIMIT 2, returning only phrase (Q25/Q27 pattern).
    let mut client = cluster
        .connect(ClientIdentity::new_client(123))
        .await
        .unwrap();
    client.create_directory("/out/post_proj").await.unwrap();
    let proj_job = ctx
        .csv("/events/big_topk", schema)
        .select([col("phrase"), col("ts")])
        .unwrap()
        .top_k([asc(col("ts"))], 2)
        .unwrap()
        .select([col("phrase")])
        .unwrap()
        .save("/out/post_proj", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &proj_job.job_id).await;
    assert_eq!(
        ordered_output(&cluster, "post_proj").await,
        vec![r#"{"phrase":"alpha"}"#, r#"{"phrase":"bravo"}"#]
    );
}

#[tokio::test]
async fn distributed_case_when_string_functions_and_having_top_k() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();
    let schema = Schema::new([
        Field::new("se", DataType::Int64, false),
        Field::new("referer", DataType::Utf8, true),
    ])
    .unwrap();
    let csv = concat!(
        "se,referer\n",
        "0,https://www.alpha.example/a\n",
        "0,http://alpha.example/longer-path\n",
        "0,https://beta.example/x\n",
        "1,https://gamma.example/ignored\n",
        "0,https://www.alpha.example/bb\n",
    );
    upload(&cluster, "having_case", csv.as_bytes(), 45).await;

    let ctx = context(&cluster).await;
    let domain = regexp_replace(
        case_when(col("se").eq(0_i64), col("referer"), lit("")),
        lit(r"^https?://(?:www\.)?([^/]+)/.*$"),
        lit(r"\1"),
    )
    .alias("domain");

    let job = ctx
        .csv("/events/having_case", schema)
        .aggregate(
            [domain],
            [
                avg(octet_length(col("referer"))).alias("avg_len"),
                count().alias("cnt"),
            ],
        )
        .unwrap()
        .filter(col("cnt").gt(1_i64))
        .unwrap()
        .top_k([desc(col("avg_len"))], 5)
        .unwrap()
        .save("/out/having_case", OutputFormat::JsonLines)
        .await
        .unwrap();
    success(&cluster, &job.job_id).await;

    // Only alpha.example has cnt > 1 (3 rows: lengths 27, 32, 28 -> avg 29.0).
    assert_eq!(
        ordered_output(&cluster, "having_case").await,
        vec![r#"{"domain":"alpha.example","avg_len":29.0,"cnt":3}"#]
    );
}
