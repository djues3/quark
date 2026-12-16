//! End-to-end tests for `quark-sql`: Parquet footer schema auto-inference via
//! `SqlSession::register`, end-to-end SQL execution on a live multi-worker cluster,
//! and temporary output cleanup.
use std::sync::Arc;

use arrow::array::{
    BinaryArray, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray, UInt16Array,
};
use arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use quark_client::prelude::DataType;
use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_sql::{SqlSession, SqlStatementResult};
use quark_test_support::{Cluster, init_tracing};
use tempfile::TempDir;

fn build_sample_parquet() -> Vec<u8> {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("CounterID", ArrowDataType::Int32, false),
        ArrowField::new("EventDate", ArrowDataType::UInt16, false),
        ArrowField::new("EventTime", ArrowDataType::Int64, false),
        // Stored as Binary (just like official ClickBench hits.parquet) to prove automatic Utf8 mapping.
        ArrowField::new("URL", ArrowDataType::Binary, true),
        ArrowField::new("SearchPhrase", ArrowDataType::Utf8, true),
        ArrowField::new("IsRefresh", ArrowDataType::Boolean, false),
    ]));

    let rg0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![10, 10, 20, 20])),
            Arc::new(UInt16Array::from(vec![15888, 15889, 15890, 15891])),
            Arc::new(Int64Array::from(vec![1000, 1060, 1120, 1180])),
            Arc::new(BinaryArray::from_opt_vec(vec![
                Some(b"https://example.com/a"),
                Some(b"https://google.com/search?q=rust"),
                Some(b""),
                None,
            ])),
            Arc::new(StringArray::from(vec![
                Some(""),
                Some("rust"),
                Some("quark"),
                None,
            ])),
            Arc::new(BooleanArray::from(vec![false, false, true, false])),
        ],
    )
    .unwrap();

    let rg1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![62, 62, 62, 62])),
            Arc::new(UInt16Array::from(vec![15895, 15900, 15905, 15950])),
            Arc::new(Int64Array::from(vec![2000, 1500, 2500, 3000])),
            Arc::new(BinaryArray::from_opt_vec(vec![
                Some(b"https://google.com/docs"),
                Some(b"https://google.com/docs"),
                Some(b"https://other.org/page"),
                Some(b"https://google.com/out-of-july"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("parquet"),
                Some("sql"),
                Some(""),
                Some("august"),
            ])),
            Arc::new(BooleanArray::from(vec![false, false, false, false])),
        ],
    )
    .unwrap();

    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(4))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
    writer.write(&rg0).unwrap();
    writer.flush().unwrap();
    writer.write(&rg1).unwrap();
    writer.flush().unwrap();
    writer.close().unwrap();
    buf
}

#[tokio::test]
async fn sql_session_register_infers_parquet_schema_and_executes_queries() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 3).await.unwrap();

    let mut client = cluster
        .connect(ClientIdentity::new_client(901))
        .await
        .unwrap();
    client.create_directory("/hits").await.unwrap();

    let pq_bytes = build_sample_parquet();
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default()
            .with_coordinator(cluster.coordinator_uri.clone())
            .with_block_size(4 * 1024),
        ClientIdentity::new_client(902),
    )
    .await
    .unwrap();
    writer
        .upload_data(Bytes::from(pq_bytes), "/hits/hits.parquet")
        .await
        .unwrap();

    let mut session = SqlSession::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(903),
    )
    .await
    .unwrap();

    // 1. Register via qfs:// URI — schema is inferred straight from the Parquet footer.
    let schema = session
        .register("hits", "qfs:///hits/hits.parquet")
        .await
        .unwrap();
    assert_eq!(schema.fields().len(), 6);
    assert_eq!(schema.field("URL").unwrap().data_type, DataType::Utf8);
    assert_eq!(
        schema.field("EventDate").unwrap().data_type,
        DataType::Int64
    );

    // 2. Simple slideware query: SELECT COUNT(*) FROM hits
    let res = session
        .execute("SELECT COUNT(*) FROM hits")
        .await
        .unwrap()
        .into_select()
        .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0]["count"], serde_json::json!(8));

    // 3. Q24-like SELECT * + LIKE + ORDER BY + LIMIT
    let res = session
        .execute(
            r#"SELECT * FROM hits WHERE "URL" LIKE '%google%' ORDER BY "EventTime" ASC LIMIT 2"#,
        )
        .await
        .unwrap()
        .into_select()
        .unwrap();
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0]["EventTime"], serde_json::json!(1060));
    assert_eq!(
        res.rows[0]["URL"],
        serde_json::json!("https://google.com/search?q=rust")
    );
    assert_eq!(res.rows[1]["EventTime"], serde_json::json!(1500));

    // 4. Q25-like ORDER BY column not present in SELECT
    let res = session
        .execute(
            r#"SELECT "SearchPhrase" FROM hits
               WHERE "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> ''
               ORDER BY "EventTime" ASC LIMIT 3"#,
        )
        .await
        .unwrap()
        .into_select()
        .unwrap();
    let phrases: Vec<&str> = res
        .rows
        .iter()
        .map(|row| row["SearchPhrase"].as_str().unwrap())
        .collect();
    assert_eq!(phrases, vec!["rust", "quark", "sql"]);
    assert_eq!(res.rows[0].len(), 1);

    // 5. Q37-like zone-map pruned + partial late-mat + GROUP BY + HAVING + ORDER BY
    let res = session
        .execute(
            r#"SELECT "URL", COUNT(*) AS page_views
               FROM hits
               WHERE "CounterID" = 62
                 AND "EventDate" BETWEEN 15887 AND 15917
                 AND "URL" IS NOT NULL AND "URL" <> ''
               GROUP BY "URL"
               HAVING COUNT(*) >= 1
               ORDER BY page_views DESC, "URL" ASC
               LIMIT 10"#,
        )
        .await
        .unwrap()
        .into_select()
        .unwrap();
    assert_eq!(res.rows.len(), 2);
    assert_eq!(
        res.rows[0]["URL"],
        serde_json::json!("https://google.com/docs")
    );
    assert_eq!(res.rows[0]["page_views"], serde_json::json!(2));
    assert_eq!(
        res.rows[1]["URL"],
        serde_json::json!("https://other.org/page")
    );
    assert_eq!(res.rows[1]["page_views"], serde_json::json!(1));

    // 6. Inline Parquet path query without prior register()
    let mut fresh = SqlSession::connect_with_identity(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(904),
    )
    .await
    .unwrap();
    let res = fresh
        .execute(r#"SELECT COUNT(*) AS n FROM '/hits/hits.parquet' WHERE counterid = 62"#)
        .await
        .unwrap()
        .into_select()
        .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0]["n"], serde_json::json!(4));

    // 7. Multi-statement execute_all() with semicolon-separated SQL queries
    let multi = session
        .execute_all(
            r#"
            SELECT COUNT(*) FROM hits;
            SELECT COUNT(*) AS google_rows FROM hits WHERE "URL" LIKE '%google%';
            "#,
        )
        .await
        .unwrap();
    assert_eq!(multi.len(), 2);
    assert_eq!(
        multi[0].as_select().unwrap().rows[0]["count"],
        serde_json::json!(8)
    );
    assert_eq!(
        multi[1].as_select().unwrap().rows[0]["google_rows"],
        serde_json::json!(4)
    );

    // 8. Temporary /_quark/sql output directories were cleaned up.
    let leftover = client.list_directory("/_quark/sql").await.unwrap();
    assert!(
        leftover.is_empty(),
        "expected cleaned /_quark/sql, found {leftover:?}"
    );

    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn explain_uses_real_parquet_partitions_without_submitting_work() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let mut client = cluster
        .connect(ClientIdentity::new_client(910))
        .await
        .unwrap();
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default().with_coordinator(cluster.coordinator_uri.clone()),
        ClientIdentity::new_client(911),
    )
    .await
    .unwrap();
    writer
        .upload_data(Bytes::from(build_sample_parquet()), "/events.parquet")
        .await
        .unwrap();
    let mut session = SqlSession::connect(cluster.coordinator_uri.clone())
        .await
        .unwrap();
    let query = r#"SELECT "URL", COUNT(*) AS n FROM 'qfs:///events.parquet'
        WHERE "CounterID" = 62 GROUP BY "URL" ORDER BY n DESC LIMIT 2"#;
    let plan = session.explain(query).await.unwrap();
    for expected in [
        "Logical plan",
        "Distributed plan",
        "total=2, pruned=1, selected=1",
        "Stage 0 PartialAggregate (partitions=1)",
        "projection=[",
        "pushed_filters=[",
        "ShuffleWrite hash(",
        "Stage 1 FinalAggregateLimit (partitions=4)",
        "ShuffleWrite gather, partitions=1",
        "Stage 2 MergeLimit (partitions=1)",
        "ShuffleRead from stage 1",
    ] {
        assert!(plan.contains(expected), "missing {expected} in {plan}");
    }
    let result = session.execute(&format!("EXPLAIN {query}")).await.unwrap();
    assert!(matches!(result, SqlStatementResult::Explain(ref text) if text == &plan));
    assert!(session.explain(&format!("EXPLAIN {query}")).await.is_err());

    // prepare_all must reject EXPLAIN before auto-registering inline Parquet paths.
    let mut clean_session = SqlSession::connect(cluster.coordinator_uri.clone())
        .await
        .unwrap();
    assert!(
        clean_session
            .prepare_all("EXPLAIN SELECT * FROM '/events.parquet'")
            .await
            .is_err()
    );
    assert!(clean_session.catalog().get("/events.parquet").is_none());

    let empty = session
        .explain("SELECT * FROM '/events.parquet' WHERE CounterID = 9999")
        .await
        .unwrap();
    assert!(empty.contains("total=2, pruned=2, selected=0"), "{empty}");
    assert!(empty.contains("EmptyScan (partitions=0)"), "{empty}");
    assert!(
        session
            .execute("EXPLAIN ANALYZE SELECT * FROM '/events.parquet'")
            .await
            .is_err()
    );
    let root = client.list_directory("/").await.unwrap();
    assert_eq!(root.len(), 1, "{root:?}");
    assert_eq!(root[0].name, "events.parquet");

    let results = session.execute_all("EXPLAIN SELECT * FROM '/events.parquet' LIMIT 1; SELECT COUNT(*) FROM '/events.parquet'").await.unwrap();
    assert!(results[0].as_explain().unwrap().contains("PartialLimit"));
    assert_eq!(results[1].as_select().unwrap().rows[0]["count"], 8);
}

#[tokio::test]
async fn explain_returns_unavailable_when_no_workers_are_live() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 0).await.unwrap();
    let mut session = SqlSession::connect(cluster.coordinator_uri.clone())
        .await
        .unwrap();
    session.catalog_mut().register_text("logs", "/logs.txt");
    let err = session
        .explain("SELECT COUNT(*) FROM logs")
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            quark_sql::SqlError::Client(quark_client::ClientError::Rpc(ref status))
                if status.code() == tonic::Code::Unavailable
        ),
        "expected Unavailable, got {err:?}"
    );
    cluster.coordinator_server.abort();
}

#[tokio::test]
async fn discard_sink_executes_query_and_reports_rows_without_writing_output() {
    init_tracing();
    let temp = TempDir::new().unwrap();
    let cluster = Cluster::boot(temp.path(), 2).await.unwrap();
    let mut client = cluster
        .connect(ClientIdentity::new_client(920))
        .await
        .unwrap();
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default().with_coordinator(cluster.coordinator_uri.clone()),
        ClientIdentity::new_client(921),
    )
    .await
    .unwrap();
    writer
        .upload_data(Bytes::from(build_sample_parquet()), "/events.parquet")
        .await
        .unwrap();

    let mut session = SqlSession::connect(cluster.coordinator_uri.clone())
        .await
        .unwrap();
    session.register("events", "/events.parquet").await.unwrap();

    // Multi-stage aggregate + top-K executed with Sink::Discard
    let dataset = session
        .plan(
            r#"SELECT "URL", COUNT(*) AS n FROM events WHERE "CounterID" = 62 GROUP BY "URL" ORDER BY n DESC LIMIT 2"#,
        )
        .unwrap();
    let submission = dataset.discard().await.unwrap();
    let completed = quark_test_support::wait_for_terminal_job(&cluster, &submission.job_id)
        .await
        .unwrap();
    assert_eq!(
        completed.status,
        quark_core::proto::AnalysisJobStatus::Succeeded as i32
    );
    let merge_task = completed
        .tasks
        .iter()
        .find(|t| t.stage_id == 2)
        .expect("merge stage task");
    assert_eq!(merge_task.result_size_bytes, 0);
    assert_eq!(merge_task.metrics.as_ref().unwrap().output_rows, 2);

    // Single-stage scan executed with Sink::Discard
    let scan_dataset = session
        .plan(r#"SELECT "URL" FROM events WHERE "CounterID" = 62"#)
        .unwrap();
    let scan_submission = scan_dataset.discard().await.unwrap();
    let scan_completed =
        quark_test_support::wait_for_terminal_job(&cluster, &scan_submission.job_id)
            .await
            .unwrap();
    assert_eq!(
        scan_completed.status,
        quark_core::proto::AnalysisJobStatus::Succeeded as i32
    );
    let scan_rows: u64 = scan_completed
        .tasks
        .iter()
        .map(|t| t.metrics.as_ref().unwrap().output_rows)
        .sum();
    let scan_bytes: u64 = scan_completed
        .tasks
        .iter()
        .map(|t| t.result_size_bytes)
        .sum();
    assert_eq!(scan_rows, 4);
    assert_eq!(scan_bytes, 0);

    // No SQL output directory or user output files were written.
    let root = client.list_directory("/").await.unwrap();
    let user_entries: Vec<_> = root
        .iter()
        .filter(|node| node.name != "_quark")
        .map(|node| node.name.as_str())
        .collect();
    assert_eq!(user_entries, vec!["events.parquet"]);
    assert!(client.list_directory("/_quark/sql").await.is_err());

    cluster.coordinator_server.abort();
}
