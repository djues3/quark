use quark_client::prelude::*;
use quark_client::{ClientError, ClientIdentity, CoordinatorClient};

fn local_context() -> QuarkContext {
    let channel = tonic::transport::Endpoint::from_static("http://[::1]:50000").connect_lazy();
    let coordinator = CoordinatorClient::from_channel(channel, ClientIdentity::new_client(123));
    QuarkContext::from_coordinator(coordinator)
}

#[tokio::test]
async fn builds_text_lines_filter_save_plan() {
    let ctx = local_context();

    let job = ctx
        .text_file("qfs://logs/app.log")
        .lines()
        .unwrap()
        .filter(col("line").contains(lit("ERROR")))
        .unwrap()
        .save_plan("qfs://out/errors", OutputFormat::JsonLines)
        .unwrap();

    assert!(matches!(job.sink, Sink::Save { .. }));
    assert_eq!(
        job.input_schema.field("line").unwrap().data_type,
        DataType::Utf8
    );
}

#[tokio::test]
async fn supports_select_and_with_column_api_shape() {
    let ctx = local_context();

    let dataset = ctx
        .text_file("qfs://logs/app.log")
        .lines()
        .unwrap()
        .with_column("is_error", col("line").contains(lit("ERROR")))
        .unwrap()
        .select([
            col("line"),
            col("is_error"),
            col("line").contains(lit("WARN")).alias("is_warning"),
        ])
        .unwrap();

    assert!(matches!(dataset.plan(), LogicalPlan::Project { .. }));
    assert_eq!(dataset.schema().fields().len(), 3);
    assert_eq!(
        dataset.schema().field("is_warning").unwrap().data_type,
        DataType::Boolean
    );
}

#[tokio::test]
async fn derives_structured_csv_select_and_with_column_schema() {
    let ctx = local_context();

    let dataset = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .filter(col("region").is_not_null())
        .unwrap()
        .with_column("is_server_error", col("status").gt_eq(lit(500_i64)))
        .unwrap()
        .with_column("status_plus_one", col("status") + lit(1_i64))
        .unwrap()
        .select([
            col("path"),
            col("is_server_error"),
            col("status_plus_one"),
            col("status").cast(DataType::Utf8).alias("status_text"),
        ])
        .unwrap();

    assert!(matches!(dataset.plan(), LogicalPlan::Project { .. }));
    assert_eq!(dataset.schema().fields().len(), 4);
    assert_eq!(
        dataset.schema().field("is_server_error").unwrap().data_type,
        DataType::Boolean
    );
    assert_eq!(
        dataset.schema().field("status_plus_one").unwrap().data_type,
        DataType::Int64
    );
    assert_eq!(
        dataset.schema().field("status_text").unwrap().data_type,
        DataType::Utf8
    );
}

#[tokio::test]
async fn derives_structured_json_lines_schema_and_csv_save_plan() {
    let ctx = local_context();

    let job = ctx
        .json_lines("qfs://events/requests.jsonl", structured_schema())
        .filter(col("path").contains(lit("api")))
        .unwrap()
        .select([col("path"), col("region")])
        .unwrap()
        .save_plan("qfs://out/requests", OutputFormat::Csv)
        .unwrap();

    assert!(matches!(job.input, LogicalPlan::Project { .. }));
    assert_eq!(job.input_schema.fields().len(), 2);
    assert!(matches!(
        job.sink,
        Sink::Save {
            format: OutputFormat::Csv,
            ..
        }
    ));
}

#[tokio::test]
async fn derives_structured_parquet_schema_and_save_plan() {
    let ctx = local_context();

    let dataset = ctx.parquet("qfs://events/hits.parquet", structured_schema());
    assert!(matches!(
        dataset.plan(),
        LogicalPlan::Parquet { path, .. } if path == "qfs://events/hits.parquet"
    ));

    let job = dataset
        .filter(col("status").gt_eq(lit(200_i64)))
        .unwrap()
        .select([col("path"), col("status")])
        .unwrap()
        .save_plan("qfs://out/hits", OutputFormat::JsonLines)
        .unwrap();

    assert!(matches!(job.input, LogicalPlan::Project { .. }));
    assert_eq!(job.input_schema.fields().len(), 2);
    assert_eq!(
        job.input_schema.field("status").unwrap().data_type,
        DataType::Int64
    );
}

#[tokio::test]
async fn derives_aggregate_schema_and_save_plan() {
    let ctx = local_context();

    let job = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .aggregate(
            [col("region")],
            [
                count().alias("request_count"),
                sum(col("status")).alias("status_sum"),
                min(col("status")).alias("min_status"),
                max(col("status")).alias("max_status"),
                avg(col("status")).alias("avg_status"),
            ],
        )
        .unwrap()
        .save_plan("qfs://out/status-by-region", OutputFormat::JsonLines)
        .unwrap();

    assert!(matches!(job.input, LogicalPlan::Aggregate { .. }));
    assert_eq!(job.input_schema.fields().len(), 6);
    assert_eq!(
        job.input_schema.field("region").unwrap().data_type,
        DataType::Utf8
    );
    assert_eq!(
        job.input_schema.field("request_count").unwrap().data_type,
        DataType::Int64
    );
    assert_eq!(
        job.input_schema.field("status_sum").unwrap().data_type,
        DataType::Int64
    );
    assert_eq!(
        job.input_schema.field("avg_status").unwrap().data_type,
        DataType::Float64
    );
}

#[tokio::test]
async fn rejects_filter_on_unknown_column_before_coordinator_call() {
    let ctx = local_context();

    let error = ctx
        .text_file("qfs://logs/app.log")
        .lines()
        .unwrap()
        .filter(col("missing").contains(lit("ERROR")))
        .unwrap_err();

    assert_invalid_argument_contains(error, "unknown column `missing`");
}

#[tokio::test]
async fn rejects_non_boolean_filter_predicate_before_coordinator_call() {
    let ctx = local_context();

    let error = ctx
        .text_file("qfs://logs/app.log")
        .lines()
        .unwrap()
        .filter(col("line"))
        .unwrap_err();

    assert_invalid_argument_contains(error, "predicate must be Boolean");
}

#[tokio::test]
async fn builds_sort_limit_and_top_k_plans_and_validates_inputs() {
    let ctx = local_context();

    let top_k = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .top_k([desc(col("status")), asc(col("path")).nulls_first()], 10)
        .unwrap();
    assert!(matches!(
        top_k.plan(),
        LogicalPlan::Limit {
            limit: 10,
            offset: 0,
            ..
        }
    ));

    let offset_limit = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .limit_with_offset(5, 3)
        .unwrap();
    assert!(matches!(
        offset_limit.plan(),
        LogicalPlan::Limit {
            limit: 5,
            offset: 3,
            ..
        }
    ));

    let empty_err = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .sort([])
        .unwrap_err();
    assert_invalid_argument_contains(empty_err, "sort requires at least one expression");

    let missing_err = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .sort([asc(col("missing"))])
        .unwrap_err();
    assert_invalid_argument_contains(missing_err, "unknown column `missing`");

    let overflow_err = ctx
        .csv("qfs://events/requests.csv", structured_schema())
        .limit_with_offset(usize::MAX, 1)
        .unwrap_err();
    assert_invalid_argument_contains(overflow_err, "overflow");
}

fn assert_invalid_argument_contains(error: ClientError, expected: &str) {
    match error {
        ClientError::InvalidArgument(message) => assert!(
            message.contains(expected),
            "expected `{message}` to contain `{expected}`"
        ),
        other => panic!("expected invalid argument error, got {other:?}"),
    }
}

fn structured_schema() -> Schema {
    Schema::new([
        Field::new("path", DataType::Utf8, false),
        Field::new("status", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ])
    .unwrap()
}
