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

fn assert_invalid_argument_contains(error: ClientError, expected: &str) {
    match error {
        ClientError::InvalidArgument(message) => assert!(
            message.contains(expected),
            "expected `{message}` to contain `{expected}`"
        ),
        other => panic!("expected invalid argument error, got {other:?}"),
    }
}
