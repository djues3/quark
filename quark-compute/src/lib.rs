mod aggregate;
mod error;
mod expr;
mod input;
mod logical;
mod output;
mod physical;
mod row;
mod types;

pub use error::{ComputeError, Result};
pub use logical::execute_task;
pub use physical::execute_physical_task;
pub use types::{ExecutionTask, PhysicalTaskInput, TaskOutput, TaskOutputFormat, Value};

#[cfg(test)]
mod tests {
    use crate::aggregate::{final_aggregate, partial_aggregate, serialize_shuffle_records};
    use crate::expr::eval_expr;
    use crate::input::{decode_csv, decode_json_lines};
    use crate::logical::execute_logical_plan;
    use crate::row::Row;
    use crate::{
        ExecutionTask, PhysicalTaskInput, TaskOutputFormat, Value, execute_physical_task,
        execute_task,
    };
    use quark_plan::{
        AggregateExpr, AggregateFunction, BinaryOp, CsvOptions, DataType, Expr, Field, JobPlan,
        LogicalPlan, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan, Schema, ShuffleSpec, Sink,
        SourcePartition, avg, col, count, count_if, line_schema, lit, max, min, sum,
    };

    #[tokio::test]
    async fn executes_filter_project_json_lines() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(lines_plan()),
                    predicate: col("line").contains(lit("ERROR")),
                }),
                exprs: vec![col("line").alias("message")],
            },
            OutputFormat::JsonLines,
        );

        let output = execute_task(task, b"INFO ok\nERROR broken\nERROR bad\n")
            .await
            .unwrap();

        assert_eq!(output.row_count, 2);
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "{\"message\":\"ERROR broken\"}\n{\"message\":\"ERROR bad\"}\n"
        );
    }

    #[tokio::test]
    async fn executes_with_column_and_text_output() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::WithColumn {
                    input: Box::new(lines_plan()),
                    name: "is_error".to_string(),
                    expr: col("line").contains(lit("ERROR")),
                }),
                exprs: vec![col("line"), col("is_error")],
            },
            OutputFormat::Text,
        );

        let output = execute_task(task, b"INFO ok\nERROR broken\n")
            .await
            .unwrap();

        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "INFO ok\tfalse\nERROR broken\ttrue\n"
        );
    }

    #[tokio::test]
    async fn executes_structured_filter_with_column_project_json_lines() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::WithColumn {
                    input: Box::new(LogicalPlan::Filter {
                        input: Box::new(csv_plan()),
                        predicate: col("region")
                            .eq(lit("eu-west"))
                            .and(col("status").gt_eq(lit(500_i64))),
                    }),
                    name: "double_status".to_string(),
                    expr: col("status") + col("status"),
                }),
                exprs: vec![
                    col("path"),
                    col("status").cast(DataType::Utf8).alias("status_text"),
                    col("double_status"),
                ],
            },
            OutputFormat::JsonLines,
        );

        let output = execute_task(
            task,
            b"path,status,ratio,active,region\n/ok,200,1.5,true,eu-west\n/fail,500,2.0,false,eu-west\n/skip,503,3.0,true,us-east\n",
        )
        .await
        .unwrap();

        assert_eq!(output.row_count, 1);
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "{\"path\":\"/fail\",\"status_text\":\"500\",\"double_status\":1000}\n"
        );
    }

    #[tokio::test]
    async fn executes_structured_contains_boolean_and_null_predicates() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::JsonLines {
                        path: "/requests.jsonl".to_string(),
                        schema: structured_schema(),
                    }),
                    predicate: col("path")
                        .contains(lit("api"))
                        .and(col("active"))
                        .and(col("region").is_null()),
                }),
                exprs: vec![col("path"), col("region")],
            },
            OutputFormat::JsonLines,
        );

        let output = execute_task(
            task,
            b"{\"path\":\"/api/users\",\"status\":200,\"ratio\":1.0,\"active\":true,\"region\":null}\n{\"path\":\"/api/admin\",\"status\":200,\"ratio\":1.0,\"active\":false,\"region\":null}\n{\"path\":\"/home\",\"status\":200,\"ratio\":1.0,\"active\":true,\"region\":null}\n",
        )
        .await
        .unwrap();

        assert_eq!(output.row_count, 1);
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "{\"path\":\"/api/users\",\"region\":null}\n"
        );
    }

    #[tokio::test]
    async fn serializes_structured_rows_as_csv() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Csv {
                    path: "/requests.csv".to_string(),
                    schema: Schema::new([
                        Field::new("path", DataType::Utf8, false),
                        Field::new("status", DataType::Int64, false),
                        Field::new("message", DataType::Utf8, true),
                    ])
                    .unwrap(),
                    options: CsvOptions::default(),
                }),
                exprs: vec![col("path"), col("status"), col("message")],
            },
            OutputFormat::Csv,
        );

        let output = execute_task(
            task,
            b"path,status,message\n/ok,200,done\n/fail,500,\"bad, with \"\"quotes\"\"\"\n/empty,204,\n",
        )
        .await
        .unwrap();

        assert_eq!(output.format, TaskOutputFormat::Csv);
        assert_eq!(output.path, "/out/errors/part-7.csv");
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "path,status,message\n/ok,200,done\n/fail,500,\"bad, with \"\"quotes\"\"\"\n/empty,204,\n"
        );
    }

    #[test]
    fn decodes_csv_with_header_by_schema_name() {
        let rows = decode_csv(
            b"status,path,ratio,active,region\n200,/ok,1.5,true,eu-west\n500,/fail,2.0,false,\n",
            &structured_schema(),
            &CsvOptions::default(),
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("path"), Some(&Value::Utf8("/ok".to_string())));
        assert_eq!(rows[0].get("status"), Some(&Value::Int64(200)));
        assert_eq!(rows[0].get("ratio"), Some(&Value::Float64(1.5)));
        assert_eq!(rows[0].get("active"), Some(&Value::Boolean(true)));
        assert_eq!(
            rows[0].get("region"),
            Some(&Value::Utf8("eu-west".to_string()))
        );
        assert_eq!(rows[1].get("region"), Some(&Value::Null));
    }

    #[test]
    fn decodes_csv_without_header_by_schema_order() {
        let rows = decode_csv(
            b"/ok,200,1.5,true,eu-west\n/fail,500,2.0,false,us-east\n",
            &structured_schema(),
            &CsvOptions {
                has_header: false,
                delimiter: b',',
            },
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].get("path"), Some(&Value::Utf8("/fail".to_string())));
        assert_eq!(rows[1].get("status"), Some(&Value::Int64(500)));
    }

    #[test]
    fn decodes_csv_quoted_fields() {
        let schema = Schema::new([Field::new("message", DataType::Utf8, false)]).unwrap();
        let rows = decode_csv(
            b"message\n\"bad, request with \"\"quotes\"\"\"\n",
            &schema,
            &CsvOptions::default(),
        )
        .unwrap();

        assert_eq!(
            rows[0].get("message"),
            Some(&Value::Utf8("bad, request with \"quotes\"".to_string()))
        );
    }

    #[test]
    fn decodes_json_lines_objects() {
        let rows = decode_json_lines(
            b"{\"path\":\"/ok\",\"status\":200,\"ratio\":1.5,\"active\":true,\"region\":\"eu-west\"}\n{\"path\":\"/fail\",\"status\":500,\"ratio\":2.0,\"active\":false,\"region\":null}\n",
            &structured_schema(),
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("status"), Some(&Value::Int64(200)));
        assert_eq!(rows[1].get("region"), Some(&Value::Null));
    }

    #[test]
    fn rejects_missing_non_nullable_json_lines_field() {
        let error = decode_json_lines(
            b"{\"path\":\"/missing-status\",\"ratio\":1.0,\"active\":true}\n",
            &structured_schema(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("field status is required"));
    }

    #[test]
    fn rejects_malformed_csv() {
        let error = decode_csv(
            b"path,status,ratio,active,region\n\"unterminated,200,1.0,true,eu-west\n",
            &structured_schema(),
            &CsvOptions::default(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("found record with 1 fields"));
        assert!(error.contains("previous record has 5 fields"));
    }

    #[test]
    fn rejects_invalid_csv_type_conversion() {
        let error = decode_csv(
            b"path,status,ratio,active,region\n/oops,nope,1.0,true,eu-west\n",
            &structured_schema(),
            &CsvOptions::default(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("field status is not an Int64"));
    }

    #[test]
    fn rejects_int64_division_by_zero_without_panicking() {
        let error = eval_expr(
            &Expr::Binary {
                left: Box::new(lit(10_i64)),
                op: BinaryOp::Divide,
                right: Box::new(lit(0_i64)),
            },
            &Row::new(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("division by zero"));
    }

    #[tokio::test]
    async fn executes_grouped_partial_and_final_hash_aggregate() {
        let partial = PhysicalTaskPlan {
            job_id: "job".to_string(),
            stage_id: 0,
            task_id: "partial-0".to_string(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: csv_plan(),
                group_exprs: vec![col("region")],
                aggr_exprs: vec![
                    count().alias("requests"),
                    count_if(col("active")).alias("active_requests"),
                    sum(col("status")).alias("status_sum"),
                    min(col("status")).alias("min_status"),
                    max(col("status")).alias("max_status"),
                    avg(col("status")).alias("avg_status"),
                ],
                source: source_partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/_quark/analysis/job/shuffle/stage-0".to_string(),
                },
            },
        };

        let shuffle_outputs = execute_physical_task(
            partial,
            PhysicalTaskInput {
                source: b"path,status,ratio,active,region\n/ok,200,1.0,true,eu\n/fail,500,2.0,false,eu\n/other,201,3.0,true,us\n".to_vec(),
                shuffle_inputs: Vec::new(),
            },
        )
        .await
        .unwrap();

        assert_eq!(shuffle_outputs.len(), 1);
        assert_eq!(shuffle_outputs[0].row_count, 2);

        let final_plan = PhysicalTaskPlan {
            job_id: "job".to_string(),
            stage_id: 1,
            task_id: "final-0".to_string(),
            kind: PhysicalTaskKind::FinalAggregate {
                group_exprs: vec![col("region")],
                aggr_exprs: vec![
                    count().alias("requests"),
                    count_if(col("active")).alias("active_requests"),
                    sum(col("status")).alias("status_sum"),
                    min(col("status")).alias("min_status"),
                    max(col("status")).alias("max_status"),
                    avg(col("status")).alias("avg_status"),
                ],
                inputs: Vec::new(),
                sink: Sink::Save {
                    path: "/out".to_string(),
                    format: OutputFormat::JsonLines,
                },
            },
        };

        let outputs = execute_physical_task(
            final_plan,
            PhysicalTaskInput {
                source: Vec::new(),
                shuffle_inputs: vec![shuffle_outputs[0].bytes.clone()],
            },
        )
        .await
        .unwrap();

        let mut lines = String::from_utf8(outputs[0].bytes.clone())
            .unwrap()
            .lines()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        lines.sort();
        assert_eq!(
            lines,
            vec![
                "{\"region\":\"eu\",\"requests\":2,\"active_requests\":1,\"status_sum\":700,\"min_status\":200,\"max_status\":500,\"avg_status\":350.0}",
                "{\"region\":\"us\",\"requests\":1,\"active_requests\":1,\"status_sum\":201,\"min_status\":201,\"max_status\":201,\"avg_status\":201.0}",
            ]
        );
    }

    #[tokio::test]
    async fn executes_global_avg_from_multiple_partial_states() {
        let aggr_exprs = vec![avg(col("status")).alias("avg_status")];
        let left = partial_aggregate(
            &execute_logical_plan(
                &csv_plan(),
                b"path,status,ratio,active,region\n/a,100,1.0,true,eu\n/b,200,1.0,true,eu\n",
            )
            .unwrap(),
            &[],
            &aggr_exprs,
        )
        .unwrap();
        let right = partial_aggregate(
            &execute_logical_plan(
                &csv_plan(),
                b"path,status,ratio,active,region\n/c,300,1.0,true,eu\n",
            )
            .unwrap(),
            &[],
            &aggr_exprs,
        )
        .unwrap();
        let rows = final_aggregate(
            &[
                serialize_shuffle_records(&left).unwrap(),
                serialize_shuffle_records(&right).unwrap(),
            ],
            &[],
            &aggr_exprs,
        )
        .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("avg_status"), Some(&Value::Float64(200.0)));
    }

    #[tokio::test]
    async fn rejects_median_in_physical_hash_aggregate() {
        let error = execute_physical_task(
            PhysicalTaskPlan {
                job_id: "job".to_string(),
                stage_id: 0,
                task_id: "partial-0".to_string(),
                kind: PhysicalTaskKind::PartialAggregate {
                    input: csv_plan(),
                    group_exprs: Vec::new(),
                    aggr_exprs: vec![AggregateExpr {
                        function: AggregateFunction::Median,
                        args: vec![col("status")],
                        alias: Some("median_status".to_string()),
                    }],
                    source: source_partition(),
                    shuffle: ShuffleSpec {
                        partition_count: 1,
                        base_path: "/shuffle".to_string(),
                    },
                },
            },
            PhysicalTaskInput {
                source: b"path,status,ratio,active,region\n/a,100,1.0,true,eu\n".to_vec(),
                shuffle_inputs: Vec::new(),
            },
        )
        .await
        .unwrap_err()
        .to_string();

        assert!(error.contains("Median aggregation is not supported"));
    }

    fn task(input: LogicalPlan, format: OutputFormat) -> ExecutionTask {
        ExecutionTask {
            job_id: "job".to_string(),
            task_id: "task".to_string(),
            partition_index: 7,
            partition_path: "block".to_string(),
            plan: JobPlan {
                input,
                input_schema: line_schema(),
                sink: Sink::Save {
                    path: "/out/errors".to_string(),
                    format,
                },
            },
        }
    }

    fn lines_plan() -> LogicalPlan {
        LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/input.log".to_string(),
            }),
        }
    }

    fn csv_plan() -> LogicalPlan {
        LogicalPlan::Csv {
            path: "/requests.csv".to_string(),
            schema: structured_schema(),
            options: CsvOptions::default(),
        }
    }

    fn source_partition() -> SourcePartition {
        SourcePartition {
            partition_index: 0,
            source_path: "/requests.csv".to_string(),
            block_id: "block".to_string(),
        }
    }

    fn structured_schema() -> Schema {
        Schema::new([
            Field::new("path", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
            Field::new("ratio", DataType::Float64, false),
            Field::new("active", DataType::Boolean, false),
            Field::new("region", DataType::Utf8, true),
        ])
        .unwrap()
    }
}
