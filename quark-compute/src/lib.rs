mod aggregate;
mod error;
mod expr;
mod input;
mod logical;
mod output;
mod physical;
mod row;
mod types;

pub use aggregate::{apply_empty_input_fallback, merge_shuffle_records, partial_aggregate};
pub use error::{ComputeError, Result};
pub use input::{
    BlockScan, CsvColumnMap, MergedBlock, OwnedBlockScan, ScanParts, merge_scan_block, scan_block,
};
pub use logical::execute_task;
pub use physical::{
    SerializedRecordsChunk, execute_physical_task, finish_partial_aggregate,
    partial_aggregate_outputs, scan_write_output, scan_write_output_chunks,
    serialize_records_chunk,
};
pub use row::Row;
pub use types::{ExecutionTask, PhysicalTaskInput, TaskOutput, TaskOutputFormat, Value};

#[cfg(test)]
mod tests {
    use crate::aggregate::{
        apply_empty_input_fallback, final_aggregate, merge_shuffle_records, partial_aggregate,
        serialize_shuffle_records,
    };
    use crate::expr::eval_expr;
    use crate::input::{decode_csv, decode_json_lines, merge_scan_block, scan_block};
    use crate::logical::execute_logical_plan;
    use crate::output::{serialize_rows, serialize_rows_without_header};
    use crate::row::Row;
    use crate::{
        ExecutionTask, PhysicalTaskInput, TaskOutputFormat, Value, execute_physical_task,
        execute_task, scan_write_output, scan_write_output_chunks, serialize_records_chunk,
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
    fn rejects_serializing_value_with_embedded_newline() {
        let mut row = Row::new();
        row.insert("message", Value::Utf8("multi\nline".into()));
        let error = serialize_rows(&[row], OutputFormat::Csv)
            .unwrap_err()
            .to_string();

        assert!(error.contains("newline"));
    }

    #[test]
    fn decodes_csv_with_header_by_schema_name() {
        let schema = structured_schema();
        let rows = decode_csv(
            b"status,path,ratio,active,region\n200,/ok,1.5,true,eu-west\n500,/fail,2.0,false,\n",
            &schema,
            &CsvOptions::default(),
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("path"), Some(&Value::Utf8("/ok".into())));
        assert_eq!(rows[0].get("status"), Some(&Value::Int64(200)));
        assert_eq!(rows[0].get("ratio"), Some(&Value::Float64(1.5)));
        assert_eq!(rows[0].get("active"), Some(&Value::Boolean(true)));
        assert_eq!(rows[0].get("region"), Some(&Value::Utf8("eu-west".into())));
        assert_eq!(rows[1].get("region"), Some(&Value::Null));
    }

    #[test]
    fn decodes_csv_without_header_by_schema_order() {
        let schema = structured_schema();
        let rows = decode_csv(
            b"/ok,200,1.5,true,eu-west\n/fail,500,2.0,false,us-east\n",
            &schema,
            &CsvOptions {
                has_header: false,
                delimiter: b',',
                has_embedded_newlines: false,
            },
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].get("path"), Some(&Value::Utf8("/fail".into())));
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
            Some(&Value::Utf8("bad, request with \"quotes\"".into()))
        );
    }

    #[test]
    fn rejects_csv_with_embedded_newline_in_field() {
        let schema = Schema::new([Field::new("message", DataType::Utf8, false)]).unwrap();
        let error = decode_csv(
            b"message\n\"multi\nline\"\n",
            &schema,
            &CsvOptions::default(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("contains a newline"));
    }

    #[test]
    fn decodes_json_lines_objects() {
        let schema = structured_schema();
        let rows = decode_json_lines(
            b"{\"path\":\"/ok\",\"status\":200,\"ratio\":1.5,\"active\":true,\"region\":\"eu-west\"}\n{\"path\":\"/fail\",\"status\":500,\"ratio\":2.0,\"active\":false,\"region\":null}\n",
            &schema,
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("status"), Some(&Value::Int64(200)));
        assert_eq!(rows[1].get("region"), Some(&Value::Null));
    }

    #[test]
    fn decoded_string_values_borrow_the_input_buffer() {
        use std::borrow::Cow;

        // Lines borrow the block directly.
        let plan = lines_plan();
        let input = b"ERROR broken\n";
        let rows = crate::logical::execute_logical_plan(&plan, input).unwrap();
        assert!(matches!(
            rows[0].get("line"),
            Some(Value::Utf8(Cow::Borrowed(_)))
        ));

        // Unescaped JSON strings borrow the line; escaped ones must be owned.
        let schema = Schema::new([
            Field::new("plain", DataType::Utf8, false),
            Field::new("escaped", DataType::Utf8, false),
        ])
        .unwrap();
        let rows =
            decode_json_lines(b"{\"plain\":\"value\",\"escaped\":\"a\\nb\"}\n", &schema).unwrap();
        assert!(matches!(
            rows[0].get("plain"),
            Some(Value::Utf8(Cow::Borrowed(_)))
        ));
        assert_eq!(rows[0].get("plain"), Some(&Value::Utf8("value".into())));
        assert!(matches!(
            rows[0].get("escaped"),
            Some(Value::Utf8(Cow::Owned(_)))
        ));
        assert_eq!(rows[0].get("escaped"), Some(&Value::Utf8("a\nb".into())));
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

    #[test]
    fn utf8_comparisons_coerce_numeric_literals() {
        let row = Row::line("302".into());

        assert_eq!(
            eval_expr(&col("line").gt_eq(lit(200_i64)), &row).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            eval_expr(&col("line").lt(lit(200_i64)), &row).unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            eval_expr(&col("line").gt_eq(lit(200_i64)), &Row::line("9".into())).unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            eval_expr(&col("line").eq(lit(302_i64)), &row).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            eval_expr(&col("line").eq(lit(302.0_f64)), &row).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            eval_expr(&lit(200_i64).lt(col("line")), &row).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn string_string_comparisons_remain_lexical() {
        assert_eq!(
            eval_expr(&col("line").eq(lit("302")), &Row::line("302".into())).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            eval_expr(&col("line").gt(lit("200")), &Row::line("9".into())).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn mixed_numeric_comparisons_compare_numerically() {
        let mut row = Row::new();
        row.insert("ratio", Value::Float64(2.0));

        assert_eq!(
            eval_expr(&col("ratio").eq(lit(2_i64)), &row).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            eval_expr(&lit(2_i64).eq(col("ratio")), &row).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn unparseable_utf8_comparison_fails_loudly() {
        let error = eval_expr(&col("line").gt_eq(lit(200_i64)), &Row::line("abc".into()))
            .unwrap_err()
            .to_string();

        assert!(error.contains("cannot parse \"abc\" as Int64"));
    }

    #[test]
    fn executes_grouped_partial_and_final_hash_aggregate() {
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
        .unwrap();

        assert_eq!(shuffle_outputs.len(), 1);
        assert_eq!(shuffle_outputs[0].row_count, 2);

        let final_plan = PhysicalTaskPlan {
            job_id: "job".to_string(),
            stage_id: 1,
            task_id: "final-0".to_string(),
            kind: PhysicalTaskKind::FinalAggregate {
                aggregate_input_schema: quark_plan::Schema::new([
                    quark_plan::Field::new("region", quark_plan::DataType::Utf8, true),
                    quark_plan::Field::new("active", quark_plan::DataType::Boolean, true),
                    quark_plan::Field::new("status", quark_plan::DataType::Int64, true),
                ])
                .unwrap(),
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

    #[test]
    fn rejects_median_in_physical_hash_aggregate() {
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
            is_last_block: true,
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

    /// Simulates the worker-side multi-block flow over a chain of blocks:
    /// eager scan, head merge with the predecessor's tail, tail reporting, and
    /// CSV column-map propagation. Returns the concatenated evaluated rows.
    fn run_block_chain<'a>(
        plan: &'a LogicalPlan,
        blocks: &[&'a [u8]],
    ) -> crate::Result<Vec<Row<'a>>> {
        let mut rows = Vec::new();
        let mut pred_tail = Vec::new();
        let mut csv_column_map = None;
        for (index, block) in blocks.iter().enumerate() {
            let has_predecessor = index > 0;
            let is_last = index + 1 == blocks.len();
            let scan = scan_block(plan, block, is_last, has_predecessor)?;
            if has_predecessor {
                let eager_rows = scan.rows.clone();
                let merged =
                    merge_scan_block(plan, scan, &pred_tail, csv_column_map.clone(), is_last)?;
                rows.extend(merged.rows);
                rows.extend(eager_rows);
                pred_tail = merged.tail;
                if merged.csv_column_map.is_some() {
                    csv_column_map = merged.csv_column_map;
                }
            } else {
                rows.extend(scan.rows);
                pred_tail = scan.tail.to_vec();
                if scan.csv_column_map.is_some() {
                    csv_column_map = scan.csv_column_map;
                }
            }
        }
        Ok(rows)
    }

    fn assert_chain_matches_single_block(plan: &LogicalPlan, blocks: &[&[u8]]) {
        let whole: Vec<u8> = blocks.concat();
        let single = execute_logical_plan(plan, &whole).unwrap();
        let chained = run_block_chain(plan, blocks).unwrap();
        let single_encoded =
            String::from_utf8(serialize_rows(&single, OutputFormat::JsonLines).unwrap()).unwrap();
        let chained_encoded =
            String::from_utf8(serialize_rows(&chained, OutputFormat::JsonLines).unwrap()).unwrap();
        assert_eq!(
            chained_encoded, single_encoded,
            "chain results differ from single-block run for blocks {blocks:?}"
        );
    }

    fn block_lines_plan() -> LogicalPlan {
        LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/input.log".to_string(),
            }),
        }
    }

    fn block_csv_plan() -> LogicalPlan {
        LogicalPlan::Csv {
            path: "/requests.csv".to_string(),
            schema: Schema::new([
                Field::new("path", DataType::Utf8, false),
                Field::new("status", DataType::Int64, false),
                Field::new("message", DataType::Utf8, true),
            ])
            .unwrap(),
            options: CsvOptions::default(),
        }
    }

    fn block_json_lines_plan() -> LogicalPlan {
        LogicalPlan::JsonLines {
            path: "/requests.jsonl".to_string(),
            schema: Schema::new([
                Field::new("path", DataType::Utf8, false),
                Field::new("status", DataType::Int64, false),
            ])
            .unwrap(),
        }
    }

    #[test]
    fn lines_chain_reconstructs_records_across_unaligned_boundaries() {
        let plan = block_lines_plan();
        let blocks: &[&[u8]] = &[b"INFO o", b"k\nERRO", b"R bro", b"ken\nER", b"ROR bad\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn lines_chain_boundary_landing_exactly_on_terminator() {
        let plan = block_lines_plan();
        let blocks: &[&[u8]] = &[b"a\n", b"b\n", b"c\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn lines_chain_record_spanning_three_blocks() {
        let plan = block_lines_plan();
        let blocks: &[&[u8]] = &[b"a\nbc", b"def", b"ghi\nj\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn lines_chain_file_without_trailing_newline() {
        let plan = block_lines_plan();
        let blocks: &[&[u8]] = &[b"a\n", b"b\n", b"c"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn lines_chain_empty_middle_block_keeps_tail_flowing() {
        let plan = block_lines_plan();
        let blocks: &[&[u8]] = &[b"a\nb", b"", b"c\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn lines_chain_with_filter_and_project() {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(block_lines_plan()),
                predicate: col("line").contains(lit("ERROR")),
            }),
            exprs: vec![col("line").alias("message")],
        };
        let blocks: &[&[u8]] = &[b"INFO o", b"k\nERRO", b"R bro", b"ken\nER", b"ROR bad\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn csv_chain_quoted_field_crossing_boundaries() {
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[
            b"path,statu",
            b"s,message\n",
            b"/ok,200,\"b",
            b"ad, with \"",
            b"\"quotes\"\"\"",
            b"\n/fail,50",
            b"0,plain\n",
        ];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn csv_chain_header_spans_first_block_boundary() {
        let plan = block_csv_plan();
        // Header "status,path,message" spans the first boundary; the schema
        // order differs from the header order, exercising map resolution.
        let blocks: &[&[u8]] = &[
            b"status,p",
            b"ath,message\n",
            b"200,/ok,done\n",
            b"500,/fail,\"bad, multi",
            b"line\"\n",
        ];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn csv_chain_header_order_differs_from_schema_order() {
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[
            b"status,path,message\n",
            b"200,/ok,one\n",
            b"500,/fail,two\n",
        ];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn csv_chain_rejects_wider_record_against_header_width() {
        // A record in a later block has more columns than the header. The
        // propagated column map carries the header width so the chain rejects
        // it with the same rule as a single-block decode.
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[b"path,status,message\n", b"/a,1,one,EXTRA\n", b"/b,2,two\n"];

        let error = run_block_chain(&plan, blocks).unwrap_err().to_string();
        assert!(
            error.contains("expected header width 3"),
            "unexpected chain error: {error}"
        );
        assert!(execute_logical_plan(&plan, &blocks.concat()).is_err());
    }

    #[test]
    fn csv_chain_rejects_narrower_record_against_header_width() {
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[b"path,status,message\n", b"/a,1\n", b"/b,2,two\n"];

        let error = run_block_chain(&plan, blocks).unwrap_err().to_string();
        assert!(
            error.contains("expected header width 3"),
            "unexpected chain error: {error}"
        );
        assert!(execute_logical_plan(&plan, &blocks.concat()).is_err());
    }

    #[test]
    fn csv_chain_record_spanning_three_blocks() {
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[b"path,status,message\n/a,1,\"x", b"y", b"z\"\n/b,2,plain\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn csv_chain_eof_without_trailing_newline() {
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[b"path,status,message\n", b"/a,1,plain"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn csv_chain_headerless_positional_decode() {
        let plan = LogicalPlan::Csv {
            path: "/requests.csv".to_string(),
            schema: Schema::new([
                Field::new("path", DataType::Utf8, false),
                Field::new("status", DataType::Int64, false),
                Field::new("message", DataType::Utf8, true),
            ])
            .unwrap(),
            options: CsvOptions {
                has_header: false,
                delimiter: b',',
                has_embedded_newlines: false,
            },
        };
        let blocks: &[&[u8]] = &[b"/a,1,x", b"\n/b,2,y\n"];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn json_lines_chain_reconstructs_records() {
        let plan = block_json_lines_plan();
        let blocks: &[&[u8]] = &[
            b"{\"path\":\"/a\",\"statu",
            b"s\":1}\n{\"path\":\"/b\"",
            b",\"status\":2}\n",
        ];
        assert_chain_matches_single_block(&plan, blocks);
    }

    #[test]
    fn json_lines_chain_rejects_invalid_utf8_across_a_boundary() {
        let plan = block_json_lines_plan();
        let first = scan_block(&plan, b"{\"path\":\"/", false, false).unwrap();
        let second = scan_block(&plan, b"\xff\",\"status\":1}\n", true, true).unwrap();

        let result = merge_scan_block(&plan, second, first.tail, None, true);
        assert!(
            matches!(result, Err(crate::ComputeError::InvalidStructuredInput(message)) if message.contains("UTF-8"))
        );
    }

    #[test]
    fn multi_block_chain_matches_single_block_for_grouped_aggregate_input() {
        // The rows produced by the chain feed partial aggregation; validate
        // the chain against a single-block scan of the same data.
        let plan = block_csv_plan();
        let blocks: &[&[u8]] = &[
            b"path,status,message\n",
            b"/a,200,one\n",
            b"/b,500,tw",
            b"o\n",
            b"/a,503,three\n",
        ];
        assert_chain_matches_single_block(&plan, blocks);
    }
    #[test]
    fn csv_chain_e2e_plan_with_filter_and_select() {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(block_csv_plan()),
                predicate: col("status").gt_eq(lit(500_i64)),
            }),
            exprs: vec![col("path"), col("status")],
        };
        let data = b"status,path,message\n200,/ok,done\n500,/fail,\"bad, with \"\"quotes\"\"\"\n204,/skip,\n";
        let blocks: Vec<&[u8]> = data.chunks(8).collect();
        assert_chain_matches_single_block(&plan, &blocks);
    }

    #[test]
    fn csv_chain_quoted_field_ending_at_boundary_with_continuation() {
        let plan = block_csv_plan();
        let data = b"status,path,message\n200,/ok,done\n500,/fail,\"bad, with \"\"quotes\"\"\"\n204,/skip,\n";
        let blocks: Vec<&[u8]> = data.chunks(8).collect();
        assert_chain_matches_single_block(&plan, &blocks);
    }

    #[test]
    fn csv_chain_rejects_record_with_embedded_newline_split_across_blocks() {
        let plan = block_csv_plan();
        // `1,"p""q\nr,s",2` is one record with an embedded newline, cut
        // between the two quotes of the escaped-quote pair so a block
        // boundary lands inside the quoted region. Chained decoding must
        // fail loudly instead of silently splitting the field into rows.
        let blocks: &[&[u8]] = &[
            b"path,status,message\n",
            b"1,\"p\"\"q\n",
            b"r,s\",2\n",
            b"3,plain,4\n",
        ];

        let error = run_block_chain(&plan, blocks).unwrap_err().to_string();
        assert!(error.contains("contains a newline"));
    }

    fn sample_rows() -> Vec<Row<'static>> {
        let mut rows = Vec::new();
        for (path, status) in [("/a", 200_i64), ("/b", 500), ("/c", 503)] {
            let mut row = Row::new();
            row.insert("path", Value::Utf8(path.into()));
            row.insert("status", Value::Int64(status));
            rows.push(row);
        }
        rows
    }

    #[test]
    fn split_aggregation_matches_whole_aggregation() {
        let group_exprs = vec![col("region")];
        let aggr_exprs = vec![
            count().alias("requests"),
            sum(col("status")).alias("status_sum"),
            avg(col("status")).alias("avg_status"),
        ];
        let plan = csv_plan();
        let rows = execute_logical_plan(
            &plan,
            b"path,status,ratio,active,region\n/a,100,1.0,true,eu\n/b,200,1.0,true,us\n/c,300,1.0,true,eu\n",
        )
        .unwrap();
        let head_rows = &rows[..1];
        let records_rows = &rows[1..];

        let whole = partial_aggregate(&rows, &group_exprs, &aggr_exprs).unwrap();
        let split = merge_shuffle_records(vec![
            partial_aggregate(head_rows, &group_exprs, &aggr_exprs).unwrap(),
            partial_aggregate(records_rows, &group_exprs, &aggr_exprs).unwrap(),
        ])
        .unwrap();

        let encoded = |records: &[crate::aggregate::ShuffleRecord]| -> Vec<String> {
            let mut lines = String::from_utf8(serialize_shuffle_records(records).unwrap())
                .unwrap()
                .lines()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            lines.sort();
            lines
        };
        assert_eq!(encoded(&split), encoded(&whole));
    }

    #[test]
    fn empty_input_global_aggregate_across_split_chunks() {
        let group_exprs: Vec<Expr> = Vec::new();
        let aggr_exprs = vec![
            count().alias("count"),
            sum(col("status")).alias("status_sum"),
        ];
        let eager = partial_aggregate(&[], &group_exprs, &aggr_exprs).unwrap();
        let head = partial_aggregate(&[], &group_exprs, &aggr_exprs).unwrap();
        let merged = merge_shuffle_records(vec![eager, head]).unwrap();
        let merged = apply_empty_input_fallback(merged, &group_exprs, &aggr_exprs).unwrap();
        assert_eq!(merged.len(), 1);

        let rows = final_aggregate(
            &[serialize_shuffle_records(&merged).unwrap()],
            &group_exprs,
            &aggr_exprs,
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("count"), Some(&Value::Int64(0)));
        assert_eq!(rows[0].get("status_sum"), Some(&Value::Null));
    }

    #[test]
    fn split_sink_serialization_matches_whole_chunk() {
        let rows = sample_rows();
        let head = &rows[..1];
        let records = &rows[1..];
        for format in [
            OutputFormat::JsonLines,
            OutputFormat::Text,
            OutputFormat::Csv,
        ] {
            let whole = serialize_rows(&rows, format).unwrap();
            let mut split = serialize_rows(head, format).unwrap();
            split.extend(serialize_rows_without_header(records, format).unwrap());
            assert_eq!(split, whole, "format {format:?}");
        }
    }

    #[test]
    fn scan_write_output_chunks_matches_scan_write_output() {
        let sink = Sink::Save {
            path: "/out".to_string(),
            format: OutputFormat::Csv,
        };
        let rows = sample_rows();
        let whole = scan_write_output(&sink, 1, "task".to_string(), rows.clone()).unwrap();
        let records = serialize_records_chunk(&sink, &rows[1..]).unwrap();
        let split =
            scan_write_output_chunks(&sink, 1, "task".to_string(), rows[..1].to_vec(), records)
                .unwrap();

        assert_eq!(whole[0].path, split[0].path);
        assert_eq!(whole[0].bytes, split[0].bytes);
        assert_eq!(whole[0].row_count, split[0].row_count);
    }

    #[test]
    fn scan_write_output_chunks_emits_csv_header_when_head_is_empty() {
        let sink = Sink::Save {
            path: "/out".to_string(),
            format: OutputFormat::Csv,
        };
        let rows = sample_rows();
        let whole = scan_write_output(&sink, 1, "task".to_string(), rows.clone()).unwrap();
        let records = serialize_records_chunk(&sink, &rows).unwrap();
        let split =
            scan_write_output_chunks(&sink, 1, "task".to_string(), Vec::new(), records).unwrap();

        assert_eq!(whole[0].bytes, split[0].bytes);
        assert_eq!(whole[0].row_count, split[0].row_count);
    }
}
