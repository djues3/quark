use arrow::{
    array::{Int64Array, RecordBatch, RecordBatchOptions, StringArray},
    datatypes::{DataType, Field, Schema as ArrowSchema},
};
use bytes::Bytes;
use quark_compute::{
    Result,
    aggregate::physical::PhysicalAggregateExpr,
    error::ComputeError,
    exec::{
        BatchIter, ExecutionPlan,
        aggregate::{AggregateMode, HashAggregateExec},
        source::{BatchSource, SourceExec},
    },
    input::{VecSource, concat::ConcatSource},
    ipc::{IpcBatchSource, encode_stream},
    output::encode_batches,
    physical::lower_physical_expr,
    schema::{Schema, to_arrow_schema},
    task::{ArtifactFormat, SinkOutput, TaskArtifact, run_final, run_partial, run_scan},
};
use quark_plan::{self as plan, col, lit};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn raw_schema() -> plan::Schema {
    plan::Schema::new([
        plan::Field::new("key", plan::DataType::Utf8, true),
        plan::Field::new("x", plan::DataType::Int64, true),
    ])
    .unwrap()
}
fn batch(keys: Vec<Option<&str>>, values: Vec<Option<i64>>) -> RecordBatch {
    RecordBatch::try_new(
        to_arrow_schema(&raw_schema()),
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap()
}
fn source(schema: Schema, batches: Vec<RecordBatch>) -> Box<dyn BatchSource> {
    Box::new(VecSource::new(schema, batches))
}
fn chunks(first: Vec<RecordBatch>, second: Vec<RecordBatch>) -> Box<dyn BatchSource> {
    let schema = to_arrow_schema(&raw_schema());
    Box::new(
        ConcatSource::try_new(
            schema.clone(),
            vec![source(schema.clone(), first), source(schema, second)],
        )
        .unwrap(),
    )
}
fn aggregates() -> Vec<plan::AggregateExpr> {
    vec![
        plan::count().alias("count"),
        plan::count_if(col("x").gt(3)).alias("large"),
        plan::sum(col("x")).alias("sum"),
        plan::avg(col("x")).alias("avg"),
        plan::avg(col("x").cast(plan::DataType::Float64)).alias("float_avg"),
        plan::min(col("x")).alias("min"),
        plan::max(col("x")).alias("max"),
    ]
}
fn partial(
    id: &str,
    groups: Vec<plan::Expr>,
    aggregates: Vec<plan::AggregateExpr>,
    partitions: u32,
) -> plan::PhysicalTaskPlan {
    plan::PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 0,
        task_id: id.into(),
        kind: plan::PhysicalTaskKind::PartialAggregate {
            input: plan::LogicalPlan::JsonLines {
                path: "/source".into(),
                schema: raw_schema(),
            },
            group_exprs: groups,
            aggr_exprs: aggregates,
            source: plan::SourcePartition {
                partition_index: 0,
                source_path: "/source".into(),
                block_id: "block".into(),
                is_last_block: true,
                row_group_index: None,
            },
            shuffle: plan::ShuffleSpec {
                partition_count: partitions,
                base_path: "/shuffle/stage-0".into(),
            },
        },
    }
}
fn final_plan(
    id: &str,
    groups: Vec<plan::Expr>,
    aggregates: Vec<plan::AggregateExpr>,
    format: plan::OutputFormat,
) -> plan::PhysicalTaskPlan {
    plan::PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 1,
        task_id: id.into(),
        kind: plan::PhysicalTaskKind::FinalAggregate {
            aggregate_input_schema: raw_schema(),
            group_exprs: groups,
            aggr_exprs: aggregates,
            having: None,
            inputs: vec![],
            sink: plan::Sink::Save {
                path: "/out".into(),
                format,
            },
        },
    }
}
fn json_rows(bytes: &[u8]) -> Vec<serde_json::Value> {
    let mut rows = std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    rows.sort_by_cached_key(serde_json::Value::to_string);
    rows
}
fn single(
    groups: &[plan::Expr],
    aggregates: &[plan::AggregateExpr],
    batches: Vec<RecordBatch>,
) -> Result<Vec<serde_json::Value>> {
    let schema = to_arrow_schema(&raw_schema());
    let keys = groups
        .iter()
        .map(|expr| {
            Ok((
                Arc::new(lower_physical_expr(expr.clone(), schema.clone())?),
                "key".into(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let recipes = aggregates
        .iter()
        .map(|aggregate| {
            let args = aggregate
                .args
                .iter()
                .map(|expr| Ok(Arc::new(lower_physical_expr(expr.clone(), schema.clone())?)))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(PhysicalAggregateExpr::try_new(
                aggregate.function,
                args,
                aggregate.alias.clone(),
                &schema,
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    let exec = HashAggregateExec::try_new(
        AggregateMode::Single,
        keys,
        recipes,
        Arc::new(SourceExec::new(source(schema, batches))),
        2,
    )?;
    Ok(json_rows(
        &encode_batches(
            exec.schema(),
            exec.execute()?,
            plan::OutputFormat::JsonLines,
        )?
        .bytes,
    ))
}
fn assert_metadata(artifact: &TaskArtifact) {
    assert_eq!(artifact.metadata.byte_size, artifact.bytes.len() as u64);
}

#[test]
fn multi_producer_multi_destination_pipeline_matches_single() -> Result<()> {
    let producers = [
        // Unequal AVG counts across inputs: three rows vs one row.
        (
            vec![batch(vec![Some("a"); 3], vec![Some(1), Some(3), Some(5)])],
            vec![batch(vec![Some("a")], vec![Some(9)])],
        ),
        // Only the first input populated, with null-only groups and a null key.
        (
            vec![batch(
                vec![Some("b"), None, Some("c")],
                vec![None, Some(4), Some(10)],
            )],
            vec![],
        ),
        // Only the second input populated, in a different key insertion order.
        (
            vec![],
            vec![batch(
                vec![Some("c"), Some("a"), Some("b")],
                vec![Some(2), Some(7), None],
            )],
        ),
        (vec![], vec![]),
    ];
    for groups in [vec![], vec![col("key")]] {
        for aggregates in [aggregates(), vec![]] {
            for partitions in [1, 7] {
                for batch_size in [1, 16] {
                    let mut destinations: BTreeMap<u32, Vec<Bytes>> = BTreeMap::new();
                    let mut raw = Vec::new();
                    for (index, (first, second)) in producers.iter().enumerate() {
                        raw.extend(first.iter().chain(second).cloned());
                        let id = format!("producer-{index}");
                        let outputs = run_partial(
                            &partial(&id, groups.clone(), aggregates.clone(), partitions),
                            chunks(first.clone(), second.clone()),
                            batch_size,
                        )?;
                        let mut seen = std::collections::HashSet::new();
                        for output in outputs {
                            assert_metadata(&output);
                            assert_eq!(output.metadata.format, ArtifactFormat::ArrowIpc);
                            let partition = output.metadata.shuffle_partition.unwrap();
                            assert!(seen.insert(partition), "duplicate task artifact");
                            assert_eq!(
                                output.metadata.path,
                                format!("/shuffle/stage-0/partition-{partition}/part-{id}.arrow")
                            );
                            let source = IpcBatchSource::try_new(output.bytes.clone())?;
                            let decoded = source.open()?.collect::<Result<Vec<_>>>()?;
                            assert_eq!(
                                decoded.iter().map(RecordBatch::num_rows).sum::<usize>(),
                                output.metadata.row_count
                            );
                            assert!(output.metadata.row_count > 0);
                            destinations
                                .entry(partition)
                                .or_default()
                                .push(output.bytes);
                        }
                    }
                    let expected = single(&groups, &aggregates, raw)?;
                    for reversed in [false, true] {
                        let mut results = Vec::new();
                        for (partition, bytes) in &destinations {
                            let mut bytes = bytes.clone();
                            if reversed {
                                bytes.reverse();
                            }
                            let id = format!("reducer-{partition}");
                            let output = run_final(
                                &final_plan(
                                    &id,
                                    groups.clone(),
                                    aggregates.clone(),
                                    plan::OutputFormat::JsonLines,
                                ),
                                bytes,
                                batch_size,
                            )?
                            .into_artifact()
                            .unwrap();
                            assert_metadata(&output);
                            assert_eq!(output.metadata.path, format!("/out/stage-1-{id}.jsonl"));
                            assert_eq!(output.metadata.shuffle_partition, None);
                            let rows = json_rows(&output.bytes);
                            assert_eq!(output.metadata.row_count, rows.len());
                            results.extend(rows);
                        }
                        results.sort_by_cached_key(serde_json::Value::to_string);
                        assert_eq!(results, expected);
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn empty_tasks_emit_only_one_neutral_global_artifact() -> Result<()> {
    for first_present in [false, true] {
        for second_present in [false, true] {
            // Empty batches in multiple inputs must not create separate identity rows.
            let empty = RecordBatch::new_empty(to_arrow_schema(&raw_schema()));
            let first = if first_present {
                vec![empty.clone()]
            } else {
                vec![]
            };
            let second = if second_present {
                vec![empty.clone()]
            } else {
                vec![]
            };
            let outputs = run_partial(
                &partial("empty", vec![], aggregates(), 7),
                chunks(first.clone(), second.clone()),
                1,
            )?;
            assert_eq!(outputs.len(), 1);
            assert_eq!(outputs[0].metadata.shuffle_partition, Some(0));
            assert_eq!(outputs[0].metadata.row_count, 1);
            let output = run_final(
                &final_plan("final", vec![], aggregates(), plan::OutputFormat::JsonLines),
                outputs.into_iter().map(|a| a.bytes).collect(),
                1,
            )?
            .into_artifact()
            .unwrap();
            assert_eq!(output.metadata.row_count, 1);
            assert_eq!(
                json_rows(&output.bytes),
                vec![
                    serde_json::json!({"count": 0, "large": 0, "sum": null, "avg": null, "float_avg": null, "min": null, "max": null})
                ]
            );
            assert!(
                run_partial(
                    &partial("empty-grouped", vec![col("key")], aggregates(), 7),
                    chunks(first, second),
                    1
                )?
                .is_empty()
            );
        }
    }
    let grouped = run_final(
        &final_plan(
            "empty-grouped",
            vec![col("key")],
            aggregates(),
            plan::OutputFormat::JsonLines,
        ),
        vec![],
        1,
    )?
    .into_artifact()
    .unwrap();
    assert_eq!(grouped.metadata.row_count, 0);
    assert!(grouped.bytes.is_empty());
    let global = run_final(
        &final_plan(
            "empty-global",
            vec![],
            aggregates(),
            plan::OutputFormat::JsonLines,
        ),
        vec![],
        1,
    )?
    .into_artifact()
    .unwrap();
    assert_eq!(global.metadata.row_count, 1);
    assert_eq!(json_rows(&global.bytes)[0]["count"], 0);
    Ok(())
}

#[test]
fn zero_column_chunks_keep_rows_through_projection_aggregation_and_ipc() -> Result<()> {
    let schema = Arc::new(ArrowSchema::empty());
    let row_batch = |rows| {
        RecordBatch::try_new_with_options(
            schema.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .unwrap()
    };
    let mut description = partial("zero", vec![], vec![plan::count().alias("count")], 4);
    if let plan::PhysicalTaskKind::PartialAggregate { input, .. } = &mut description.kind {
        *input = plan::LogicalPlan::Project {
            input: Box::new(plan::LogicalPlan::JsonLines {
                path: "/source".into(),
                schema: plan::Schema::empty(),
            }),
            exprs: vec![],
        };
    }
    let outputs = run_partial(
        &description,
        Box::new(ConcatSource::try_new(
            schema.clone(),
            vec![
                source(schema.clone(), vec![row_batch(3)]),
                source(schema.clone(), vec![row_batch(2)]),
            ],
        )?),
        1,
    )?;
    assert_eq!(outputs.len(), 1);
    let mut final_description = final_plan(
        "zero",
        vec![],
        vec![plan::count().alias("count")],
        plan::OutputFormat::JsonLines,
    );
    if let plan::PhysicalTaskKind::FinalAggregate {
        aggregate_input_schema,
        ..
    } = &mut final_description.kind
    {
        *aggregate_input_schema = plan::Schema::empty();
    }
    let output = run_final(
        &final_description,
        outputs.into_iter().map(|a| a.bytes).collect(),
        1,
    )?
    .into_artifact()
    .unwrap();
    assert_eq!(
        json_rows(&output.bytes),
        vec![serde_json::json!({"count": 5})]
    );
    // Group-free, aggregate-free Partial/Final still preserves one global row.
    if let plan::PhysicalTaskKind::PartialAggregate { aggr_exprs, .. } = &mut description.kind {
        aggr_exprs.clear();
    }
    if let plan::PhysicalTaskKind::FinalAggregate { aggr_exprs, .. } = &mut final_description.kind {
        aggr_exprs.clear();
    }
    let outputs = run_partial(&description, source(schema, vec![]), 1)?;
    let output = run_final(
        &final_description,
        outputs.into_iter().map(|a| a.bytes).collect(),
        1,
    )?
    .into_artifact()
    .unwrap();
    assert_eq!(output.metadata.row_count, 1);
    assert_eq!(output.bytes.as_ref(), b"{}\n");
    Ok(())
}

#[test]
fn expression_accumulation_decode_and_sink_errors_abort_tasks() -> Result<()> {
    let b = batch(vec![Some("a"); 2], vec![Some(i64::MAX), Some(1)]);
    assert!(
        run_partial(
            &partial(
                "overflow",
                vec![],
                vec![plan::sum(col("x")).alias("sum")],
                4
            ),
            chunks(vec![b], vec![]),
            1
        )
        .is_err()
    );
    let b = batch(vec![Some("a")], vec![Some(1)]);
    assert!(
        run_partial(
            &partial(
                "expression",
                vec![],
                vec![plan::sum(col("x") / lit(0)).alias("sum")],
                4
            ),
            chunks(vec![b.clone()], vec![]),
            1
        )
        .is_err()
    );
    let outputs = run_partial(
        &partial("good", vec![], aggregates(), 4),
        chunks(vec![b], vec![]),
        1,
    )?;
    let good = outputs[0].bytes.clone();
    let truncated = good.slice(..good.len() - 8);
    assert!(
        run_final(
            &final_plan(
                "decode",
                vec![],
                aggregates(),
                plan::OutputFormat::JsonLines
            ),
            vec![good, truncated],
            1
        )
        .is_err()
    );
    assert!(
        run_final(
            &final_plan(
                "header",
                vec![],
                aggregates(),
                plan::OutputFormat::JsonLines
            ),
            vec![Bytes::from_static(b"invalid")],
            1
        )
        .is_err()
    );
    let wrong = encode_stream(Arc::new(ArrowSchema::empty()), [])?;
    assert!(
        run_final(
            &final_plan(
                "schema",
                vec![],
                aggregates(),
                plan::OutputFormat::JsonLines
            ),
            vec![wrong],
            1
        )
        .is_err()
    );
    let b = batch(vec![Some("embedded\nnewline")], vec![Some(1)]);
    let outputs = run_partial(
        &partial("newline", vec![col("key")], aggregates(), 4),
        chunks(vec![b], vec![]),
        1,
    )?;
    assert!(
        run_final(
            &final_plan(
                "sink",
                vec![col("key")],
                aggregates(),
                plan::OutputFormat::Csv
            ),
            outputs.into_iter().map(|a| a.bytes).collect(),
            1
        )
        .is_err()
    );
    Ok(())
}

struct CountingSource {
    schema: Schema,
    batches: Vec<RecordBatch>,
    opens: Arc<AtomicUsize>,
    fail: bool,
}
impl BatchSource for CountingSource {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
    fn open(&self) -> Result<BatchIter> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            Err(ComputeError::PlanError("open failure".into()))
        } else {
            VecSource::new(self.schema.clone(), self.batches.clone()).open()
        }
    }
}
#[test]
fn concatenation_is_lazy_normalizes_names_and_stops_after_errors() -> Result<()> {
    let schema = to_arrow_schema(&raw_schema());
    let opens = Arc::new(AtomicUsize::new(0));
    let good = batch(vec![Some("a")], vec![Some(1)]);
    let count_source = |fail| {
        Box::new(CountingSource {
            schema: schema.clone(),
            batches: vec![good.clone()],
            opens: opens.clone(),
            fail,
        }) as Box<dyn BatchSource>
    };
    let concat = ConcatSource::try_new(
        schema.clone(),
        vec![count_source(false), count_source(true), count_source(false)],
    )?;
    assert_eq!(concat.schema(), schema);
    let exec = SourceExec::new(Box::new(concat));
    assert!(
        (&exec as &dyn ExecutionPlan)
            .to_string()
            .contains("SourceExec")
    );
    let mut iter = exec.execute()?;
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    assert_eq!(iter.next().unwrap()?, good);
    assert!(iter.next().unwrap().is_err());
    assert!(iter.next().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
    let second = batch(vec![Some("b")], vec![Some(2)]);
    let ordered = ConcatSource::try_new(
        schema.clone(),
        vec![
            source(schema.clone(), vec![good.clone()]),
            source(schema.clone(), vec![second.clone()]),
        ],
    )?;
    assert_eq!(
        ordered.open()?.collect::<Result<Vec<_>>>()?,
        vec![good.clone(), second]
    );
    let renamed = Arc::new(ArrowSchema::new(
        schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_name("state"))
            .collect::<Vec<_>>(),
    ));
    let normalized = ConcatSource::try_new(
        schema.clone(),
        vec![source(
            renamed.clone(),
            vec![RecordBatch::try_new(renamed, good.columns().to_vec())?],
        )],
    )?;
    assert_eq!(normalized.open()?.next().unwrap()?.schema(), schema);
    let bad = RecordBatch::new_empty(Arc::new(ArrowSchema::empty()));
    let concat = ConcatSource::try_new(schema.clone(), vec![source(schema, vec![bad])])?;
    let mut iter = concat.open()?;
    assert!(iter.next().unwrap().is_err());
    assert!(iter.next().is_none());
    Ok(())
}

#[test]
fn batch_sinks_preserve_nulls_quotes_headers_and_empty_rows() -> Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("n", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![Some("a,\"b"), None])),
            Arc::new(Int64Array::from(vec![Some(2), None])),
        ],
    )?;
    let json = encode_batches(
        schema.clone(),
        [Ok(batch.clone())],
        plan::OutputFormat::JsonLines,
    )?;
    assert_eq!(
        json_rows(&json.bytes),
        vec![
            serde_json::json!({"s":"a,\"b","n":2}),
            serde_json::json!({"s":null,"n":null})
        ]
    );
    let csv = encode_batches(
        schema.clone(),
        [
            Ok(batch.slice(0, 0)),
            Ok(batch.slice(0, 1)),
            Ok(batch.slice(1, 1)),
        ],
        plan::OutputFormat::Csv,
    )?;
    assert_eq!(csv.row_count, 2);
    assert_eq!(csv.bytes.as_ref(), b"s,n\n\"a,\"\"b\",2\n,\n");
    let text = encode_batches(
        schema.clone(),
        [Ok(batch.clone())],
        plan::OutputFormat::Text,
    )?;
    assert_eq!(text.row_count, 2);
    assert_eq!(text.bytes.as_ref(), b"\"a,\"\"b\"\t2\n\t\n");
    for format in [
        plan::OutputFormat::JsonLines,
        plan::OutputFormat::Csv,
        plan::OutputFormat::Text,
    ] {
        assert!(encode_batches(schema.clone(), [], format)?.bytes.is_empty());
        assert!(
            encode_batches(
                schema.clone(),
                [
                    Ok(batch.clone()),
                    Err(ComputeError::PlanError("upstream".into()))
                ],
                format
            )
            .is_err()
        );
    }
    let schema = Arc::new(ArrowSchema::empty());
    let batch = RecordBatch::try_new_with_options(
        schema.clone(),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(3)),
    )?;
    let output = encode_batches(schema, [Ok(batch)], plan::OutputFormat::JsonLines)?;
    assert_eq!(output.row_count, 3);
    assert_eq!(output.bytes.as_ref(), b"{}\n{}\n{}\n");
    for format in [plan::OutputFormat::Csv, plan::OutputFormat::Text] {
        let schema = Arc::new(ArrowSchema::empty());
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )?;
        let output = encode_batches(schema, [Ok(batch)], format)?;
        assert_eq!(output.row_count, 3);
        assert_eq!(
            std::str::from_utf8(&output.bytes).unwrap().lines().count(),
            3
        );
    }
    Ok(())
}

#[test]
fn filtered_empty_inputs_and_preexecution_failures_do_not_emit_extra_outputs() -> Result<()> {
    let b = batch(vec![Some("a")], vec![Some(1)]);
    let mut description = partial("filtered", vec![], aggregates(), 7);
    if let plan::PhysicalTaskKind::PartialAggregate { input, .. } = &mut description.kind {
        *input = plan::LogicalPlan::Filter {
            input: Box::new(input.clone()),
            predicate: col("x").gt(10),
        };
    }
    let outputs = run_partial(&description, chunks(vec![b.clone()], vec![b.clone()]), 1)?;
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].metadata.row_count, 1);
    let output = run_final(
        &final_plan(
            "filtered",
            vec![],
            aggregates(),
            plan::OutputFormat::JsonLines,
        ),
        outputs.into_iter().map(|a| a.bytes).collect(),
        1,
    )?
    .into_artifact()
    .unwrap();
    assert_eq!(output.metadata.row_count, 1);
    assert_eq!(json_rows(&output.bytes)[0]["count"], 0);
    let opens = Arc::new(AtomicUsize::new(0));
    for partitions in [0, 7] {
        let id = if partitions == 0 {
            "valid"
        } else {
            "invalid/id"
        };
        let source = Box::new(CountingSource {
            schema: b.schema(),
            batches: vec![b.clone()],
            opens: opens.clone(),
            fail: false,
        });
        assert!(run_partial(&partial(id, vec![], aggregates(), partitions), source, 1).is_err());
    }
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    let fail = Box::new(CountingSource {
        schema: b.schema(),
        batches: vec![],
        opens: opens.clone(),
        fail: true,
    });
    assert!(run_partial(&partial("open", vec![], aggregates(), 7), fail, 1).is_err());
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn final_csv_and_text_sinks_report_their_formats() -> Result<()> {
    let outputs = run_partial(
        &partial(
            "producer",
            vec![col("key")],
            vec![plan::count().alias("count")],
            1,
        ),
        chunks(
            vec![batch(vec![Some("a"), Some("b")], vec![Some(1), Some(2)])],
            vec![],
        ),
        1,
    )?;
    for (format, artifact_format, extension) in [
        (plan::OutputFormat::Csv, ArtifactFormat::Csv, "csv"),
        (plan::OutputFormat::Text, ArtifactFormat::Text, "txt"),
    ] {
        let output = run_final(
            &final_plan(
                "final",
                vec![col("key")],
                vec![plan::count().alias("count")],
                format,
            ),
            outputs.iter().map(|a| a.bytes.clone()).collect(),
            1,
        )?
        .into_artifact()
        .unwrap();
        assert_metadata(&output);
        assert_eq!(output.metadata.format, artifact_format);
        assert_eq!(
            output.metadata.path,
            format!("/out/stage-1-final.{extension}")
        );
        assert_eq!(output.metadata.row_count, 2);
        let expected: &[u8] = if format == plan::OutputFormat::Csv {
            b"key,count\na,1\nb,1\n"
        } else {
            b"a\t1\nb\t1\n"
        };
        assert_eq!(output.bytes.as_ref(), expected);
    }

    let mut discard_final = final_plan(
        "final-discard",
        vec![col("key")],
        vec![plan::count().alias("count")],
        plan::OutputFormat::JsonLines,
    );
    if let plan::PhysicalTaskKind::FinalAggregate { sink, .. } = &mut discard_final.kind {
        *sink = plan::Sink::Discard;
    }
    let discarded = run_final(
        &discard_final,
        outputs.iter().map(|a| a.bytes.clone()).collect(),
        1,
    )?;
    assert!(matches!(discarded, SinkOutput::Discarded { row_count: 2 }));
    assert_eq!(discarded.row_count(), 2);
    assert!(discarded.into_artifact().is_none());

    let scan_batch = batch(
        vec![Some("a"), Some("b"), Some("c")],
        vec![Some(1), Some(2), Some(3)],
    );
    let scan_task = plan::PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 0,
        task_id: "scan-discard".into(),
        kind: plan::PhysicalTaskKind::ScanWrite {
            input: plan::LogicalPlan::JsonLines {
                path: "/source".into(),
                schema: raw_schema(),
            },
            sink: plan::Sink::Discard,
            source: plan::SourcePartition {
                partition_index: 0,
                source_path: "/source".into(),
                block_id: "b-0".into(),
                is_last_block: true,
                row_group_index: None,
            },
        },
    };
    let scan_discarded = run_scan(&scan_task, source(scan_batch.schema(), vec![scan_batch]), 2)?;
    assert!(matches!(
        scan_discarded,
        SinkOutput::Discarded { row_count: 3 }
    ));
    Ok(())
}
