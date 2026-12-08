use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::ipc::reader::StreamReader;
use bytes::Bytes;
use quark_compute::Result;
use quark_compute::aggregate::physical::PhysicalAggregateExpr;
use quark_compute::error::ComputeError;
use quark_compute::exec::{
    BatchIter, ExecutionPlan, RecordBatchIterator,
    aggregate::{AggregateMode, HashAggregateExec},
    source::{BatchSource, SourceExec},
};
use quark_compute::ipc::{IpcBatchSource, encode_stream};
use quark_compute::physical::{TaskInput, lower_physical_expr, lower_task};
use quark_compute::schema::{Schema, to_arrow_schema};
use quark_plan::{self as plan, col, lit};

struct MemorySource {
    schema: Schema,
    batches: Vec<RecordBatch>,
}
struct Batches {
    schema: Schema,
    batches: std::vec::IntoIter<RecordBatch>,
}
impl Iterator for Batches {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}
impl RecordBatchIterator for Batches {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
impl BatchSource for MemorySource {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(Batches {
            schema: self.schema.clone(),
            batches: self.batches.clone().into_iter(),
        }))
    }
}
fn memory(schema: Schema, batches: Vec<RecordBatch>) -> Box<dyn BatchSource> {
    Box::new(MemorySource { schema, batches })
}
fn decode(bytes: Bytes) -> Result<Vec<RecordBatch>> {
    IpcBatchSource::try_new(bytes)?.open()?.collect()
}

#[test]
fn sliced_arrays_multiple_batches_and_schema_metadata_round_trip() -> Result<()> {
    let schema = Arc::new(
        ArrowSchema::new(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("sum", DataType::Int64, true),
        ])
        .with_metadata(std::collections::HashMap::from([(
            "test".into(),
            "metadata".into(),
        )])),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                Some("unused"),
                Some("a"),
                None,
                Some("longer string"),
                Some(""),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(-1),
                Some(1),
                None,
                Some(3),
                Some(4),
            ])),
        ],
    )?;
    let batches = vec![batch.slice(1, 2), batch.slice(3, 2), batch.slice(2, 0)];
    let bytes = encode_stream(schema.clone(), batches.iter().cloned().map(Ok))?;
    let source = IpcBatchSource::try_new(bytes.clone())?;
    assert_eq!(source.schema(), schema);
    assert_eq!(source.open()?.schema(), schema);
    assert_eq!(source.open()?.collect::<Result<Vec<_>>>()?, batches);
    assert_eq!(source.open()?.collect::<Result<Vec<_>>>()?, batches);
    // The artifact is ordinary Arrow IPC, readable without the Quark wrapper.
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    assert_eq!(reader.collect::<std::result::Result<Vec<_>, _>>()?, batches);
    Ok(())
}

#[test]
fn schema_only_streams_and_zero_column_row_counts() -> Result<()> {
    for schema in [
        Arc::new(ArrowSchema::empty()),
        Arc::new(ArrowSchema::new(vec![Field::new(
            "x",
            DataType::Int64,
            true,
        )])),
    ] {
        let source = IpcBatchSource::try_new(encode_stream(schema.clone(), [])?)?;
        assert_eq!(source.schema(), schema);
        assert!(source.open()?.next().is_none());
    }
    let schema = Arc::new(ArrowSchema::empty());
    let batches = [0, 1, 7]
        .into_iter()
        .map(|rows| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let decoded = decode(encode_stream(schema, batches.iter().cloned().map(Ok))?)?;
    assert_eq!(decoded, batches);
    assert_eq!(
        decoded
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        [0, 1, 7]
    );
    Ok(())
}

#[test]
fn upstream_and_batch_schema_errors_do_not_produce_artifacts() -> Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        true,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])?;
    let mut upstream = [
        Ok(batch.clone()),
        Err(ComputeError::PlanError("upstream failed".into())),
    ]
    .into_iter();
    let result = encode_stream(schema.clone(), std::iter::from_fn(|| upstream.next()));
    assert!(
        matches!(result, Err(ComputeError::PlanError(message)) if message == "upstream failed")
    );
    for field in [
        Field::new("renamed", DataType::Int64, true),
        Field::new("x", DataType::Int64, false),
        Field::new("x", DataType::Float64, true),
    ] {
        let different = Arc::new(ArrowSchema::new(vec![field]));
        assert!(encode_stream(different, [Ok(batch.clone())]).is_err());
    }
    Ok(())
}

#[test]
fn every_truncated_prefix_is_rejected_and_errors_terminate_once() -> Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]))],
    )?;
    let bytes = encode_stream(schema.clone(), [Ok(batch.clone())])?;
    for end in 0..bytes.len() {
        assert!(
            decode(bytes.slice(..end)).is_err(),
            "accepted truncated prefix {end}/{}",
            bytes.len()
        );
    }
    for trailing in [
        vec![0],
        vec![255, 255, 255, 255, 0, 0, 0, 0],
        bytes.to_vec(),
    ] {
        let mut bad = bytes.to_vec();
        bad.extend(trailing);
        let mut iter = IpcBatchSource::try_new(bad.into())?.open()?;
        assert_eq!(iter.next().unwrap()?, batch);
        assert!(iter.next().unwrap().is_err());
        assert!(iter.next().is_none());
        assert!(iter.next().is_none());
    }
    let header_size = encode_stream(schema, [])?.len() - 8;
    let mut bad = bytes.to_vec();
    // Corrupt the first batch message length, after its continuation marker.
    bad[header_size + 4..header_size + 8].copy_from_slice(&(-2_i32).to_le_bytes());
    let source = IpcBatchSource::try_new(bad.into())?;
    let mut iter = source.open()?;
    assert!(iter.next().unwrap().is_err());
    assert!(iter.next().is_none());
    assert!(IpcBatchSource::try_new(Bytes::from_static(b"not IPC")).is_err());
    Ok(())
}

fn raw_schema() -> plan::Schema {
    plan::Schema::new([
        plan::Field::new("key", plan::DataType::Utf8, true),
        plan::Field::new("x", plan::DataType::Int64, true),
        plan::Field::new("f", plan::DataType::Float64, true),
        plan::Field::new("flag", plan::DataType::Boolean, true),
        plan::Field::new("s", plan::DataType::Utf8, true),
    ])
    .unwrap()
}
fn raw_batch() -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![
            Some("unused"),
            Some("a"),
            Some("b"),
            None,
            Some("a"),
            Some("b"),
        ])),
        Arc::new(Int64Array::from(vec![
            Some(-1),
            Some(1),
            None,
            None,
            Some(3),
            Some(5),
        ])),
        Arc::new(Float64Array::from(vec![
            Some(-1.0),
            Some(1.5),
            None,
            None,
            Some(2.5),
            Some(4.0),
        ])),
        Arc::new(BooleanArray::from(vec![
            Some(false),
            Some(true),
            Some(false),
            None,
            Some(true),
            None,
        ])),
        Arc::new(StringArray::from(vec![
            Some("unused"),
            Some("z"),
            None,
            None,
            Some("a"),
            Some("b"),
        ])),
    ];
    RecordBatch::try_new(to_arrow_schema(&raw_schema()), columns).unwrap()
}
fn aggregates() -> Vec<plan::AggregateExpr> {
    vec![
        plan::count().alias("count"),
        plan::AggregateExpr {
            function: plan::AggregateFunction::Count,
            args: vec![col("x")],
            alias: Some("count_x".into()),
        },
        plan::count_if(col("flag")).alias("count_if"),
        plan::sum(col("x")).alias("sum"),
        plan::min(col("x")).alias("min"),
        plan::max(col("x")).alias("max"),
        plan::avg(col("x") + lit(1)).alias("avg"),
        plan::sum(col("f")).alias("float_sum"),
        plan::min(col("f")).alias("float_min"),
        plan::max(col("f")).alias("float_max"),
        plan::avg(col("f")).alias("float_avg"),
        plan::min(col("s")).alias("string_min"),
        plan::max(col("s")).alias("string_max"),
        plan::sum(lit(2)).alias("scalar_sum"),
    ]
}
fn description(kind: plan::PhysicalTaskKind) -> plan::PhysicalTaskPlan {
    plan::PhysicalTaskPlan {
        job_id: "j".into(),
        stage_id: 0,
        task_id: "t".into(),
        kind,
    }
}
fn partial(
    groups: Vec<plan::Expr>,
    aggregates: Vec<plan::AggregateExpr>,
) -> plan::PhysicalTaskPlan {
    description(plan::PhysicalTaskKind::PartialAggregate {
        input: plan::LogicalPlan::JsonLines {
            path: "unused".into(),
            schema: raw_schema(),
        },
        group_exprs: groups,
        aggr_exprs: aggregates,
        source: plan::SourcePartition {
            partition_index: 0,
            source_path: "unused".into(),
            block_id: "unused".into(),
            is_last_block: true,
            row_group_index: None,
        },
        shuffle: plan::ShuffleSpec {
            partition_count: 1,
            base_path: "unused".into(),
        },
    })
}
fn final_description(
    groups: Vec<plan::Expr>,
    aggregates: Vec<plan::AggregateExpr>,
) -> plan::PhysicalTaskPlan {
    description(plan::PhysicalTaskKind::FinalAggregate {
        aggregate_input_schema: raw_schema(),
        group_exprs: groups,
        aggr_exprs: aggregates,
        having: None,
        inputs: vec![],
        sink: plan::Sink::Save {
            path: "unused".into(),
            format: plan::OutputFormat::JsonLines,
        },
    })
}

#[test]
fn ipc_partial_final_matches_direct_and_single_for_all_state_types() -> Result<()> {
    let schema = to_arrow_schema(&raw_schema());
    for grouped in [false, true] {
        for aggregates in [aggregates(), vec![]] {
            for empty in [false, true] {
                for batch_size in [1, 16] {
                    let groups = if grouped { vec![col("key")] } else { vec![] };
                    let raw = raw_batch();
                    let batches = if empty {
                        vec![]
                    } else {
                        vec![raw.slice(1, 3), raw.slice(4, 2)]
                    };
                    let producer = lower_task(
                        &partial(groups.clone(), aggregates.clone()),
                        TaskInput::Scan(memory(schema.clone(), vec![])),
                        batch_size,
                    )?;
                    let state_schema = producer.root.schema();
                    let partitions = if empty {
                        vec![vec![]]
                    } else {
                        batches.iter().cloned().map(|batch| vec![batch]).collect()
                    };
                    let mut states = Vec::new();
                    for partition in partitions {
                        let producer = lower_task(
                            &partial(groups.clone(), aggregates.clone()),
                            TaskInput::Scan(memory(schema.clone(), partition)),
                            batch_size,
                        )?;
                        states.extend(producer.root.execute()?.collect::<Result<Vec<_>>>()?);
                    }
                    // For batch_size=1 this includes nonzero group-output ranges.
                    let bytes =
                        encode_stream(state_schema.clone(), states.iter().cloned().map(Ok))?;
                    assert_eq!(decode(bytes.clone())?, states);
                    let final_task = final_description(groups.clone(), aggregates.clone());
                    let decoded = lower_task(
                        &final_task,
                        TaskInput::PartialStates(Box::new(IpcBatchSource::try_new(bytes)?)),
                        batch_size,
                    )?;
                    let direct = lower_task(
                        &final_task,
                        TaskInput::PartialStates(memory(state_schema, states)),
                        batch_size,
                    )?;
                    let result = decoded.root.execute()?.collect::<Result<Vec<_>>>()?;
                    assert_eq!(result, direct.root.execute()?.collect::<Result<Vec<_>>>()?);

                    let recipes = aggregates
                        .iter()
                        .map(|a| {
                            let args = a
                                .args
                                .iter()
                                .map(|arg| {
                                    Ok(Arc::new(lower_physical_expr(arg.clone(), schema.clone())?))
                                })
                                .collect::<Result<Vec<_>>>()?;
                            Ok(Arc::new(PhysicalAggregateExpr::try_new(
                                a.function,
                                args,
                                a.alias.clone(),
                                &schema,
                            )?))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    for recipe in &recipes {
                        for field in recipe.state_fields() {
                            if field.name() == "avg_count" {
                                assert_eq!(field.data_type(), &DataType::UInt64);
                            }
                        }
                    }
                    let keys = groups
                        .iter()
                        .map(|g| {
                            Ok((
                                Arc::new(lower_physical_expr(g.clone(), schema.clone())?),
                                "key".into(),
                            ))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let single = HashAggregateExec::try_new(
                        AggregateMode::Single,
                        keys,
                        recipes,
                        Arc::new(SourceExec::new(memory(schema.clone(), batches))),
                        batch_size,
                    )?;
                    assert_eq!(single.schema(), decoded.root.schema());
                    assert_eq!(single.execute()?.collect::<Result<Vec<_>>>()?, result);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn decoded_schema_validation_is_positional_and_header_inspection_is_lazy() -> Result<()> {
    let schema = to_arrow_schema(&raw_schema());
    let groups = vec![col("key")];
    let aggregates = aggregates();
    let producer = lower_task(
        &partial(groups.clone(), aggregates.clone()),
        TaskInput::Scan(memory(schema, vec![raw_batch()])),
        1,
    )?;
    let expected = producer.root.schema();
    let final_task = final_description(groups, aggregates);
    let renamed = Arc::new(ArrowSchema::new(
        expected
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_name("anything"))
            .collect::<Vec<_>>(),
    ));
    let states = producer.root.execute()?.collect::<Result<Vec<_>>>()?;
    let renamed_states = states
        .iter()
        .map(|batch| RecordBatch::try_new(renamed.clone(), batch.columns().to_vec()).unwrap())
        .collect::<Vec<_>>();
    let source = IpcBatchSource::try_new(encode_stream(
        renamed.clone(),
        renamed_states.into_iter().map(Ok),
    )?)?;
    let compiled = lower_task(&final_task, TaskInput::PartialStates(Box::new(source)), 1)?;
    assert_eq!(compiled.state_layout().unwrap().schema(), expected);
    let direct = lower_task(
        &final_task,
        TaskInput::PartialStates(memory(expected.clone(), states)),
        1,
    )?;
    assert_eq!(
        compiled.root.execute()?.collect::<Result<Vec<_>>>()?,
        direct.root.execute()?.collect::<Result<Vec<_>>>()?
    );
    // Missing EOS is not checked by schema()/Display/lowering, only by consuming.
    let bytes = encode_stream(expected.clone(), [])?;
    let incomplete = IpcBatchSource::try_new(bytes.slice(..bytes.len() - 8))?;
    let compiled = lower_task(
        &final_task,
        TaskInput::PartialStates(Box::new(incomplete)),
        1,
    )?;
    assert!(compiled.root.to_string().contains("Final"));
    assert_eq!(
        compiled.root.schema(),
        producer.state_layout().unwrap().output_schema()
    );
    let mut iter = compiled.root.execute()?;
    assert!(iter.next().unwrap().is_err());
    assert!(iter.next().is_none());
    for index in 0..expected.fields().len() {
        for change_type in [true, false] {
            let mut fields = expected.fields().to_vec();
            let field = fields[index].as_ref().clone();
            fields[index] = Arc::new(if change_type {
                field.with_data_type(DataType::Boolean)
            } else {
                field.clone().with_nullable(!field.is_nullable())
            });
            let schema = Arc::new(ArrowSchema::new(fields));
            let source = IpcBatchSource::try_new(encode_stream(schema, [])?)?;
            assert!(
                lower_task(&final_task, TaskInput::PartialStates(Box::new(source)), 1).is_err()
            );
        }
    }
    let short = Arc::new(ArrowSchema::new(expected.fields()[..1].to_vec()));
    let source = IpcBatchSource::try_new(encode_stream(short, [])?)?;
    assert!(lower_task(&final_task, TaskInput::PartialStates(Box::new(source)), 1).is_err());
    Ok(())
}
