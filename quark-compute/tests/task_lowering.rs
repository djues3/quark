use std::sync::{Arc, atomic::AtomicUsize, atomic::Ordering};

use arrow::{
    array::{Float64Array, Int64Array, RecordBatch},
    datatypes::{DataType, Schema as ArrowSchema},
};
use quark_compute::{
    Result,
    exec::{BatchIter, ExecutionPlan, RecordBatchIterator, source::BatchSource},
    physical::{TaskInput, TaskOutput, lower_physical_expr, lower_task},
    physical_expr::{PhysicalExpr, PhysicalExpression},
};
use quark_plan::{self as plan, PhysicalTaskKind, PhysicalTaskPlan, col, lit};

struct MemorySource {
    schema: Arc<ArrowSchema>,
    batches: Vec<RecordBatch>,
    opens: Arc<AtomicUsize>,
}
struct Batches {
    schema: Arc<ArrowSchema>,
    batches: std::vec::IntoIter<RecordBatch>,
}
impl Iterator for Batches {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}
impl RecordBatchIterator for Batches {
    fn schema(&self) -> Arc<ArrowSchema> {
        self.schema.clone()
    }
}
impl BatchSource for MemorySource {
    fn schema(&self) -> Arc<ArrowSchema> {
        self.schema.clone()
    }
    fn open(&self) -> Result<BatchIter> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Batches {
            schema: self.schema.clone(),
            batches: self.batches.clone().into_iter(),
        }))
    }
}
fn source(
    schema: Arc<ArrowSchema>,
    batches: Vec<RecordBatch>,
    opens: &Arc<AtomicUsize>,
) -> Box<dyn BatchSource> {
    Box::new(MemorySource {
        schema,
        batches,
        opens: opens.clone(),
    })
}
fn raw_schema() -> plan::Schema {
    plan::Schema::new([plan::Field::new("x", plan::DataType::Int64, true)]).unwrap()
}
fn input_plan() -> plan::LogicalPlan {
    plan::LogicalPlan::JsonLines {
        path: "unused".into(),
        schema: raw_schema(),
    }
}
fn sink() -> plan::Sink {
    plan::Sink::Save {
        path: "unused".into(),
        format: plan::OutputFormat::JsonLines,
    }
}
fn task(kind: PhysicalTaskKind) -> PhysicalTaskPlan {
    let task = PhysicalTaskPlan {
        job_id: "j".into(),
        stage_id: 0,
        task_id: "t".into(),
        kind,
    };
    plan::decode_physical_task_plan(&plan::encode_physical_task_plan(&task).unwrap()).unwrap()
}
fn partial(
    input: plan::LogicalPlan,
    groups: Vec<plan::Expr>,
    aggregates: Vec<plan::AggregateExpr>,
) -> PhysicalTaskPlan {
    task(PhysicalTaskKind::PartialAggregate {
        input,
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
            partition_count: 2,
            base_path: "unused".into(),
        },
    })
}
fn final_task(
    schema: plan::Schema,
    groups: Vec<plan::Expr>,
    aggregates: Vec<plan::AggregateExpr>,
) -> PhysicalTaskPlan {
    task(PhysicalTaskKind::FinalAggregate {
        aggregate_input_schema: schema,
        group_exprs: groups,
        aggr_exprs: aggregates,
        having: None,
        inputs: vec![],
        sink: sink(),
    })
}
fn batch(values: Vec<Option<i64>>) -> RecordBatch {
    RecordBatch::try_new(
        quark_compute::schema::to_arrow_schema(&raw_schema()),
        vec![Arc::new(Int64Array::from(values))],
    )
    .unwrap()
}

#[test]
fn independently_lowered_partial_final_preserve_native_avg_and_computed_keys() -> Result<()> {
    let opens = Arc::new(AtomicUsize::new(0));
    let groups = vec![(col("x") + lit(1)).alias("key")];
    let aggregates = vec![
        plan::avg(col("x") + lit(2)).alias("avg"),
        plan::count().alias("n"),
        plan::sum(lit(3)).alias("scalar"),
    ];
    for batch_size in [1, 10] {
        let description = partial(input_plan(), groups.clone(), aggregates.clone());
        let mut states = vec![];
        let mut producer_layout = None;
        for values in [vec![Some(1), Some(1), None], vec![Some(1), Some(4)]] {
            let input = batch(values);
            let task = lower_task(
                &description,
                TaskInput::Scan(source(input.schema(), vec![input], &opens)),
                batch_size,
            )?;
            let before = opens.load(Ordering::SeqCst);
            assert!(matches!(task.output, TaskOutput::Shuffle(_)));
            assert!(task.root.to_string().contains("Partial"));
            assert_eq!(task.root.schema(), task.state_layout().unwrap().schema());
            assert_eq!(opens.load(Ordering::SeqCst), before);
            producer_layout = task.state_layout();
            states.extend(task.root.execute()?.collect::<Result<Vec<_>>>()?);
        }
        let layout = producer_layout.unwrap();
        assert_eq!(
            layout.schema().field(1).data_type(),
            &DataType::Decimal128(38, 0)
        );
        assert_eq!(layout.schema().field(2).data_type(), &DataType::UInt64);
        // Renaming intermediate fields does not affect positional binding.
        let renamed = Arc::new(ArrowSchema::new(
            layout
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_name("state"))
                .collect::<Vec<_>>(),
        ));
        let states = states
            .into_iter()
            .map(|b| RecordBatch::try_new(renamed.clone(), b.columns().to_vec()).unwrap())
            .collect();
        let reducer = lower_task(
            &final_task(raw_schema(), groups.clone(), aggregates.clone()),
            TaskInput::PartialStates(source(renamed, states, &opens)),
            batch_size,
        )?;
        assert_eq!(layout.schema(), reducer.state_layout().unwrap().schema());
        assert_eq!(
            layout.state_columns(),
            reducer.state_layout().unwrap().state_columns()
        );
        assert_eq!(
            reducer.root.schema().field(1).data_type(),
            &DataType::Float64
        );
        let before = opens.load(Ordering::SeqCst);
        assert!(reducer.root.to_string().contains("Final"));
        assert_eq!(opens.load(Ordering::SeqCst), before);
        let output = reducer.root.execute()?.collect::<Result<Vec<_>>>()?;
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        let mut results = vec![];
        for b in output {
            let keys = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let averages = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            use arrow::array::Array;
            for i in 0..b.num_rows() {
                if !keys.is_null(i) {
                    results.push((keys.value(i), averages.value(i)));
                }
            }
        }
        results.sort_by_key(|r| r.0);
        assert_eq!(results, [(2, 3.0), (5, 6.0)]);
    }
    Ok(())
}

#[test]
fn scan_transforms_bind_current_indices_and_final_uses_post_projection_schema() -> Result<()> {
    let input = plan::LogicalPlan::Project {
        input: Box::new(plan::LogicalPlan::WithColumn {
            input: Box::new(plan::LogicalPlan::Filter {
                input: Box::new(input_plan()),
                predicate: col("x").gt(1),
            }),
            name: "x".into(),
            expr: col("x") + lit(10),
        }),
        exprs: vec![col("x").alias("renamed"), lit(2).alias("constant")],
    };
    let schema = plan::scan_schema(&input).unwrap();
    let aggregates = vec![plan::avg(col("renamed")).alias("avg")];
    let opens = Arc::new(AtomicUsize::new(0));
    let b = batch(vec![Some(1), Some(2), Some(4)]);
    let producer = lower_task(
        &partial(input, vec![], aggregates.clone()),
        TaskInput::Scan(source(b.schema(), vec![b], &opens)),
        2,
    )?;
    let states = producer.root.execute()?.collect::<Result<Vec<_>>>()?;
    let reducer = lower_task(
        &final_task(schema, vec![], aggregates),
        TaskInput::PartialStates(source(producer.root.schema(), states, &opens)),
        2,
    )?;
    let result = reducer.root.execute()?.next().unwrap()?;
    assert_eq!(result.column(0).as_ref(), &Float64Array::from(vec![13.0]));
    Ok(())
}

#[test]
fn expressions_validate_children_types_and_coercions() -> Result<()> {
    let schema = quark_compute::schema::to_arrow_schema(&raw_schema());
    for expr in [
        col("missing"),
        col("missing").cast(plan::DataType::Int64),
        col("x").and(lit(2)),
        col("x").contains("a"),
        !col("x"),
        col("x") + lit("a"),
    ] {
        assert!(lower_physical_expr(expr, schema.clone()).is_err());
    }
    let expr = lower_physical_expr((col("x") + lit(0.5)).alias("out"), schema.clone())?;
    assert!(
        matches!(&expr, PhysicalExpr::Binary(b) if matches!(b.left().as_ref(), PhysicalExpr::Cast(_)))
    );
    assert_eq!(expr.data_type(&schema)?, DataType::Float64);
    let b = batch(vec![Some(2)]);
    assert_eq!(
        expr.evaluate(&b)?.into_array(1).as_ref(),
        &Float64Array::from(vec![2.5])
    );
    let expr = lower_physical_expr(col("x").eq(lit("2")), schema.clone())?;
    assert_eq!(
        expr.evaluate(&b)?.into_array(1).as_ref(),
        &arrow::array::BooleanArray::from(vec![true])
    );
    assert_eq!(
        lower_physical_expr(lit(plan::Literal::Null), schema.clone())?.data_type(&schema)?,
        DataType::Utf8
    );
    let division = lower_physical_expr(col("x") / lit(2), schema.clone())?;
    assert_eq!(
        division
            .evaluate(&batch(vec![Some(5)]))?
            .into_array(1)
            .as_ref(),
        &Int64Array::from(vec![2])
    );
    assert!(
        lower_physical_expr(col("x") / lit(0), schema)?
            .evaluate(&b)
            .is_err()
    );
    let schema = b.schema();
    for expr in [
        col("x").not_eq(2),
        col("x").gt_eq(2),
        col("x").lt(3),
        col("x").lt_eq(2),
        plan::Expr::Unary {
            op: plan::UnaryOp::IsNull,
            expr: Box::new(col("x")),
        },
        plan::Expr::Unary {
            op: plan::UnaryOp::IsNotNull,
            expr: Box::new(col("x")),
        },
        !lit(true),
        lit(true).and(lit(false)),
        lit(true).or(lit(false)),
        lit("abc").contains("b"),
    ] {
        let expr = lower_physical_expr(expr, schema.clone())?;
        assert_eq!(expr.data_type(&schema)?, DataType::Boolean);
        expr.evaluate(&b)?;
    }
    for expr in [
        col("x") - lit(1),
        col("x") * lit(2),
        lit(2.5),
        lit(true),
        lit("s"),
    ] {
        lower_physical_expr(expr, schema.clone())?.evaluate(&b)?;
    }
    let duplicate = Arc::new(ArrowSchema::new(vec![
        schema.field(0).clone(),
        schema.field(0).clone(),
    ]));
    assert!(lower_physical_expr(col("x"), duplicate).is_err());
    let invalid_cast =
        lower_physical_expr(lit("not-a-number").cast(plan::DataType::Int64), schema)?;
    assert_eq!(
        invalid_cast.evaluate(&b)?.into_array(1).as_ref(),
        &Int64Array::from(vec![None])
    );
    Ok(())
}

#[test]
fn bad_recipes_and_state_schemas_fail_without_opening() -> Result<()> {
    let opens = Arc::new(AtomicUsize::new(0));
    let schema = quark_compute::schema::to_arrow_schema(&raw_schema());
    let invalid = [
        plan::sum(lit(true)).alias("a"),
        plan::min(lit(true)).alias("a"),
        plan::max(lit(true)).alias("a"),
        plan::count_if(col("x")).alias("a"),
        plan::AggregateExpr {
            function: plan::AggregateFunction::Median,
            args: vec![col("x")],
            alias: Some("a".into()),
        },
        plan::AggregateExpr {
            function: plan::AggregateFunction::Count,
            args: vec![col("x"), col("x")],
            alias: Some("a".into()),
        },
    ];
    for aggregate in invalid {
        assert!(
            lower_task(
                &partial(input_plan(), vec![], vec![aggregate]),
                TaskInput::Scan(source(schema.clone(), vec![], &opens)),
                1
            )
            .is_err()
        );
    }
    let aggregates = vec![plan::avg(col("x")).alias("a")];
    let producer = lower_task(
        &partial(input_plan(), vec![col("x")], aggregates.clone()),
        TaskInput::Scan(source(schema.clone(), vec![], &opens)),
        1,
    )?;
    let expected = producer.root.schema();
    let mut bad_schemas = vec![Arc::new(ArrowSchema::new(expected.fields()[..2].to_vec()))];
    let mut swapped = expected.fields().to_vec();
    swapped.swap(1, 2);
    bad_schemas.push(Arc::new(ArrowSchema::new(swapped)));
    let mut extra = expected.fields().to_vec();
    extra.push(expected.fields()[0].clone());
    bad_schemas.push(Arc::new(ArrowSchema::new(extra)));
    for index in 0..expected.fields().len() {
        for change_type in [true, false] {
            let mut fields = expected.fields().to_vec();
            let f = fields[index].as_ref().clone();
            fields[index] = Arc::new(if change_type {
                f.with_data_type(DataType::Boolean)
            } else {
                f.clone().with_nullable(!f.is_nullable())
            });
            bad_schemas.push(Arc::new(ArrowSchema::new(fields)));
        }
    }
    for schema in bad_schemas {
        assert!(
            lower_task(
                &final_task(raw_schema(), vec![col("x")], aggregates.clone()),
                TaskInput::PartialStates(source(schema, vec![], &opens)),
                1
            )
            .is_err()
        );
    }
    assert!(
        lower_task(
            &partial(input_plan(), vec![], aggregates.clone()),
            TaskInput::PartialStates(source(expected.clone(), vec![], &opens)),
            1
        )
        .is_err()
    );
    assert!(
        lower_task(
            &final_task(raw_schema(), vec![], aggregates),
            TaskInput::PartialStates(source(expected, vec![], &opens)),
            0
        )
        .is_err()
    );
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    Ok(())
}

#[test]
fn all_supported_recipes_and_empty_input_contracts() -> Result<()> {
    let aggregates = vec![
        plan::count().alias("n"),
        plan::count_if(lit(true)).alias("yes"),
        plan::count_if(lit(false)).alias("no"),
        plan::AggregateExpr {
            function: plan::AggregateFunction::Count,
            args: vec![col("x")],
            alias: Some("non_null".into()),
        },
        plan::sum(col("x")).alias("sum"),
        plan::min(col("x")).alias("min"),
        plan::max(col("x")).alias("max"),
        plan::avg(col("x")).alias("avg"),
        plan::sum(lit(2.5)).alias("fsum"),
        plan::avg(lit(2.5)).alias("favg"),
        plan::min(lit(2.5)).alias("fmin"),
        plan::max(lit(2.5)).alias("fmax"),
        plan::min(lit("a")).alias("smin"),
        plan::max(lit("b")).alias("smax"),
    ];
    let opens = Arc::new(AtomicUsize::new(0));
    for groups in [vec![], vec![col("x")]] {
        for aggregates in [aggregates.clone(), vec![]] {
            for values in [
                vec![],
                vec![None, None],
                vec![Some(1), None, Some(1), Some(4)],
            ] {
                let b = batch(values.clone());
                let producer = lower_task(
                    &partial(input_plan(), groups.clone(), aggregates.clone()),
                    TaskInput::Scan(source(b.schema(), vec![b], &opens)),
                    1,
                )?;
                let states = producer.root.execute()?.collect::<Result<Vec<_>>>()?;
                let reducer = lower_task(
                    &final_task(raw_schema(), groups.clone(), aggregates.clone()),
                    TaskInput::PartialStates(source(producer.root.schema(), states, &opens)),
                    1,
                )?;
                let output = reducer.root.execute()?.collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    output.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    if groups.is_empty() {
                        1
                    } else if values.is_empty() {
                        0
                    } else if values.iter().all(Option::is_none) {
                        1
                    } else {
                        3
                    }
                );
                // Independently resolved Single execution must agree with the split path.
                use quark_compute::{
                    aggregate::physical::PhysicalAggregateExpr,
                    exec::{
                        aggregate::{AggregateMode, HashAggregateExec},
                        source::SourceExec,
                    },
                };
                let b = batch(values);
                let schema = b.schema();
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
                let keys = groups
                    .iter()
                    .map(|g| {
                        Ok((
                            Arc::new(lower_physical_expr(g.clone(), schema.clone())?),
                            "x".into(),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let single = HashAggregateExec::try_new(
                    AggregateMode::Single,
                    keys,
                    recipes,
                    Arc::new(SourceExec::new(source(schema, vec![b], &opens))),
                    1,
                )?;
                assert_eq!(single.schema(), reducer.root.schema());
                assert_eq!(single.execute()?.collect::<Result<Vec<_>>>()?, output);
            }
        }
    }
    Ok(())
}

#[test]
fn scan_write_and_invalid_scan_shapes_remain_lazy() -> Result<()> {
    let opens = Arc::new(AtomicUsize::new(0));
    let b = batch(vec![Some(1)]);
    let scan = task(PhysicalTaskKind::ScanWrite {
        input: plan::LogicalPlan::WithColumn {
            input: Box::new(input_plan()),
            name: "extra".into(),
            expr: col("x") + lit(1),
        },
        sink: sink(),
        source: plan::SourcePartition {
            partition_index: 0,
            source_path: "unused".into(),
            block_id: "unused".into(),
            is_last_block: true,
            row_group_index: None,
        },
    });
    let compiled = lower_task(
        &scan,
        TaskInput::Scan(source(b.schema(), vec![b.clone()], &opens)),
        1,
    )?;
    assert_eq!(compiled.root.schema().field(1).name(), "extra");
    assert!(compiled.root.to_string().contains("Projection"));
    assert_eq!(compiled.output, TaskOutput::Sink(sink()));
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    let invalid = [
        plan::LogicalPlan::TextFile {
            path: "unused".into(),
        },
        plan::LogicalPlan::Lines {
            input: Box::new(input_plan()),
        },
        plan::LogicalPlan::Aggregate {
            input: Box::new(input_plan()),
            group_exprs: vec![],
            aggr_exprs: vec![],
        },
        plan::LogicalPlan::Project {
            input: Box::new(input_plan()),
            exprs: vec![col("x"), col("x")],
        },
        plan::LogicalPlan::Project {
            input: Box::new(input_plan()),
            exprs: vec![col("x") + lit(1)],
        },
        plan::LogicalPlan::Filter {
            input: Box::new(input_plan()),
            predicate: col("x"),
        },
    ];
    for input in invalid {
        assert!(
            lower_task(
                &partial(input, vec![], vec![]),
                TaskInput::Scan(source(b.schema(), vec![], &opens)),
                1
            )
            .is_err()
        );
    }
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    let output = compiled.root.execute()?.next().unwrap()?;
    assert_eq!(output.column(1).as_ref(), &Int64Array::from(vec![2]));
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn empty_streams_and_declared_source_schemas() -> Result<()> {
    let opens = Arc::new(AtomicUsize::new(0));
    let aggregates = vec![plan::count().alias("n"), plan::avg(col("x")).alias("avg")];
    for input in [
        input_plan(),
        plan::LogicalPlan::Csv {
            path: "unused".into(),
            schema: raw_schema(),
            options: plan::CsvOptions::default(),
        },
    ] {
        let schema = quark_compute::schema::to_arrow_schema(&raw_schema());
        let producer = lower_task(
            &partial(input.clone(), vec![], aggregates.clone()),
            TaskInput::Scan(source(schema, vec![], &opens)),
            1,
        )?;
        assert_eq!(opens.load(Ordering::SeqCst), 0);
        // A Final task with no input states still emits one global neutral result.
        let reducer = lower_task(
            &final_task(raw_schema(), vec![], aggregates.clone()),
            TaskInput::PartialStates(source(producer.root.schema(), vec![], &opens)),
            1,
        )?;
        let output = reducer.root.execute()?.next().unwrap()?;
        assert_eq!(output.column(0).as_ref(), &Int64Array::from(vec![0]));
        assert_eq!(output.column(1).as_ref(), &Float64Array::from(vec![None]));
        opens.store(0, Ordering::SeqCst);
        let wrong = quark_compute::schema::to_arrow_schema(&plan::line_schema());
        assert!(
            lower_task(
                &partial(input, vec![], vec![]),
                TaskInput::Scan(source(wrong, vec![], &opens)),
                1
            )
            .is_err()
        );
    }
    let lines = plan::LogicalPlan::Lines {
        input: Box::new(plan::LogicalPlan::TextFile {
            path: "unused".into(),
        }),
    };
    let schema = quark_compute::schema::to_arrow_schema(&plan::line_schema());
    let compiled = lower_task(
        &partial(lines, vec![col("line")], vec![]),
        TaskInput::Scan(source(schema, vec![], &opens)),
        1,
    )?;
    assert_eq!(opens.load(Ordering::SeqCst), 0);
    assert_eq!(compiled.root.execute()?.count(), 0);
    Ok(())
}
