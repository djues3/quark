use std::sync::Arc;

use arrow::array::{
    BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use quark_compute_v2::Result;
use quark_compute_v2::aggregate::physical::PhysicalAggregateExpr;
use quark_compute_v2::columnar_value::ScalarValue;
use quark_compute_v2::error::ComputeError;
use quark_compute_v2::exec::aggregate::{AggregateMode, HashAggregateExec};
use quark_compute_v2::exec::{BatchIter, ExecNode, ExecutionPlan, RecordBatchIterator};
use quark_compute_v2::physical_expr::{
    BinaryOp, PhysicalExpr, binary::Binary, column::Column, literal::Literal,
};
use quark_compute_v2::schema::Schema;
use quark_plan::AggregateFunction;

struct Batches {
    schema: Schema,
    batches: Vec<RecordBatch>,
    fail_after: bool,
}
struct BatchesIter {
    schema: Schema,
    batches: std::vec::IntoIter<RecordBatch>,
    fail_after: bool,
}

impl ExecutionPlan for Batches {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
    fn execute(&self) -> Result<BatchIter> {
        Ok(Box::new(BatchesIter {
            schema: self.schema(),
            batches: self.batches.clone().into_iter(),
            fail_after: self.fail_after,
        }))
    }
}
impl Iterator for BatchesIter {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(batch) = self.batches.next() {
            return Some(Ok(batch));
        }
        if self.fail_after {
            return Some(Err(ComputeError::Placeholder));
        }
        None
    }
}
impl RecordBatchIterator for BatchesIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
}

fn source(schema: Schema, batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
    Arc::new(Batches {
        schema,
        batches,
        fail_after: false,
    })
}
fn col(index: usize) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Column(Column::new("x", index)))
}
fn lit(value: ScalarValue) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Literal(Literal::new(value)))
}
fn recipe(
    function: AggregateFunction,
    args: Vec<Arc<PhysicalExpr>>,
    schema: &Schema,
) -> Arc<PhysicalAggregateExpr> {
    Arc::new(
        PhysicalAggregateExpr::try_new(function, args, Some(format!("{function:?}")), schema)
            .unwrap(),
    )
}
fn collect(exec: &dyn ExecutionPlan) -> Result<Vec<RecordBatch>> {
    exec.execute()?.collect()
}
fn joined(exec: &dyn ExecutionPlan) -> Result<RecordBatch> {
    Ok(concat_batches(&exec.schema(), &collect(exec)?)?)
}

fn schema() -> Schema {
    Arc::new(ArrowSchema::new(vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("price", DataType::Int64, true),
        Field::new("predicate", DataType::Boolean, true),
    ]))
}
fn batch(
    cities: Vec<Option<&str>>,
    prices: Vec<Option<i64>>,
    predicates: Vec<Option<bool>>,
) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from(cities)),
            Arc::new(Int64Array::from(prices)),
            Arc::new(BooleanArray::from(predicates)),
        ],
    )
    .unwrap()
}
fn recipes(schema: &Schema) -> Vec<Arc<PhysicalAggregateExpr>> {
    use AggregateFunction::*;
    vec![
        recipe(Count, vec![], schema),
        recipe(Count, vec![col(1)], schema),
        recipe(CountIf, vec![col(2)], schema),
        recipe(Sum, vec![col(1)], schema),
        recipe(Min, vec![col(1)], schema),
        recipe(Max, vec![col(1)], schema),
        recipe(Avg, vec![col(1)], schema),
    ]
}

#[test]
fn all_aggregates_single_match_partial_final_across_batches() -> Result<()> {
    let first = batch(
        vec![Some("Rome"), Some("Paris"), None, Some("Rome")],
        vec![Some(2), Some(10), None, None],
        vec![Some(true), Some(false), None, Some(false)],
    );
    let second = batch(
        vec![Some("Paris"), Some("Rome"), Some("Paris"), None],
        vec![Some(4), Some(6), Some(4), None],
        vec![Some(true), None, Some(true), Some(false)],
    );
    for grouped in [false, true] {
        let groups = if grouped {
            vec![(col(0), "__aggregate_1".into())]
        } else {
            vec![]
        };
        let single = HashAggregateExec::try_new(
            AggregateMode::Single,
            groups.clone(),
            recipes(&schema()),
            source(schema(), vec![first.clone(), second.clone()]),
            1,
        )?;
        let reference = joined(&single)?;
        for reverse in [false, true] {
            let mut partial_batches = vec![];
            let mut layout = None;
            for raw in [first.clone(), second.clone()] {
                let partial = HashAggregateExec::try_new(
                    AggregateMode::Partial,
                    groups.clone(),
                    recipes(&schema()),
                    source(schema(), vec![raw]),
                    1,
                )?;
                layout = Some(partial.state_layout());
                partial_batches.extend(collect(&partial)?);
            }
            if reverse {
                partial_batches.reverse();
            }
            let layout = layout.unwrap();
            let final_exec = HashAggregateExec::try_new_final(
                Arc::clone(&layout),
                source(layout.schema(), partial_batches),
                2,
            )?;
            let result = joined(&final_exec)?;
            assert_eq!(result.schema(), reference.schema());
            if !grouped {
                assert_eq!(result, reference);
                continue;
            }
            // Final insertion order is local; compare values by actual key.
            let keys = result
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let ref_keys = reference
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for (row, key) in keys.iter().enumerate() {
                let ref_row = ref_keys
                    .iter()
                    .position(|candidate| candidate == key)
                    .unwrap();
                for index in 1..result.num_columns() {
                    assert_eq!(
                        result.column(index).slice(row, 1).as_ref(),
                        reference.column(index).slice(ref_row, 1).as_ref()
                    );
                }
            }
            assert_eq!(result.num_rows(), 3);
        }
        // Every execution gets an independent table and accumulator set.
        assert_eq!(joined(&single)?, reference);
    }
    Ok(())
}

#[test]
fn empty_upstream_batches_and_neutral_global_states() -> Result<()> {
    for batches in [vec![], vec![RecordBatch::new_empty(schema())]] {
        for grouped in [false, true] {
            let groups = if grouped {
                vec![(col(0), "city".into())]
            } else {
                vec![]
            };
            let single = HashAggregateExec::try_new(
                AggregateMode::Single,
                groups.clone(),
                recipes(&schema()),
                source(schema(), batches.clone()),
                2,
            )?;
            let result = collect(&single)?;
            if grouped {
                assert!(result.is_empty());
            } else {
                assert_eq!(result[0].num_rows(), 1);
                for index in 0..3 {
                    assert_eq!(result[0].column(index).as_ref(), &Int64Array::from(vec![0]));
                }
                for index in 3..7 {
                    assert!(result[0].column(index).is_null(0));
                }
            }
            let partial = HashAggregateExec::try_new(
                AggregateMode::Partial,
                groups,
                recipes(&schema()),
                source(schema(), batches.clone()),
                2,
            )?;
            let layout = partial.state_layout();
            let mut states = collect(&partial)?;
            states.extend(collect(&partial)?); // Multiple empty producers remain neutral.
            let final_exec = HashAggregateExec::try_new_final(
                Arc::clone(&layout),
                source(layout.schema(), states),
                2,
            )?;
            assert_eq!(collect(&final_exec)?, result);
            let no_states = HashAggregateExec::try_new_final(
                Arc::clone(&layout),
                source(layout.schema(), vec![]),
                2,
            )?;
            assert_eq!(collect(&no_states)?, result);
        }
    }
    Ok(())
}

#[test]
fn zero_column_inputs_and_outputs_preserve_row_counts() -> Result<()> {
    let schema = Arc::new(ArrowSchema::empty());
    let batch = RecordBatch::try_new_with_options(
        Arc::clone(&schema),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(5)),
    )?;
    for aggregates in [
        vec![],
        vec![recipe(AggregateFunction::Count, vec![], &schema)],
    ] {
        let exec = HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![],
            aggregates.clone(),
            source(Arc::clone(&schema), vec![batch.clone()]),
            1,
        )?;
        let result = collect(&exec)?;
        assert_eq!(result[0].num_rows(), 1);
        assert_eq!(result[0].num_columns(), aggregates.len());
        if !aggregates.is_empty() {
            assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![5]));
        }
        let partial = HashAggregateExec::try_new(
            AggregateMode::Partial,
            vec![],
            aggregates,
            source(Arc::clone(&schema), vec![batch.clone()]),
            1,
        )?;
        let layout = partial.state_layout();
        let final_exec = HashAggregateExec::try_new_final(
            Arc::clone(&layout),
            source(layout.schema(), collect(&partial)?),
            1,
        )?;
        assert_eq!(collect(&final_exec)?, result);
    }
    Ok(())
}

#[test]
fn computed_and_scalar_expressions_and_group_only_output() -> Result<()> {
    let input_schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "price",
        DataType::Int64,
        true,
    )]));
    let raw = RecordBatch::try_new(
        Arc::clone(&input_schema),
        vec![Arc::new(Int64Array::from(vec![2, 3, 4, 5]))],
    )?;
    let bucket = Arc::new(PhysicalExpr::Binary(Binary::new(
        BinaryOp::Divide,
        col(0),
        lit(ScalarValue::Int64(Some(2))),
    )));
    let plus = Arc::new(PhysicalExpr::Binary(Binary::new(
        BinaryOp::Add,
        col(0),
        lit(ScalarValue::Int64(Some(1))),
    )));
    let groups = vec![
        (bucket, "bucket".into()),
        (
            lit(ScalarValue::Utf8(Some("constant".into()))),
            "constant".into(),
        ),
    ];
    for aggregates in [
        vec![],
        vec![
            recipe(AggregateFunction::Sum, vec![plus], &input_schema),
            recipe(
                AggregateFunction::CountIf,
                vec![lit(ScalarValue::Boolean(Some(true)))],
                &input_schema,
            ),
        ],
    ] {
        let single = HashAggregateExec::try_new(
            AggregateMode::Single,
            groups.clone(),
            aggregates.clone(),
            source(Arc::clone(&input_schema), vec![raw.clone()]),
            1,
        )?;
        let result = collect(&single)?;
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![1]));
        assert_eq!(result[1].column(0).as_ref(), &Int64Array::from(vec![2]));
        if !aggregates.is_empty() {
            assert_eq!(result[0].column(2).as_ref(), &Int64Array::from(vec![7]));
            assert_eq!(result[1].column(2).as_ref(), &Int64Array::from(vec![11]));
        }
        let partial = HashAggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            aggregates,
            source(Arc::clone(&input_schema), vec![raw.clone()]),
            1,
        )?;
        let layout = partial.state_layout();
        let final_exec = HashAggregateExec::try_new_final(
            Arc::clone(&layout),
            source(layout.schema(), collect(&partial)?),
            1,
        )?;
        assert_eq!(collect(&final_exec)?, result); // Final must not divide the keys again.
    }
    Ok(())
}

#[test]
fn upstream_expression_and_overflow_errors_are_returned_once_without_output() -> Result<()> {
    let input_schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        true,
    )]));
    let raw = RecordBatch::try_new(
        Arc::clone(&input_schema),
        vec![Arc::new(Int64Array::from(vec![i64::MAX, 1]))],
    )?;
    let divide = Arc::new(PhysicalExpr::Binary(Binary::new(
        BinaryOp::Divide,
        col(0),
        lit(ScalarValue::Int64(Some(0))),
    )));
    let input_error: Arc<dyn ExecutionPlan> = Arc::new(Batches {
        schema: Arc::clone(&input_schema),
        batches: vec![raw.clone()],
        fail_after: true,
    });
    let plans = vec![
        HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![(col(0), "key".into())],
            vec![recipe(AggregateFunction::Count, vec![], &input_schema)],
            input_error,
            1,
        )?,
        HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![],
            vec![recipe(AggregateFunction::Sum, vec![divide], &input_schema)],
            source(Arc::clone(&input_schema), vec![raw.clone()]),
            1,
        )?,
        HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![],
            vec![recipe(AggregateFunction::Sum, vec![col(0)], &input_schema)],
            source(Arc::clone(&input_schema), vec![raw]),
            1,
        )?,
    ];
    for plan in plans {
        let mut iter = plan.execute()?;
        assert!(iter.next().unwrap().is_err());
        assert!(iter.next().is_none());
        assert!(iter.next().is_none());
    }
    Ok(())
}

#[test]
fn construction_checks_and_exec_node_delegation() -> Result<()> {
    let input = source(schema(), vec![]);
    assert!(
        HashAggregateExec::try_new(AggregateMode::Single, vec![], vec![], Arc::clone(&input), 0)
            .is_err()
    );
    assert!(
        HashAggregateExec::try_new(AggregateMode::Final, vec![], vec![], Arc::clone(&input), 1)
            .is_err()
    );
    assert!(
        HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![(col(9), "missing".into())],
            vec![],
            Arc::clone(&input),
            1
        )
        .is_err()
    );
    let partial = HashAggregateExec::try_new(
        AggregateMode::Partial,
        vec![],
        recipes(&schema()),
        Arc::clone(&input),
        1,
    )?;
    assert!(
        HashAggregateExec::try_new_final(partial.state_layout(), Arc::clone(&input), 1).is_err()
    );
    let float_schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Float64,
        true,
    )]));
    assert!(
        HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![],
            vec![recipe(AggregateFunction::Sum, vec![col(0)], &float_schema)],
            Arc::clone(&input),
            1
        )
        .is_err()
    );
    let node = ExecNode::Aggregate(HashAggregateExec::try_new(
        AggregateMode::Single,
        vec![],
        vec![recipe(AggregateFunction::Count, vec![], &schema())],
        input,
        1,
    )?);
    assert_eq!(node.children().len(), 1);
    assert!(node.to_string().starts_with(
        "HashAggregateExec: mode=Single, group=[], aggregates=[Count], batch_size=1\n  "
    ));
    let mut iter = node.execute()?;
    assert_eq!(iter.schema(), node.schema());
    assert_eq!(
        iter.next().unwrap()?.column(0).as_ref(),
        &Int64Array::from(vec![0])
    );
    assert!(iter.next().is_none());
    Ok(())
}

#[test]
fn float_and_string_aggregates_match_across_modes() -> Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Int64, true),
        Field::new("value", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ]));
    let raw = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 1, 2, 3])),
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(3.0),
                Some(2.5),
                None,
                None,
            ])),
            Arc::new(StringArray::from(vec![
                Some("pear"),
                Some(""),
                Some("apple"),
                None,
                None,
            ])),
        ],
    )?;
    let aggregates = [
        AggregateFunction::Sum,
        AggregateFunction::Avg,
        AggregateFunction::Min,
        AggregateFunction::Max,
    ]
    .into_iter()
    .map(|function| recipe(function, vec![col(1)], &schema))
    .chain(
        [AggregateFunction::Min, AggregateFunction::Max]
            .into_iter()
            .map(|function| recipe(function, vec![col(2)], &schema)),
    )
    .collect::<Vec<_>>();
    let groups = vec![(col(0), "key".into())];
    let single = HashAggregateExec::try_new(
        AggregateMode::Single,
        groups.clone(),
        aggregates.clone(),
        source(Arc::clone(&schema), vec![raw.clone()]),
        2,
    )?;
    let expected = joined(&single)?;
    assert_eq!(
        expected.column(1).as_ref(),
        &Float64Array::from(vec![Some(4.0), Some(3.0), None])
    );
    assert_eq!(
        expected.column(2).as_ref(),
        &Float64Array::from(vec![Some(2.0), Some(3.0), None])
    );
    assert_eq!(
        expected.column(5).as_ref(),
        &StringArray::from(vec![Some("apple"), Some(""), None])
    );
    assert_eq!(
        expected.column(6).as_ref(),
        &StringArray::from(vec![Some("pear"), Some(""), None])
    );
    let partial = HashAggregateExec::try_new(
        AggregateMode::Partial,
        groups,
        aggregates,
        source(Arc::clone(&schema), vec![raw.slice(0, 2), raw.slice(2, 3)]),
        1,
    )?;
    let layout = partial.state_layout();
    let final_exec = HashAggregateExec::try_new_final(
        Arc::clone(&layout),
        source(layout.schema(), collect(&partial)?),
        2,
    )?;
    assert_eq!(joined(&final_exec)?, expected);
    Ok(())
}

#[test]
fn runtime_schema_changes_and_merge_overflow_terminate_once() -> Result<()> {
    let raw_schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        true,
    )]));
    let wrong = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![Field::new(
            "x",
            DataType::Boolean,
            true,
        )])),
        vec![Arc::new(BooleanArray::from(vec![true]))],
    )?;
    let single = HashAggregateExec::try_new(
        AggregateMode::Single,
        vec![],
        vec![recipe(AggregateFunction::Count, vec![], &raw_schema)],
        source(Arc::clone(&raw_schema), vec![wrong]),
        1,
    )?;
    let partial = HashAggregateExec::try_new(
        AggregateMode::Partial,
        vec![],
        vec![recipe(AggregateFunction::Sum, vec![col(0)], &raw_schema)],
        source(raw_schema, vec![]),
        1,
    )?;
    let layout = partial.state_layout();
    let states = RecordBatch::try_new(
        layout.schema(),
        vec![Arc::new(Int64Array::from(vec![i64::MAX, 1]))],
    )?;
    let final_exec = HashAggregateExec::try_new_final(
        Arc::clone(&layout),
        source(layout.schema(), vec![states]),
        1,
    )?;
    for plan in [single, final_exec] {
        let mut iter = plan.execute()?;
        assert!(iter.next().unwrap().is_err());
        assert!(iter.next().is_none());
        assert!(iter.next().is_none());
    }
    Ok(())
}
