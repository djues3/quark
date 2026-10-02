use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use quark_compute_v2::Result;
use quark_compute_v2::aggregate::group_table::GroupTable;
use quark_compute_v2::aggregate::physical::{
    AggregateInput, AggregateStateLayout, PhysicalAggregateExpr,
};
use quark_compute_v2::physical_expr::{PhysicalExpr, column::Column};
use quark_plan::AggregateFunction;

#[test]
fn producers_with_different_group_orders_merge_by_keys_and_positions() -> Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "price",
        DataType::Int64,
        true,
    )]));
    let count = Arc::new(PhysicalAggregateExpr::try_new(
        AggregateFunction::Count,
        vec![],
        Some("count".into()),
        &schema,
    )?);
    let avg = Arc::new(PhysicalAggregateExpr::try_new(
        AggregateFunction::Avg,
        vec![Arc::new(PhysicalExpr::Column(Column::new("price", 0)))],
        Some("average_price".into()),
        &schema,
    )?);
    let recipes = [count, avg];
    let layout = AggregateStateLayout::new(
        vec![Field::new("city", DataType::Utf8, true)],
        recipes.to_vec(),
    );

    let mut partials = vec![];
    for (cities, prices) in [
        (vec!["Rome", "Paris", "Rome"], vec![Some(2), Some(10), None]),
        (
            vec!["Paris", "Rome", "Paris"],
            vec![Some(4), Some(6), Some(4)],
        ),
    ] {
        let mut groups = GroupTable::try_new(vec![DataType::Utf8])?;
        let indices = groups.intern(&[Arc::new(StringArray::from(cities))], 3)?;
        let values: ArrayRef = Arc::new(Int64Array::from(prices));
        let mut columns = groups.columns(0..groups.len())?;
        for recipe in &recipes {
            let mut accumulator = recipe.create_accumulator();
            let args = if recipe.args().is_empty() {
                vec![]
            } else {
                vec![Arc::clone(&values)]
            };
            accumulator.update_batch(&args, &indices, groups.len())?;
            columns.extend(accumulator.state((0..groups.len()).into())?);
        }
        partials.push(RecordBatch::try_new(layout.schema(), columns)?);
    }

    for reverse in [false, true] {
        let bindings = layout.bind_final(&layout.schema())?;
        let mut accumulators = bindings
            .iter()
            .map(|binding| binding.expr.create_accumulator())
            .collect::<Vec<_>>();
        let mut groups = GroupTable::try_new(vec![DataType::Utf8])?;
        let order = if reverse { [1, 0] } else { [0, 1] };
        for index in order {
            let batch = &partials[index];
            let indices =
                groups.intern(&batch.columns()[..layout.group_count()], batch.num_rows())?;
            for (binding, accumulator) in bindings.iter().zip(&mut accumulators) {
                let AggregateInput::StateColumns(columns) = &binding.input else {
                    panic!("expected state binding")
                };
                accumulator.merge_batch(
                    &batch.columns()[columns.clone()],
                    &indices,
                    groups.len(),
                )?;
            }
        }
        let mut columns = groups.columns(0..groups.len())?;
        for accumulator in accumulators {
            columns.extend(accumulator.evaluate((0..groups.len()).into())?);
        }
        let output = RecordBatch::try_new(layout.output_schema(), columns)?;
        let expected_cities = if reverse {
            vec!["Paris", "Rome"]
        } else {
            vec!["Rome", "Paris"]
        };
        let expected_averages = if reverse {
            vec![6.0, 4.0]
        } else {
            vec![4.0, 6.0]
        };
        assert_eq!(
            output.column(0).as_ref(),
            &StringArray::from(expected_cities)
        );
        assert_eq!(output.column(1).as_ref(), &Int64Array::from(vec![3, 3]));
        assert_eq!(
            output.column(2).as_ref(),
            &Float64Array::from(expected_averages)
        );
    }
    Ok(())
}
