//! Resolved aggregate recipes and positional partial-state bindings.

use std::ops::Range;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema as ArrowSchema};
use quark_plan::AggregateFunction;

use super::Accumulator;
use super::avg::{AvgAccumulator, INT64_AVG_SUM_TYPE};
use super::count::{CountAccumulator, CountIfAccumulator};
use super::min_max::{MaxAccumulator, MinAccumulator, TimestampMicros};
use super::sum::SumAccumulator;
use crate::Result;
use crate::error::ComputeError;
use crate::physical_expr::{PhysicalExpr, PhysicalExpression, column::Column};
use crate::schema::{Schema, TIMESTAMP_DATA_TYPE};

type AccumulatorFactory = Arc<dyn Fn() -> Box<dyn Accumulator> + Send + Sync>;

pub struct PhysicalAggregateExpr {
    args: Vec<Arc<PhysicalExpr>>,
    argument_types: Vec<DataType>,
    factory: AccumulatorFactory,
    state_fields: Vec<Field>,
    output_fields: Vec<Field>,
}

impl PhysicalAggregateExpr {
    pub fn try_new(
        function: AggregateFunction,
        args: Vec<Arc<PhysicalExpr>>,
        alias: Option<String>,
        input_schema: &Schema,
    ) -> Result<Self> {
        let valid_arity = match function {
            AggregateFunction::Count => args.len() <= 1,
            _ => args.len() == 1,
        };
        if !valid_arity {
            return Err(ComputeError::PlanError(format!(
                "{function:?} expects {}, got {} arguments",
                if function == AggregateFunction::Count {
                    "0 or 1 arguments"
                } else {
                    "1 argument"
                },
                args.len(),
            )));
        }
        let types = args
            .iter()
            .map(|arg| arg.data_type(input_schema))
            .collect::<Result<Vec<_>>>()?;

        let (factory, state_fields, output_type, nullable) =
            Self::resolve_aggregate(function, &types)?;

        let name = alias.unwrap_or_else(|| {
            let args = args
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            format!("{function:?}({args})")
        });

        Ok(Self {
            args,
            argument_types: types,
            factory,
            state_fields,
            output_fields: vec![Field::new(name, output_type, nullable)],
        })
    }

    fn resolve_aggregate(
        function: AggregateFunction,
        types: &[DataType],
    ) -> Result<(AccumulatorFactory, Vec<Field>, DataType, bool)> {
        use AggregateFunction::*;

        let arg_type = types.first();
        let (factory, state_fields, output_type, nullable): (
            AccumulatorFactory,
            Vec<Field>,
            DataType,
            bool,
        ) = match (function, arg_type) {
            (Count, _) => (
                Arc::new(|| Box::new(CountAccumulator::new())),
                vec![Field::new("count", DataType::Int64, false)],
                DataType::Int64,
                false,
            ),
            (CountIf, Some(DataType::Boolean)) => (
                Arc::new(|| Box::new(CountIfAccumulator::new())),
                vec![Field::new("count", DataType::Int64, false)],
                DataType::Int64,
                false,
            ),
            (Sum, Some(data_type @ (DataType::Int64 | DataType::Float64))) => {
                let factory: AccumulatorFactory = if *data_type == DataType::Int64 {
                    Arc::new(|| Box::new(SumAccumulator::<Int64Type>::new()))
                } else {
                    Arc::new(|| Box::new(SumAccumulator::<Float64Type>::new()))
                };
                (
                    factory,
                    vec![Field::new("sum", data_type.clone(), true)],
                    data_type.clone(),
                    true,
                )
            }
            (Avg, Some(data_type @ (DataType::Int64 | DataType::Float64))) => {
                let (factory, sum_type): (AccumulatorFactory, DataType) =
                    if *data_type == DataType::Int64 {
                        (
                            Arc::new(|| Box::new(AvgAccumulator::<Int64Type>::new())),
                            INT64_AVG_SUM_TYPE,
                        )
                    } else {
                        (
                            Arc::new(|| Box::new(AvgAccumulator::<Float64Type>::new())),
                            DataType::Float64,
                        )
                    };
                (
                    factory,
                    vec![
                        Field::new("avg_sum", sum_type, false),
                        Field::new("avg_count", DataType::UInt64, false),
                    ],
                    DataType::Float64,
                    true,
                )
            }
            (
                Min | Max,
                Some(
                    data_type @ (DataType::Int64
                    | DataType::Float64
                    | DataType::Utf8
                    | DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None)),
                ),
            ) => {
                let factory: AccumulatorFactory = match (function, data_type) {
                    (Min, DataType::Int64) => Arc::new(|| Box::new(MinAccumulator::<i64>::new())),
                    (Max, DataType::Int64) => Arc::new(|| Box::new(MaxAccumulator::<i64>::new())),
                    (Min, DataType::Float64) => Arc::new(|| Box::new(MinAccumulator::<f64>::new())),
                    (Max, DataType::Float64) => Arc::new(|| Box::new(MaxAccumulator::<f64>::new())),
                    (Min, DataType::Utf8) => Arc::new(|| Box::new(MinAccumulator::<String>::new())),
                    (Max, DataType::Utf8) => Arc::new(|| Box::new(MaxAccumulator::<String>::new())),
                    (Min, dt) if *dt == TIMESTAMP_DATA_TYPE => {
                        Arc::new(|| Box::new(MinAccumulator::<TimestampMicros>::new()))
                    }
                    (Max, dt) if *dt == TIMESTAMP_DATA_TYPE => {
                        Arc::new(|| Box::new(MaxAccumulator::<TimestampMicros>::new()))
                    }
                    _ => unreachable!(),
                };
                (
                    factory,
                    vec![Field::new("extremum", data_type.clone(), true)],
                    data_type.clone(),
                    true,
                )
            }
            _ => {
                return Err(ComputeError::PlanError(format!(
                    "Unsupported aggregate {function:?} with argument types {types:?}"
                )));
            }
        };
        Ok((factory, state_fields, output_type, nullable))
    }

    pub fn args(&self) -> &[Arc<PhysicalExpr>] {
        &self.args
    }

    pub(crate) fn validate_arguments(&self, schema: &Schema) -> Result<()> {
        for (arg, expected) in self.args.iter().zip(&self.argument_types) {
            let actual = arg.data_type(schema)?;
            if &actual != expected {
                return Err(ComputeError::PlanError(format!(
                    "Aggregate argument expected {expected:?}, got {actual:?}"
                )));
            }
        }
        Ok(())
    }
    pub fn state_fields(&self) -> &[Field] {
        &self.state_fields
    }
    pub fn output_fields(&self) -> &[Field] {
        &self.output_fields
    }
    pub fn create_accumulator(&self) -> Box<dyn Accumulator> {
        (self.factory)()
    }

    pub fn bind_arguments(self: &Arc<Self>) -> BoundAggregate {
        BoundAggregate {
            expr: Arc::clone(self),
            input: AggregateInput::Arguments(self.args.clone()),
        }
    }
}

#[derive(Clone)]
pub enum AggregateInput {
    Arguments(Vec<Arc<PhysicalExpr>>),
    StateColumns(Range<usize>),
}

#[derive(Clone)]
pub struct BoundAggregate {
    pub expr: Arc<PhysicalAggregateExpr>,
    pub input: AggregateInput,
}

/// Group fields followed by each recipe's state fields, with unique internal names.
/// Original group names and recipe output names are retained for final output.
pub struct AggregateStateLayout {
    schema: Schema,
    group_fields: Vec<Field>,
    state_columns: Vec<Range<usize>>,
    aggregates: Vec<Arc<PhysicalAggregateExpr>>,
}

impl AggregateStateLayout {
    pub fn new(group_fields: Vec<Field>, aggregates: Vec<Arc<PhysicalAggregateExpr>>) -> Self {
        let mut fields = group_fields.clone();
        let state_columns = aggregates
            .iter()
            .map(|expr| {
                let start = fields.len();
                fields.extend_from_slice(expr.state_fields());
                start..fields.len()
            })
            .collect();
        // Rename every field, including keys, so user names cannot collide.
        let fields = fields
            .into_iter()
            .enumerate()
            .map(|(index, field)| field.with_name(format!("__aggregate_{index}")))
            .collect::<Vec<_>>();
        Self {
            schema: Arc::new(ArrowSchema::new(fields)),
            group_fields,
            state_columns,
            aggregates,
        }
    }

    pub fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
    pub fn group_count(&self) -> usize {
        self.group_fields.len()
    }
    pub fn state_columns(&self) -> &[Range<usize>] {
        &self.state_columns
    }

    pub fn output_schema(&self) -> Schema {
        let mut fields = self.group_fields.clone();
        for expr in &self.aggregates {
            fields.extend_from_slice(expr.output_fields());
        }
        Arc::new(ArrowSchema::new(fields))
    }

    /// Names and metadata are irrelevant to positional bindings. Nullability is
    /// part of the intermediate contract, not inferred from observed values.
    pub fn validate_input(&self, input_schema: &Schema) -> Result<()> {
        if input_schema.fields().len() != self.schema.fields().len() {
            return Err(ComputeError::PlanError(format!(
                "Aggregate state expected {} columns, got {}",
                self.schema.fields().len(),
                input_schema.fields().len(),
            )));
        }
        for (index, (expected, actual)) in self
            .schema
            .fields()
            .iter()
            .zip(input_schema.fields())
            .enumerate()
        {
            if expected.data_type() != actual.data_type()
                || expected.is_nullable() != actual.is_nullable()
            {
                return Err(ComputeError::PlanError(format!(
                    "Aggregate state column {index} expected {:?} nullable={}, got {:?} nullable={}",
                    expected.data_type(),
                    expected.is_nullable(),
                    actual.data_type(),
                    actual.is_nullable(),
                )));
            }
        }
        Ok(())
    }

    pub fn bind_final(&self, input_schema: &Schema) -> Result<Vec<BoundAggregate>> {
        self.validate_input(input_schema)?;
        Ok(self
            .aggregates
            .iter()
            .zip(&self.state_columns)
            .map(|(expr, columns)| BoundAggregate {
                expr: Arc::clone(expr),
                input: AggregateInput::StateColumns(columns.clone()),
            })
            .collect())
    }

    /// Read already evaluated keys instead of reapplying raw grouping expressions.
    pub fn final_group_exprs(&self, input_schema: &Schema) -> Result<Vec<Arc<PhysicalExpr>>> {
        self.validate_input(input_schema)?;
        Ok((0..self.group_count())
            .map(|index| {
                Arc::new(PhysicalExpr::Column(Column::new(
                    input_schema.field(index).name(),
                    index,
                )))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array,
    };

    use super::*;
    use crate::columnar_value::ScalarValue;
    use crate::physical_expr::{BinaryOp, binary::Binary, literal::Literal};

    fn schema(data_type: DataType) -> Schema {
        Arc::new(ArrowSchema::new(vec![Field::new("x", data_type, true)]))
    }

    fn col() -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Column(Column::new("x", 0)))
    }

    fn recipe(
        function: AggregateFunction,
        data_type: DataType,
    ) -> Result<Arc<PhysicalAggregateExpr>> {
        Ok(Arc::new(PhysicalAggregateExpr::try_new(
            function,
            vec![col()],
            Some("result".into()),
            &schema(data_type),
        )?))
    }

    #[test]
    fn factories_match_fields_for_every_supported_combination() -> Result<()> {
        use AggregateFunction::*;
        let cases: Vec<(AggregateFunction, DataType, ArrayRef)> = vec![
            (
                Count,
                DataType::Int64,
                Arc::new(Int64Array::from(vec![Some(2), None])),
            ),
            (
                CountIf,
                DataType::Boolean,
                Arc::new(BooleanArray::from(vec![Some(true), None])),
            ),
            (
                Sum,
                DataType::Int64,
                Arc::new(Int64Array::from(vec![Some(2), None])),
            ),
            (
                Sum,
                DataType::Float64,
                Arc::new(Float64Array::from(vec![Some(2.0), None])),
            ),
            (
                Avg,
                DataType::Int64,
                Arc::new(Int64Array::from(vec![Some(2), None])),
            ),
            (
                Avg,
                DataType::Float64,
                Arc::new(Float64Array::from(vec![Some(2.0), None])),
            ),
            (
                Min,
                DataType::Int64,
                Arc::new(Int64Array::from(vec![Some(2), None])),
            ),
            (
                Max,
                DataType::Int64,
                Arc::new(Int64Array::from(vec![Some(2), None])),
            ),
            (
                Min,
                DataType::Float64,
                Arc::new(Float64Array::from(vec![Some(2.0), None])),
            ),
            (
                Max,
                DataType::Float64,
                Arc::new(Float64Array::from(vec![Some(2.0), None])),
            ),
            (
                Min,
                DataType::Utf8,
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ),
            (
                Max,
                DataType::Utf8,
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ),
        ];
        for (function, data_type, values) in cases {
            let expr = recipe(function, data_type.clone())?;
            let mut accumulator = expr.create_accumulator();
            accumulator.update_batch(&[values], &[0, 1], 2)?;
            let state = accumulator.state((0..2).into())?;
            assert_eq!(state.len(), expr.state_fields().len());
            for (array, field) in state.iter().zip(expr.state_fields()) {
                assert_eq!(array.data_type(), field.data_type());
                if !field.is_nullable() {
                    assert_eq!(array.null_count(), 0);
                }
            }
            let output = accumulator.evaluate((0..2).into())?;
            assert_eq!(output.len(), expr.output_fields().len());
            assert_eq!(output[0].data_type(), expr.output_fields()[0].data_type());
            assert_eq!(expr.output_fields()[0].name(), "result");
            assert_eq!(
                expr.output_fields()[0].is_nullable(),
                !matches!(function, Count | CountIf)
            );
            if matches!(function, Count | CountIf) {
                assert_eq!(output[0].null_count(), 0);
            } else {
                assert!(output[0].is_null(1));
            }
            if function == Avg {
                let expected_sum_type = if data_type == DataType::Int64 {
                    INT64_AVG_SUM_TYPE
                } else {
                    data_type.clone()
                };
                assert_eq!(state[0].data_type(), &expected_sum_type);
                assert_eq!(state[1].data_type(), &DataType::UInt64);
                assert_eq!(output[0].data_type(), &DataType::Float64);
            }
            let mut merged = expr.create_accumulator();
            merged.merge_batch(&state, &[0, 1], 2)?;
            let merged = merged.evaluate((0..2).into())?;
            assert_eq!(merged[0].as_ref(), output[0].as_ref());
        }
        Ok(())
    }

    #[test]
    fn count_star_and_fresh_factories() -> Result<()> {
        let expr = Arc::new(PhysicalAggregateExpr::try_new(
            AggregateFunction::Count,
            vec![],
            None,
            &schema(DataType::Int64),
        )?);
        assert_eq!(expr.output_fields()[0].name(), "Count()");
        assert!(
            matches!(expr.bind_arguments().input, AggregateInput::Arguments(args) if args.is_empty())
        );
        let mut first = expr.create_accumulator();
        first.update_batch(&[], &[0, 0], 1)?;
        let mut second = expr.create_accumulator();
        second.update_batch(&[], &[], 1)?;
        assert_eq!(
            first.evaluate((0..1).into())?[0].as_ref(),
            &Int64Array::from(vec![2])
        );
        assert_eq!(
            second.evaluate((0..1).into())?[0].as_ref(),
            &Int64Array::from(vec![0])
        );
        Ok(())
    }

    #[test]
    fn argument_validation_rejects_arity_types_and_missing_columns() {
        use AggregateFunction::*;
        for function in [CountIf, Sum, Min, Max, Avg, Median] {
            assert!(
                PhysicalAggregateExpr::try_new(function, vec![], None, &schema(DataType::Int64))
                    .is_err()
            );
        }
        for function in [Count, CountIf, Sum, Min, Max, Avg, Median] {
            assert!(
                PhysicalAggregateExpr::try_new(
                    function,
                    vec![col(), col()],
                    None,
                    &schema(DataType::Int64)
                )
                .is_err()
            );
        }
        for (function, data_type) in [
            (CountIf, DataType::Int64),
            (Sum, DataType::Utf8),
            (Avg, DataType::Boolean),
            (Min, DataType::Boolean),
            (Max, DataType::Boolean),
            (Median, DataType::Int64),
        ] {
            assert!(recipe(function, data_type).is_err());
        }
        let missing = Arc::new(PhysicalExpr::Column(Column::new("missing", 1)));
        assert!(matches!(
            PhysicalAggregateExpr::try_new(Count, vec![missing], None, &schema(DataType::Int64)),
            Err(ComputeError::ColumnIndexOutOfBounds)
        ));
    }

    #[test]
    fn computed_and_scalar_arguments_are_resolved_but_not_evaluated() -> Result<()> {
        let literal = Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
            Some(2),
        ))));
        let computed = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Add,
            col(),
            Arc::clone(&literal),
        )));
        for argument in [literal, computed] {
            let expr = Arc::new(PhysicalAggregateExpr::try_new(
                AggregateFunction::Sum,
                vec![Arc::clone(&argument)],
                None,
                &schema(DataType::Int64),
            )?);
            assert_eq!(expr.state_fields()[0].data_type(), &DataType::Int64);
            assert!(
                matches!(expr.bind_arguments().input, AggregateInput::Arguments(args) if Arc::ptr_eq(&args[0], &argument))
            );
        }
        Ok(())
    }

    #[test]
    fn layout_binds_positions_and_retains_native_avg_and_user_names() -> Result<()> {
        let count = Arc::new(PhysicalAggregateExpr::try_new(
            AggregateFunction::Count,
            vec![],
            Some("__aggregate_0".into()),
            &schema(DataType::Int64),
        )?);
        let avg = recipe(AggregateFunction::Avg, DataType::Int64)?;
        let layout = AggregateStateLayout::new(
            vec![Field::new("__aggregate_1", DataType::Utf8, true)],
            vec![count, Arc::clone(&avg)],
        );
        assert_eq!(layout.group_count(), 1);
        assert_eq!(layout.state_columns(), &[1..2, 2..4]);
        assert_eq!(
            layout
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            [
                "__aggregate_0",
                "__aggregate_1",
                "__aggregate_2",
                "__aggregate_3"
            ]
        );
        assert_eq!(layout.output_schema().field(0).name(), "__aggregate_1");
        assert_eq!(layout.output_schema().field(1).name(), "__aggregate_0");
        assert_eq!(
            layout.output_schema().field(2).data_type(),
            &DataType::Float64
        );
        // Even duplicate incoming names are irrelevant: final binding is positional.
        let renamed = Arc::new(ArrowSchema::new(
            layout
                .schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_name("anything"))
                .collect::<Vec<_>>(),
        ));
        let bound = layout.bind_final(&renamed)?;
        assert!(
            matches!(&bound[0].input, AggregateInput::StateColumns(columns) if *columns == (1..2))
        );
        assert!(
            matches!(&bound[1].input, AggregateInput::StateColumns(columns) if *columns == (2..4))
        );
        assert!(Arc::ptr_eq(&bound[1].expr, &avg));
        let keys = layout.final_group_exprs(&renamed)?;
        assert!(matches!(keys[0].as_ref(), PhysicalExpr::Column(column) if column.index() == 0));
        let mut accumulator = bound[1].expr.create_accumulator();
        accumulator.merge_batch(
            &[
                Arc::new(
                    arrow::array::Decimal128Array::from(vec![10_i128])
                        .with_precision_and_scale(38, 0)
                        .unwrap(),
                ),
                Arc::new(UInt64Array::from(vec![4])),
            ],
            &[0],
            1,
        )?;
        assert_eq!(
            accumulator.evaluate((0..1).into())?[0].as_ref(),
            &Float64Array::from(vec![2.5])
        );
        Ok(())
    }

    #[test]
    fn layout_rejects_wrong_counts_types_and_nullability() -> Result<()> {
        let layout = AggregateStateLayout::new(
            vec![Field::new("city", DataType::Utf8, true)],
            vec![recipe(AggregateFunction::Avg, DataType::Int64)?],
        );
        let expected = layout.schema();
        let short = Arc::new(ArrowSchema::new(expected.fields()[..2].to_vec()));
        assert!(layout.bind_final(&short).is_err());
        let mut extra = expected.fields().to_vec();
        extra.push(Arc::new(Field::new("extra", DataType::Int64, true)));
        assert!(
            layout
                .bind_final(&Arc::new(ArrowSchema::new(extra)))
                .is_err()
        );
        for index in 0..expected.fields().len() {
            for change_type in [true, false] {
                let mut fields = expected.fields().to_vec();
                let field = fields[index].as_ref().clone();
                fields[index] = Arc::new(if change_type {
                    field.with_data_type(DataType::Boolean)
                } else {
                    let nullable = !field.is_nullable();
                    field.with_nullable(nullable)
                });
                let wrong = Arc::new(ArrowSchema::new(fields));
                assert!(layout.bind_final(&wrong).is_err());
                assert!(layout.final_group_exprs(&wrong).is_err());
            }
        }
        Ok(())
    }

    #[test]
    fn empty_layouts_and_recipe_thread_bounds() -> Result<()> {
        fn check<T: Send + Sync>() {}
        check::<PhysicalAggregateExpr>();
        check::<AggregateStateLayout>();
        check::<BoundAggregate>();
        for groups in [vec![], vec![Field::new("city", DataType::Utf8, true)]] {
            let layout = AggregateStateLayout::new(groups, vec![]);
            assert!(layout.bind_final(&layout.schema())?.is_empty());
            assert_eq!(
                layout.final_group_exprs(&layout.schema())?.len(),
                layout.group_count()
            );
            assert_eq!(layout.output_schema().fields().len(), layout.group_count());
        }
        Ok(())
    }
}
