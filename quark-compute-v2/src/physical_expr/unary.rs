use std::sync::Arc;

use arrow::{
    array::{AsArray, RecordBatch},
    datatypes::DataType,
};

use crate::{
    Result,
    columnar_value::{ColumnarValue, ScalarValue},
    error::ComputeError,
    physical_expr::{PhysicalExpr, PhysicalExpression, UnaryOp},
    schema::Schema,
};

#[derive(Debug, PartialEq)]
pub struct Unary {
    op: UnaryOp,
    arg: Arc<PhysicalExpr>,
}

impl Unary {
    pub fn new(op: UnaryOp, arg: Arc<PhysicalExpr>) -> Self {
        Self { op, arg }
    }
    pub fn op(&self) -> &UnaryOp {
        &self.op
    }

    pub fn arg(&self) -> &Arc<PhysicalExpr> {
        &self.arg
    }
}

impl PhysicalExpression for Unary {
    fn data_type(&self, _schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let value = self.arg.evaluate(batch)?;
        match self.op {
            UnaryOp::Not => not(value),
            UnaryOp::IsNull => null_check(value, false),
            UnaryOp::IsNotNull => null_check(value, true),
        }
    }
}

fn not(value: ColumnarValue) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => match array.data_type() {
            DataType::Boolean => Ok(ColumnarValue::Array(Arc::new(
                arrow::compute::kernels::boolean::not(array.as_boolean())?,
            ))),
            _ => Err(ComputeError::WrongDataType("Boolean")),
        },
        ColumnarValue::Scalar(ScalarValue::Boolean(b)) => {
            Ok(ScalarValue::Boolean(b.map(|b| !b)).into())
        }
        ColumnarValue::Scalar(_) => Err(ComputeError::WrongDataType("Boolean")),
    }
}

fn null_check(value: ColumnarValue, not_null: bool) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => {
            let result = if not_null {
                arrow::compute::is_not_null(&array)?
            } else {
                arrow::compute::is_null(&array)?
            };
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        ColumnarValue::Scalar(scalar) => {
            Ok(ScalarValue::Boolean(Some(scalar.is_null() != not_null)).into())
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{BooleanArray, Int64Array},
        datatypes::{Field, Schema as ArrowSchema},
    };

    use super::*;
    use crate::physical_expr::{column::Column, literal::Literal};

    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("a", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
            ],
        )
        .unwrap()
    }

    fn col(name: &str, index: usize) -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Column(Column::new(name, index)))
    }

    fn lit(value: ScalarValue) -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Literal(Literal::new(value)))
    }

    fn assert_boolean_array(value: &ColumnarValue, expected: &[Option<bool>]) {
        let ColumnarValue::Array(array) = value else {
            panic!("expected array, got {value:?}");
        };
        assert_eq!(array.as_boolean(), &BooleanArray::from(expected.to_vec()));
    }

    fn assert_scalar(value: &ColumnarValue, expected: &ScalarValue) {
        let ColumnarValue::Scalar(scalar) = value else {
            panic!("expected scalar, got {value:?}");
        };
        assert_eq!(scalar, expected);
    }

    #[test]
    fn not_array_preserves_nulls() {
        let expr = Unary::new(UnaryOp::Not, col("b", 0));
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(false), None, Some(true)]);
    }

    #[test]
    fn not_scalar_negates() {
        let expr = Unary::new(UnaryOp::Not, lit(ScalarValue::Boolean(Some(true))));
        let result = expr.evaluate(&batch()).unwrap();
        assert_scalar(&result, &ScalarValue::Boolean(Some(false)));

        // NOT NULL::Boolean is NULL
        let expr = Unary::new(UnaryOp::Not, lit(ScalarValue::Boolean(None)));
        let result = expr.evaluate(&batch()).unwrap();
        assert_scalar(&result, &ScalarValue::Boolean(None));
    }

    #[test]
    fn not_non_boolean_errors() {
        let expr = Unary::new(UnaryOp::Not, col("a", 1));
        assert!(matches!(
            expr.evaluate(&batch()),
            Err(ComputeError::WrongDataType("Boolean"))
        ));

        let expr = Unary::new(UnaryOp::Not, lit(ScalarValue::Int64(Some(1))));
        assert!(matches!(
            expr.evaluate(&batch()),
            Err(ComputeError::WrongDataType("Boolean"))
        ));
    }

    #[test]
    fn null_check_array() {
        let expr = Unary::new(UnaryOp::IsNull, col("a", 1));
        let result = expr.evaluate(&batch()).unwrap();
        // The result itself is never null, even for null inputs.
        assert_boolean_array(&result, &[Some(false), Some(true), Some(false)]);

        let expr = Unary::new(UnaryOp::IsNotNull, col("a", 1));
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(true), Some(false), Some(true)]);
    }

    #[test]
    fn null_check_scalar_stays_scalar() {
        let cases = [
            (UnaryOp::IsNull, ScalarValue::Null, true),
            (UnaryOp::IsNull, ScalarValue::Int64(None), true),
            (UnaryOp::IsNull, ScalarValue::Int64(Some(1)), false),
            (
                UnaryOp::IsNotNull,
                ScalarValue::Utf8(Some("x".to_owned())),
                true,
            ),
            (UnaryOp::IsNotNull, ScalarValue::Boolean(None), false),
        ];
        for (op, value, expected) in cases {
            let expr = Unary::new(op, lit(value.clone()));
            let result = expr.evaluate(&batch()).unwrap();
            assert_scalar(&result, &ScalarValue::Boolean(Some(expected)));
        }
    }
}
