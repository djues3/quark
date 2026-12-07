use crate::{
    Result,
    columnar_value::{ColumnarValue, ScalarValue},
    physical_expr::PhysicalExpression,
};

#[derive(Debug, PartialEq, Clone)]
pub struct Literal {
    value: ScalarValue,
}

impl Literal {
    pub fn new(value: ScalarValue) -> Self {
        Self { value }
    }
    pub fn value(&self) -> &ScalarValue {
        &self.value
    }
}

impl std::fmt::Display for Literal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.value {
            ScalarValue::Null => f.write_str("NULL"),
            ScalarValue::Boolean(Some(value)) => write!(f, "{value}"),
            ScalarValue::Int64(Some(value)) => write!(f, "{value}"),
            ScalarValue::Float64(Some(value)) => write!(f, "{value}"),
            ScalarValue::Utf8(Some(value)) => write!(f, "{value:?}"),
            ScalarValue::Timestamp(Some(value)) => write!(f, "TIMESTAMP({value}us)"),
            value => write!(f, "NULL::{}", value.data_type()),
        }
    }
}

impl PhysicalExpression for Literal {
    fn data_type(&self, _schema: &crate::schema::Schema) -> Result<arrow::datatypes::DataType> {
        Ok(self.value().data_type())
    }

    fn evaluate(&self, _batch: &arrow::array::RecordBatch) -> Result<ColumnarValue> {
        Ok(ColumnarValue::from(self.value.clone()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema as ArrowSchema},
    };

    use super::*;

    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "a",
            DataType::Int64,
            true,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap()
    }

    #[test]
    fn evaluate_returns_scalar() {
        // A literal broadcasts as a scalar, regardless of how many rows the batch has.
        let expr = Literal::new(ScalarValue::Int64(Some(42)));
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Scalar(scalar) = result else {
            panic!("expected scalar, got {result:?}");
        };
        assert_eq!(scalar, ScalarValue::Int64(Some(42)));
    }

    #[test]
    fn data_type_matches_value() {
        let schema = Arc::new(ArrowSchema::empty());
        let cases = [
            (ScalarValue::Null, DataType::Null),
            (ScalarValue::Boolean(Some(true)), DataType::Boolean),
            (ScalarValue::Int64(None), DataType::Int64),
            (ScalarValue::Float64(Some(1.5)), DataType::Float64),
            (ScalarValue::Utf8(Some("x".to_owned())), DataType::Utf8),
        ];
        for (value, expected) in cases {
            let expr = Literal::new(value);
            assert_eq!(expr.data_type(&schema).unwrap(), expected);
        }
    }
}
