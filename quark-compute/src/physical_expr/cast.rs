use std::sync::Arc;

use arrow::datatypes::DataType;

use crate::{
    Result,
    columnar_value::ColumnarValue,
    physical_expr::{PhysicalExpr, PhysicalExpression},
};

#[derive(Debug, PartialEq, Clone)]
pub struct Cast {
    expr: Arc<PhysicalExpr>,
    cast_type: DataType,
}

impl Cast {
    pub fn new(expr: Arc<PhysicalExpr>, cast_type: DataType) -> Self {
        Self { expr, cast_type }
    }

    pub fn expr(&self) -> &Arc<PhysicalExpr> {
        &self.expr
    }
    pub fn cast_type(&self) -> &DataType {
        &self.cast_type
    }
}

impl PhysicalExpression for Cast {
    fn data_type(&self, _schema: &crate::schema::Schema) -> Result<arrow::datatypes::DataType> {
        Ok(self.cast_type.clone())
    }

    fn evaluate(&self, batch: &arrow::array::RecordBatch) -> Result<ColumnarValue> {
        let value = self.expr.evaluate(batch)?;
        value.cast_as(&self.cast_type)
    }
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{AsArray, Float64Array, Int64Array, RecordBatch},
        datatypes::{Field, Float64Type, Schema as ArrowSchema},
    };

    use super::*;
    use crate::{
        columnar_value::ScalarValue,
        physical_expr::{column::Column, literal::Literal},
    };

    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "a",
            DataType::Int64,
            true,
        )]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]))],
        )
        .unwrap()
    }

    fn col(name: &str, index: usize) -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Column(Column::new(name, index)))
    }

    fn lit(value: ScalarValue) -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Literal(Literal::new(value)))
    }

    #[test]
    fn cast_array() {
        let expr = Cast::new(col("a", 0), DataType::Float64);
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Array(array) = result else {
            panic!("expected array");
        };
        assert_eq!(
            array.as_primitive::<Float64Type>(),
            &Float64Array::from(vec![Some(1.0), None, Some(3.0)])
        );
    }

    #[test]
    fn cast_scalar_stays_scalar() {
        // Casting a literal must not degrade it into a 1-row array,
        // which would break broadcasting over multi-row batches.
        let expr = Cast::new(lit(ScalarValue::Int64(Some(5))), DataType::Float64);
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Scalar(scalar) = result else {
            panic!("expected scalar, got {result:?}");
        };
        assert_eq!(scalar, ScalarValue::Float64(Some(5.0)));
    }

    #[test]
    fn cast_parses_utf8() {
        let expr = Cast::new(
            lit(ScalarValue::Utf8(Some("12".to_owned()))),
            DataType::Int64,
        );
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Scalar(scalar) = result else {
            panic!("expected scalar, got {result:?}");
        };
        assert_eq!(scalar, ScalarValue::Int64(Some(12)));
    }

    #[test]
    fn failed_cast_yields_null() {
        // arrow's `cast` kernel runs in safe mode: unparseable values become null.
        let expr = Cast::new(
            lit(ScalarValue::Utf8(Some("abc".to_owned()))),
            DataType::Int64,
        );
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Scalar(scalar) = result else {
            panic!("expected scalar, got {result:?}");
        };
        assert_eq!(scalar, ScalarValue::Int64(None));
    }

    #[test]
    fn data_type_is_cast_type() {
        let expr = Cast::new(col("a", 0), DataType::Utf8);
        let schema = Arc::new(ArrowSchema::empty());
        assert_eq!(expr.data_type(&schema).unwrap(), DataType::Utf8);
    }
}
