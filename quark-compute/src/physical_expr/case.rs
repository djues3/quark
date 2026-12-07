use std::sync::Arc;

use arrow::{
    array::{AsArray, RecordBatch},
    compute::kernels::zip::zip,
    datatypes::DataType,
};

use crate::{
    Result,
    columnar_value::{ColumnarValue, ScalarValue},
    error::ComputeError,
    physical_expr::{PhysicalExpr, PhysicalExpression},
    schema::Schema,
};

/// Evaluates `CASE WHEN condition THEN then_expr ELSE else_expr END`.
/// Both `then_expr` and `else_expr` must already be coerced to the same data type.
#[derive(Debug, PartialEq, Clone)]
pub struct Case {
    condition: Arc<PhysicalExpr>,
    then_expr: Arc<PhysicalExpr>,
    else_expr: Arc<PhysicalExpr>,
}

impl Case {
    pub fn new(
        condition: Arc<PhysicalExpr>,
        then_expr: Arc<PhysicalExpr>,
        else_expr: Arc<PhysicalExpr>,
    ) -> Self {
        Self {
            condition,
            then_expr,
            else_expr,
        }
    }

    pub fn condition(&self) -> &Arc<PhysicalExpr> {
        &self.condition
    }

    pub fn then_expr(&self) -> &Arc<PhysicalExpr> {
        &self.then_expr
    }

    pub fn else_expr(&self) -> &Arc<PhysicalExpr> {
        &self.else_expr
    }
}

impl PhysicalExpression for Case {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        debug_assert_eq!(self.condition.data_type(schema)?, DataType::Boolean);
        let then_type = self.then_expr.data_type(schema)?;
        let else_type = self.else_expr.data_type(schema)?;
        debug_assert_eq!(then_type, else_type);
        Ok(then_type)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let cond = self.condition.evaluate(batch)?;
        // Short-circuit when condition is a scalar.
        if let ColumnarValue::Scalar(scalar) = &cond {
            return match scalar {
                ScalarValue::Boolean(Some(true)) => self.then_expr.evaluate(batch),
                ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null => {
                    self.else_expr.evaluate(batch)
                }
                _ => Err(ComputeError::WrongDataType("Boolean")),
            };
        }

        let num_rows = batch.num_rows();
        let cond_arr = cond.try_into_array(num_rows)?;
        let Some(mask) = cond_arr.as_boolean_opt() else {
            return Err(ComputeError::WrongDataType("Boolean"));
        };

        let then_val = self.then_expr.evaluate(batch)?;
        let else_val = self.else_expr.evaluate(batch)?;

        let result = match (&then_val, &else_val) {
            (ColumnarValue::Array(t), ColumnarValue::Array(e)) => zip(mask, t, e)?,
            (ColumnarValue::Array(t), ColumnarValue::Scalar(e)) => zip(mask, t, &e.to_scalar()?)?,
            (ColumnarValue::Scalar(t), ColumnarValue::Array(e)) => zip(mask, &t.to_scalar()?, e)?,
            (ColumnarValue::Scalar(t), ColumnarValue::Scalar(e)) => {
                zip(mask, &t.to_scalar()?, &e.to_scalar()?)?
            }
        };

        // Ensure zip output length matches mask (including 0-row batches).
        debug_assert_eq!(result.len(), mask.len());
        Ok(ColumnarValue::Array(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical_expr::{column::Column, literal::Literal};
    use arrow::{
        array::{BooleanArray, Int64Array, StringArray},
        datatypes::{Field, Int64Type, Schema as ArrowSchema},
    };

    #[test]
    fn case_when_selects_then_on_true_and_else_on_false_or_null() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("cond", DataType::Boolean, true),
            Field::new("referer", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("https://a.example"),
                    Some("https://b.example"),
                    Some("https://c.example"),
                    None,
                ])),
            ],
        )
        .unwrap();

        let expr = Case::new(
            Arc::new(PhysicalExpr::Column(Column::new("cond", 0))),
            Arc::new(PhysicalExpr::Column(Column::new("referer", 1))),
            Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Utf8(
                Some(String::new()),
            )))),
        );
        assert_eq!(expr.data_type(&schema).unwrap(), DataType::Utf8);
        let ColumnarValue::Array(out) = expr.evaluate(&batch).unwrap() else {
            panic!("expected array");
        };
        assert_eq!(
            out.as_string::<i32>(),
            &StringArray::from(vec![Some("https://a.example"), Some(""), Some(""), None,])
        );
    }

    #[test]
    fn case_when_with_scalar_condition_short_circuits() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "x",
            DataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20]))]).unwrap();

        let expr = Case::new(
            Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Boolean(
                None,
            )))),
            Arc::new(PhysicalExpr::Column(Column::new("x", 0))),
            Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
                Some(99),
            )))),
        );
        assert!(matches!(
            expr.evaluate(&batch).unwrap(),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(99)))
        ));

        let expr_true = Case::new(
            Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Boolean(
                Some(true),
            )))),
            Arc::new(PhysicalExpr::Column(Column::new("x", 0))),
            Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
                Some(99),
            )))),
        );
        let ColumnarValue::Array(arr) = expr_true.evaluate(&batch).unwrap() else {
            panic!("expected array");
        };
        assert_eq!(
            arr.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![10, 20])
        );
    }
}
