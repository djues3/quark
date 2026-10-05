use std::sync::Arc;

use arrow::{
    array::{ArrayRef, AsArray, BooleanArray, Datum, RecordBatch},
    compute::kernels::{boolean, cmp, comparison, numeric},
    datatypes::DataType,
    error::ArrowError,
};

use crate::{
    Result,
    columnar_value::{ColumnarValue, ScalarValue},
    error::ComputeError,
    physical_expr::{BinaryOp, PhysicalExpr, PhysicalExpression},
    schema::Schema,
};

#[derive(Debug, PartialEq)]
pub struct Binary {
    op: BinaryOp,
    left: Arc<PhysicalExpr>,
    right: Arc<PhysicalExpr>,
}

impl Binary {
    pub fn new(op: BinaryOp, left: Arc<PhysicalExpr>, right: Arc<PhysicalExpr>) -> Self {
        Self { op, left, right }
    }

    pub fn op(&self) -> &BinaryOp {
        &self.op
    }

    pub fn left(&self) -> &Arc<PhysicalExpr> {
        &self.left
    }

    pub fn right(&self) -> &Arc<PhysicalExpr> {
        &self.right
    }
}

impl PhysicalExpression for Binary {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        debug_assert_eq!(self.left.data_type(schema)?, self.right.data_type(schema)?);
        match self.op {
            BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide => {
                self.left.data_type(schema)
            }
            _ => Ok(DataType::Boolean),
        }
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let lhs = self.left.evaluate(batch)?;
        let rhs = self.right.evaluate(batch)?;
        match self.op {
            BinaryOp::Eq => apply_cmp(&lhs, &rhs, cmp::eq),
            BinaryOp::NotEq => apply_cmp(&lhs, &rhs, cmp::neq),
            BinaryOp::Gt => apply_cmp(&lhs, &rhs, cmp::gt),
            BinaryOp::GtEq => apply_cmp(&lhs, &rhs, cmp::gt_eq),
            BinaryOp::Lt => apply_cmp(&lhs, &rhs, cmp::lt),
            BinaryOp::LtEq => apply_cmp(&lhs, &rhs, cmp::lt_eq),
            BinaryOp::Contains => apply_cmp(&lhs, &rhs, comparison::contains),
            BinaryOp::Add => apply(&lhs, &rhs, numeric::add),
            BinaryOp::Subtract => apply(&lhs, &rhs, numeric::sub),
            BinaryOp::Multiply => apply(&lhs, &rhs, numeric::mul),
            BinaryOp::Divide => apply(&lhs, &rhs, numeric::div),
            BinaryOp::And => apply_logic(lhs, rhs, batch.num_rows(), boolean::and_kleene),
            BinaryOp::Or => apply_logic(lhs, rhs, batch.num_rows(), boolean::or_kleene),
        }
    }
}

/// Applies a `Datum`-based kernel to the two operands. Scalars broadcast
/// natively inside the kernel; two scalar operands produce a scalar result.scalar.
/// `f` is the arrow kernel you want to use.
fn apply(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    f: impl Fn(&dyn Datum, &dyn Datum) -> std::result::Result<ArrayRef, ArrowError>,
) -> Result<ColumnarValue> {
    use ColumnarValue::{Array, Scalar};
    match (lhs, rhs) {
        (Array(l), Array(r)) => Ok(f(l, r)?.into()),
        (Scalar(l), Array(r)) => Ok(f(&l.to_scalar()?, r)?.into()),
        (Array(l), Scalar(r)) => Ok(f(l, &r.to_scalar()?)?.into()),
        (Scalar(l), Scalar(r)) => {
            let result = f(&l.to_scalar()?, &r.to_scalar()?)?;
            Ok(ScalarValue::try_from_array(&result, 0)?.into())
        }
    }
}

fn apply_cmp(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    f: impl Fn(&dyn Datum, &dyn Datum) -> std::result::Result<BooleanArray, ArrowError>,
) -> Result<ColumnarValue> {
    apply(lhs, rhs, |l, r| f(l, r).map(|a| Arc::new(a) as ArrayRef))
}

fn apply_logic(
    lhs: ColumnarValue,
    rhs: ColumnarValue,
    num_rows: usize,
    f: impl Fn(&BooleanArray, &BooleanArray) -> std::result::Result<BooleanArray, ArrowError>,
) -> Result<ColumnarValue> {
    use ColumnarValue::Scalar;
    if let (Scalar(ScalarValue::Boolean(l)), Scalar(ScalarValue::Boolean(r))) = (&lhs, &rhs) {
        let result = f(&BooleanArray::from(vec![*l]), &BooleanArray::from(vec![*r]))?;
        return Ok(ScalarValue::try_from_array(&result, 0)?.into());
    }
    let l = lhs.into_array(num_rows);
    let r = rhs.into_array(num_rows);
    let (Some(l), Some(r)) = (l.as_boolean_opt(), r.as_boolean_opt()) else {
        return Err(ComputeError::WrongDataType("Boolean"));
    };
    Ok(ColumnarValue::Array(Arc::new(f(l, r)?)))
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{Field, Schema as ArrowSchema},
    };

    use super::*;
    use crate::physical_expr::{column::Column, literal::Literal};

    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4)])),
                Arc::new(StringArray::from(vec![
                    Some("foobar"),
                    Some("bar"),
                    None,
                    Some("baz"),
                ])),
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

    #[test]
    fn cmp_array_scalar() {
        let expr = Binary::new(BinaryOp::Gt, col("a", 0), lit(ScalarValue::Int64(Some(1))));
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(false), Some(true), None, Some(true)]);
    }

    #[test]
    fn cmp_scalar_array() {
        let expr = Binary::new(
            BinaryOp::LtEq,
            lit(ScalarValue::Int64(Some(2))),
            col("a", 0),
        );
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(false), Some(true), None, Some(true)]);
    }

    #[test]
    fn cmp_array_array() {
        let expr = Binary::new(BinaryOp::Eq, col("a", 0), col("a", 0));
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(true), Some(true), None, Some(true)]);
    }

    #[test]
    fn arithmetic_array_scalar() {
        let expr = Binary::new(
            BinaryOp::Multiply,
            col("a", 0),
            lit(ScalarValue::Int64(Some(3))),
        );
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Array(array) = result else {
            panic!("expected array");
        };
        assert_eq!(
            array.as_primitive::<arrow::datatypes::Int64Type>(),
            &Int64Array::from(vec![Some(3), Some(6), None, Some(12)])
        );
    }

    #[test]
    fn arithmetic_scalar_scalar_stays_scalar() {
        let expr = Binary::new(
            BinaryOp::Add,
            lit(ScalarValue::Int64(Some(2))),
            lit(ScalarValue::Int64(Some(3))),
        );
        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Scalar(scalar) = result else {
            panic!("expected scalar, got {result:?}");
        };
        assert_eq!(scalar, ScalarValue::Int64(Some(5)));
    }

    #[test]
    fn integer_division_by_zero_errors() {
        let expr = Binary::new(
            BinaryOp::Divide,
            lit(ScalarValue::Int64(Some(1))),
            lit(ScalarValue::Int64(Some(0))),
        );
        assert!(expr.evaluate(&batch()).is_err());
    }

    #[test]
    fn contains_array_scalar() {
        let expr = Binary::new(
            BinaryOp::Contains,
            col("s", 1),
            lit(ScalarValue::Utf8(Some("bar".to_owned()))),
        );
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(true), Some(true), None, Some(false)]);
    }

    #[test]
    fn kleene_logic_on_scalars_stays_scalar() {
        // false AND NULL = false, true OR NULL = true
        let cases = [
            (BinaryOp::And, Some(false), None, Some(false)),
            (BinaryOp::Or, Some(true), None, Some(true)),
            (BinaryOp::And, Some(true), None, None),
            (BinaryOp::Or, Some(false), None, None),
        ];
        for (op, l, r, expected) in cases {
            let expr = Binary::new(
                op,
                lit(ScalarValue::Boolean(l)),
                lit(ScalarValue::Boolean(r)),
            );
            let result = expr.evaluate(&batch()).unwrap();
            let ColumnarValue::Scalar(scalar) = result else {
                panic!("expected scalar, got {result:?}");
            };
            assert_eq!(scalar, ScalarValue::Boolean(expected), "{op:?} {l:?} {r:?}");
        }
    }

    #[test]
    fn logic_scalar_array() {
        let gt = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Gt,
            col("a", 0),
            lit(ScalarValue::Int64(Some(1))),
        )));
        let expr = Binary::new(BinaryOp::And, lit(ScalarValue::Boolean(Some(true))), gt);
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(false), Some(true), None, Some(true)]);
    }

    #[test]
    fn logic_on_non_boolean_errors() {
        let expr = Binary::new(BinaryOp::And, col("a", 0), col("a", 0));
        assert!(matches!(
            expr.evaluate(&batch()),
            Err(ComputeError::WrongDataType("Boolean"))
        ));
    }
}
