use arrow::array::RecordBatch;

use self::binary::Binary;
use self::case::Case;
use self::cast::Cast;
use self::column::Column;
use self::literal::Literal;
use self::scalar_function::ScalarFunc;
use self::unary::Unary;
use crate::Result;
use crate::columnar_value::ColumnarValue;
use crate::schema::Schema;

pub mod binary;
pub mod case;
pub mod cast;
pub mod column;
mod display;
pub mod literal;
pub mod scalar_function;
pub mod unary;

pub(crate) use display::fmt_identifier;

#[derive(Debug, PartialEq)]
pub enum PhysicalExpr {
    Column(Column),
    Literal(Literal),
    Cast(Cast),
    Unary(Unary),
    Binary(Binary),
    ScalarFunction(ScalarFunc),
    Case(Case),
}

pub trait PhysicalExpression {
    fn data_type(&self, schema: &Schema) -> Result<arrow::datatypes::DataType>;
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue>;
}

impl PhysicalExpression for PhysicalExpr {
    fn data_type(&self, schema: &Schema) -> Result<arrow::datatypes::DataType> {
        match self {
            PhysicalExpr::Column(column) => column.data_type(schema),
            PhysicalExpr::Literal(literal) => literal.data_type(schema),
            PhysicalExpr::Cast(cast) => cast.data_type(schema),
            PhysicalExpr::Unary(unary) => unary.data_type(schema),
            PhysicalExpr::Binary(binary) => binary.data_type(schema),
            PhysicalExpr::ScalarFunction(func) => func.data_type(schema),
            PhysicalExpr::Case(case) => case.data_type(schema),
        }
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        match self {
            PhysicalExpr::Column(column) => column.evaluate(batch),
            PhysicalExpr::Literal(literal) => literal.evaluate(batch),
            PhysicalExpr::Cast(cast) => cast.evaluate(batch),
            PhysicalExpr::Unary(unary) => unary.evaluate(batch),
            PhysicalExpr::Binary(binary) => binary.evaluate(batch),
            PhysicalExpr::ScalarFunction(func) => func.evaluate(batch),
            PhysicalExpr::Case(case) => case.evaluate(batch),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    IsNull,
    IsNotNull,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryOp {
    Eq,
    NotEq,
    Gt,
    GtEq,
    Lt,
    LtEq,
    And,
    Or,
    Contains,
    Add,
    Subtract,
    Multiply,
    Divide,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{AsArray, BooleanArray, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema as ArrowSchema},
    };

    use super::*;
    use crate::columnar_value::ScalarValue;

    /// | x    | y    |
    /// |------|------|
    /// | 10   | "a"  |
    /// | 25   | null |
    /// | null | "b"  |
    /// | 30   | "c"  |
    /// | null | null |
    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(25),
                    None,
                    Some(30),
                    None,
                ])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some("b"),
                    Some("c"),
                    None,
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

    /// The classic filter predicate: `x > 20 AND y IS NOT NULL`.
    ///
    /// The last row is the interesting one: `x` is null, so `x > 20` is null,
    /// but `y IS NOT NULL` is false — Kleene AND collapses `null AND false`
    /// to `false`, so the row is (correctly) filtered out instead of leaking
    /// a null into the selection mask.
    #[test]
    fn filter_predicate_kleene_and() {
        let gt = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Gt,
            col("x", 0),
            lit(ScalarValue::Int64(Some(20))),
        )));
        let not_null = Arc::new(PhysicalExpr::Unary(Unary::new(
            UnaryOp::IsNotNull,
            col("y", 1),
        )));
        let expr = PhysicalExpr::Binary(Binary::new(BinaryOp::And, gt, not_null));

        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(
            &result,
            &[Some(false), Some(false), None, Some(true), Some(false)],
        );
    }

    /// `NOT (x > 20)` — negation propagates nulls through the whole tree.
    #[test]
    fn negated_comparison() {
        let gt = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Gt,
            col("x", 0),
            lit(ScalarValue::Int64(Some(20))),
        )));
        let expr = PhysicalExpr::Unary(Unary::new(UnaryOp::Not, gt));

        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(true), Some(false), None, Some(false), None]);
    }

    /// The kernels never coerce: `Int64 > Float64` is an error, and the
    /// planner is expected to bridge the gap with an explicit `Cast`.
    #[test]
    fn cast_bridges_type_mismatch() {
        let float_lit = lit(ScalarValue::Float64(Some(20.5)));

        let uncast = PhysicalExpr::Binary(Binary::new(
            BinaryOp::Gt,
            col("x", 0),
            Arc::clone(&float_lit),
        ));
        assert!(uncast.evaluate(&batch()).is_err());

        let cast = Arc::new(PhysicalExpr::Cast(Cast::new(
            col("x", 0),
            DataType::Float64,
        )));
        let expr = PhysicalExpr::Binary(Binary::new(BinaryOp::Gt, cast, float_lit));
        let result = expr.evaluate(&batch()).unwrap();
        assert_boolean_array(&result, &[Some(false), Some(true), None, Some(true), None]);
    }

    /// `data_type` dispatches through the enum for every variant.
    #[test]
    fn data_type_dispatch() {
        let schema = batch().schema();
        let cases: [(PhysicalExpr, DataType); 5] = [
            (PhysicalExpr::Column(Column::new("x", 0)), DataType::Int64),
            (
                PhysicalExpr::Literal(Literal::new(ScalarValue::Utf8(Some("q".to_owned())))),
                DataType::Utf8,
            ),
            (
                PhysicalExpr::Cast(Cast::new(col("x", 0), DataType::Float64)),
                DataType::Float64,
            ),
            (
                PhysicalExpr::Unary(Unary::new(UnaryOp::IsNull, col("x", 0))),
                DataType::Boolean,
            ),
            (
                PhysicalExpr::Binary(Binary::new(
                    BinaryOp::Add,
                    col("x", 0),
                    lit(ScalarValue::Int64(Some(1))),
                )),
                DataType::Int64,
            ),
        ];
        for (expr, expected) in cases {
            assert_eq!(expr.data_type(&schema).unwrap(), expected, "{expr:?}");
        }
    }

    /// A fully-scalar tree stays scalar end to end: `NOT (1 + 1 = 3)`.
    #[test]
    fn scalar_tree_stays_scalar() {
        let add = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Add,
            lit(ScalarValue::Int64(Some(1))),
            lit(ScalarValue::Int64(Some(1))),
        )));
        let eq = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Eq,
            add,
            lit(ScalarValue::Int64(Some(3))),
        )));
        let expr = PhysicalExpr::Unary(Unary::new(UnaryOp::Not, eq));

        let result = expr.evaluate(&batch()).unwrap();
        let ColumnarValue::Scalar(scalar) = result else {
            panic!("expected scalar, got {result:?}");
        };
        assert_eq!(scalar, ScalarValue::Boolean(Some(true)));
    }
}
