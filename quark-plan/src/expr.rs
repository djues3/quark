use std::ops::{Add, Div, Mul, Not, Sub};

use serde::{Deserialize, Serialize};

use crate::DataType;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum Literal {
    Null,
    Utf8(String),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
    /// UTC-naive timestamp in microseconds since the Unix epoch.
    Timestamp(i64),
}

impl Literal {
    #[must_use]
    pub fn timestamp_micros(micros: i64) -> Self {
        Self::Timestamp(micros)
    }

    /// Creates a `Timestamp` literal from whole seconds since the Unix epoch.
    /// Returns `None` if multiplying by 1,000,000 overflows `i64`.
    #[must_use]
    pub fn timestamp_seconds(seconds: i64) -> Option<Self> {
        seconds.checked_mul(1_000_000).map(Self::Timestamp)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum DatePartUnit {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum ScalarFunction {
    ToTimestampSeconds,
    DatePart(DatePartUnit),
    DateTrunc(DatePartUnit),
    OctetLength,
    RegexpReplace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum UnaryOp {
    Not,
    IsNull,
    IsNotNull,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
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

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum Expr {
    Column(String),
    Literal(Literal),
    Alias {
        expr: Box<Expr>,
        alias: String,
    },
    Cast {
        expr: Box<Expr>,
        data_type: DataType,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    ScalarFunction {
        func: ScalarFunction,
        args: Vec<Expr>,
    },
    Case {
        condition: Box<Expr>,
        then_expr: Box<Expr>,
        else_expr: Box<Expr>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum AggregateFunction {
    Count,
    CountIf,
    Sum,
    Min,
    Max,
    Avg,
    Median,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct AggregateExpr {
    pub function: AggregateFunction,
    pub args: Vec<Expr>,
    pub alias: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct SortExpr {
    pub expr: Expr,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[must_use]
pub fn asc(expr: impl Into<Expr>) -> SortExpr {
    SortExpr::asc(expr)
}

#[must_use]
pub fn desc(expr: impl Into<Expr>) -> SortExpr {
    SortExpr::desc(expr)
}

#[must_use]
pub fn col(name: impl Into<String>) -> Expr {
    Expr::Column(name.into())
}

#[must_use]
pub fn lit(value: impl Into<Literal>) -> Expr {
    Expr::Literal(value.into())
}

#[must_use]
pub fn to_timestamp_seconds(expr: impl Into<Expr>) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunction::ToTimestampSeconds,
        args: vec![expr.into()],
    }
}

#[must_use]
pub fn date_part(unit: DatePartUnit, expr: impl Into<Expr>) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunction::DatePart(unit),
        args: vec![expr.into()],
    }
}

#[must_use]
pub fn extract(unit: DatePartUnit, expr: impl Into<Expr>) -> Expr {
    date_part(unit, expr)
}

#[must_use]
pub fn date_trunc(unit: DatePartUnit, expr: impl Into<Expr>) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunction::DateTrunc(unit),
        args: vec![expr.into()],
    }
}

#[must_use]
pub fn octet_length(expr: impl Into<Expr>) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunction::OctetLength,
        args: vec![expr.into()],
    }
}

#[must_use]
pub fn regexp_replace(
    expr: impl Into<Expr>,
    pattern: impl Into<Expr>,
    replacement: impl Into<Expr>,
) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunction::RegexpReplace,
        args: vec![expr.into(), pattern.into(), replacement.into()],
    }
}

#[must_use]
pub fn case_when(
    condition: impl Into<Expr>,
    then_expr: impl Into<Expr>,
    else_expr: impl Into<Expr>,
) -> Expr {
    Expr::Case {
        condition: Box::new(condition.into()),
        then_expr: Box::new(then_expr.into()),
        else_expr: Box::new(else_expr.into()),
    }
}

#[must_use]
pub fn count() -> AggregateExpr {
    AggregateExpr {
        function: AggregateFunction::Count,
        args: Vec::new(),
        alias: None,
    }
}

#[must_use]
pub fn count_if(predicate: impl Into<Expr>) -> AggregateExpr {
    AggregateExpr {
        function: AggregateFunction::CountIf,
        args: vec![predicate.into()],
        alias: None,
    }
}

#[must_use]
pub fn sum(expr: impl Into<Expr>) -> AggregateExpr {
    AggregateExpr {
        function: AggregateFunction::Sum,
        args: vec![expr.into()],
        alias: None,
    }
}

#[must_use]
pub fn min(expr: impl Into<Expr>) -> AggregateExpr {
    AggregateExpr {
        function: AggregateFunction::Min,
        args: vec![expr.into()],
        alias: None,
    }
}

#[must_use]
pub fn max(expr: impl Into<Expr>) -> AggregateExpr {
    AggregateExpr {
        function: AggregateFunction::Max,
        args: vec![expr.into()],
        alias: None,
    }
}

#[must_use]
pub fn avg(expr: impl Into<Expr>) -> AggregateExpr {
    AggregateExpr {
        function: AggregateFunction::Avg,
        args: vec![expr.into()],
        alias: None,
    }
}

impl Expr {
    #[must_use]
    pub fn alias(self, alias: impl Into<String>) -> Self {
        Self::Alias {
            expr: Box::new(self),
            alias: alias.into(),
        }
    }

    #[must_use]
    pub fn cast(self, data_type: DataType) -> Self {
        Self::Cast {
            expr: Box::new(self),
            data_type,
        }
    }

    #[must_use]
    pub fn eq(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::Eq, rhs)
    }

    #[must_use]
    pub fn not_eq(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::NotEq, rhs)
    }

    #[must_use]
    pub fn gt(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::Gt, rhs)
    }

    #[must_use]
    pub fn gt_eq(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::GtEq, rhs)
    }

    #[must_use]
    pub fn lt(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::Lt, rhs)
    }

    #[must_use]
    pub fn lt_eq(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::LtEq, rhs)
    }

    #[must_use]
    pub fn and(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::And, rhs)
    }

    #[must_use]
    pub fn or(self, rhs: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::Or, rhs)
    }

    #[must_use]
    pub fn is_null(self) -> Self {
        Self::Unary {
            op: UnaryOp::IsNull,
            expr: Box::new(self),
        }
    }

    #[must_use]
    pub fn is_not_null(self) -> Self {
        Self::Unary {
            op: UnaryOp::IsNotNull,
            expr: Box::new(self),
        }
    }

    #[must_use]
    pub fn contains(self, needle: impl Into<Expr>) -> Self {
        self.binary(BinaryOp::Contains, needle)
    }

    fn binary(self, op: BinaryOp, rhs: impl Into<Expr>) -> Self {
        Self::Binary {
            op,
            left: Box::new(self),
            right: Box::new(rhs.into()),
        }
    }
}

impl AggregateExpr {
    #[must_use]
    pub fn alias(self, alias: impl Into<String>) -> Self {
        Self {
            alias: Some(alias.into()),
            ..self
        }
    }
}

impl SortExpr {
    #[must_use]
    pub fn asc(expr: impl Into<Expr>) -> Self {
        Self {
            expr: expr.into(),
            ascending: true,
            nulls_first: false,
        }
    }

    #[must_use]
    pub fn desc(expr: impl Into<Expr>) -> Self {
        Self {
            expr: expr.into(),
            ascending: false,
            nulls_first: false,
        }
    }

    #[must_use]
    pub fn nulls_first(mut self) -> Self {
        self.nulls_first = true;
        self
    }

    #[must_use]
    pub fn nulls_last(mut self) -> Self {
        self.nulls_first = false;
        self
    }
}

impl From<Literal> for Expr {
    fn from(value: Literal) -> Self {
        lit(value)
    }
}

impl From<i64> for Expr {
    fn from(value: i64) -> Self {
        lit(value)
    }
}

impl From<i32> for Expr {
    fn from(value: i32) -> Self {
        lit(value)
    }
}

impl From<f64> for Expr {
    fn from(value: f64) -> Self {
        lit(value)
    }
}

impl From<f32> for Expr {
    fn from(value: f32) -> Self {
        lit(value)
    }
}

impl From<bool> for Expr {
    fn from(value: bool) -> Self {
        lit(value)
    }
}

impl From<&str> for Expr {
    fn from(value: &str) -> Self {
        lit(value)
    }
}

impl From<String> for Expr {
    fn from(value: String) -> Self {
        lit(value)
    }
}

impl From<&str> for Literal {
    fn from(value: &str) -> Self {
        Self::Utf8(value.to_string())
    }
}

impl From<String> for Literal {
    fn from(value: String) -> Self {
        Self::Utf8(value)
    }
}

impl From<i64> for Literal {
    fn from(value: i64) -> Self {
        Self::Int64(value)
    }
}

impl From<i32> for Literal {
    fn from(value: i32) -> Self {
        Self::Int64(i64::from(value))
    }
}

impl From<f64> for Literal {
    fn from(value: f64) -> Self {
        Self::Float64(value)
    }
}

impl From<f32> for Literal {
    fn from(value: f32) -> Self {
        Self::Float64(f64::from(value))
    }
}

impl From<bool> for Literal {
    fn from(value: bool) -> Self {
        Self::Boolean(value)
    }
}

impl Add for Expr {
    type Output = Expr;

    fn add(self, rhs: Expr) -> Self::Output {
        self.binary(BinaryOp::Add, rhs)
    }
}

impl Sub for Expr {
    type Output = Expr;

    fn sub(self, rhs: Expr) -> Self::Output {
        self.binary(BinaryOp::Subtract, rhs)
    }
}

impl Mul for Expr {
    type Output = Expr;

    fn mul(self, rhs: Expr) -> Self::Output {
        self.binary(BinaryOp::Multiply, rhs)
    }
}

impl Div for Expr {
    type Output = Expr;

    fn div(self, rhs: Expr) -> Self::Output {
        self.binary(BinaryOp::Divide, rhs)
    }
}

impl Not for Expr {
    type Output = Expr;

    fn not(self) -> Self {
        Self::Unary {
            op: UnaryOp::Not,
            expr: Box::new(self),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_conversions_use_expected_variants() {
        assert_eq!(Literal::from("error"), Literal::Utf8("error".to_string()));
        assert_eq!(
            Literal::from(String::from("line")),
            Literal::Utf8("line".to_string())
        );
        assert_eq!(Literal::from(42_i32), Literal::Int64(42));
        assert_eq!(Literal::from(42_i64), Literal::Int64(42));
        assert_eq!(Literal::from(1.5_f32), Literal::Float64(1.5));
        assert_eq!(Literal::from(1.5_f64), Literal::Float64(1.5));
        assert_eq!(Literal::from(true), Literal::Boolean(true));
    }

    #[test]
    fn expression_builders_create_compact_operator_nodes() {
        let expr = col("line")
            .contains(lit("ERROR"))
            .and(col("status").gt_eq(lit(500_i32)))
            .not();

        assert_eq!(
            expr,
            Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(Expr::Binary {
                        op: BinaryOp::Contains,
                        left: Box::new(Expr::Column("line".to_string())),
                        right: Box::new(Expr::Literal(Literal::Utf8("ERROR".to_string()))),
                    }),
                    right: Box::new(Expr::Binary {
                        op: BinaryOp::GtEq,
                        left: Box::new(Expr::Column("status".to_string())),
                        right: Box::new(Expr::Literal(Literal::Int64(500))),
                    }),
                }),
            }
        );
    }

    #[test]
    fn aliases_casts_arithmetic_and_aggregates_have_expected_shapes() {
        let projected = (col("bytes") + lit(10_i32))
            .cast(DataType::Float64)
            .alias("adjusted_bytes");
        let aggregate = count_if(col("line").contains(lit("ERROR"))).alias("errors");

        assert!(matches!(projected, Expr::Alias { .. }));
        assert_eq!(aggregate.function, AggregateFunction::CountIf);
        assert_eq!(aggregate.alias, Some("errors".to_string()));
    }

    #[test]
    fn scalar_types_convert_into_literal_expressions() {
        assert_eq!(Expr::from(42_i64), lit(42_i64));
        assert_eq!(Expr::from(42_i32), lit(42_i32));
        assert_eq!(Expr::from(1.5_f64), lit(1.5_f64));
        assert_eq!(Expr::from(1.5_f32), lit(1.5_f32));
        assert_eq!(Expr::from(true), lit(true));
        assert_eq!(Expr::from("abc"), lit("abc"));
        assert_eq!(Expr::from(String::from("abc")), lit("abc"));

        assert_eq!(col("x").eq(200), col("x").eq(lit(200_i32)));
        assert_eq!(col("x").eq(200_i64), col("x").eq(lit(200_i64)));
        assert_eq!(col("x").gt(1.5_f64), col("x").gt(lit(1.5_f64)));
        assert_eq!(col("x").contains("ERROR"), col("x").contains(lit("ERROR")));
    }

    #[test]
    fn datafusion_style_comparison_names_are_available() {
        assert_eq!(
            col("a").lt_eq(lit(10_i32)),
            col("a").binary(BinaryOp::LtEq, lit(10_i32))
        );
        assert_eq!(
            col("a").gt_eq(lit(10_i32)),
            col("a").binary(BinaryOp::GtEq, lit(10_i32))
        );
    }

    #[test]
    fn sort_expr_builders_default_to_nulls_last_and_toggle_null_order() {
        assert_eq!(
            asc(col("x")),
            SortExpr {
                expr: col("x"),
                ascending: true,
                nulls_first: false,
            }
        );
        assert_eq!(
            desc(col("x")),
            SortExpr {
                expr: col("x"),
                ascending: false,
                nulls_first: false,
            }
        );
        assert!(asc(col("x")).nulls_first().nulls_first);
        assert!(!desc(col("x")).nulls_first().nulls_last().nulls_first);
    }
}
