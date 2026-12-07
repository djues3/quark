use std::{collections::HashSet, sync::Arc};

use arrow::datatypes::DataType;
use quark_plan::Expr;

use crate::physical_expr::{
    BinaryOp, PhysicalExpr, PhysicalExpression, UnaryOp, binary::Binary, case::Case, cast::Cast,
    column::Column, literal::Literal, scalar_function::ScalarFunc, unary::Unary,
};
use crate::{
    Result,
    columnar_value::ScalarValue,
    error::ComputeError,
    schema::{Schema, TIMESTAMP_DATA_TYPE},
};

pub(super) fn plan_error(message: impl Into<String>) -> ComputeError {
    ComputeError::PlanError(message.into())
}

pub(super) fn validate_schema(schema: &Schema) -> Result<()> {
    let mut names = HashSet::new();
    for field in schema.fields() {
        if !names.insert(field.name()) {
            return Err(plan_error(format!("Duplicate field {}", field.name())));
        }
        if !matches!(
            field.data_type(),
            DataType::Int64 | DataType::Float64 | DataType::Utf8 | DataType::Boolean
        ) && *field.data_type() != TIMESTAMP_DATA_TYPE
        {
            return Err(plan_error(format!(
                "Unsupported raw type {:?}",
                field.data_type()
            )));
        }
    }
    Ok(())
}

/// Resolves names and inserts coercions without evaluating or opening input.
/// Casts retain the existing v2 Arrow semantics: unparseable values become null.
/// Integer division remains integer division; lowering does not change kernels.
pub fn lower_physical_expr(expr: Expr, schema: Schema) -> Result<PhysicalExpr> {
    validate_schema(&schema)?;
    lower_expr(&expr, &schema)
}

pub(super) fn output_name(expr: &Expr) -> Result<String> {
    match expr {
        Expr::Column(name) | Expr::Alias { alias: name, .. } => Ok(name.clone()),
        _ => Err(plan_error("Computed outputs require an alias")),
    }
}

pub(super) fn named_expr(expr: &Expr, schema: &Schema) -> Result<(Arc<PhysicalExpr>, String)> {
    Ok((Arc::new(lower_expr(expr, schema)?), output_name(expr)?))
}

pub(super) fn lower_expr(expr: &Expr, schema: &Schema) -> Result<PhysicalExpr> {
    Ok(match expr {
        Expr::Column(name) => {
            let index = schema
                .index_of(name)
                .map_err(|_| plan_error(format!("Unknown column {name}")))?;
            PhysicalExpr::Column(Column::new(name, index))
        }
        Expr::Literal(value) => PhysicalExpr::Literal(Literal::new(match value {
            quark_plan::Literal::Null => ScalarValue::Utf8(None),
            quark_plan::Literal::Utf8(v) => ScalarValue::Utf8(Some(v.clone())),
            quark_plan::Literal::Int64(v) => ScalarValue::Int64(Some(*v)),
            quark_plan::Literal::Float64(v) => ScalarValue::Float64(Some(*v)),
            quark_plan::Literal::Boolean(v) => ScalarValue::Boolean(Some(*v)),
            quark_plan::Literal::Timestamp(v) => ScalarValue::Timestamp(Some(*v)),
        })),
        Expr::Alias { expr, .. } => lower_expr(expr, schema)?,
        Expr::Cast { expr, data_type } => {
            let child = Arc::new(lower_expr(expr, schema)?);
            let target = match data_type {
                quark_plan::DataType::Int64 => DataType::Int64,
                quark_plan::DataType::Float64 => DataType::Float64,
                quark_plan::DataType::Utf8 => DataType::Utf8,
                quark_plan::DataType::Boolean => DataType::Boolean,
                quark_plan::DataType::Timestamp => TIMESTAMP_DATA_TYPE,
            };
            if !arrow::compute::can_cast_types(&child.data_type(schema)?, &target) {
                return Err(plan_error("Unsupported cast"));
            }
            PhysicalExpr::Cast(Cast::new(child, target))
        }
        Expr::Unary { op, expr } => {
            let child = Arc::new(lower_expr(expr, schema)?);
            let op = match op {
                quark_plan::UnaryOp::Not => {
                    if child.data_type(schema)? != DataType::Boolean {
                        return Err(plan_error("NOT requires Boolean"));
                    }
                    UnaryOp::Not
                }
                quark_plan::UnaryOp::IsNull => UnaryOp::IsNull,
                quark_plan::UnaryOp::IsNotNull => UnaryOp::IsNotNull,
            };
            PhysicalExpr::Unary(Unary::new(op, child))
        }
        Expr::Binary { op, left, right } => {
            let mut left = Arc::new(lower_expr(left, schema)?);
            let mut right = Arc::new(lower_expr(right, schema)?);
            let lt = left.data_type(schema)?;
            let rt = right.data_type(schema)?;
            use quark_plan::BinaryOp as L;
            let numeric = |t: &DataType| matches!(t, DataType::Int64 | DataType::Float64);
            let comparison = matches!(op, L::Eq | L::NotEq | L::Gt | L::GtEq | L::Lt | L::LtEq);
            let target = match op {
                L::And | L::Or if lt == DataType::Boolean && rt == DataType::Boolean => {
                    DataType::Boolean
                }
                L::Contains if lt == DataType::Utf8 && rt == DataType::Utf8 => DataType::Utf8,
                _ if comparison && lt == rt => lt.clone(),
                _ if ((comparison
                    || matches!(op, L::Add | L::Subtract | L::Multiply | L::Divide))
                    && numeric(&lt)
                    && numeric(&rt))
                    || (comparison
                        && ((numeric(&lt) && rt == DataType::Utf8)
                            || (lt == DataType::Utf8 && numeric(&rt)))) =>
                {
                    if lt == DataType::Float64 || rt == DataType::Float64 {
                        DataType::Float64
                    } else {
                        DataType::Int64
                    }
                }
                _ if comparison
                    && ((lt == TIMESTAMP_DATA_TYPE && rt == DataType::Utf8)
                        || (lt == DataType::Utf8 && rt == TIMESTAMP_DATA_TYPE)) =>
                {
                    TIMESTAMP_DATA_TYPE
                }
                _ => {
                    return Err(plan_error(format!(
                        "Invalid {op:?} operands {lt:?}, {rt:?}"
                    )));
                }
            };
            if lt != target {
                left = Arc::new(PhysicalExpr::Cast(Cast::new(left, target.clone())));
            }
            if rt != target {
                right = Arc::new(PhysicalExpr::Cast(Cast::new(right, target)));
            }
            let op = match op {
                L::Eq => BinaryOp::Eq,
                L::NotEq => BinaryOp::NotEq,
                L::Gt => BinaryOp::Gt,
                L::GtEq => BinaryOp::GtEq,
                L::Lt => BinaryOp::Lt,
                L::LtEq => BinaryOp::LtEq,
                L::And => BinaryOp::And,
                L::Or => BinaryOp::Or,
                L::Contains => BinaryOp::Contains,
                L::Add => BinaryOp::Add,
                L::Subtract => BinaryOp::Subtract,
                L::Multiply => BinaryOp::Multiply,
                L::Divide => BinaryOp::Divide,
            };
            PhysicalExpr::Binary(Binary::new(op, left, right))
        }
        Expr::ScalarFunction { func, args } => {
            let lowered_args = args
                .iter()
                .map(|arg| Ok(Arc::new(lower_expr(arg, schema)?)))
                .collect::<Result<Vec<_>>>()?;
            let func_expr = ScalarFunc::new(*func, lowered_args);
            func_expr.data_type(schema)?;
            PhysicalExpr::ScalarFunction(func_expr)
        }
        Expr::Case {
            condition,
            then_expr,
            else_expr,
        } => {
            let cond = Arc::new(lower_expr(condition, schema)?);
            if cond.data_type(schema)? != DataType::Boolean {
                return Err(plan_error("CASE WHEN condition requires Boolean"));
            }
            let then_is_null =
                matches!(then_expr.as_ref(), Expr::Literal(quark_plan::Literal::Null));
            let else_is_null =
                matches!(else_expr.as_ref(), Expr::Literal(quark_plan::Literal::Null));
            let mut then_phys = Arc::new(lower_expr(then_expr, schema)?);
            let mut else_phys = Arc::new(lower_expr(else_expr, schema)?);
            let tt = then_phys.data_type(schema)?;
            let et = else_phys.data_type(schema)?;
            let target = if then_is_null && !else_is_null {
                et.clone()
            } else if (else_is_null && !then_is_null) || tt == et {
                tt.clone()
            } else if matches!(tt, DataType::Int64 | DataType::Float64)
                && matches!(et, DataType::Int64 | DataType::Float64)
            {
                DataType::Float64
            } else {
                return Err(plan_error(format!(
                    "Incompatible CASE branch types {tt:?} and {et:?}"
                )));
            };
            if tt != target {
                then_phys = Arc::new(PhysicalExpr::Cast(Cast::new(then_phys, target.clone())));
            }
            if et != target {
                else_phys = Arc::new(PhysicalExpr::Cast(Cast::new(else_phys, target)));
            }
            PhysicalExpr::Case(Case::new(cond, then_phys, else_phys))
        }
    })
}
