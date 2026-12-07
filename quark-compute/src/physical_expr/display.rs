use std::fmt;

use quark_plan::{DatePartUnit, ScalarFunction};

use super::{BinaryOp, PhysicalExpr, UnaryOp};

impl fmt::Display for PhysicalExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(column) => write!(f, "{column}"),
            Self::Literal(literal) => write!(f, "{literal}"),
            Self::Cast(cast) => write!(f, "CAST({} AS {})", cast.expr(), cast.cast_type()),
            Self::Unary(unary) => match unary.op() {
                UnaryOp::Not => write!(f, "NOT ({})", unary.arg()),
                UnaryOp::IsNull => write!(f, "({} IS NULL)", unary.arg()),
                UnaryOp::IsNotNull => write!(f, "({} IS NOT NULL)", unary.arg()),
            },
            Self::Binary(binary) if *binary.op() == BinaryOp::Contains => {
                write!(f, "contains({}, {})", binary.left(), binary.right())
            }
            // Parentheses preserve expression grouping without depending on
            // SQL precedence rules, particularly for subtraction and division.
            PhysicalExpr::Binary(binary) => {
                write!(f, "({} {} {})", binary.left(), binary.op(), binary.right())
            }
            Self::ScalarFunction(func) => {
                let name = match func.func() {
                    ScalarFunction::ToTimestampSeconds => "to_timestamp_seconds".to_string(),
                    ScalarFunction::DatePart(unit) => {
                        format!("date_part({})", fmt_date_part_unit(unit))
                    }
                    ScalarFunction::DateTrunc(unit) => {
                        format!("date_trunc({})", fmt_date_part_unit(unit))
                    }
                    ScalarFunction::OctetLength => "octet_length".to_string(),
                    ScalarFunction::RegexpReplace => "regexp_replace".to_string(),
                };
                write!(f, "{name}(")?;
                for (index, arg) in func.args().iter().enumerate() {
                    if index != 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{arg}")?;
                }
                f.write_str(")")
            }
            Self::Case(case) => write!(
                f,
                "CASE WHEN {} THEN {} ELSE {} END",
                case.condition(),
                case.then_expr(),
                case.else_expr()
            ),
        }
    }
}

fn fmt_date_part_unit(unit: DatePartUnit) -> &'static str {
    match unit {
        DatePartUnit::Year => "year",
        DatePartUnit::Month => "month",
        DatePartUnit::Day => "day",
        DatePartUnit::Hour => "hour",
        DatePartUnit::Minute => "minute",
        DatePartUnit::Second => "second",
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Eq => "=",
            Self::NotEq => "!=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Contains => "contains",
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
        })
    }
}

/// Keep ordinary names readable while escaping names that could introduce
/// extra lines or be confused with expression syntax.
pub(crate) fn fmt_identifier(name: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut chars = name.chars();
    if chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_')
    {
        f.write_str(name)
    } else {
        write!(f, "{name:?}")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::columnar_value::ScalarValue;
    use crate::physical_expr::{binary::Binary, column::Column, literal::Literal, unary::Unary};

    #[test]
    fn display_preserves_right_nested_arithmetic() {
        let expr = PhysicalExpr::Binary(Binary::new(
            BinaryOp::Subtract,
            Arc::new(PhysicalExpr::Column(Column::new("a", 0))),
            Arc::new(PhysicalExpr::Binary(Binary::new(
                BinaryOp::Subtract,
                Arc::new(PhysicalExpr::Column(Column::new("b", 1))),
                Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
                    Some(1),
                )))),
            ))),
        ));

        assert_eq!(expr.to_string(), "(a@0 - (b@1 - 1))");
    }

    #[test]
    fn display_keeps_predicates_with_escaped_text_on_one_line() {
        let expr = PhysicalExpr::Unary(Unary::new(
            UnaryOp::Not,
            Arc::new(PhysicalExpr::Binary(Binary::new(
                BinaryOp::Contains,
                Arc::new(PhysicalExpr::Column(Column::new("line\nname", 0))),
                Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Utf8(
                    Some("a\n\"b".to_owned()),
                )))),
            ))),
        ));

        assert_eq!(
            expr.to_string(),
            r#"NOT (contains("line\nname"@0, "a\n\"b"))"#,
        );
    }
}
