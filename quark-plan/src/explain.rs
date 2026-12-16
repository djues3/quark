//! Read-only [`fmt::Display`] implementations for logical plans and expressions.
use std::fmt;

use crate::{
    AggregateExpr, AggregateFunction, BinaryOp, DatePartUnit, Expr, Literal, LogicalPlan,
    ScalarFunction, SortExpr, UnaryOp,
};

/// Formats a column or alias identifier cleanly while escaping names that
/// could introduce extra lines or be confused with expression syntax.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ident<'a>(pub &'a str);

impl fmt::Display for Ident<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut chars = self.0.chars();
        if chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
            && chars.all(|c| c.is_alphanumeric() || c == '_')
        {
            f.write_str(self.0)
        } else {
            write!(f, "{:?}", self.0)
        }
    }
}

fn fmt_joined<T: fmt::Display>(items: &[T], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for (index, item) in items.iter().enumerate() {
        if index != 0 {
            f.write_str(", ")?;
        }
        write!(f, "{item}")?;
    }
    Ok(())
}

/// Comma-separated logical expressions, also used to label hash exchanges.
#[must_use]
pub fn keys(exprs: &[Expr]) -> String {
    fmt::from_fn(|f| fmt_joined(exprs, f)).to_string()
}

impl fmt::Display for DatePartUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Year => "year",
            Self::Month => "month",
            Self::Day => "day",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
        })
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

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Utf8(s) => write!(f, "{s:?}"),
            Self::Int64(n) => write!(f, "{n}"),
            Self::Float64(n) => write!(f, "{n:?}"),
            Self::Boolean(b) => write!(f, "{b}"),
            Self::Timestamp(us) => write!(f, "TIMESTAMP({us}us)"),
        }
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(name) => write!(f, "{}", Ident(name)),
            Self::Literal(literal) => write!(f, "{literal}"),
            Self::Alias { expr, alias } => write!(f, "{expr} AS {}", Ident(alias)),
            Self::Cast { expr, data_type } => write!(f, "CAST({expr} AS {data_type:?})"),
            Self::Unary { op, expr } => match op {
                UnaryOp::Not => write!(f, "NOT ({expr})"),
                UnaryOp::IsNull => write!(f, "({expr} IS NULL)"),
                UnaryOp::IsNotNull => write!(f, "({expr} IS NOT NULL)"),
            },
            Self::Binary {
                op: BinaryOp::Contains,
                left,
                right,
            } => write!(f, "contains({left}, {right})"),
            Self::Binary { op, left, right } => write!(f, "({left} {op} {right})"),
            Self::ScalarFunction { func, args } => {
                match func {
                    ScalarFunction::DatePart(unit) => {
                        write!(f, "date_part('{unit}', ")?;
                    }
                    ScalarFunction::DateTrunc(unit) => {
                        write!(f, "date_trunc('{unit}', ")?;
                    }
                    ScalarFunction::OctetLength => f.write_str("octet_length(")?,
                    ScalarFunction::RegexpReplace => f.write_str("regexp_replace(")?,
                    ScalarFunction::ToTimestampSeconds => f.write_str("to_timestamp_seconds(")?,
                }
                fmt_joined(args, f)?;
                f.write_str(")")
            }
            Self::Case {
                condition,
                then_expr,
                else_expr,
            } => write!(
                f,
                "CASE WHEN {condition} THEN {then_expr} ELSE {else_expr} END"
            ),
        }
    }
}

impl fmt::Display for AggregateFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Count => "COUNT",
            Self::CountIf => "COUNT_IF",
            Self::Sum => "SUM",
            Self::Min => "MIN",
            Self::Max => "MAX",
            Self::Avg => "AVG",
            Self::Median => "MEDIAN",
        })
    }
}

impl fmt::Display for AggregateExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(", self.function)?;
        if self.args.is_empty() {
            f.write_str("*")?;
        } else {
            fmt_joined(&self.args, f)?;
        }
        f.write_str(")")?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {}", Ident(alias))?;
        }
        Ok(())
    }
}

impl fmt::Display for SortExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let direction = if self.ascending { "ASC" } else { "DESC" };
        let nulls = if self.nulls_first { "FIRST" } else { "LAST" };
        write!(f, "{} {direction} NULLS {nulls}", self.expr)
    }
}

impl fmt::Display for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut plan = self;
        let mut depth = 0usize;
        loop {
            if depth != 0 {
                f.write_str("\n")?;
            }
            write!(f, "{:indent$}", "", indent = depth * 2)?;
            let child = match plan {
                Self::TextFile { path } => {
                    write!(f, "TextScan: path={path:?}")?;
                    None
                }
                Self::Csv { path, .. } => {
                    write!(f, "CsvScan: path={path:?}")?;
                    None
                }
                Self::JsonLines { path, .. } => {
                    write!(f, "JsonLinesScan: path={path:?}")?;
                    None
                }
                Self::Parquet { path, .. } => {
                    write!(f, "ParquetScan: path={path:?}")?;
                    None
                }
                Self::Lines { input } => {
                    f.write_str("Lines")?;
                    Some(input)
                }
                Self::Filter { input, predicate } => {
                    write!(f, "Filter: {predicate}")?;
                    Some(input)
                }
                Self::Project { input, exprs } => {
                    f.write_str("Project: [")?;
                    fmt_joined(exprs, f)?;
                    f.write_str("]")?;
                    Some(input)
                }
                Self::WithColumn { input, name, expr } => {
                    write!(f, "WithColumn: {expr} AS {}", Ident(name))?;
                    Some(input)
                }
                Self::Aggregate {
                    input,
                    group_exprs,
                    aggr_exprs,
                } => {
                    f.write_str("Aggregate: group=[")?;
                    fmt_joined(group_exprs, f)?;
                    f.write_str("], aggregates=[")?;
                    fmt_joined(aggr_exprs, f)?;
                    f.write_str("]")?;
                    Some(input)
                }
                Self::Sort { input, exprs } => {
                    f.write_str("Sort: [")?;
                    fmt_joined(exprs, f)?;
                    f.write_str("]")?;
                    Some(input)
                }
                Self::Limit {
                    input,
                    limit,
                    offset,
                } => {
                    write!(f, "Limit: limit={limit}, offset={offset}")?;
                    Some(input)
                }
            };
            let Some(child) = child else { break };
            plan = child;
            depth += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DataType, Field, Schema, col, count, desc};

    fn schema() -> Schema {
        Schema::new([
            Field::new("x", DataType::Int64, false),
            Field::new("unused", DataType::Utf8, true),
        ])
        .unwrap()
    }

    #[test]
    fn logical_tree_preserves_grouping_order_and_aliases() {
        let plan = LogicalPlan::Limit {
            limit: 3,
            offset: 1,
            input: Box::new(LogicalPlan::Sort {
                exprs: vec![desc(col("n"))],
                input: Box::new(LogicalPlan::Aggregate {
                    group_exprs: vec![col("x")],
                    aggr_exprs: vec![count().alias("n")],
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/events.parquet".into(),
                        schema: schema(),
                    }),
                }),
            }),
        };
        assert_eq!(
            plan.to_string(),
            concat!(
                "Limit: limit=3, offset=1\n",
                "  Sort: [n DESC NULLS LAST]\n",
                "    Aggregate: group=[x], aggregates=[COUNT(*) AS n]\n",
                "      ParquetScan: path=\"/events.parquet\"",
            )
        );
        assert_eq!(keys(&[col("x\ny").eq("a\nb")]), r#"("x\ny" = "a\nb")"#);
        assert_eq!(Ident("plain_1").to_string(), "plain_1");
        assert_eq!(Ident("line\nname").to_string(), r#""line\nname""#);
    }
}
