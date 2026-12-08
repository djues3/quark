use quark_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, DataType, DatePartUnit, Expr, Literal,
    ScalarFunction, Schema, UnaryOp,
};
use sqlparser::ast::{
    self as sql, BinaryOperator, CaseWhen, DataType as SqlDataType, DateTimeField,
    DuplicateTreatment, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, UnaryOperator, Value,
};

use crate::error::{Result, SqlError};

/// Resolves SQL column identifiers against an input [`Schema`], supporting exact
/// matches first, case-insensitive fallback, and optional table-name qualifiers.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ColumnResolver<'a> {
    pub schema: &'a Schema,
    pub qualifiers: &'a [String],
}

impl<'a> ColumnResolver<'a> {
    pub(crate) fn resolve_ident(&self, ident: &str) -> Result<String> {
        if let Some(field) = self.schema.field(ident) {
            return Ok(field.name.clone());
        }
        let mut matches = self
            .schema
            .fields()
            .iter()
            .filter(|field| field.name.eq_ignore_ascii_case(ident));
        match (matches.next(), matches.next()) {
            (Some(field), None) => Ok(field.name.clone()),
            (Some(_), Some(_)) => Err(SqlError::AmbiguousColumn(ident.to_string())),
            (None, _) => Err(SqlError::UnknownColumn(ident.to_string())),
        }
    }

    pub(crate) fn resolve_compound_ident(&self, idents: &[Ident]) -> Result<String> {
        match idents {
            [single] => self.resolve_ident(&single.value),
            [table, col] => {
                let qualifier = table.value.to_ascii_lowercase();
                if !self.qualifiers.is_empty() && !self.qualifiers.contains(&qualifier) {
                    return Err(SqlError::UnknownTable(table.value.clone()));
                }
                self.resolve_ident(&col.value)
            }
            _ => Err(SqlError::Unsupported(format!(
                "multi-part identifier `{}`",
                idents
                    .iter()
                    .map(|i| i.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            ))),
        }
    }
}

/// Returns the lowercase last component of a SQL function/object name.
pub(crate) fn object_name_lowercase(name: &ObjectName) -> Result<String> {
    if name.0.len() != 1 {
        return Err(SqlError::Unsupported(format!("qualified name `{name}`")));
    }
    Ok(name.0[0]
        .as_ident()
        .ok_or_else(|| SqlError::Unsupported(format!("non-identifier name `{name}`")))?
        .value
        .to_ascii_lowercase())
}

/// Returns `true` if `name` is one of Quark's supported aggregate functions.
pub(crate) fn is_aggregate_function_name(lower_name: &str) -> bool {
    matches!(
        lower_name,
        "count" | "count_if" | "sum" | "avg" | "min" | "max" | "median"
    )
}

/// Returns `true` if the SQL expression tree contains any aggregate function call.
pub(crate) fn contains_aggregate(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Function(func) => {
            if object_name_lowercase(&func.name).is_ok_and(|name| is_aggregate_function_name(&name))
            {
                return true;
            }
            if let FunctionArguments::List(list) = &func.args {
                for arg in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                        && contains_aggregate(e)
                    {
                        return true;
                    }
                }
            }
            func.filter.as_deref().is_some_and(contains_aggregate)
        }
        SqlExpr::Nested(inner)
        | SqlExpr::UnaryOp { expr: inner, .. }
        | SqlExpr::IsNull(inner)
        | SqlExpr::IsNotNull(inner)
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::Extract { expr: inner, .. }
        | SqlExpr::AtTimeZone {
            timestamp: inner, ..
        } => contains_aggregate(inner),
        SqlExpr::BinaryOp { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => contains_aggregate(expr) || contains_aggregate(low) || contains_aggregate(high),
        SqlExpr::InList { expr, list, .. } => {
            contains_aggregate(expr) || list.iter().any(contains_aggregate)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            contains_aggregate(expr) || contains_aggregate(pattern)
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(contains_aggregate)
                || conditions.iter().any(|CaseWhen { condition, result }| {
                    contains_aggregate(condition) || contains_aggregate(result)
                })
                || else_result.as_deref().is_some_and(contains_aggregate)
        }
        _ => false,
    }
}

/// Lowers a scalar SQL expression (containing no aggregates) into a [`quark_plan::Expr`].
pub(crate) fn lower_scalar_expr(expr: &SqlExpr, resolver: &ColumnResolver<'_>) -> Result<Expr> {
    match expr {
        SqlExpr::Identifier(ident) => Ok(Expr::Column(resolver.resolve_ident(&ident.value)?)),
        SqlExpr::CompoundIdentifier(idents) => {
            Ok(Expr::Column(resolver.resolve_compound_ident(idents)?))
        }
        SqlExpr::Value(val) => lower_value(&val.value),
        SqlExpr::TypedString(ts) => lower_typed_string(&ts.data_type, &ts.value.value),
        SqlExpr::Nested(inner) => lower_scalar_expr(inner, resolver),
        SqlExpr::UnaryOp { op, expr } => lower_unary_op(*op, expr, resolver),
        SqlExpr::IsNull(inner) => Ok(Expr::Unary {
            op: UnaryOp::IsNull,
            expr: Box::new(lower_scalar_expr(inner, resolver)?),
        }),
        SqlExpr::IsNotNull(inner) => Ok(Expr::Unary {
            op: UnaryOp::IsNotNull,
            expr: Box::new(lower_scalar_expr(inner, resolver)?),
        }),
        SqlExpr::BinaryOp { left, op, right } => lower_binary_op(left, op, right, resolver),
        SqlExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let e = lower_scalar_expr(expr, resolver)?;
            let lo = lower_scalar_expr(low, resolver)?;
            let hi = lower_scalar_expr(high, resolver)?;
            if *negated {
                Ok(e.clone().lt(lo).or(e.gt(hi)))
            } else {
                Ok(e.clone().gt_eq(lo).and(e.lt_eq(hi)))
            }
        }
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => {
            if list.is_empty() {
                return Ok(Expr::Literal(Literal::Boolean(*negated)));
            }
            let lhs = lower_scalar_expr(expr, resolver)?;
            let mut combined: Option<Expr> = None;
            for item in list {
                let rhs = lower_scalar_expr(item, resolver)?;
                let cmp = if *negated {
                    lhs.clone().not_eq(rhs)
                } else {
                    lhs.clone().eq(rhs)
                };
                combined = Some(match combined {
                    None => cmp,
                    Some(acc) => {
                        if *negated {
                            acc.and(cmp)
                        } else {
                            acc.or(cmp)
                        }
                    }
                });
            }
            Ok(combined.expect("list checked non-empty"))
        }
        SqlExpr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            if *any {
                return Err(SqlError::Unsupported("LIKE ANY is not supported".into()));
            }
            lower_like(expr, pattern, *negated, escape_char.as_deref(), resolver)
        }
        SqlExpr::Cast {
            expr, data_type, ..
        } => Ok(Expr::Cast {
            expr: Box::new(lower_scalar_expr(expr, resolver)?),
            data_type: map_sql_data_type(data_type)?,
        }),
        SqlExpr::Extract { field, expr, .. } => {
            let unit = map_datetime_field(field)?;
            let inner = lower_scalar_expr(expr, resolver)?;
            Ok(Expr::ScalarFunction {
                func: ScalarFunction::DatePart(unit),
                args: vec![inner],
            })
        }
        SqlExpr::AtTimeZone {
            timestamp,
            time_zone,
        } => {
            let tz = extract_string_literal(time_zone)?;
            if tz.eq_ignore_ascii_case("utc") {
                lower_scalar_expr(timestamp, resolver)
            } else {
                Err(SqlError::Unsupported(format!(
                    "AT TIME ZONE '{tz}' is not supported (only UTC)"
                )))
            }
        }
        SqlExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => lower_case(
            operand.as_deref(),
            conditions,
            else_result.as_deref(),
            resolver,
        ),
        SqlExpr::Function(func) => lower_scalar_function(func, resolver),
        other => Err(SqlError::Unsupported(format!("SQL expression `{other}`"))),
    }
}

/// Lowers an aggregate SQL function call (e.g. `COUNT(*)`, `SUM(x)`, `COUNT(*) FILTER (WHERE ...)`).
pub(crate) fn lower_aggregate_function(
    func: &sql::Function,
    resolver: &ColumnResolver<'_>,
) -> Result<AggregateExpr> {
    if func.over.is_some() {
        return Err(SqlError::Unsupported(
            "window functions (OVER ...) are not supported".into(),
        ));
    }
    if !func.within_group.is_empty() {
        return Err(SqlError::Unsupported(
            "WITHIN GROUP is not supported".into(),
        ));
    }
    let name = object_name_lowercase(&func.name)?;
    let FunctionArguments::List(arg_list) = &func.args else {
        return Err(SqlError::Unsupported(format!(
            "unsupported aggregate arguments for `{func}`"
        )));
    };
    if matches!(
        arg_list.duplicate_treatment,
        Some(DuplicateTreatment::Distinct)
    ) {
        return Err(SqlError::Unsupported(format!(
            "{}(DISTINCT ...) is not yet supported",
            name.to_ascii_uppercase()
        )));
    }
    if !arg_list.clauses.is_empty() {
        return Err(SqlError::Unsupported(format!(
            "aggregate function clauses are not supported in `{func}`"
        )));
    }

    if let Some(filter_expr) = &func.filter {
        if name != "count" {
            return Err(SqlError::Unsupported(format!(
                "FILTER (WHERE ...) is only supported on COUNT(*), not `{name}`"
            )));
        }
        let is_star = arg_list.args.len() == 1
            && matches!(
                &arg_list.args[0],
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard)
            );
        if !is_star {
            return Err(SqlError::Unsupported(
                "FILTER (WHERE ...) is only supported on COUNT(*)".into(),
            ));
        }
        let predicate = lower_scalar_expr(filter_expr, resolver)?;
        return Ok(AggregateExpr {
            function: AggregateFunction::CountIf,
            args: vec![predicate],
            alias: None,
        });
    }

    match name.as_str() {
        "count" => {
            if arg_list.args.len() != 1 {
                return Err(SqlError::InvalidQuery(
                    "COUNT expects exactly one argument (or `*`)".into(),
                ));
            }
            match &arg_list.args[0] {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => Ok(AggregateExpr {
                    function: AggregateFunction::Count,
                    args: Vec::new(),
                    alias: None,
                }),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                    // COUNT(1) / COUNT(*) count rows; COUNT(col) counts non-null values.
                    if matches!(e, SqlExpr::Value(v) if matches!(v.value, Value::Number(_, _))) {
                        Ok(AggregateExpr {
                            function: AggregateFunction::Count,
                            args: Vec::new(),
                            alias: None,
                        })
                    } else {
                        Ok(AggregateExpr {
                            function: AggregateFunction::Count,
                            args: vec![lower_scalar_expr(e, resolver)?],
                            alias: None,
                        })
                    }
                }
                other => Err(SqlError::Unsupported(format!(
                    "unsupported COUNT argument `{other}`"
                ))),
            }
        }
        "count_if" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, "COUNT_IF")?;
            Ok(AggregateExpr {
                function: AggregateFunction::CountIf,
                args: vec![lower_scalar_expr(arg, resolver)?],
                alias: None,
            })
        }
        "sum" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, "SUM")?;
            Ok(AggregateExpr {
                function: AggregateFunction::Sum,
                args: vec![lower_scalar_expr(arg, resolver)?],
                alias: None,
            })
        }
        "avg" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, "AVG")?;
            Ok(AggregateExpr {
                function: AggregateFunction::Avg,
                args: vec![lower_scalar_expr(arg, resolver)?],
                alias: None,
            })
        }
        "min" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, "MIN")?;
            Ok(AggregateExpr {
                function: AggregateFunction::Min,
                args: vec![lower_scalar_expr(arg, resolver)?],
                alias: None,
            })
        }
        "max" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, "MAX")?;
            Ok(AggregateExpr {
                function: AggregateFunction::Max,
                args: vec![lower_scalar_expr(arg, resolver)?],
                alias: None,
            })
        }
        "median" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, "MEDIAN")?;
            Ok(AggregateExpr {
                function: AggregateFunction::Median,
                args: vec![lower_scalar_expr(arg, resolver)?],
                alias: None,
            })
        }
        _ => Err(SqlError::Unsupported(format!(
            "unsupported aggregate function `{name}`"
        ))),
    }
}

fn lower_value(value: &Value) -> Result<Expr> {
    match value {
        Value::Number(raw, _) => {
            if let Ok(i) = raw.parse::<i64>() {
                Ok(Expr::Literal(Literal::Int64(i)))
            } else if let Ok(f) = raw.parse::<f64>() {
                Ok(Expr::Literal(Literal::Float64(f)))
            } else {
                Err(SqlError::InvalidQuery(format!(
                    "invalid numeric literal `{raw}`"
                )))
            }
        }
        Value::SingleQuotedString(s)
        | Value::DoubleQuotedString(s)
        | Value::EscapedStringLiteral(s) => Ok(Expr::Literal(Literal::Utf8(s.clone()))),
        Value::Boolean(b) => Ok(Expr::Literal(Literal::Boolean(*b))),
        Value::Null => Ok(Expr::Literal(Literal::Null)),
        other => Err(SqlError::Unsupported(format!("SQL literal `{other}`"))),
    }
}

fn lower_typed_string(data_type: &SqlDataType, value: &Value) -> Result<Expr> {
    let raw = match value {
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
        other => {
            return Err(SqlError::Unsupported(format!(
                "typed literal `{data_type} {other}`"
            )));
        }
    };
    match data_type {
        SqlDataType::Date => Ok(Expr::Literal(Literal::Utf8(raw))),
        SqlDataType::Timestamp(_, _) | SqlDataType::Datetime(_) => Ok(Expr::Cast {
            expr: Box::new(Expr::Literal(Literal::Utf8(raw))),
            data_type: DataType::Timestamp,
        }),
        other => Ok(Expr::Cast {
            expr: Box::new(Expr::Literal(Literal::Utf8(raw))),
            data_type: map_sql_data_type(other)?,
        }),
    }
}

fn lower_unary_op(
    op: UnaryOperator,
    expr: &SqlExpr,
    resolver: &ColumnResolver<'_>,
) -> Result<Expr> {
    match op {
        UnaryOperator::Not => Ok(Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(lower_scalar_expr(expr, resolver)?),
        }),
        UnaryOperator::Plus => lower_scalar_expr(expr, resolver),
        UnaryOperator::Minus => {
            // Fold negative numeric literals directly so zone-map pruning sees Literal::Int64(-1).
            if let SqlExpr::Value(val) = expr
                && let Value::Number(raw, _) = &val.value
            {
                let neg = format!("-{raw}");
                if let Ok(i) = neg.parse::<i64>() {
                    return Ok(Expr::Literal(Literal::Int64(i)));
                }
                if let Ok(f) = neg.parse::<f64>() {
                    return Ok(Expr::Literal(Literal::Float64(f)));
                }
            }
            Ok(Expr::Binary {
                op: BinaryOp::Subtract,
                left: Box::new(Expr::Literal(Literal::Int64(0))),
                right: Box::new(lower_scalar_expr(expr, resolver)?),
            })
        }
        other => Err(SqlError::Unsupported(format!("unary operator `{other}`"))),
    }
}

fn lower_binary_op(
    left: &SqlExpr,
    op: &BinaryOperator,
    right: &SqlExpr,
    resolver: &ColumnResolver<'_>,
) -> Result<Expr> {
    let quark_op = match op {
        BinaryOperator::Eq => BinaryOp::Eq,
        BinaryOperator::NotEq => BinaryOp::NotEq,
        BinaryOperator::Gt => BinaryOp::Gt,
        BinaryOperator::GtEq => BinaryOp::GtEq,
        BinaryOperator::Lt => BinaryOp::Lt,
        BinaryOperator::LtEq => BinaryOp::LtEq,
        BinaryOperator::And => BinaryOp::And,
        BinaryOperator::Or => BinaryOp::Or,
        BinaryOperator::Plus => BinaryOp::Add,
        BinaryOperator::Minus => BinaryOp::Subtract,
        BinaryOperator::Multiply => BinaryOp::Multiply,
        BinaryOperator::Divide => BinaryOp::Divide,
        other => {
            return Err(SqlError::Unsupported(format!("binary operator `{other}`")));
        }
    };
    Ok(Expr::Binary {
        op: quark_op,
        left: Box::new(lower_scalar_expr(left, resolver)?),
        right: Box::new(lower_scalar_expr(right, resolver)?),
    })
}

fn lower_like(
    expr: &SqlExpr,
    pattern: &SqlExpr,
    negated: bool,
    escape_char: Option<&SqlExpr>,
    resolver: &ColumnResolver<'_>,
) -> Result<Expr> {
    if escape_char.is_some() {
        return Err(SqlError::Unsupported(
            "LIKE ... ESCAPE is not supported".into(),
        ));
    }
    let pat = extract_string_literal(pattern)?;
    let lhs = lower_scalar_expr(expr, resolver)?;

    let inner = if pat == "%" || pat == "%%" {
        lhs.is_not_null()
    } else if let Some(mid) = pat.strip_prefix('%').and_then(|s| s.strip_suffix('%')) {
        if mid.contains('%') || mid.contains('_') {
            return Err(SqlError::Unsupported(format!(
                "LIKE pattern `{pat}` (only exact match or `%substring%` without inner wildcards is supported)"
            )));
        }
        lhs.contains(mid)
    } else if !pat.contains('%') && !pat.contains('_') {
        lhs.eq(pat)
    } else {
        return Err(SqlError::Unsupported(format!(
            "LIKE pattern `{pat}` (only exact match or `%substring%` is supported)"
        )));
    };

    if negated {
        Ok(Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(inner),
        })
    } else {
        Ok(inner)
    }
}

fn lower_case(
    operand: Option<&SqlExpr>,
    conditions: &[CaseWhen],
    else_result: Option<&SqlExpr>,
    resolver: &ColumnResolver<'_>,
) -> Result<Expr> {
    if conditions.is_empty() {
        return Err(SqlError::InvalidQuery(
            "CASE expression requires at least one WHEN branch".into(),
        ));
    }
    let lowered_operand = operand
        .map(|op| lower_scalar_expr(op, resolver))
        .transpose()?;
    let mut acc = match else_result {
        Some(expr) => lower_scalar_expr(expr, resolver)?,
        None => Expr::Literal(Literal::Null),
    };
    for CaseWhen { condition, result } in conditions.iter().rev() {
        let cond = match &lowered_operand {
            Some(op) => op.clone().eq(lower_scalar_expr(condition, resolver)?),
            None => lower_scalar_expr(condition, resolver)?,
        };
        let then_expr = lower_scalar_expr(result, resolver)?;
        acc = Expr::Case {
            condition: Box::new(cond),
            then_expr: Box::new(then_expr),
            else_expr: Box::new(acc),
        };
    }
    Ok(acc)
}

fn lower_scalar_function(func: &sql::Function, resolver: &ColumnResolver<'_>) -> Result<Expr> {
    let name = object_name_lowercase(&func.name)?;
    if is_aggregate_function_name(&name) {
        return Err(SqlError::InvalidQuery(format!(
            "aggregate function `{}` is not allowed in this context",
            name.to_ascii_uppercase()
        )));
    }
    if func.over.is_some() {
        return Err(SqlError::Unsupported(
            "window functions (OVER ...) are not supported".into(),
        ));
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return Err(SqlError::Unsupported(format!(
            "unsupported function arguments in `{func}`"
        )));
    };
    match name.as_str() {
        "contains" => {
            let [haystack, needle] = extract_expr_args::<2>(&arg_list.args, "CONTAINS")?;
            Ok(Expr::Binary {
                op: BinaryOp::Contains,
                left: Box::new(lower_scalar_expr(haystack, resolver)?),
                right: Box::new(lower_scalar_expr(needle, resolver)?),
            })
        }
        "octet_length" | "strlen" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, &name)?;
            Ok(Expr::ScalarFunction {
                func: ScalarFunction::OctetLength,
                args: vec![lower_scalar_expr(arg, resolver)?],
            })
        }
        "regexp_replace" => {
            let [input, pattern, replacement] =
                extract_expr_args::<3>(&arg_list.args, "REGEXP_REPLACE")?;
            Ok(Expr::ScalarFunction {
                func: ScalarFunction::RegexpReplace,
                args: vec![
                    lower_scalar_expr(input, resolver)?,
                    lower_scalar_expr(pattern, resolver)?,
                    lower_scalar_expr(replacement, resolver)?,
                ],
            })
        }
        "to_timestamp" | "to_timestamp_seconds" => {
            let [arg] = extract_expr_args::<1>(&arg_list.args, &name)?;
            Ok(Expr::ScalarFunction {
                func: ScalarFunction::ToTimestampSeconds,
                args: vec![lower_scalar_expr(arg, resolver)?],
            })
        }
        "date_part" => {
            let [unit_arg, ts_arg] = extract_expr_args::<2>(&arg_list.args, "DATE_PART")?;
            let unit = parse_date_part_unit(&extract_string_literal(unit_arg)?)?;
            Ok(Expr::ScalarFunction {
                func: ScalarFunction::DatePart(unit),
                args: vec![lower_scalar_expr(ts_arg, resolver)?],
            })
        }
        "date_trunc" => {
            let [unit_arg, ts_arg] = extract_expr_args::<2>(&arg_list.args, "DATE_TRUNC")?;
            let unit = parse_date_part_unit(&extract_string_literal(unit_arg)?)?;
            Ok(Expr::ScalarFunction {
                func: ScalarFunction::DateTrunc(unit),
                args: vec![lower_scalar_expr(ts_arg, resolver)?],
            })
        }
        other => Err(SqlError::Unsupported(format!(
            "scalar function `{other}` is not supported"
        ))),
    }
}

fn extract_expr_args<'a, const N: usize>(
    args: &'a [FunctionArg],
    func_name: &str,
) -> Result<[&'a SqlExpr; N]> {
    if args.len() != N {
        return Err(SqlError::InvalidQuery(format!(
            "{func_name} expects {N} argument(s), got {}",
            args.len()
        )));
    }
    let collected: Vec<&'a SqlExpr> = args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
            other => Err(SqlError::Unsupported(format!(
                "unsupported argument `{other}` for {func_name}"
            ))),
        })
        .collect::<Result<_>>()?;
    Ok(collected.try_into().expect("length checked"))
}

pub(crate) fn extract_string_literal(expr: &SqlExpr) -> Result<String> {
    match expr {
        SqlExpr::Value(val) => match &val.value {
            Value::SingleQuotedString(s)
            | Value::DoubleQuotedString(s)
            | Value::EscapedStringLiteral(s) => Ok(s.clone()),
            other => Err(SqlError::InvalidQuery(format!(
                "expected string literal, got `{other}`"
            ))),
        },
        other => Err(SqlError::InvalidQuery(format!(
            "expected string literal, got `{other}`"
        ))),
    }
}

pub(crate) fn map_sql_data_type(data_type: &SqlDataType) -> Result<DataType> {
    match data_type {
        SqlDataType::BigInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::TinyInt(_)
        | SqlDataType::Int64
        | SqlDataType::Int8(_)
        | SqlDataType::Int16
        | SqlDataType::Int32
        | SqlDataType::SignedInteger
        | SqlDataType::Unsigned
        | SqlDataType::UnsignedInteger => Ok(DataType::Int64),
        SqlDataType::Double(_)
        | SqlDataType::DoublePrecision
        | SqlDataType::Float(_)
        | SqlDataType::Float64
        | SqlDataType::Float32
        | SqlDataType::Real
        | SqlDataType::Decimal(_)
        | SqlDataType::Numeric(_) => Ok(DataType::Float64),
        SqlDataType::Varchar(_)
        | SqlDataType::Text
        | SqlDataType::String(_)
        | SqlDataType::Char(_)
        | SqlDataType::Character(_)
        | SqlDataType::CharacterVarying(_)
        | SqlDataType::Nvarchar(_) => Ok(DataType::Utf8),
        SqlDataType::Boolean | SqlDataType::Bool => Ok(DataType::Boolean),
        SqlDataType::Timestamp(_, _) | SqlDataType::Datetime(_) => Ok(DataType::Timestamp),
        other => Err(SqlError::Unsupported(format!(
            "SQL data type `{other}` is not supported"
        ))),
    }
}

fn map_datetime_field(field: &DateTimeField) -> Result<DatePartUnit> {
    match field {
        DateTimeField::Year | DateTimeField::Years => Ok(DatePartUnit::Year),
        DateTimeField::Month | DateTimeField::Months => Ok(DatePartUnit::Month),
        DateTimeField::Day | DateTimeField::Days => Ok(DatePartUnit::Day),
        DateTimeField::Hour | DateTimeField::Hours => Ok(DatePartUnit::Hour),
        DateTimeField::Minute | DateTimeField::Minutes => Ok(DatePartUnit::Minute),
        DateTimeField::Second | DateTimeField::Seconds => Ok(DatePartUnit::Second),
        other => Err(SqlError::Unsupported(format!(
            "datetime field `{other}` is not supported"
        ))),
    }
}

pub(crate) fn parse_date_part_unit(unit: &str) -> Result<DatePartUnit> {
    match unit.to_ascii_lowercase().as_str() {
        "year" | "years" => Ok(DatePartUnit::Year),
        "month" | "months" => Ok(DatePartUnit::Month),
        "day" | "days" => Ok(DatePartUnit::Day),
        "hour" | "hours" => Ok(DatePartUnit::Hour),
        "minute" | "minutes" => Ok(DatePartUnit::Minute),
        "second" | "seconds" => Ok(DatePartUnit::Second),
        _ => Err(SqlError::Unsupported(format!(
            "date part unit `{unit}` is not supported"
        ))),
    }
}
