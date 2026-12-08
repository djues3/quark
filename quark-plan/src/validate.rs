use crate::{
    AggregateExpr, AggregateFunction, BinaryOp, DataType, Expr, Field, Literal, ScalarFunction,
    Schema, SortExpr, UnaryOp,
};

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum PlanError {
    #[error("COUNT expects zero or one argument")]
    InvalidCountArity,
    #[error("Boolean MIN/MAX is not supported by batch aggregation")]
    BooleanMinMax,
    #[error("unsupported scan plan: {0}")]
    UnsupportedScan(String),
    #[error("duplicate field `{0}`")]
    DuplicateField(String),

    #[error("unknown column `{0}`")]
    UnknownColumn(String),

    #[error("expected expression type {expected:?}, got {actual:?}")]
    TypeMismatch {
        expected: DataType,
        actual: DataType,
    },

    #[error("predicate must be Boolean, got {0:?}")]
    NonBooleanPredicate(DataType),

    #[error("expression cannot produce an output field name")]
    MissingOutputName,

    #[error("invalid operation {op:?} for left={left:?}, right={right:?}")]
    InvalidBinaryOp {
        op: BinaryOp,
        left: DataType,
        right: DataType,
    },

    #[error("sort requires at least one expression")]
    EmptySortExprs,

    #[error("invalid arguments for scalar function {func:?}: {actual:?}")]
    InvalidScalarFunction {
        func: ScalarFunction,
        actual: Vec<DataType>,
    },
}

pub type Result<T> = std::result::Result<T, PlanError>;

/// Infers the schema before a task's aggregate boundary, without opening sources.
pub fn scan_schema(plan: &crate::LogicalPlan) -> Result<Schema> {
    use crate::LogicalPlan;
    match plan {
        LogicalPlan::Lines { input } if matches!(input.as_ref(), LogicalPlan::TextFile { .. }) => {
            Ok(line_schema())
        }
        LogicalPlan::Csv { schema, .. }
        | LogicalPlan::JsonLines { schema, .. }
        | LogicalPlan::Parquet { schema, .. } => Schema::new(schema.fields.clone()),
        LogicalPlan::Filter { input, predicate } => {
            let schema = scan_schema(input)?;
            validate_predicate(&schema, predicate)?;
            Ok(schema)
        }
        LogicalPlan::Project { input, exprs } => project_schema(&scan_schema(input)?, exprs),
        LogicalPlan::WithColumn { input, name, expr } => {
            with_column_schema(&scan_schema(input)?, name, expr)
        }
        _ => Err(PlanError::UnsupportedScan(
            "expected a decoded source and scan transforms".into(),
        )),
    }
}

#[must_use]
pub fn line_schema() -> Schema {
    Schema::new([Field::new("line", DataType::Utf8, false)]).expect("line schema is valid")
}

pub fn infer_expr_type(schema: &Schema, expr: &Expr) -> Result<DataType> {
    match expr {
        Expr::Column(name) => schema
            .field(name)
            .map(|field| field.data_type.clone())
            .ok_or_else(|| PlanError::UnknownColumn(name.clone())),
        Expr::Literal(literal) => Ok(literal_type(literal)),
        Expr::Alias { expr, .. } => infer_expr_type(schema, expr),
        Expr::Cast { expr, data_type } => {
            infer_expr_type(schema, expr)?;
            Ok(data_type.clone())
        }
        Expr::Unary { op, expr } => infer_unary_type(schema, *op, expr),
        Expr::Binary { op, left, right } => infer_binary_type(schema, *op, left, right),
        Expr::ScalarFunction { func, args } => infer_scalar_function_type(schema, *func, args),
        Expr::Case {
            condition,
            then_expr,
            else_expr,
        } => infer_case_type(schema, condition, then_expr, else_expr),
    }
}

pub fn validate_predicate(schema: &Schema, predicate: &Expr) -> Result<()> {
    let data_type = infer_expr_type(schema, predicate)?;
    if data_type == DataType::Boolean {
        Ok(())
    } else {
        Err(PlanError::NonBooleanPredicate(data_type))
    }
}

pub fn validate_sort_exprs(schema: &Schema, exprs: &[SortExpr]) -> Result<()> {
    if exprs.is_empty() {
        return Err(PlanError::EmptySortExprs);
    }
    for sort in exprs {
        infer_expr_type(schema, &sort.expr)?;
    }
    Ok(())
}

pub fn project_schema(input_schema: &Schema, exprs: &[Expr]) -> Result<Schema> {
    exprs
        .iter()
        .map(|expr| {
            let data_type = infer_expr_type(input_schema, expr)?;
            let name = output_name(expr)?;
            Ok(Field::new(name, data_type, true))
        })
        .collect::<Result<Vec<_>>>()
        .and_then(Schema::new)
}

pub fn with_column_schema(input_schema: &Schema, name: &str, expr: &Expr) -> Result<Schema> {
    let data_type = infer_expr_type(input_schema, expr)?;
    let mut fields: Vec<Field> = input_schema
        .fields()
        .iter()
        .map(|field| Field::new(field.name.clone(), field.data_type.clone(), true))
        .collect();
    let field = Field::new(name, data_type, true);

    if let Some(existing) = fields.iter_mut().find(|field| field.name == name) {
        *existing = field;
    } else {
        fields.push(field);
    }

    Schema::new(fields)
}

pub fn aggregate_schema(
    input_schema: &Schema,
    group_exprs: &[Expr],
    aggr_exprs: &[AggregateExpr],
) -> Result<Schema> {
    let mut fields = group_exprs
        .iter()
        .map(|expr| {
            let data_type = infer_expr_type(input_schema, expr)?;
            let name = output_name(expr)?;
            Ok(Field::new(name, data_type, true))
        })
        .collect::<Result<Vec<_>>>()?;

    for aggr_expr in aggr_exprs {
        validate_aggregate_expr(input_schema, aggr_expr)?;
        let nullable = !matches!(
            aggr_expr.function,
            AggregateFunction::Count | AggregateFunction::CountIf
        );
        fields.push(Field::new(
            aggregate_name(aggr_expr)?,
            aggregate_type(input_schema, aggr_expr)?,
            nullable,
        ));
    }

    Schema::new(fields)
}

fn infer_unary_type(schema: &Schema, op: UnaryOp, expr: &Expr) -> Result<DataType> {
    let data_type = infer_expr_type(schema, expr)?;

    match op {
        UnaryOp::Not => expect_type(DataType::Boolean, data_type).map(|()| DataType::Boolean),
        UnaryOp::IsNull | UnaryOp::IsNotNull => Ok(DataType::Boolean),
    }
}

fn infer_scalar_function_type(
    schema: &Schema,
    func: ScalarFunction,
    args: &[Expr],
) -> Result<DataType> {
    let arg_types = args
        .iter()
        .map(|arg| infer_expr_type(schema, arg))
        .collect::<Result<Vec<_>>>()?;

    match (func, arg_types.as_slice()) {
        (
            ScalarFunction::ToTimestampSeconds,
            [DataType::Int64 | DataType::Utf8 | DataType::Timestamp],
        ) => Ok(DataType::Timestamp),
        (ScalarFunction::DatePart(_), [DataType::Timestamp]) => Ok(DataType::Int64),
        (ScalarFunction::DateTrunc(_), [DataType::Timestamp]) => Ok(DataType::Timestamp),
        (ScalarFunction::OctetLength, [DataType::Utf8]) => Ok(DataType::Int64),
        (ScalarFunction::RegexpReplace, [DataType::Utf8, DataType::Utf8, DataType::Utf8]) => {
            Ok(DataType::Utf8)
        }
        _ => Err(PlanError::InvalidScalarFunction {
            func,
            actual: arg_types,
        }),
    }
}

fn infer_case_type(
    schema: &Schema,
    condition: &Expr,
    then_expr: &Expr,
    else_expr: &Expr,
) -> Result<DataType> {
    validate_predicate(schema, condition)?;
    let then_is_null = matches!(then_expr, Expr::Literal(Literal::Null));
    let else_is_null = matches!(else_expr, Expr::Literal(Literal::Null));
    let then_type = infer_expr_type(schema, then_expr)?;
    let else_type = infer_expr_type(schema, else_expr)?;

    if then_is_null && !else_is_null {
        return Ok(else_type);
    }
    if else_is_null && !then_is_null {
        return Ok(then_type);
    }
    if then_type == else_type {
        return Ok(then_type);
    }
    if is_numeric(&then_type) && is_numeric(&else_type) {
        return Ok(numeric_result_type(&then_type, &else_type));
    }
    Err(PlanError::TypeMismatch {
        expected: then_type,
        actual: else_type,
    })
}

fn infer_binary_type(schema: &Schema, op: BinaryOp, left: &Expr, right: &Expr) -> Result<DataType> {
    let left_type = infer_expr_type(schema, left)?;
    let right_type = infer_expr_type(schema, right)?;

    match op {
        BinaryOp::And | BinaryOp::Or => {
            if left_type == DataType::Boolean && right_type == DataType::Boolean {
                Ok(DataType::Boolean)
            } else {
                Err(invalid_binary_op(op, left_type, right_type))
            }
        }
        BinaryOp::Contains => {
            if left_type == DataType::Utf8 && right_type == DataType::Utf8 {
                Ok(DataType::Boolean)
            } else {
                Err(invalid_binary_op(op, left_type, right_type))
            }
        }
        BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide => {
            if is_numeric(&left_type) && is_numeric(&right_type) {
                Ok(numeric_result_type(&left_type, &right_type))
            } else {
                Err(invalid_binary_op(op, left_type, right_type))
            }
        }
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Gt
        | BinaryOp::GtEq
        | BinaryOp::Lt
        | BinaryOp::LtEq => {
            if compatible_comparison(&left_type, &right_type) {
                Ok(DataType::Boolean)
            } else {
                Err(invalid_binary_op(op, left_type, right_type))
            }
        }
    }
}

fn validate_aggregate_expr(schema: &Schema, expr: &AggregateExpr) -> Result<()> {
    match expr.function {
        AggregateFunction::Count => match expr.args.as_slice() {
            [] => Ok(()),
            [arg] => infer_expr_type(schema, arg).map(|_| ()),
            _ => Err(PlanError::InvalidCountArity),
        },
        AggregateFunction::CountIf => match expr.args.as_slice() {
            [predicate] => validate_predicate(schema, predicate),
            _ => Err(PlanError::MissingOutputName),
        },
        AggregateFunction::Sum | AggregateFunction::Avg | AggregateFunction::Median => {
            validate_single_numeric_aggregate_arg(schema, expr)
        }
        AggregateFunction::Min | AggregateFunction::Max => {
            let data_type = validate_single_aggregate_arg(schema, expr)?;
            if data_type == DataType::Boolean {
                Err(PlanError::BooleanMinMax)
            } else {
                Ok(())
            }
        }
    }
}

fn validate_single_numeric_aggregate_arg(schema: &Schema, expr: &AggregateExpr) -> Result<()> {
    let data_type = validate_single_aggregate_arg(schema, expr)?;
    if is_numeric(&data_type) {
        Ok(())
    } else {
        Err(PlanError::TypeMismatch {
            expected: DataType::Int64,
            actual: data_type,
        })
    }
}

fn validate_single_aggregate_arg(schema: &Schema, expr: &AggregateExpr) -> Result<DataType> {
    match expr.args.as_slice() {
        [arg] => infer_expr_type(schema, arg),
        _ => Err(PlanError::MissingOutputName),
    }
}

fn aggregate_type(schema: &Schema, expr: &AggregateExpr) -> Result<DataType> {
    match expr.function {
        AggregateFunction::Count | AggregateFunction::CountIf => Ok(DataType::Int64),
        AggregateFunction::Avg | AggregateFunction::Median => Ok(DataType::Float64),
        AggregateFunction::Sum => validate_single_aggregate_arg(schema, expr),
        AggregateFunction::Min | AggregateFunction::Max => {
            validate_single_aggregate_arg(schema, expr)
        }
    }
}

fn aggregate_name(expr: &AggregateExpr) -> Result<String> {
    expr.alias.clone().ok_or(PlanError::MissingOutputName)
}

fn output_name(expr: &Expr) -> Result<String> {
    match expr {
        Expr::Column(name) => Ok(name.clone()),
        Expr::Alias { alias, .. } => Ok(alias.clone()),
        _ => Err(PlanError::MissingOutputName),
    }
}

fn literal_type(literal: &Literal) -> DataType {
    match literal {
        Literal::Null | Literal::Utf8(_) => DataType::Utf8,
        Literal::Int64(_) => DataType::Int64,
        Literal::Float64(_) => DataType::Float64,
        Literal::Boolean(_) => DataType::Boolean,
        Literal::Timestamp(_) => DataType::Timestamp,
    }
}

fn expect_type(expected: DataType, actual: DataType) -> Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(PlanError::TypeMismatch { expected, actual })
    }
}

fn is_numeric(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Int64 | DataType::Float64)
}

fn numeric_result_type(left: &DataType, right: &DataType) -> DataType {
    if *left == DataType::Float64 || *right == DataType::Float64 {
        DataType::Float64
    } else {
        DataType::Int64
    }
}

fn compatible_comparison(left: &DataType, right: &DataType) -> bool {
    left == right
        || is_numeric(left) && is_numeric(right)
        || is_numeric(left) && *right == DataType::Utf8
        || *left == DataType::Utf8 && is_numeric(right)
        || *left == DataType::Timestamp && *right == DataType::Utf8
        || *left == DataType::Utf8 && *right == DataType::Timestamp
}

fn invalid_binary_op(op: BinaryOp, left: DataType, right: DataType) -> PlanError {
    PlanError::InvalidBinaryOp { op, left, right }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{col, count, count_if, lit};

    fn test_schema() -> Schema {
        Schema::new([
            Field::new("line", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
            Field::new("ratio", DataType::Float64, true),
            Field::new("ok", DataType::Boolean, false),
        ])
        .unwrap()
    }

    #[test]
    fn aggregate_validation_rejects_invalid_count_and_boolean_min_max() {
        let schema = test_schema();
        for args in [
            vec![col("missing")],
            vec![col("missing").cast(DataType::Int64)],
            vec![col("line"), col("line")],
        ] {
            let expr = AggregateExpr {
                function: AggregateFunction::Count,
                args,
                alias: Some("count".into()),
            };
            assert!(aggregate_schema(&schema, &[], &[expr]).is_err());
        }
        for function in [AggregateFunction::Min, AggregateFunction::Max] {
            let expr = AggregateExpr {
                function,
                args: vec![col("ok")],
                alias: Some("value".into()),
            };
            assert_eq!(
                aggregate_schema(&schema, &[], &[expr]),
                Err(PlanError::BooleanMinMax)
            );
        }
        for args in [vec![], vec![col("line")]] {
            let expr = AggregateExpr {
                function: AggregateFunction::Count,
                args,
                alias: Some("count".into()),
            };
            aggregate_schema(&schema, &[], &[expr]).unwrap();
        }
    }

    #[test]
    fn line_schema_has_one_non_nullable_utf8_field() {
        assert_eq!(
            line_schema(),
            Schema {
                fields: vec![Field::new("line", DataType::Utf8, false)]
            }
        );
    }

    #[test]
    fn infer_expr_type_handles_columns_literals_and_casts() {
        let schema = test_schema();

        assert_eq!(
            infer_expr_type(&schema, &col("line")).unwrap(),
            DataType::Utf8
        );
        assert_eq!(
            infer_expr_type(&schema, &lit(42_i32)).unwrap(),
            DataType::Int64
        );
        assert_eq!(
            infer_expr_type(&schema, &lit(42_i32).cast(DataType::Float64)).unwrap(),
            DataType::Float64
        );
    }

    #[test]
    fn infer_expr_type_handles_supported_operations() {
        let schema = test_schema();

        assert_eq!(
            infer_expr_type(&schema, &col("line").contains(lit("ERROR"))).unwrap(),
            DataType::Boolean
        );
        assert_eq!(
            infer_expr_type(&schema, &col("status").gt_eq(lit(500_i32))).unwrap(),
            DataType::Boolean
        );
        assert_eq!(
            infer_expr_type(&schema, &!col("ok").and(col("line").contains(lit("ERROR"))),).unwrap(),
            DataType::Boolean
        );
        assert_eq!(
            infer_expr_type(&schema, &(col("status") + col("ratio"))).unwrap(),
            DataType::Float64
        );
    }

    #[test]
    fn validate_predicate_rejects_non_boolean_expressions() {
        let error = validate_predicate(&test_schema(), &col("line")).unwrap_err();

        assert_eq!(error, PlanError::NonBooleanPredicate(DataType::Utf8));
    }

    #[test]
    fn comparisons_coerce_utf8_to_numeric() {
        let schema = test_schema();

        assert_eq!(
            infer_expr_type(&schema, &col("line").gt_eq(lit(500_i32))).unwrap(),
            DataType::Boolean
        );
        assert_eq!(
            infer_expr_type(&schema, &lit(500_i32).lt(col("line"))).unwrap(),
            DataType::Boolean
        );
        assert_eq!(
            infer_expr_type(&schema, &col("line").eq(lit(302_i32))).unwrap(),
            DataType::Boolean
        );
    }

    #[test]
    fn comparisons_reject_utf8_to_boolean_coercion() {
        let error = infer_expr_type(&test_schema(), &col("line").eq(lit(true))).unwrap_err();

        assert_eq!(
            error,
            PlanError::InvalidBinaryOp {
                op: BinaryOp::Eq,
                left: DataType::Utf8,
                right: DataType::Boolean,
            }
        );
    }

    #[test]
    fn infer_expr_type_rejects_unknown_columns_and_invalid_ops() {
        let schema = test_schema();

        assert_eq!(
            infer_expr_type(&schema, &col("missing")).unwrap_err(),
            PlanError::UnknownColumn("missing".to_string())
        );
        assert_eq!(
            infer_expr_type(&schema, &col("line").contains(lit(500_i32))).unwrap_err(),
            PlanError::InvalidBinaryOp {
                op: BinaryOp::Contains,
                left: DataType::Utf8,
                right: DataType::Int64,
            }
        );
    }

    #[test]
    fn project_schema_derives_field_names_and_rejects_unnamed_computed_expressions() {
        let schema = project_schema(
            &test_schema(),
            &[
                col("line"),
                col("status").gt_eq(lit(500_i32)).alias("server_error"),
            ],
        )
        .unwrap();

        assert_eq!(
            schema,
            Schema {
                fields: vec![
                    Field::new("line", DataType::Utf8, true),
                    Field::new("server_error", DataType::Boolean, true),
                ]
            }
        );

        assert_eq!(
            project_schema(&test_schema(), &[col("status") + lit(1_i32)]).unwrap_err(),
            PlanError::MissingOutputName
        );
    }

    #[test]
    fn with_column_schema_appends_or_replaces_fields() {
        let schema = test_schema();
        let appended =
            with_column_schema(&schema, "server_error", &col("status").gt_eq(lit(500_i32)))
                .unwrap();
        let replaced =
            with_column_schema(&schema, "status", &col("status").cast(DataType::Float64)).unwrap();

        assert_eq!(
            appended.field("server_error").unwrap().data_type,
            DataType::Boolean
        );
        assert_eq!(appended.fields().len(), schema.fields().len() + 1);
        assert_eq!(
            replaced.field("status").unwrap().data_type,
            DataType::Float64
        );
        assert_eq!(replaced.fields().len(), schema.fields().len());
    }

    #[test]
    fn aggregate_schema_builds_group_and_aggregate_fields() {
        let schema = aggregate_schema(
            &test_schema(),
            &[col("line")],
            &[count().alias("rows"), count_if(col("ok")).alias("ok_rows")],
        )
        .unwrap();

        assert_eq!(schema.field("line").unwrap().data_type, DataType::Utf8);
        assert_eq!(schema.field("rows").unwrap().data_type, DataType::Int64);
        assert!(!schema.field("rows").unwrap().nullable);
        assert_eq!(schema.field("ok_rows").unwrap().data_type, DataType::Int64);
        assert!(!schema.field("ok_rows").unwrap().nullable);
    }

    #[test]
    fn validate_sort_exprs_checks_non_empty_and_expressions() {
        let schema = test_schema();
        assert_eq!(
            validate_sort_exprs(&schema, &[]),
            Err(PlanError::EmptySortExprs)
        );
        assert_eq!(
            validate_sort_exprs(&schema, &[crate::asc(col("missing"))]),
            Err(PlanError::UnknownColumn("missing".into()))
        );
        validate_sort_exprs(
            &schema,
            &[
                crate::desc(col("status")),
                crate::asc(col("ratio") + lit(1.0_f64)).nulls_first(),
            ],
        )
        .unwrap();
    }

    #[test]
    fn timestamp_types_comparisons_aggregates_and_scalar_functions() {
        let schema = Schema::new([
            Field::new("epoch", DataType::Int64, false),
            Field::new("iso", DataType::Utf8, true),
            Field::new("ts", DataType::Timestamp, true),
            Field::new("flag", DataType::Boolean, false),
        ])
        .unwrap();

        assert_eq!(
            infer_expr_type(&schema, &crate::to_timestamp_seconds(col("epoch"))).unwrap(),
            DataType::Timestamp
        );
        assert_eq!(
            infer_expr_type(&schema, &crate::to_timestamp_seconds(col("iso"))).unwrap(),
            DataType::Timestamp
        );
        assert_eq!(
            infer_expr_type(&schema, &crate::to_timestamp_seconds(col("ts"))).unwrap(),
            DataType::Timestamp
        );
        assert!(infer_expr_type(&schema, &crate::to_timestamp_seconds(col("flag"))).is_err());

        assert_eq!(
            infer_expr_type(
                &schema,
                &crate::extract(crate::DatePartUnit::Minute, col("ts"))
            )
            .unwrap(),
            DataType::Int64
        );
        assert_eq!(
            infer_expr_type(
                &schema,
                &crate::date_trunc(crate::DatePartUnit::Minute, col("ts"))
            )
            .unwrap(),
            DataType::Timestamp
        );
        assert!(
            infer_expr_type(
                &schema,
                &crate::date_trunc(crate::DatePartUnit::Minute, col("epoch"))
            )
            .is_err()
        );

        // Timestamp comparisons accept Timestamp or Utf8 (coerced at lowering), but not Int64.
        validate_predicate(&schema, &col("ts").gt_eq(lit("2013-07-14 00:00:00"))).unwrap();
        validate_predicate(
            &schema,
            &col("ts").lt(lit(Literal::timestamp_seconds(1_373_834_327).unwrap())),
        )
        .unwrap();
        assert!(validate_predicate(&schema, &col("ts").eq(lit(0_i64))).is_err());

        // MIN/MAX accept Timestamp; SUM/AVG reject it.
        let agg = aggregate_schema(
            &schema,
            &[crate::date_trunc(crate::DatePartUnit::Minute, col("ts")).alias("m")],
            &[
                crate::min(col("ts")).alias("min_ts"),
                crate::max(col("ts")).alias("max_ts"),
            ],
        )
        .unwrap();
        assert_eq!(agg.field("m").unwrap().data_type, DataType::Timestamp);
        assert_eq!(agg.field("min_ts").unwrap().data_type, DataType::Timestamp);
        assert_eq!(agg.field("max_ts").unwrap().data_type, DataType::Timestamp);
        assert!(aggregate_schema(&schema, &[], &[crate::sum(col("ts")).alias("s")]).is_err());
        assert!(aggregate_schema(&schema, &[], &[crate::avg(col("ts")).alias("a")]).is_err());
    }

    #[test]
    fn case_when_octet_length_and_regexp_replace_validation() {
        let schema = test_schema();

        // CASE WHEN: same type, numeric promotion, null branch coercion
        assert_eq!(
            infer_expr_type(&schema, &crate::case_when(col("ok"), col("line"), lit(""))).unwrap(),
            DataType::Utf8
        );
        assert_eq!(
            infer_expr_type(
                &schema,
                &crate::case_when(col("ok"), col("status"), col("ratio"))
            )
            .unwrap(),
            DataType::Float64
        );
        assert_eq!(
            infer_expr_type(
                &schema,
                &crate::case_when(col("ok"), lit(Literal::Null), col("status"))
            )
            .unwrap(),
            DataType::Int64
        );
        assert_eq!(
            infer_expr_type(
                &schema,
                &crate::case_when(col("ok"), col("line"), lit(Literal::Null))
            )
            .unwrap(),
            DataType::Utf8
        );

        // Non-boolean condition and mismatched branches rejected
        assert!(
            infer_expr_type(
                &schema,
                &crate::case_when(col("status"), col("line"), lit(""))
            )
            .is_err()
        );
        assert!(
            infer_expr_type(
                &schema,
                &crate::case_when(col("ok"), col("line"), col("status"))
            )
            .is_err()
        );

        // octet_length and regexp_replace
        assert_eq!(
            infer_expr_type(&schema, &crate::octet_length(col("line"))).unwrap(),
            DataType::Int64
        );
        assert!(infer_expr_type(&schema, &crate::octet_length(col("status"))).is_err());
        assert_eq!(
            infer_expr_type(
                &schema,
                &crate::regexp_replace(col("line"), lit("^https?://([^/]+).*$"), lit("\\1"))
            )
            .unwrap(),
            DataType::Utf8
        );
        assert!(
            infer_expr_type(
                &schema,
                &crate::regexp_replace(col("status"), lit("a"), lit("b"))
            )
            .is_err()
        );
    }

    #[test]
    fn scan_schema_supports_parquet_source() {
        let schema = test_schema();
        let plan = crate::LogicalPlan::Parquet {
            path: "/data/hits.parquet".into(),
            schema: schema.clone(),
        };
        assert_eq!(scan_schema(&plan).unwrap(), schema);
    }
}
