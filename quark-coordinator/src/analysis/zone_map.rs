//! Coordinator-side Parquet row-group min/max pruning (zone maps).
//!
//! Uses conservative 3-valued logic: a row group is pruned (`false`) only when
//! it is mathematically guaranteed that zero rows in the row group can satisfy
//! the scan filter predicates. Whenever statistics are missing, types cannot
//! be compared soundly, or an expression is not prunable, pruning returns
//! `true` (keep the row group).

use parquet::basic::{ConvertedType, LogicalType, TimeUnit};
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};
use quark_plan::{BinaryOp, Expr, Literal, LogicalPlan, UnaryOp};

/// Minimum Date32 value whose ISO-8601 representation (`0000-01-01`) has a
/// 4-digit non-negative year matching lexicographical ordering.
const MIN_ISO_FOUR_DIGIT_DATE32: i32 = -719_528;
/// Maximum Date32 value whose ISO-8601 representation (`9999-12-31`) has a
/// 4-digit year matching lexicographical ordering.
const MAX_ISO_FOUR_DIGIT_DATE32: i32 = 2_932_896;
/// Microseconds per 24-hour day.
const MICROS_PER_DAY: i64 = 86_400_000_000;
/// Largest integer magnitude represented exactly in IEEE-754 `f64` (`2^53`).
const MAX_EXACT_F64_INT: i64 = 1i64 << 53;

/// Extracts scan-level filter predicates that sit in a contiguous `Filter*`
/// chain directly above `LogicalPlan::Parquet`.
///
/// Any intermediate operator (`Project`, `WithColumn`, `Aggregate`, `Sort`,
/// `Limit`) above the Parquet node breaks the chain, so filters above it
/// (such as `HAVING` or filters over derived/renamed columns) are not
/// collected.
pub(super) fn extract_scan_filters(plan: &LogicalPlan) -> Vec<&Expr> {
    let mut cursor = plan;
    let mut filters = Vec::new();
    loop {
        match cursor {
            LogicalPlan::Parquet { .. } => {
                filters.reverse();
                return filters;
            }
            LogicalPlan::TextFile { .. }
            | LogicalPlan::Csv { .. }
            | LogicalPlan::JsonLines { .. } => return Vec::new(),
            LogicalPlan::Filter { input, predicate } => {
                filters.push(predicate);
                cursor = input.as_ref();
            }
            LogicalPlan::Lines { input }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::WithColumn { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => {
                filters.clear();
                cursor = input.as_ref();
            }
        }
    }
}

/// Returns `true` if `rg` may contain at least one row matching all `filters`,
/// or `false` only when it is guaranteed that zero rows in `rg` can match.
pub(super) fn row_group_may_match(
    rg: &RowGroupMetaData,
    schema_descr: &SchemaDescriptor,
    filters: &[&Expr],
) -> bool {
    if filters.is_empty() {
        return true;
    }
    let Ok(num_rows) = u64::try_from(rg.num_rows()) else {
        return true;
    };
    if num_rows == 0 {
        return false;
    }
    filters
        .iter()
        .all(|filter| expr_may_match(rg, schema_descr, num_rows, filter))
}

fn unwrap_alias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias { expr: inner, .. } = expr {
        expr = inner.as_ref();
    }
    expr
}

fn expr_may_match(
    rg: &RowGroupMetaData,
    schema_descr: &SchemaDescriptor,
    num_rows: u64,
    expr: &Expr,
) -> bool {
    match unwrap_alias(expr) {
        Expr::Literal(Literal::Boolean(false) | Literal::Null) => false,
        Expr::Literal(Literal::Boolean(true)) => true,
        Expr::Column(name) => column_cmp_may_match(
            rg,
            schema_descr,
            num_rows,
            name,
            BinaryOp::Eq,
            &Literal::Boolean(true),
        ),
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => {
            expr_may_match(rg, schema_descr, num_rows, left)
                && expr_may_match(rg, schema_descr, num_rows, right)
        }
        Expr::Binary {
            op: BinaryOp::Or,
            left,
            right,
        } => {
            expr_may_match(rg, schema_descr, num_rows, left)
                || expr_may_match(rg, schema_descr, num_rows, right)
        }
        Expr::Unary {
            op: UnaryOp::IsNull,
            expr: inner,
        } => match unwrap_alias(inner) {
            Expr::Column(name) => {
                let Some((leaf_idx, _)) = find_top_level_primitive_column(schema_descr, rg, name)
                else {
                    return true;
                };
                let Some(stats) = rg.column(leaf_idx).statistics() else {
                    return true;
                };
                stats.null_count_opt() != Some(0)
            }
            _ => true,
        },
        Expr::Unary {
            op: UnaryOp::IsNotNull,
            expr: inner,
        } => match unwrap_alias(inner) {
            Expr::Column(name) => {
                let Some((leaf_idx, _)) = find_top_level_primitive_column(schema_descr, rg, name)
                else {
                    return true;
                };
                let Some(stats) = rg.column(leaf_idx).statistics() else {
                    return true;
                };
                stats.null_count_opt() != Some(num_rows)
            }
            _ => true,
        },
        Expr::Unary {
            op: UnaryOp::Not, ..
        } => true,
        Expr::Binary { op, left, right }
            if matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq
            ) =>
        {
            match (unwrap_alias(left), unwrap_alias(right)) {
                (Expr::Column(name), Expr::Literal(lit)) => {
                    column_cmp_may_match(rg, schema_descr, num_rows, name, *op, lit)
                }
                (Expr::Literal(lit), Expr::Column(name)) => column_cmp_may_match(
                    rg,
                    schema_descr,
                    num_rows,
                    name,
                    flip_comparison(*op),
                    lit,
                ),
                _ => true,
            }
        }
        _ => true,
    }
}

fn flip_comparison(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::NotEq => BinaryOp::NotEq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        other => other,
    }
}

/// Resolves a top-level, non-repeated primitive column to its exact Parquet
/// leaf column index and descriptor.
fn find_top_level_primitive_column<'a>(
    schema_descr: &'a SchemaDescriptor,
    rg: &RowGroupMetaData,
    name: &str,
) -> Option<(usize, &'a ColumnDescriptor)> {
    let mut found = None;
    for (leaf_idx, col) in schema_descr.columns().iter().enumerate() {
        let parts = col.path().parts();
        if parts.len() == 1 && parts[0] == name && col.max_rep_level() == 0 {
            if found.is_some() {
                // Ambiguous duplicate top-level column name.
                return None;
            }
            if leaf_idx >= rg.num_columns() {
                return None;
            }
            found = Some((leaf_idx, col.as_ref()));
        }
    }
    found
}

fn column_cmp_may_match(
    rg: &RowGroupMetaData,
    schema_descr: &SchemaDescriptor,
    num_rows: u64,
    col_name: &str,
    op: BinaryOp,
    lit: &Literal,
) -> bool {
    // In SQL/Quark, any comparison against NULL yields NULL (falsy in WHERE).
    if matches!(lit, Literal::Null) {
        return false;
    }

    let Some((leaf_idx, col_descr)) = find_top_level_primitive_column(schema_descr, rg, col_name)
    else {
        return true;
    };
    let Some(stats) = rg.column(leaf_idx).statistics() else {
        return true;
    };

    // An all-null column produces NULL for every row under any SQL comparison.
    if stats.null_count_opt() == Some(num_rows) {
        return false;
    }

    let no_nulls = stats.null_count_opt() == Some(0);
    let exact = stats.min_is_exact() && stats.max_is_exact();
    let logical = col_descr.logical_type_ref();
    let converted = col_descr.converted_type();

    // Never interpret scaled decimals or time-of-day types as raw integers/bytes.
    if is_decimal_type(logical, converted) || is_time_type(logical, converted) {
        return true;
    }

    match stats {
        Statistics::Int32(s) => {
            let (Some(&raw_min), Some(&raw_max)) = (s.min_opt(), s.max_opt()) else {
                return true;
            };
            if is_date_type(logical, converted) {
                if raw_min > raw_max {
                    return true;
                }
                match lit {
                    Literal::Utf8(date_str) => {
                        if raw_min < MIN_ISO_FOUR_DIGIT_DATE32
                            || raw_max > MAX_ISO_FOUR_DIGIT_DATE32
                        {
                            return true;
                        }
                        let Some(days) = parse_iso_date_to_days(date_str) else {
                            return true;
                        };
                        interval_may_match(raw_min, raw_max, days, op, exact, no_nulls)
                    }
                    Literal::Timestamp(ts_us) => {
                        let (Some(min_us), Some(max_us)) = (
                            i64::from(raw_min).checked_mul(MICROS_PER_DAY),
                            i64::from(raw_max).checked_mul(MICROS_PER_DAY),
                        ) else {
                            return true;
                        };
                        interval_may_match(min_us, max_us, *ts_us, op, exact, no_nulls)
                    }
                    _ => true,
                }
            } else if is_unsigned_int_type(logical, converted) {
                let min = i64::from(raw_min as u32);
                let max = i64::from(raw_max as u32);
                if min > max {
                    return true;
                }
                match lit {
                    Literal::Int64(v) => interval_may_match(min, max, *v, op, exact, no_nulls),
                    Literal::Float64(v) if !v.is_nan() => {
                        interval_may_match_f64(min as f64, max as f64, *v, op, exact, no_nulls)
                    }
                    _ => true,
                }
            } else if is_signed_or_plain_int_type(logical, converted) {
                let min = i64::from(raw_min);
                let max = i64::from(raw_max);
                if min > max {
                    return true;
                }
                match lit {
                    Literal::Int64(v) => interval_may_match(min, max, *v, op, exact, no_nulls),
                    Literal::Float64(v) if !v.is_nan() => {
                        interval_may_match_f64(min as f64, max as f64, *v, op, exact, no_nulls)
                    }
                    _ => true,
                }
            } else {
                true
            }
        }
        Statistics::Int64(s) => {
            let (Some(&raw_min), Some(&raw_max)) = (s.min_opt(), s.max_opt()) else {
                return true;
            };
            if let Some(unit) = timestamp_unit(logical, converted) {
                if raw_min > raw_max {
                    return true;
                }
                let Literal::Timestamp(v) = lit else {
                    return true;
                };
                match unit {
                    TimestampUnit::Millis => {
                        let (Some(min_us), Some(max_us)) =
                            (raw_min.checked_mul(1_000), raw_max.checked_mul(1_000))
                        else {
                            return true;
                        };
                        interval_may_match(min_us, max_us, *v, op, exact, no_nulls)
                    }
                    TimestampUnit::Micros => {
                        interval_may_match(raw_min, raw_max, *v, op, exact, no_nulls)
                    }
                    TimestampUnit::Nanos => {
                        // Bracket both truncation-toward-zero and floor division so
                        // range bounds remain sound for negative pre-1970 timestamps.
                        let min_us = (raw_min / 1_000).min(raw_min.div_euclid(1_000));
                        let max_us = (raw_max / 1_000).max(raw_max.div_euclid(1_000));
                        let nano_exact = exact && raw_min == raw_max && raw_min % 1_000 == 0;
                        interval_may_match(min_us, max_us, *v, op, nano_exact, no_nulls)
                    }
                }
            } else if is_unsigned_int_type(logical, converted) {
                if raw_min < 0 || raw_max < 0 || raw_min > raw_max {
                    return true;
                }
                match lit {
                    Literal::Int64(v) => {
                        interval_may_match(raw_min, raw_max, *v, op, exact, no_nulls)
                    }
                    _ => true,
                }
            } else if is_signed_or_plain_int_type(logical, converted) {
                if raw_min > raw_max {
                    return true;
                }
                match lit {
                    Literal::Int64(v) => {
                        interval_may_match(raw_min, raw_max, *v, op, exact, no_nulls)
                    }
                    Literal::Float64(v)
                        if !v.is_nan()
                            && raw_min >= -MAX_EXACT_F64_INT
                            && raw_max <= MAX_EXACT_F64_INT =>
                    {
                        interval_may_match_f64(
                            raw_min as f64,
                            raw_max as f64,
                            *v,
                            op,
                            exact,
                            no_nulls,
                        )
                    }
                    _ => true,
                }
            } else {
                true
            }
        }
        Statistics::Float(s) => {
            if s.nan_count_opt().is_some_and(|n| n > 0) {
                return true;
            }
            let (Some(&min), Some(&max)) = (s.min_opt(), s.max_opt()) else {
                return true;
            };
            float_stats_may_match(f64::from(min), f64::from(max), lit, op, exact, no_nulls)
        }
        Statistics::Double(s) => {
            if s.nan_count_opt().is_some_and(|n| n > 0) {
                return true;
            }
            let (Some(&min), Some(&max)) = (s.min_opt(), s.max_opt()) else {
                return true;
            };
            float_stats_may_match(min, max, lit, op, exact, no_nulls)
        }
        Statistics::ByteArray(s) => {
            if stats.is_min_max_deprecated() {
                return true;
            }
            let (Some(min_bytes), Some(max_bytes)) = (s.min_bytes_opt(), s.max_bytes_opt()) else {
                return true;
            };
            byte_stats_may_match(
                min_bytes, max_bytes, logical, converted, lit, op, exact, no_nulls,
            )
        }
        Statistics::FixedLenByteArray(s) => {
            if stats.is_min_max_deprecated() {
                return true;
            }
            let (Some(min_bytes), Some(max_bytes)) = (s.min_bytes_opt(), s.max_bytes_opt()) else {
                return true;
            };
            byte_stats_may_match(
                min_bytes, max_bytes, logical, converted, lit, op, exact, no_nulls,
            )
        }
        Statistics::Boolean(s) => {
            let (Some(&min), Some(&max)) = (s.min_opt(), s.max_opt()) else {
                return true;
            };
            if min && !max {
                return true;
            }
            match lit {
                Literal::Boolean(v) => interval_may_match(min, max, *v, op, exact, no_nulls),
                _ => true,
            }
        }
        Statistics::Int96(_) => true,
    }
}

fn float_stats_may_match(
    min: f64,
    max: f64,
    lit: &Literal,
    op: BinaryOp,
    exact: bool,
    no_nulls: bool,
) -> bool {
    if min.is_nan() || max.is_nan() || min > max {
        return true;
    }
    match lit {
        Literal::Float64(v) if !v.is_nan() => {
            interval_may_match_f64(min, max, *v, op, exact, no_nulls)
        }
        Literal::Int64(v) if (-MAX_EXACT_F64_INT..=MAX_EXACT_F64_INT).contains(v) => {
            interval_may_match_f64(min, max, *v as f64, op, exact, no_nulls)
        }
        _ => true,
    }
}

#[allow(clippy::too_many_arguments)]
fn byte_stats_may_match(
    min_bytes: &[u8],
    max_bytes: &[u8],
    logical: Option<&LogicalType>,
    converted: ConvertedType,
    lit: &Literal,
    op: BinaryOp,
    exact: bool,
    no_nulls: bool,
) -> bool {
    let is_utf8 = matches!(logical, Some(LogicalType::String)) || converted == ConvertedType::UTF8;
    let is_raw_binary = logical.is_none() && converted == ConvertedType::NONE;
    if !is_utf8 && !is_raw_binary {
        return true;
    }
    if min_bytes > max_bytes {
        return true;
    }
    let Literal::Utf8(v) = lit else {
        return true;
    };
    // Raw Binary columns are coerced to Utf8 via `String::from_utf8_lossy`,
    // which preserves ordering against pure-ASCII targets (bytes < 0x80)
    // because replacement characters (`\u{fffd}`) start with 0xEF >= 0x80.
    // For non-ASCII targets on unannotated binary columns, stay conservative.
    if !is_utf8 && !v.is_ascii() {
        return true;
    }
    interval_may_match(min_bytes, max_bytes, v.as_bytes(), op, exact, no_nulls)
}

fn interval_may_match<T: Ord>(
    min: T,
    max: T,
    value: T,
    op: BinaryOp,
    exact_bounds: bool,
    no_nulls: bool,
) -> bool {
    match op {
        BinaryOp::Eq => value >= min && value <= max,
        BinaryOp::NotEq => !(min == value && max == value && exact_bounds && no_nulls),
        BinaryOp::Gt => max > value,
        BinaryOp::GtEq => max >= value,
        BinaryOp::Lt => min < value,
        BinaryOp::LtEq => min <= value,
        _ => true,
    }
}

fn interval_may_match_f64(
    min: f64,
    max: f64,
    value: f64,
    op: BinaryOp,
    exact_bounds: bool,
    no_nulls: bool,
) -> bool {
    match op {
        BinaryOp::Eq => value >= min && value <= max,
        BinaryOp::NotEq => {
            !(min.to_bits() == value.to_bits()
                && max.to_bits() == value.to_bits()
                && exact_bounds
                && no_nulls)
        }
        BinaryOp::Gt => max > value,
        BinaryOp::GtEq => max >= value,
        BinaryOp::Lt => min < value,
        BinaryOp::LtEq => min <= value,
        _ => true,
    }
}

#[derive(Clone, Copy)]
enum TimestampUnit {
    Millis,
    Micros,
    Nanos,
}

fn timestamp_unit(
    logical: Option<&LogicalType>,
    converted: ConvertedType,
) -> Option<TimestampUnit> {
    if let Some(LogicalType::Timestamp(ts)) = logical {
        return Some(match ts.unit {
            TimeUnit::MILLIS => TimestampUnit::Millis,
            TimeUnit::MICROS => TimestampUnit::Micros,
            TimeUnit::NANOS => TimestampUnit::Nanos,
        });
    }
    match converted {
        ConvertedType::TIMESTAMP_MILLIS => Some(TimestampUnit::Millis),
        ConvertedType::TIMESTAMP_MICROS => Some(TimestampUnit::Micros),
        _ => None,
    }
}

fn is_decimal_type(logical: Option<&LogicalType>, converted: ConvertedType) -> bool {
    matches!(logical, Some(LogicalType::Decimal(_))) || converted == ConvertedType::DECIMAL
}

fn is_date_type(logical: Option<&LogicalType>, converted: ConvertedType) -> bool {
    matches!(logical, Some(LogicalType::Date)) || converted == ConvertedType::DATE
}

fn is_time_type(logical: Option<&LogicalType>, converted: ConvertedType) -> bool {
    matches!(logical, Some(LogicalType::Time(_)))
        || matches!(
            converted,
            ConvertedType::TIME_MILLIS | ConvertedType::TIME_MICROS
        )
}

fn is_unsigned_int_type(logical: Option<&LogicalType>, converted: ConvertedType) -> bool {
    matches!(logical, Some(LogicalType::Integer(int_type)) if !int_type.is_signed)
        || matches!(
            converted,
            ConvertedType::UINT_8
                | ConvertedType::UINT_16
                | ConvertedType::UINT_32
                | ConvertedType::UINT_64
        )
}

fn is_signed_or_plain_int_type(logical: Option<&LogicalType>, converted: ConvertedType) -> bool {
    let logical_ok = match logical {
        None => true,
        Some(LogicalType::Integer(int_type)) => int_type.is_signed,
        _ => false,
    };
    let converted_ok = matches!(
        converted,
        ConvertedType::NONE
            | ConvertedType::INT_8
            | ConvertedType::INT_16
            | ConvertedType::INT_32
            | ConvertedType::INT_64
    );
    logical_ok && converted_ok
}

/// Parses a strict ISO-8601 `YYYY-MM-DD` string into days since `1970-01-01`.
fn parse_iso_date_to_days(s: &str) -> Option<i32> {
    let bytes = s.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    if !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let year: i32 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap {
                29
            } else {
                28
            }
        }
        _ => return None,
    };
    if day < 1 || day > max_day {
        return None;
    }

    // Howard Hinnant's `days_from_civil` algorithm.
    let y = i64::from(year) - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    i32::try_from(days).ok()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::basic::{Repetition, Type as PhysicalType};
    use parquet::data_type::{ByteArray, FixedLenByteArray};
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::file::statistics::ValueStatistics;
    use parquet::schema::types::Type;
    use quark_plan::{DataType, Field, Schema, col, count, lit};

    use super::*;

    fn primitive_field(
        name: &str,
        physical: PhysicalType,
        logical: Option<LogicalType>,
        converted: ConvertedType,
    ) -> Arc<Type> {
        let mut builder = Type::primitive_type_builder(name, physical)
            .with_repetition(Repetition::OPTIONAL)
            .with_converted_type(converted);
        if let Some(lt) = logical {
            if let LogicalType::Decimal(dec) = &lt {
                builder = builder.with_precision(dec.precision).with_scale(dec.scale);
            }
            builder = builder.with_logical_type(Some(lt));
        }
        if physical == PhysicalType::FIXED_LEN_BYTE_ARRAY {
            builder = builder.with_length(4);
        }
        Arc::new(builder.build().unwrap())
    }

    fn build_schema(fields: Vec<Arc<Type>>) -> Arc<SchemaDescriptor> {
        let root = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        );
        Arc::new(SchemaDescriptor::new(root))
    }

    fn build_row_group(
        schema: &Arc<SchemaDescriptor>,
        num_rows: i64,
        stats_per_leaf: Vec<Option<Statistics>>,
    ) -> RowGroupMetaData {
        assert_eq!(schema.num_columns(), stats_per_leaf.len());
        let columns = stats_per_leaf
            .into_iter()
            .enumerate()
            .map(|(idx, stats)| {
                let mut builder =
                    ColumnChunkMetaData::builder(schema.column(idx)).set_num_values(num_rows);
                if let Some(s) = stats {
                    builder = builder.set_statistics(s);
                }
                builder.build().unwrap()
            })
            .collect();
        RowGroupMetaData::builder(Arc::clone(schema))
            .set_num_rows(num_rows)
            .set_total_byte_size(1024)
            .set_column_metadata(columns)
            .build()
            .unwrap()
    }

    fn int32_stats(min: i32, max: i32, null_count: u64) -> Statistics {
        Statistics::Int32(ValueStatistics::new(
            Some(min),
            Some(max),
            None,
            Some(null_count),
            false,
        ))
    }

    fn int64_stats(min: i64, max: i64, null_count: u64) -> Statistics {
        Statistics::Int64(ValueStatistics::new(
            Some(min),
            Some(max),
            None,
            Some(null_count),
            false,
        ))
    }

    fn float_stats(min: f32, max: f32, null_count: u64) -> Statistics {
        Statistics::Float(ValueStatistics::new(
            Some(min),
            Some(max),
            None,
            Some(null_count),
            false,
        ))
    }

    fn double_stats(min: f64, max: f64, null_count: u64) -> Statistics {
        Statistics::Double(ValueStatistics::new(
            Some(min),
            Some(max),
            None,
            Some(null_count),
            false,
        ))
    }

    fn bool_stats(min: bool, max: bool, null_count: u64) -> Statistics {
        Statistics::Boolean(ValueStatistics::new(
            Some(min),
            Some(max),
            None,
            Some(null_count),
            false,
        ))
    }

    fn byte_array_stats(min: &[u8], max: &[u8], null_count: u64, exact: bool) -> Statistics {
        let mut s = ValueStatistics::new(
            Some(ByteArray::from(min.to_vec())),
            Some(ByteArray::from(max.to_vec())),
            None,
            Some(null_count),
            false,
        );
        if exact {
            s = s.with_min_is_exact(true).with_max_is_exact(true);
        } else {
            s = s.with_min_is_exact(false).with_max_is_exact(false);
        }
        Statistics::ByteArray(s)
    }

    fn exact_int32_stats(min: i32, max: i32, null_count: u64) -> Statistics {
        Statistics::Int32(
            ValueStatistics::new(Some(min), Some(max), None, Some(null_count), false)
                .with_min_is_exact(true)
                .with_max_is_exact(true),
        )
    }

    fn exact_int64_stats(min: i64, max: i64, null_count: u64) -> Statistics {
        Statistics::Int64(
            ValueStatistics::new(Some(min), Some(max), None, Some(null_count), false)
                .with_min_is_exact(true)
                .with_max_is_exact(true),
        )
    }

    #[test]
    fn extract_scan_filters_respects_operator_boundaries() {
        let schema = Schema::new([Field::new("x", DataType::Int64, false)]).unwrap();
        let parquet = LogicalPlan::Parquet {
            path: "/data/test.parquet".into(),
            schema,
        };

        let p1 = col("x").gt(10);
        let p2 = col("x").lt(20);
        let p_having = col("cnt").gt(5);

        // Chained filters directly above Parquet -> both extracted.
        let chained = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(parquet.clone()),
                predicate: p1.clone(),
            }),
            predicate: p2.clone(),
        };
        assert_eq!(extract_scan_filters(&chained), vec![&p1, &p2]);

        // HAVING above Aggregate above scan Filter -> only scan Filter extracted.
        let agg = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(chained.clone()),
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("cnt")],
            }),
            predicate: p_having,
        };
        assert_eq!(extract_scan_filters(&agg), vec![&p1, &p2]);

        // Filter above WithColumn above scan Filter -> only inner scan Filter extracted.
        let with_col = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::WithColumn {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(parquet.clone()),
                    predicate: p1.clone(),
                }),
                name: "x".into(),
                expr: col("x") + lit(1),
            }),
            predicate: p2.clone(),
        };
        assert_eq!(extract_scan_filters(&with_col), vec![&p1]);

        // Filter above Project above Parquet -> none extracted.
        let projected = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(parquet),
                exprs: vec![col("x")],
            }),
            predicate: p1,
        };
        assert!(extract_scan_filters(&projected).is_empty());
    }

    #[test]
    fn comparison_operators_and_flipped_literals() {
        let schema = build_schema(vec![primitive_field(
            "x",
            PhysicalType::INT64,
            None,
            ConvertedType::NONE,
        )]);
        let rg = build_row_group(&schema, 100, vec![Some(exact_int64_stats(10, 20, 0))]);

        // Eq
        assert!(row_group_may_match(&rg, &schema, &[&col("x").eq(10)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("x").eq(15)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("x").eq(20)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("x").eq(9)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("x").eq(21)]));

        // NotEq: range [10, 20] cannot prune; constant [15, 15] with 0 nulls prunes x != 15.
        assert!(row_group_may_match(&rg, &schema, &[&col("x").not_eq(15)]));
        let const_rg = build_row_group(&schema, 50, vec![Some(exact_int64_stats(15, 15, 0))]);
        assert!(!row_group_may_match(
            &const_rg,
            &schema,
            &[&col("x").not_eq(15)]
        ));
        assert!(row_group_may_match(
            &const_rg,
            &schema,
            &[&col("x").not_eq(16)]
        ));
        // With nulls present, stay conservative for NotEq.
        let const_with_nulls =
            build_row_group(&schema, 50, vec![Some(exact_int64_stats(15, 15, 1))]);
        assert!(row_group_may_match(
            &const_with_nulls,
            &schema,
            &[&col("x").not_eq(15)]
        ));

        // Lt / LtEq / Gt / GtEq
        assert!(!row_group_may_match(&rg, &schema, &[&col("x").lt(10)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("x").lt(11)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("x").lt_eq(9)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("x").lt_eq(10)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("x").gt(20)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("x").gt(19)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("x").gt_eq(21)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("x").gt_eq(20)]));

        // Flipped literal-on-left: `20 < x` <=> `x > 20` (pruned), `10 >= x` <=> `x <= 10` (kept)
        assert!(!row_group_may_match(&rg, &schema, &[&lit(20).lt(col("x"))]));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&lit(20).lt_eq(col("x"))]
        ));
        assert!(!row_group_may_match(&rg, &schema, &[&lit(10).gt(col("x"))]));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&lit(10).gt_eq(col("x"))]
        ));
        assert!(!row_group_may_match(&rg, &schema, &[&lit(99).eq(col("x"))]));
    }

    #[test]
    fn boolean_logic_and_or_not_and_unsupported() {
        let schema = build_schema(vec![
            primitive_field("a", PhysicalType::INT32, None, ConvertedType::NONE),
            primitive_field(
                "s",
                PhysicalType::BYTE_ARRAY,
                Some(LogicalType::String),
                ConvertedType::UTF8,
            ),
        ]);
        let rg = build_row_group(
            &schema,
            10,
            vec![
                Some(int32_stats(10, 20, 0)),
                Some(byte_array_stats(b"apple", b"cherry", 0, true)),
            ],
        );

        // And prunes if either side is guaranteed false.
        let and_pruned = col("a").eq(15).and(col("a").gt(100));
        assert!(!row_group_may_match(&rg, &schema, &[&and_pruned]));
        let and_kept = col("a").eq(15).and(col("s").eq("banana"));
        assert!(row_group_may_match(&rg, &schema, &[&and_kept]));

        // Or prunes only if both sides are guaranteed false.
        let or_kept = col("a").eq(999).or(col("a").eq(15));
        assert!(row_group_may_match(&rg, &schema, &[&or_kept]));
        let or_pruned = col("a").eq(999).or(col("a").lt(5));
        assert!(!row_group_may_match(&rg, &schema, &[&or_pruned]));

        // Not and Contains are conservatively kept.
        let not_expr = !col("a").eq(15);
        assert!(row_group_may_match(&rg, &schema, &[&not_expr]));
        let contains_expr = col("s").contains("zzz");
        assert!(row_group_may_match(&rg, &schema, &[&contains_expr]));
    }

    #[test]
    fn unsigned_uint16_and_uint32_and_uint64_stats() {
        let schema = build_schema(vec![
            primitive_field(
                "event_date",
                PhysicalType::INT32,
                Some(LogicalType::integer(16, false)),
                ConvertedType::UINT_16,
            ),
            primitive_field(
                "u32_col",
                PhysicalType::INT32,
                Some(LogicalType::integer(32, false)),
                ConvertedType::UINT_32,
            ),
            primitive_field(
                "u64_col",
                PhysicalType::INT64,
                Some(LogicalType::integer(64, false)),
                ConvertedType::UINT_64,
            ),
        ]);

        // ClickBench EventDate: UInt16 values 15887..=15917; UInt32 values >= 2^31 stored as negative i32.
        let u32_min = 3_000_000_000u32 as i32;
        let u32_max = 3_500_000_000u32 as i32;
        let rg = build_row_group(
            &schema,
            100,
            vec![
                Some(int32_stats(15_887, 15_917, 0)),
                Some(int32_stats(u32_min, u32_max, 0)),
                Some(int64_stats(-10, 50, 0)), // high-bit u64 -> conservative true
            ],
        );

        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("event_date").eq(15_900)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("event_date").lt(15_887)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("event_date").gt(15_917)]
        ));

        // UInt32 above i32::MAX must be interpreted as unsigned, not negative!
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("u32_col").eq(3_200_000_000i64)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("u32_col").lt(3_000_000_000i64)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("u32_col").gt(3_500_000_000i64)]
        ));

        // UInt64 with negative raw i64 stays conservative.
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("u64_col").eq(999)]
        ));

        // Inverted signed-ordered stats for UInt32 (min < 0, max >= 0 -> u_min > u_max) stay conservative.
        let inverted_rg = build_row_group(
            &schema,
            10,
            vec![
                Some(int32_stats(1, 2, 0)),
                Some(int32_stats(-1, 5, 0)),
                Some(int64_stats(0, 100, 0)),
            ],
        );
        assert!(row_group_may_match(
            &inverted_rg,
            &schema,
            &[&col("u32_col").eq(42)]
        ));
        assert!(!row_group_may_match(
            &inverted_rg,
            &schema,
            &[&col("u64_col").gt(100)]
        ));
    }

    #[test]
    fn nulls_is_null_is_not_null_and_missing_stats() {
        let schema = build_schema(vec![
            primitive_field("all_null", PhysicalType::INT64, None, ConvertedType::NONE),
            primitive_field("no_null", PhysicalType::INT64, None, ConvertedType::NONE),
            primitive_field("some_null", PhysicalType::INT64, None, ConvertedType::NONE),
            primitive_field("no_stats", PhysicalType::INT64, None, ConvertedType::NONE),
        ]);
        let rg = build_row_group(
            &schema,
            50,
            vec![
                Some(Statistics::Int64(ValueStatistics::new(
                    None,
                    None,
                    None,
                    Some(50),
                    false,
                ))),
                Some(int64_stats(1, 10, 0)),
                Some(int64_stats(1, 10, 5)),
                None,
            ],
        );

        // All-null column: IS NOT NULL and any comparison prune; IS NULL kept.
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("all_null").is_not_null()]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("all_null").is_null()]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("all_null").eq(5)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("all_null").not_eq(5)]
        ));

        // Zero-null column: IS NULL prunes; IS NOT NULL kept.
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("no_null").is_null()]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("no_null").is_not_null()]
        ));

        // Partial nulls: both IS NULL and IS NOT NULL kept.
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("some_null").is_null()]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("some_null").is_not_null()]
        ));

        // Missing stats: always conservative true.
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("no_stats").eq(999)]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("no_stats").is_null()]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("no_stats").is_not_null()]
        ));

        // Comparing against Literal::Null always prunes.
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("no_null").eq(Literal::Null)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("no_stats").not_eq(Literal::Null)]
        ));
    }

    #[test]
    fn float_double_nan_boolean_string_date_and_timestamp() {
        let schema = build_schema(vec![
            primitive_field("f32_col", PhysicalType::FLOAT, None, ConvertedType::NONE),
            primitive_field("f64_nan", PhysicalType::DOUBLE, None, ConvertedType::NONE),
            primitive_field("flag", PhysicalType::BOOLEAN, None, ConvertedType::NONE),
            primitive_field(
                "cat",
                PhysicalType::BYTE_ARRAY,
                Some(LogicalType::String),
                ConvertedType::UTF8,
            ),
            primitive_field(
                "d32",
                PhysicalType::INT32,
                Some(LogicalType::Date),
                ConvertedType::DATE,
            ),
            primitive_field(
                "ts_ms",
                PhysicalType::INT64,
                Some(LogicalType::timestamp(true, TimeUnit::MILLIS)),
                ConvertedType::TIMESTAMP_MILLIS,
            ),
            primitive_field(
                "fixed_raw",
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                None,
                ConvertedType::NONE,
            ),
        ]);

        // Date32: 15887 = 2013-07-01, 15917 = 2013-07-31
        // Timestamp millis: 1_000_000 ms ..= 2_000_000 ms => 1_000_000_000 us ..= 2_000_000_000 us
        let fixed_stats = Statistics::FixedLenByteArray(
            ValueStatistics::new(
                Some(FixedLenByteArray::from(b"bbbb".to_vec())),
                Some(FixedLenByteArray::from(b"dddd".to_vec())),
                None,
                Some(0),
                false,
            )
            .with_min_is_exact(true)
            .with_max_is_exact(true),
        );

        let rg = build_row_group(
            &schema,
            25,
            vec![
                Some(float_stats(1.5, 4.5, 0)),
                Some(double_stats(f64::NAN, 10.0, 0)),
                Some(bool_stats(false, false, 0)),
                Some(byte_array_stats(b"cat", b"cat", 0, false)), // truncated!
                Some(int32_stats(15_887, 15_917, 0)),
                Some(int64_stats(1_000_000, 2_000_000, 0)),
                Some(fixed_stats),
            ],
        );

        // Float
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("f32_col").eq(2.5_f64)]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("f32_col").gt(4.5_f64)]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("f32_col").eq(f64::NAN)]
        ));

        // NaN stats stay conservative
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("f64_nan").eq(999.0_f64)]
        ));

        // Boolean
        assert!(!row_group_may_match(&rg, &schema, &[&col("flag").eq(true)]));
        assert!(row_group_may_match(&rg, &schema, &[&col("flag").eq(false)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("flag")]));

        // Truncated string stats: Eq/Gt/Lt still prune, NotEq stays conservative!
        assert!(!row_group_may_match(&rg, &schema, &[&col("cat").eq("dog")]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("cat").lt("cat")]));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("cat").not_eq("cat")]
        ));

        // Date32 against ISO date string
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("d32").eq("2013-07-15")]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("d32").lt("2013-07-01")]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("d32").gt("2013-07-31")]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("d32").eq("not-a-date")]
        ));

        // Timestamp millis against Literal::Timestamp(us)
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ms").eq(Literal::Timestamp(1_500_000_000))]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ms").gt(Literal::Timestamp(2_000_000_000))]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ms").lt(Literal::Timestamp(1_000_000_000))]
        ));

        // Raw binary: ASCII prunes, non-ASCII stays conservative
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("fixed_raw").eq("aaaa")]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("fixed_raw").eq("\u{fffd}")]
        ));
    }

    #[test]
    fn nested_group_preceding_primitive_resolves_correct_leaf_index() {
        let nested = Arc::new(
            Type::group_type_builder("nested")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![
                    primitive_field("a", PhysicalType::INT32, None, ConvertedType::NONE),
                    primitive_field("b", PhysicalType::INT32, None, ConvertedType::NONE),
                ])
                .build()
                .unwrap(),
        );
        let top = primitive_field("target", PhysicalType::INT32, None, ConvertedType::NONE);
        let schema = build_schema(vec![nested, top]);
        // Leaves: 0 = nested.a, 1 = nested.b, 2 = target
        let rg = build_row_group(
            &schema,
            10,
            vec![
                Some(int32_stats(0, 5, 0)),
                Some(int32_stats(0, 5, 0)),
                Some(int32_stats(100, 200, 0)),
            ],
        );

        assert!(row_group_may_match(&rg, &schema, &[&col("target").eq(150)]));
        assert!(!row_group_may_match(&rg, &schema, &[&col("target").eq(3)]));
        // Nested leaf name must not be confused with a top-level column.
        assert!(row_group_may_match(&rg, &schema, &[&col("a").eq(999)]));
    }

    #[test]
    fn decimal_nan_count_and_int32_not_eq() {
        let schema = build_schema(vec![
            primitive_field(
                "dec",
                PhysicalType::INT32,
                Some(LogicalType::decimal(2, 9)),
                ConvertedType::DECIMAL,
            ),
            primitive_field("i32_const", PhysicalType::INT32, None, ConvertedType::NONE),
            primitive_field(
                "f64_with_nan_count",
                PhysicalType::DOUBLE,
                None,
                ConvertedType::NONE,
            ),
            primitive_field(
                "ts_ns",
                PhysicalType::INT64,
                Some(LogicalType::timestamp(false, TimeUnit::NANOS)),
                ConvertedType::NONE,
            ),
        ]);
        let f64_with_nan = Statistics::Double(
            ValueStatistics::new(Some(1.0), Some(2.0), None, Some(0), false)
                .with_nan_count(Some(1)),
        );
        let rg = build_row_group(
            &schema,
            10,
            vec![
                Some(exact_int32_stats(100, 200, 0)),
                Some(exact_int32_stats(7, 7, 0)),
                Some(f64_with_nan),
                Some(exact_int64_stats(-500, 1_500, 0)), // nanos -> [-1us, 1us]
            ],
        );

        // Decimal stats must never be compared as raw unscaled integers.
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("dec").eq(1.5_f64)]
        ));
        assert!(row_group_may_match(&rg, &schema, &[&col("dec").eq(1)]));

        // Constant Int32 with exact bounds and zero nulls prunes NotEq.
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("i32_const").not_eq(7)]
        ));

        // Double with nan_count > 0 stays conservative even when min/max exclude value.
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("f64_with_nan_count").gt(100.0_f64)]
        ));

        // Timestamp nanos bracketing: [-500ns, 1500ns] -> [-1us, 1us].
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ns").eq(Literal::Timestamp(-1))]
        ));
        assert!(row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ns").eq(Literal::Timestamp(1))]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ns").gt(Literal::Timestamp(1))]
        ));
        assert!(!row_group_may_match(
            &rg,
            &schema,
            &[&col("ts_ns").lt(Literal::Timestamp(-1))]
        ));
    }

    #[test]
    fn iso_date_parser_handles_epoch_leap_years_and_invalid_dates() {
        assert_eq!(parse_iso_date_to_days("1970-01-01"), Some(0));
        assert_eq!(parse_iso_date_to_days("2013-07-01"), Some(15_887));
        assert_eq!(parse_iso_date_to_days("2000-02-29"), Some(11_016));
        assert_eq!(parse_iso_date_to_days("1900-02-29"), None);
        assert_eq!(parse_iso_date_to_days("2023-02-29"), None);
        assert_eq!(parse_iso_date_to_days("2024-02-29"), Some(19_782));
        assert_eq!(
            parse_iso_date_to_days("0000-01-01"),
            Some(MIN_ISO_FOUR_DIGIT_DATE32)
        );
        assert_eq!(
            parse_iso_date_to_days("9999-12-31"),
            Some(MAX_ISO_FOUR_DIGIT_DATE32)
        );
        assert_eq!(parse_iso_date_to_days("2013-7-1"), None);
        assert_eq!(parse_iso_date_to_days("2013-13-01"), None);
    }
}
