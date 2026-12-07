use std::borrow::Cow;
use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, StringBuilder,
        TimestampMicrosecondArray,
    },
    compute::kernels::temporal::{self, DatePart as ArrowDatePart},
    datatypes::{DataType, Int64Type, TimestampMicrosecondType},
};
use quark_plan::{DatePartUnit, ScalarFunction};
use regex::Regex;

use crate::{
    Result,
    columnar_value::{ColumnarValue, ScalarValue},
    error::ComputeError,
    physical_expr::{PhysicalExpr, PhysicalExpression},
    schema::{Schema, TIMESTAMP_DATA_TYPE},
};

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;

#[derive(Debug, Clone)]
pub struct ScalarFunc {
    func: ScalarFunction,
    args: Vec<Arc<PhysicalExpr>>,
    /// Precompiled regex & normalized replacement when `RegexpReplace` has constant pattern/replacement.
    compiled_regex: Option<(Regex, Option<String>)>,
}

impl PartialEq for ScalarFunc {
    fn eq(&self, other: &Self) -> bool {
        self.func == other.func && self.args == other.args
    }
}

impl ScalarFunc {
    pub fn new(func: ScalarFunction, args: Vec<Arc<PhysicalExpr>>) -> Self {
        let compiled_regex = if func == ScalarFunction::RegexpReplace && args.len() == 3 {
            match args[1].as_ref() {
                PhysicalExpr::Literal(lit) => match lit.value() {
                    ScalarValue::Utf8(Some(pattern)) => Regex::new(pattern).ok().map(|re| {
                        let repl = match args[2].as_ref() {
                            PhysicalExpr::Literal(rlit) => match rlit.value() {
                                ScalarValue::Utf8(Some(r)) => Some(normalize_replacement(r)),
                                _ => None,
                            },
                            _ => None,
                        };
                        (re, repl)
                    }),
                    _ => None,
                },
                _ => None,
            }
        } else {
            None
        };
        Self {
            func,
            args,
            compiled_regex,
        }
    }

    pub fn func(&self) -> ScalarFunction {
        self.func
    }

    pub fn args(&self) -> &[Arc<PhysicalExpr>] {
        &self.args
    }
}

impl PhysicalExpression for ScalarFunc {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        let arg_types = self
            .args
            .iter()
            .map(|arg| arg.data_type(schema))
            .collect::<Result<Vec<_>>>()?;
        match (self.func, arg_types.as_slice()) {
            (ScalarFunction::ToTimestampSeconds, [dt])
                if matches!(dt, DataType::Int64 | DataType::Utf8) || *dt == TIMESTAMP_DATA_TYPE =>
            {
                Ok(TIMESTAMP_DATA_TYPE)
            }
            (ScalarFunction::DatePart(_), [dt]) if *dt == TIMESTAMP_DATA_TYPE => {
                Ok(DataType::Int64)
            }
            (ScalarFunction::DateTrunc(_), [dt]) if *dt == TIMESTAMP_DATA_TYPE => {
                Ok(TIMESTAMP_DATA_TYPE)
            }
            (ScalarFunction::OctetLength, [DataType::Utf8]) => Ok(DataType::Int64),
            (ScalarFunction::RegexpReplace, [DataType::Utf8, DataType::Utf8, DataType::Utf8]) => {
                Ok(DataType::Utf8)
            }
            _ => Err(ComputeError::PlanError(format!(
                "Invalid arguments for scalar function {:?}: {:?}",
                self.func, arg_types
            ))),
        }
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let args = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;

        match (self.func, args.as_slice()) {
            (ScalarFunction::ToTimestampSeconds, [arg]) => eval_to_timestamp_seconds(arg),
            (ScalarFunction::DatePart(unit), [arg]) => eval_date_part(unit, arg),
            (ScalarFunction::DateTrunc(unit), [arg]) => eval_date_trunc(unit, arg),
            (ScalarFunction::OctetLength, [arg]) => eval_octet_length(arg),
            (ScalarFunction::RegexpReplace, [input, pattern, replacement]) => {
                eval_regexp_replace(input, pattern, replacement, self.compiled_regex.as_ref())
            }
            _ => Err(ComputeError::PlanError(format!(
                "Invalid argument count for scalar function {:?}: {}",
                self.func,
                args.len()
            ))),
        }
    }
}

fn eval_to_timestamp_seconds(arg: &ColumnarValue) -> Result<ColumnarValue> {
    match arg {
        ColumnarValue::Scalar(scalar) => match scalar {
            ScalarValue::Int64(Some(secs)) => {
                let micros = secs.checked_mul(MICROS_PER_SECOND).ok_or_else(|| {
                    ComputeError::InternalError(format!("Timestamp overflow for {secs} seconds"))
                })?;
                Ok(ScalarValue::Timestamp(Some(micros)).into())
            }
            ScalarValue::Int64(None) | ScalarValue::Null => Ok(ScalarValue::Timestamp(None).into()),
            ScalarValue::Utf8(_) => arg.cast_as(&TIMESTAMP_DATA_TYPE),
            ScalarValue::Timestamp(Some(micros)) => {
                let truncated = micros.div_euclid(MICROS_PER_SECOND) * MICROS_PER_SECOND;
                Ok(ScalarValue::Timestamp(Some(truncated)).into())
            }
            ScalarValue::Timestamp(None) => Ok(ScalarValue::Timestamp(None).into()),
            other => Err(ComputeError::UnsupportedDataType(other.data_type())),
        },
        ColumnarValue::Array(array) => match array.data_type() {
            DataType::Int64 => {
                let ints = array.as_primitive::<Int64Type>();
                let out: TimestampMicrosecondArray = ints.try_unary(|secs| {
                    secs.checked_mul(MICROS_PER_SECOND).ok_or_else(|| {
                        arrow::error::ArrowError::ComputeError(format!(
                            "Timestamp overflow for {secs} seconds"
                        ))
                    })
                })?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            DataType::Utf8 => arg.cast_as(&TIMESTAMP_DATA_TYPE),
            dt if *dt == TIMESTAMP_DATA_TYPE => {
                let ts = array.as_primitive::<TimestampMicrosecondType>();
                let out: TimestampMicrosecondArray =
                    ts.unary(|micros| micros.div_euclid(MICROS_PER_SECOND) * MICROS_PER_SECOND);
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            other => Err(ComputeError::UnsupportedDataType(other.clone())),
        },
    }
}

fn eval_date_part(unit: DatePartUnit, arg: &ColumnarValue) -> Result<ColumnarValue> {
    let arrow_part = match unit {
        DatePartUnit::Year => ArrowDatePart::Year,
        DatePartUnit::Month => ArrowDatePart::Month,
        DatePartUnit::Day => ArrowDatePart::Day,
        DatePartUnit::Hour => ArrowDatePart::Hour,
        DatePartUnit::Minute => ArrowDatePart::Minute,
        DatePartUnit::Second => ArrowDatePart::Second,
    };

    match arg {
        ColumnarValue::Scalar(scalar) => {
            if scalar.is_null() {
                return Ok(ScalarValue::Int64(None).into());
            }
            let one = scalar.to_array_of_size(1)?;
            let part_i32 = temporal::date_part(one.as_ref(), arrow_part)?;
            let part_i64 = arrow::compute::kernels::cast(&part_i32, &DataType::Int64)?;
            Ok(ScalarValue::try_from_array(part_i64.as_ref(), 0)?.into())
        }
        ColumnarValue::Array(array) => {
            if *array.data_type() != TIMESTAMP_DATA_TYPE {
                return Err(ComputeError::UnsupportedDataType(array.data_type().clone()));
            }
            let part_i32 = temporal::date_part(array.as_ref(), arrow_part)?;
            let part_i64: ArrayRef = arrow::compute::kernels::cast(&part_i32, &DataType::Int64)?;
            Ok(ColumnarValue::Array(part_i64))
        }
    }
}

fn eval_date_trunc(unit: DatePartUnit, arg: &ColumnarValue) -> Result<ColumnarValue> {
    match arg {
        ColumnarValue::Scalar(scalar) => match scalar {
            ScalarValue::Timestamp(Some(micros)) => {
                Ok(ScalarValue::Timestamp(Some(truncate_micros(unit, *micros))).into())
            }
            ScalarValue::Timestamp(None) | ScalarValue::Null => {
                Ok(ScalarValue::Timestamp(None).into())
            }
            other => Err(ComputeError::UnsupportedDataType(other.data_type())),
        },
        ColumnarValue::Array(array) => {
            if *array.data_type() != TIMESTAMP_DATA_TYPE {
                return Err(ComputeError::UnsupportedDataType(array.data_type().clone()));
            }
            let ts = array.as_primitive::<TimestampMicrosecondType>();
            let out: TimestampMicrosecondArray = ts.unary(|micros| truncate_micros(unit, micros));
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }
}

fn truncate_micros(unit: DatePartUnit, micros: i64) -> i64 {
    match unit {
        DatePartUnit::Second => micros.div_euclid(MICROS_PER_SECOND) * MICROS_PER_SECOND,
        DatePartUnit::Minute => micros.div_euclid(MICROS_PER_MINUTE) * MICROS_PER_MINUTE,
        DatePartUnit::Hour => micros.div_euclid(MICROS_PER_HOUR) * MICROS_PER_HOUR,
        DatePartUnit::Day => micros.div_euclid(MICROS_PER_DAY) * MICROS_PER_DAY,
        DatePartUnit::Month => {
            let days = micros.div_euclid(MICROS_PER_DAY);
            let (year, month, _) = civil_from_days(days);
            days_from_civil(year, month, 1) * MICROS_PER_DAY
        }
        DatePartUnit::Year => {
            let days = micros.div_euclid(MICROS_PER_DAY);
            let (year, _, _) = civil_from_days(days);
            days_from_civil(year, 1, 1) * MICROS_PER_DAY
        }
    }
}

/// Howard Hinnant's civil-from-days algorithm (days since 1970-01-01 → (year, month, day)).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

/// Howard Hinnant's days-from-civil algorithm ((year, month, day) → days since 1970-01-01).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64; // [0, 399]
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe as i64 - 719_468
}

fn eval_octet_length(arg: &ColumnarValue) -> Result<ColumnarValue> {
    match arg {
        ColumnarValue::Scalar(scalar) => match scalar {
            ScalarValue::Utf8(Some(s)) => Ok(ScalarValue::Int64(Some(s.len() as i64)).into()),
            ScalarValue::Utf8(None) | ScalarValue::Null => Ok(ScalarValue::Int64(None).into()),
            other => Err(ComputeError::UnsupportedDataType(other.data_type())),
        },
        ColumnarValue::Array(array) => {
            if *array.data_type() != DataType::Utf8 {
                return Err(ComputeError::UnsupportedDataType(array.data_type().clone()));
            }
            let strings = array.as_string::<i32>();
            let offsets = strings.value_offsets();
            let mut values = Vec::with_capacity(strings.len());
            for window in offsets.windows(2) {
                values.push(i64::from(window[1] - window[0]));
            }
            let out = Int64Array::new(values.into(), strings.nulls().cloned());
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }
}

/// Converts SQL/PostgreSQL-style `\1`..`\9` capture references to Rust `regex` `${1}`..`${9}`.
fn normalize_replacement(replacement: &str) -> String {
    let mut out = String::with_capacity(replacement.len());
    let mut chars = replacement.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.peek().copied() {
                Some('\\') => {
                    chars.next();
                    out.push('\\');
                }
                Some(d) if d.is_ascii_digit() => {
                    chars.next();
                    out.push_str("${");
                    out.push(d);
                    out.push('}');
                }
                _ => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn eval_regexp_replace(
    input: &ColumnarValue,
    pattern: &ColumnarValue,
    replacement: &ColumnarValue,
    compiled: Option<&(Regex, Option<String>)>,
) -> Result<ColumnarValue> {
    // Fast path: scalar pattern and scalar replacement (including precompiled regex).
    if let (ColumnarValue::Scalar(pat_scalar), ColumnarValue::Scalar(rep_scalar)) =
        (pattern, replacement)
    {
        let (pat_str, rep_str) = match (pat_scalar, rep_scalar) {
            (ScalarValue::Utf8(Some(p)), ScalarValue::Utf8(Some(r))) => (p.as_str(), r.as_str()),
            (
                ScalarValue::Utf8(None) | ScalarValue::Null,
                ScalarValue::Utf8(_) | ScalarValue::Null,
            )
            | (ScalarValue::Utf8(Some(_)), ScalarValue::Utf8(None) | ScalarValue::Null) => {
                return match input {
                    ColumnarValue::Scalar(_) => Ok(ScalarValue::Utf8(None).into()),
                    ColumnarValue::Array(arr) => {
                        Ok(ScalarValue::Utf8(None).to_array_of_size(arr.len())?.into())
                    }
                };
            }
            _ => return Err(ComputeError::WrongDataType("Utf8")),
        };

        let owned_regex;
        let regex = match compiled {
            Some((re, _)) => re,
            None => {
                owned_regex = Regex::new(pat_str)
                    .map_err(|err| ComputeError::PlanError(format!("Invalid regex: {err}")))?;
                &owned_regex
            }
        };
        let owned_repl;
        let repl: &str = match compiled.and_then(|(_, r)| r.as_deref()) {
            Some(r) => r,
            None => {
                owned_repl = normalize_replacement(rep_str);
                &owned_repl
            }
        };

        return match input {
            ColumnarValue::Scalar(scalar) => match scalar {
                ScalarValue::Utf8(Some(s)) => {
                    let replaced = regex.replace(s, repl);
                    Ok(ScalarValue::Utf8(Some(replaced.into_owned())).into())
                }
                ScalarValue::Utf8(None) | ScalarValue::Null => Ok(ScalarValue::Utf8(None).into()),
                other => Err(ComputeError::UnsupportedDataType(other.data_type())),
            },
            ColumnarValue::Array(array) => {
                if *array.data_type() != DataType::Utf8 {
                    return Err(ComputeError::UnsupportedDataType(array.data_type().clone()));
                }
                let strings = array.as_string::<i32>();
                let mut builder =
                    StringBuilder::with_capacity(strings.len(), strings.value_data().len());
                for i in 0..strings.len() {
                    if strings.is_null(i) {
                        builder.append_null();
                    } else {
                        let s = strings.value(i);
                        match regex.replace(s, repl) {
                            Cow::Borrowed(v) => builder.append_value(v),
                            Cow::Owned(v) => builder.append_value(&v),
                        }
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
        };
    }

    // General row-by-row path when pattern or replacement is an array.
    let num_rows = match (input, pattern, replacement) {
        (ColumnarValue::Array(a), _, _)
        | (_, ColumnarValue::Array(a), _)
        | (_, _, ColumnarValue::Array(a)) => a.len(),
        _ => unreachable!("handled by scalar fast path"),
    };
    let in_arr = input.clone().try_into_array(num_rows)?;
    let pat_arr = pattern.clone().try_into_array(num_rows)?;
    let rep_arr = replacement.clone().try_into_array(num_rows)?;
    let in_str = in_arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or(ComputeError::WrongDataType("Utf8"))?;
    let pat_str = pat_arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or(ComputeError::WrongDataType("Utf8"))?;
    let rep_str = rep_arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or(ComputeError::WrongDataType("Utf8"))?;

    let mut builder = StringBuilder::with_capacity(num_rows, in_str.value_data().len());
    for i in 0..num_rows {
        if in_str.is_null(i) || pat_str.is_null(i) || rep_str.is_null(i) {
            builder.append_null();
            continue;
        }
        let re = Regex::new(pat_str.value(i))
            .map_err(|err| ComputeError::PlanError(format!("Invalid regex: {err}")))?;
        let repl = normalize_replacement(rep_str.value(i));
        let replaced = re.replace(in_str.value(i), repl.as_str());
        builder.append_value(replaced.as_ref());
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical_expr::{column::Column, literal::Literal};
    use arrow::{
        array::{Int64Array, StringArray},
        datatypes::{Field, Schema as ArrowSchema},
    };

    #[test]
    fn to_timestamp_seconds_handles_int64_utf8_timestamp_nulls_and_overflow() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("epoch", DataType::Int64, true),
            Field::new("iso", DataType::Utf8, true),
            Field::new("ts", TIMESTAMP_DATA_TYPE, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(0), Some(1_373_834_327), None])),
                Arc::new(StringArray::from(vec![
                    Some("1970-01-01 00:00:00"),
                    Some("2013-07-14 20:38:47"),
                    None,
                ])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(500_000),
                    Some(1_373_834_327_999_999),
                    None,
                ])),
            ],
        )
        .unwrap();

        let expected = TimestampMicrosecondArray::from(vec![
            Some(0),
            Some(1_373_834_327 * MICROS_PER_SECOND),
            None,
        ]);

        for (idx, name) in [(0, "epoch"), (1, "iso"), (2, "ts")] {
            let expr = ScalarFunc::new(
                ScalarFunction::ToTimestampSeconds,
                vec![Arc::new(PhysicalExpr::Column(Column::new(name, idx)))],
            );
            assert_eq!(expr.data_type(&schema).unwrap(), TIMESTAMP_DATA_TYPE);
            let ColumnarValue::Array(arr) = expr.evaluate(&batch).unwrap() else {
                panic!("expected array");
            };
            assert_eq!(arr.as_primitive::<TimestampMicrosecondType>(), &expected);
        }

        // Scalar stays scalar.
        let scalar_expr = ScalarFunc::new(
            ScalarFunction::ToTimestampSeconds,
            vec![Arc::new(PhysicalExpr::Literal(Literal::new(
                ScalarValue::Int64(Some(42)),
            )))],
        );
        assert!(matches!(
            scalar_expr.evaluate(&batch).unwrap(),
            ColumnarValue::Scalar(ScalarValue::Timestamp(Some(42_000_000)))
        ));

        // Overflow errors cleanly.
        let overflow_expr = ScalarFunc::new(
            ScalarFunction::ToTimestampSeconds,
            vec![Arc::new(PhysicalExpr::Literal(Literal::new(
                ScalarValue::Int64(Some(i64::MAX)),
            )))],
        );
        assert!(overflow_expr.evaluate(&batch).is_err());
    }

    #[test]
    fn date_part_and_date_trunc_cover_all_units_including_leap_and_pre_epoch() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "ts",
            TIMESTAMP_DATA_TYPE,
            true,
        )]));
        // 2013-07-14 20:38:47.123456, 2020-02-29 23:59:59.500000 (leap day),
        // 1969-12-31 23:59:59.250000 (pre-epoch: -750_000 us), NULL.
        let ts_2013 = days_from_civil(2013, 7, 14) * MICROS_PER_DAY
            + 20 * MICROS_PER_HOUR
            + 38 * MICROS_PER_MINUTE
            + 47 * MICROS_PER_SECOND
            + 123_456;
        let ts_leap = days_from_civil(2020, 2, 29) * MICROS_PER_DAY
            + 23 * MICROS_PER_HOUR
            + 59 * MICROS_PER_MINUTE
            + 59 * MICROS_PER_SECOND
            + 500_000;
        let ts_pre = -750_000; // 1969-12-31 23:59:59.250000

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(TimestampMicrosecondArray::from(vec![
                Some(ts_2013),
                Some(ts_leap),
                Some(ts_pre),
                None,
            ]))],
        )
        .unwrap();

        let col_ts = Arc::new(PhysicalExpr::Column(Column::new("ts", 0)));
        let part_cases = [
            (
                DatePartUnit::Year,
                vec![Some(2013), Some(2020), Some(1969), None],
            ),
            (DatePartUnit::Month, vec![Some(7), Some(2), Some(12), None]),
            (DatePartUnit::Day, vec![Some(14), Some(29), Some(31), None]),
            (DatePartUnit::Hour, vec![Some(20), Some(23), Some(23), None]),
            (
                DatePartUnit::Minute,
                vec![Some(38), Some(59), Some(59), None],
            ),
            (
                DatePartUnit::Second,
                vec![Some(47), Some(59), Some(59), None],
            ),
        ];
        for (unit, expected) in part_cases {
            let expr = ScalarFunc::new(ScalarFunction::DatePart(unit), vec![Arc::clone(&col_ts)]);
            assert_eq!(expr.data_type(&schema).unwrap(), DataType::Int64);
            let ColumnarValue::Array(arr) = expr.evaluate(&batch).unwrap() else {
                panic!("expected array");
            };
            assert_eq!(
                arr.as_primitive::<Int64Type>(),
                &Int64Array::from(expected),
                "date_part({unit:?})"
            );
        }

        let trunc_cases = [
            (
                DatePartUnit::Second,
                vec![
                    Some(ts_2013 - 123_456),
                    Some(ts_leap - 500_000),
                    Some(-MICROS_PER_SECOND),
                    None,
                ],
            ),
            (
                DatePartUnit::Minute,
                vec![
                    Some(
                        days_from_civil(2013, 7, 14) * MICROS_PER_DAY
                            + 20 * MICROS_PER_HOUR
                            + 38 * MICROS_PER_MINUTE,
                    ),
                    Some(
                        days_from_civil(2020, 2, 29) * MICROS_PER_DAY
                            + 23 * MICROS_PER_HOUR
                            + 59 * MICROS_PER_MINUTE,
                    ),
                    Some(-MICROS_PER_MINUTE),
                    None,
                ],
            ),
            (
                DatePartUnit::Hour,
                vec![
                    Some(days_from_civil(2013, 7, 14) * MICROS_PER_DAY + 20 * MICROS_PER_HOUR),
                    Some(days_from_civil(2020, 2, 29) * MICROS_PER_DAY + 23 * MICROS_PER_HOUR),
                    Some(-MICROS_PER_HOUR),
                    None,
                ],
            ),
            (
                DatePartUnit::Day,
                vec![
                    Some(days_from_civil(2013, 7, 14) * MICROS_PER_DAY),
                    Some(days_from_civil(2020, 2, 29) * MICROS_PER_DAY),
                    Some(-MICROS_PER_DAY),
                    None,
                ],
            ),
            (
                DatePartUnit::Month,
                vec![
                    Some(days_from_civil(2013, 7, 1) * MICROS_PER_DAY),
                    Some(days_from_civil(2020, 2, 1) * MICROS_PER_DAY),
                    Some(days_from_civil(1969, 12, 1) * MICROS_PER_DAY),
                    None,
                ],
            ),
            (
                DatePartUnit::Year,
                vec![
                    Some(days_from_civil(2013, 1, 1) * MICROS_PER_DAY),
                    Some(days_from_civil(2020, 1, 1) * MICROS_PER_DAY),
                    Some(days_from_civil(1969, 1, 1) * MICROS_PER_DAY),
                    None,
                ],
            ),
        ];
        for (unit, expected) in trunc_cases {
            let expr = ScalarFunc::new(ScalarFunction::DateTrunc(unit), vec![Arc::clone(&col_ts)]);
            assert_eq!(expr.data_type(&schema).unwrap(), TIMESTAMP_DATA_TYPE);
            let ColumnarValue::Array(arr) = expr.evaluate(&batch).unwrap() else {
                panic!("expected array");
            };
            assert_eq!(
                arr.as_primitive::<TimestampMicrosecondType>(),
                &TimestampMicrosecondArray::from(expected),
                "date_trunc({unit:?})"
            );
        }
    }

    #[test]
    fn octet_length_and_regexp_replace_handle_utf8_backrefs_nulls_and_scalars() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "referer",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                Some("https://www.example.com/path/to/page"),
                Some("http://sub.domain.org/foo"),
                Some("привет"), // 12 UTF-8 bytes
                None,
            ]))],
        )
        .unwrap();

        let col_ref = Arc::new(PhysicalExpr::Column(Column::new("referer", 0)));
        let len_expr = ScalarFunc::new(ScalarFunction::OctetLength, vec![Arc::clone(&col_ref)]);
        assert_eq!(len_expr.data_type(&schema).unwrap(), DataType::Int64);
        let ColumnarValue::Array(lens) = len_expr.evaluate(&batch).unwrap() else {
            panic!("expected array");
        };
        assert_eq!(
            lens.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(36), Some(25), Some(12), None])
        );

        let re_expr = ScalarFunc::new(
            ScalarFunction::RegexpReplace,
            vec![
                Arc::clone(&col_ref),
                Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Utf8(
                    Some(r"^https?://(?:www\.)?([^/]+)/.*$".into()),
                )))),
                Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Utf8(
                    Some(r"\1".into()),
                )))),
            ],
        );
        assert!(re_expr.compiled_regex.is_some());
        assert_eq!(re_expr.data_type(&schema).unwrap(), DataType::Utf8);
        let ColumnarValue::Array(hosts) = re_expr.evaluate(&batch).unwrap() else {
            panic!("expected array");
        };
        assert_eq!(
            hosts.as_string::<i32>(),
            &StringArray::from(vec![
                Some("example.com"),
                Some("sub.domain.org"),
                Some("привет"),
                None,
            ])
        );

        // Scalar inputs stay scalar.
        let scalar_len = ScalarFunc::new(
            ScalarFunction::OctetLength,
            vec![Arc::new(PhysicalExpr::Literal(Literal::new(
                ScalarValue::Utf8(Some("привет".into())),
            )))],
        );
        assert!(matches!(
            scalar_len.evaluate(&batch).unwrap(),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(12)))
        ));
    }
}
