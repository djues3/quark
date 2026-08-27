use std::collections::{HashMap, hash_map::DefaultHasher, hash_map::Entry};
use std::hash::{Hash, Hasher};

use quark_plan::{AggregateExpr, AggregateFunction, Expr};
use serde::{Deserialize, Serialize};

use crate::error::{ComputeError, Result};
use crate::expr::{compare_values, eval_expr, expr_output_name};
use crate::row::Row;
use crate::types::Value;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct GroupKey(Vec<ValueKey>);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ValueKey {
    Null,
    Utf8(String),
    Int64(i64),
    Float64(u64),
    Boolean(bool),
}

/// A partial-aggregate record crossing the shuffle boundary. Keys and states
/// are serialized to the network, so they always own their data.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ShuffleRecord {
    keys: Vec<Value<'static>>,
    states: Vec<AggregateState>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
enum AggregateState {
    Count { count: i64 },
    CountIf { count: i64 },
    Sum { value: Value<'static> },
    Min { value: Value<'static> },
    Max { value: Value<'static> },
    Avg { sum: f64, count: i64 },
}

#[derive(Clone, Debug)]
enum AggregateAccumulator {
    Count(i64),
    CountIf(i64),
    Sum(Value<'static>),
    Min(Value<'static>),
    Max(Value<'static>),
    Avg { sum: f64, count: i64 },
}

pub fn partial_aggregate(
    rows: &[Row<'_>],
    group_exprs: &[Expr],
    aggr_exprs: &[AggregateExpr],
) -> Result<Vec<ShuffleRecord>> {
    let mut groups: HashMap<GroupKey, (Vec<Value<'static>>, Vec<AggregateAccumulator>)> =
        HashMap::new();

    for row in rows {
        let key_values = group_exprs
            .iter()
            .map(|expr| eval_expr(expr, row))
            .collect::<Result<Vec<_>>>()?;
        let key = group_key(&key_values);
        let (_, accumulators) = groups.entry(key).or_insert_with(|| {
            (
                key_values
                    .iter()
                    .map(|value| value.clone().into_owned())
                    .collect(),
                aggr_exprs.iter().map(new_accumulator).collect(),
            )
        });

        for (accumulator, aggr_expr) in accumulators.iter_mut().zip(aggr_exprs) {
            accumulator.update(row, aggr_expr)?;
        }
    }

    groups
        .into_values()
        .map(|(keys, accumulators)| {
            Ok(ShuffleRecord {
                keys,
                states: accumulators
                    .into_iter()
                    .map(|accumulator| accumulator.state())
                    .collect::<Result<Vec<_>>>()?,
            })
        })
        .collect()
}

pub(crate) fn final_aggregate<'a>(
    inputs: &[Vec<u8>],
    group_exprs: &'a [Expr],
    aggr_exprs: &'a [AggregateExpr],
) -> Result<Vec<Row<'a>>> {
    let states = inputs
        .iter()
        .map(|input| deserialize_shuffle_records(input))
        .collect::<Result<Vec<_>>>()?;
    let mut records = merge_shuffle_records(states)?;
    // A global aggregate over a source with no blocks at all has no shuffle
    // inputs to merge; emit the identity record here. Empty *partitions* of a
    // real job are not re-fallbacked: the partial stage already emitted the
    // identity once when it saw no rows.
    if inputs.is_empty() && group_exprs.is_empty() {
        records.push(empty_input_global_record(aggr_exprs)?);
    }
    records
        .into_iter()
        .map(|record| {
            let accumulators = record
                .states
                .into_iter()
                .map(AggregateAccumulator::from_state)
                .collect();
            aggregate_row(record.keys, accumulators, group_exprs, aggr_exprs)
        })
        .collect()
}

/// Merges partial-aggregate states for the same group key into one record per
/// key. State merging is order-independent, so chunks aggregated in any order
/// combine into the same result. Does not apply the empty-input fallback;
/// callers do that exactly once via `apply_empty_input_fallback`.
pub fn merge_shuffle_records(states: Vec<Vec<ShuffleRecord>>) -> Result<Vec<ShuffleRecord>> {
    let mut groups: HashMap<GroupKey, (Vec<Value<'static>>, Vec<AggregateAccumulator>)> =
        HashMap::new();

    for records in states {
        for record in records {
            let key = group_key(&record.keys);
            match groups.entry(key) {
                Entry::Occupied(mut entry) => {
                    let (_, accumulators) = entry.get_mut();
                    for (accumulator, state) in accumulators.iter_mut().zip(record.states) {
                        accumulator.merge(state)?;
                    }
                }
                Entry::Vacant(entry) => {
                    entry.insert((
                        record.keys,
                        record
                            .states
                            .into_iter()
                            .map(AggregateAccumulator::from_state)
                            .collect(),
                    ));
                }
            }
        }
    }

    groups
        .into_values()
        .map(|(keys, accumulators)| {
            Ok(ShuffleRecord {
                keys,
                states: accumulators
                    .into_iter()
                    .map(|accumulator| accumulator.state())
                    .collect::<Result<Vec<_>>>()?,
            })
        })
        .collect()
}

/// Emits a single identity record for a global aggregate (no group
/// expressions) over empty input. Used exactly once across the split chunks
/// of a partial task, so the fallback is never duplicated per chunk.
pub fn apply_empty_input_fallback(
    records: Vec<ShuffleRecord>,
    group_exprs: &[Expr],
    aggr_exprs: &[AggregateExpr],
) -> Result<Vec<ShuffleRecord>> {
    if records.is_empty() && group_exprs.is_empty() {
        Ok(vec![empty_input_global_record(aggr_exprs)?])
    } else {
        Ok(records)
    }
}

fn empty_input_global_record(aggr_exprs: &[AggregateExpr]) -> Result<ShuffleRecord> {
    Ok(ShuffleRecord {
        keys: Vec::new(),
        states: aggr_exprs
            .iter()
            .map(new_accumulator)
            .map(|accumulator| accumulator.state())
            .collect::<Result<Vec<_>>>()?,
    })
}

fn new_accumulator(aggr_expr: &AggregateExpr) -> AggregateAccumulator {
    match aggr_expr.function {
        AggregateFunction::Count => AggregateAccumulator::Count(0),
        AggregateFunction::CountIf => AggregateAccumulator::CountIf(0),
        AggregateFunction::Sum => AggregateAccumulator::Sum(Value::Null),
        AggregateFunction::Min => AggregateAccumulator::Min(Value::Null),
        AggregateFunction::Max => AggregateAccumulator::Max(Value::Null),
        AggregateFunction::Avg => AggregateAccumulator::Avg { sum: 0.0, count: 0 },
        AggregateFunction::Median => AggregateAccumulator::Count(0),
    }
}

impl AggregateAccumulator {
    fn update(&mut self, row: &Row<'_>, aggr_expr: &AggregateExpr) -> Result<()> {
        match aggr_expr.function {
            AggregateFunction::Count => match aggr_expr.args.as_slice() {
                [] => {
                    if let Self::Count(count) = self {
                        *count += 1;
                    }
                    Ok(())
                }
                [expr] => {
                    if eval_expr(expr, row)? != Value::Null
                        && let Self::Count(count) = self
                    {
                        *count += 1;
                    }
                    Ok(())
                }
                _ => Err(ComputeError::InvalidExpression(
                    "Count expects zero or one argument".to_string(),
                )),
            },
            AggregateFunction::CountIf => {
                let Some(expr) = aggr_expr.args.first() else {
                    return Err(ComputeError::InvalidExpression(
                        "CountIf expects one predicate".to_string(),
                    ));
                };
                if eval_expr(expr, row)? == Value::Boolean(true)
                    && let Self::CountIf(count) = self
                {
                    *count += 1;
                }
                Ok(())
            }
            AggregateFunction::Sum => self.update_sum(eval_required_arg(row, aggr_expr)?),
            AggregateFunction::Min => self.update_min(eval_required_arg(row, aggr_expr)?),
            AggregateFunction::Max => self.update_max(eval_required_arg(row, aggr_expr)?),
            AggregateFunction::Avg => self.update_avg(eval_required_arg(row, aggr_expr)?),
            AggregateFunction::Median => Err(ComputeError::UnsupportedPlan(
                "Median aggregation is not supported by hash aggregation".to_string(),
            )),
        }
    }

    fn update_sum(&mut self, value: Value<'_>) -> Result<()> {
        if value == Value::Null {
            return Ok(());
        }
        let Self::Sum(current) = self else {
            return Ok(());
        };
        *current = match (&current, value) {
            (Value::Null, Value::Int64(value)) => Value::Int64(value),
            (Value::Null, Value::Float64(value)) => Value::Float64(value),
            (Value::Int64(current), Value::Int64(value)) => Value::Int64(current + value),
            (Value::Int64(current), Value::Float64(value)) => {
                Value::Float64(*current as f64 + value)
            }
            (Value::Float64(current), Value::Int64(value)) => {
                Value::Float64(*current + value as f64)
            }
            (Value::Float64(current), Value::Float64(value)) => Value::Float64(*current + value),
            (_, other) => {
                return Err(ComputeError::InvalidExpression(format!(
                    "Sum expects numeric values, got {other:?}"
                )));
            }
        };
        Ok(())
    }

    fn update_min(&mut self, value: Value<'_>) -> Result<()> {
        if value == Value::Null {
            return Ok(());
        }
        let Self::Min(current) = self else {
            return Ok(());
        };
        if current == &Value::Null || compare_values(&value, current)?.is_lt() {
            *current = value.into_owned();
        }
        Ok(())
    }

    fn update_max(&mut self, value: Value<'_>) -> Result<()> {
        if value == Value::Null {
            return Ok(());
        }
        let Self::Max(current) = self else {
            return Ok(());
        };
        if current == &Value::Null || compare_values(&value, current)?.is_gt() {
            *current = value.into_owned();
        }
        Ok(())
    }

    fn update_avg(&mut self, value: Value<'_>) -> Result<()> {
        if value == Value::Null {
            return Ok(());
        }
        let Self::Avg { sum, count } = self else {
            return Ok(());
        };
        match value {
            Value::Int64(value) => {
                *sum += value as f64;
                *count += 1;
            }
            Value::Float64(value) => {
                *sum += value;
                *count += 1;
            }
            other => {
                return Err(ComputeError::InvalidExpression(format!(
                    "Avg expects numeric values, got {other:?}"
                )));
            }
        }
        Ok(())
    }

    fn merge(&mut self, state: AggregateState) -> Result<()> {
        match state {
            AggregateState::Count { count: delta } => {
                let Self::Count(count) = self else {
                    return Err(ComputeError::InvalidExpression(
                        "count state does not match accumulator".to_string(),
                    ));
                };
                *count += delta;
                Ok(())
            }
            AggregateState::CountIf { count: delta } => {
                let Self::CountIf(count) = self else {
                    return Err(ComputeError::InvalidExpression(
                        "count_if state does not match accumulator".to_string(),
                    ));
                };
                *count += delta;
                Ok(())
            }
            AggregateState::Sum { value } => self.update_sum(value),
            AggregateState::Min { value } => self.update_min(value),
            AggregateState::Max { value } => self.update_max(value),
            AggregateState::Avg {
                sum: delta,
                count: n,
            } => {
                let Self::Avg { sum, count } = self else {
                    return Err(ComputeError::InvalidExpression(
                        "avg state does not match accumulator".to_string(),
                    ));
                };
                *sum += delta;
                *count += n;
                Ok(())
            }
        }
    }

    fn state(self) -> Result<AggregateState> {
        Ok(match self {
            Self::Count(count) => AggregateState::Count { count },
            Self::CountIf(count) => AggregateState::CountIf { count },
            Self::Sum(value) => AggregateState::Sum { value },
            Self::Min(value) => AggregateState::Min { value },
            Self::Max(value) => AggregateState::Max { value },
            Self::Avg { sum, count } => AggregateState::Avg { sum, count },
        })
    }

    /// Reconstitutes an accumulator from a serialized state. The state encodes
    /// its own variant, so no expression metadata is needed.
    fn from_state(state: AggregateState) -> Self {
        match state {
            AggregateState::Count { count } => Self::Count(count),
            AggregateState::CountIf { count } => Self::CountIf(count),
            AggregateState::Sum { value } => Self::Sum(value),
            AggregateState::Min { value } => Self::Min(value),
            AggregateState::Max { value } => Self::Max(value),
            AggregateState::Avg { sum, count } => Self::Avg { sum, count },
        }
    }

    fn final_value(self) -> Result<Value<'static>> {
        Ok(match self {
            Self::Count(count) | Self::CountIf(count) => Value::Int64(count),
            Self::Sum(value) | Self::Min(value) | Self::Max(value) => value,
            Self::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float64(sum / count as f64)
                }
            }
        })
    }
}

fn eval_required_arg<'a>(row: &Row<'a>, aggr_expr: &'a AggregateExpr) -> Result<Value<'a>> {
    let Some(expr) = aggr_expr.args.first() else {
        return Err(ComputeError::InvalidExpression(format!(
            "{:?} expects one argument",
            aggr_expr.function
        )));
    };
    eval_expr(expr, row)
}

fn aggregate_row<'a>(
    keys: Vec<Value<'static>>,
    accumulators: Vec<AggregateAccumulator>,
    group_exprs: &'a [Expr],
    aggr_exprs: &'a [AggregateExpr],
) -> Result<Row<'a>> {
    let mut row = Row::new();
    for (expr, value) in group_exprs.iter().zip(keys) {
        row.insert(expr_output_name(expr)?, value);
    }
    for (aggr_expr, accumulator) in aggr_exprs.iter().zip(accumulators) {
        row.insert(aggregate_output_name(aggr_expr), accumulator.final_value()?);
    }
    Ok(row)
}

fn aggregate_output_name(aggr_expr: &AggregateExpr) -> &str {
    aggr_expr
        .alias
        .as_deref()
        .unwrap_or(match aggr_expr.function {
            AggregateFunction::Count => "count",
            AggregateFunction::CountIf => "count_if",
            AggregateFunction::Sum => "sum",
            AggregateFunction::Min => "min",
            AggregateFunction::Max => "max",
            AggregateFunction::Avg => "avg",
            AggregateFunction::Median => "median",
        })
}

fn group_key(values: &[Value<'_>]) -> GroupKey {
    GroupKey(values.iter().map(value_key).collect())
}

fn value_key(value: &Value<'_>) -> ValueKey {
    match value {
        Value::Null => ValueKey::Null,
        Value::Utf8(value) => ValueKey::Utf8(value.as_ref().to_owned()),
        Value::Int64(value) => ValueKey::Int64(*value),
        Value::Float64(value) => ValueKey::Float64(value.to_bits()),
        Value::Boolean(value) => ValueKey::Boolean(*value),
    }
}

pub(crate) fn partition_shuffle_records(
    records: Vec<ShuffleRecord>,
    partition_count: u32,
) -> Result<Vec<Vec<ShuffleRecord>>> {
    if partition_count == 0 {
        return Err(ComputeError::InvalidExpression(
            "shuffle partition count must be greater than zero".to_string(),
        ));
    }

    let mut partitions = (0..partition_count).map(|_| Vec::new()).collect::<Vec<_>>();
    for record in records {
        let mut hasher = DefaultHasher::new();
        group_key(&record.keys).hash(&mut hasher);
        let partition = (hasher.finish() % u64::from(partition_count)) as usize;
        partitions[partition].push(record);
    }
    Ok(partitions)
}

pub(crate) fn serialize_shuffle_records(records: &[ShuffleRecord]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    for record in records {
        serde_json::to_writer(&mut output, record)?;
        output.push(b'\n');
    }
    Ok(output)
}

fn deserialize_shuffle_records(input: &[u8]) -> Result<Vec<ShuffleRecord>> {
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!("shuffle input is not valid UTF-8: {error}"))
    })?;
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).map_err(ComputeError::from))
        .collect()
}
