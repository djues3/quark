use std::{range::Range, sync::Arc};

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array};

use crate::{Result, aggregate::Accumulator, internal_err};

#[derive(Clone, Debug, Default)]
struct CountState {
    counts: Vec<i64>,
}

impl CountState {
    fn resize(&mut self, total_groups: usize) {
        assert!(
            self.counts.len() <= total_groups,
            "Total groups less than number of counts"
        );
        self.counts.resize(total_groups, 0);
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let [array] = values else {
            return internal_err!(
                "Count state merge expected 1 argument, got: {}",
                values.len()
            );
        };
        let Some(counts) = array.as_any().downcast_ref::<Int64Array>() else {
            return internal_err!("Count state merge expected an Int64Array");
        };
        if counts.len() != group_indices.len() {
            return internal_err!("Count state and group indices have different lengths");
        }
        if counts.null_count() != 0 {
            return internal_err!("Count state must not contain nulls");
        }

        self.resize(total_groups);
        for (&count, &group) in counts.values().iter().zip(group_indices) {
            self.counts[group] += count;
        }
        Ok(())
    }

    fn state(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        Ok(vec![Arc::new(Int64Array::from(
            self.counts[groups].to_vec(),
        ))])
    }

    fn evaluate(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state(groups)
    }
}

/// Keeps a count for all groups.
/// Callers must ensure that count is under [`i64::MAX`]`
#[derive(Clone, Debug, Default)]
pub struct CountAccumulator {
    state: CountState,
}

impl CountAccumulator {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for CountAccumulator {
    fn update_batch(
        &mut self,
        values: &[arrow::array::ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let nulls = match values {
            [] => None,
            [array] => {
                debug_assert_eq!(
                    array.len(),
                    group_indices.len(),
                    "Values array and group indicies have different lengths"
                );
                array.logical_nulls()
            }
            _ => {
                return internal_err!("COUNT expected 0 or 1 arguments, got: {}", values.len());
            }
        };

        self.state.resize(total_groups);

        match nulls {
            Some(nulls) => {
                if total_groups == 1 {
                    self.state.counts[0] += (group_indices.len() - nulls.null_count()) as i64;
                } else {
                    for (row, &group) in group_indices.iter().enumerate() {
                        if nulls.is_valid(row) {
                            self.state.counts[group] += 1;
                        }
                    }
                }
            }
            None => {
                if total_groups == 1 {
                    self.state.counts[0] += group_indices.len() as i64;
                } else {
                    for &group in group_indices {
                        self.state.counts[group] += 1;
                    }
                }
            }
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[arrow::array::ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        self.state.merge_batch(values, group_indices, total_groups)
    }

    fn state(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state.state(groups)
    }

    fn evaluate(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state.evaluate(groups)
    }
}

/// Counts true predicate values for each group, ignoring false and null values.
/// Callers must ensure that counts fit in [`i64`].
#[derive(Clone, Debug, Default)]
pub struct CountIfAccumulator {
    state: CountState,
}

impl CountIfAccumulator {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for CountIfAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let [array] = values else {
            return internal_err!("COUNT_IF expected 1 argument, got: {}", values.len());
        };
        let Some(predicate) = array.as_any().downcast_ref::<BooleanArray>() else {
            return internal_err!("COUNT_IF expected a BooleanArray");
        };
        if predicate.len() != group_indices.len() {
            return internal_err!("COUNT_IF predicate and group indices have different lengths");
        }

        self.state.resize(total_groups);
        for (value, &group) in predicate.iter().zip(group_indices) {
            if value == Some(true) {
                self.state.counts[group] += 1;
            }
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        self.state.merge_batch(values, group_indices, total_groups)
    }

    fn state(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state.state(groups)
    }

    fn evaluate(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state.evaluate(groups)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{DictionaryArray, Int8Array, NullArray, StringArray},
        datatypes::Int8Type,
    };

    fn assert_counts(arrays: &[ArrayRef], expected: &[i64]) {
        assert_eq!(arrays.len(), 1);
        assert_eq!(
            arrays[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(expected.to_vec())
        );
    }

    #[test]
    fn count_star_accumulates_rows_and_merges_partial_counts() -> Result<()> {
        let mut partial = CountAccumulator::new();
        partial.update_batch(&[], &[1, 0, 1, 2, 1], 3)?;
        partial.update_batch(&[], &[3, 1, 3], 5)?;
        assert_counts(&partial.evaluate((0..5).into())?, &[1, 4, 1, 2, 0]);
        assert_counts(&partial.state((1..4).into())?, &[4, 1, 2]);

        let mut merged = CountAccumulator::new();
        merged.merge_batch(&partial.state((1..4).into())?, &[0, 1, 0], 3)?;
        merged.merge_batch(&partial.state((0..2).into())?, &[1, 0], 3)?;
        assert_counts(&merged.evaluate((0..3).into())?, &[10, 2, 0]);
        // Exporting state does not consume or mutate it.
        assert_counts(&partial.evaluate((0..5).into())?, &[1, 4, 1, 2, 0]);
        Ok(())
    }

    #[test]
    fn count_expression_counts_false_and_zero_but_not_nulls() -> Result<()> {
        let mut accumulator = CountAccumulator::new();
        let values: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(false),
            None,
            Some(true),
            None,
        ]));
        accumulator.update_batch(&[values], &[0, 0, 1, 2], 3)?;
        let values: ArrayRef = Arc::new(Int64Array::from(vec![0, 5, 0]));
        accumulator.update_batch(&[values], &[0, 1, 3], 4)?;
        assert_counts(&accumulator.evaluate((0..4).into())?, &[2, 2, 0, 1]);
        Ok(())
    }

    #[test]
    fn count_respects_logical_nulls_and_sliced_validity() -> Result<()> {
        let mut accumulator = CountAccumulator::new();
        let values: ArrayRef = Arc::new(NullArray::new(3));
        accumulator.update_batch(&[values], &[0, 1, 0], 2)?;
        assert_counts(&accumulator.evaluate((0..2).into())?, &[0, 0]);

        let dictionary_values: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        let values: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), None, Some(0)]),
            dictionary_values,
        )?);
        accumulator.update_batch(&[values], &[0, 0, 1, 1], 2)?;
        assert_counts(&accumulator.evaluate((0..2).into())?, &[1, 1]);

        let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7), None, Some(8)]));
        accumulator.update_batch(&[values.slice(1, 3)], &[1, 0, 1], 2)?;
        assert_counts(&accumulator.evaluate((0..2).into())?, &[1, 3]);
        Ok(())
    }

    #[test]
    fn count_empty_inputs_produce_zero_and_empty_ranges() -> Result<()> {
        let mut accumulator = CountAccumulator::new();
        assert_counts(&accumulator.evaluate((0..0).into())?, &[]);
        accumulator.update_batch(&[], &[], 1)?;
        let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        accumulator.update_batch(std::slice::from_ref(&empty), &[], 1)?;
        accumulator.merge_batch(&[empty], &[], 1)?;
        assert_counts(&accumulator.evaluate((0..1).into())?, &[0]);
        assert_counts(&accumulator.state((1..1).into())?, &[]);
        Ok(())
    }

    #[test]
    fn count_rejects_extra_arguments_and_invalid_partial_state() -> Result<()> {
        let mut accumulator = CountAccumulator::new();
        accumulator.update_batch(&[], &[0], 1)?;
        let counts: ArrayRef = Arc::new(Int64Array::from(vec![3]));
        assert!(
            accumulator
                .update_batch(&[counts.clone(), counts.clone()], &[0], 1)
                .is_err()
        );
        assert!(accumulator.merge_batch(&[], &[], 1).is_err());
        assert!(
            accumulator
                .merge_batch(&[counts.clone(), counts.clone()], &[0], 1)
                .is_err()
        );
        assert!(accumulator.merge_batch(&[counts], &[], 1).is_err());
        let wrong: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        assert!(accumulator.merge_batch(&[wrong], &[0], 1).is_err());
        let null: ArrayRef = Arc::new(Int64Array::from(vec![None]));
        assert!(accumulator.merge_batch(&[null], &[0], 1).is_err());
        assert_counts(&accumulator.evaluate((0..1).into())?, &[1]);
        Ok(())
    }

    #[test]
    fn count_if_updates_and_merges_grouped_counts() -> Result<()> {
        let mut partial = CountIfAccumulator::new();
        let predicate: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
        ]));
        partial.update_batch(&[predicate], &[0, 0, 1, 1, 2, 2], 3)?;
        let predicate: ArrayRef = Arc::new(BooleanArray::from(vec![true, true, false]));
        partial.update_batch(&[predicate], &[0, 3, 3], 4)?;

        let output = partial.evaluate((0..4).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(vec![2, 1, 0, 1])
        );

        let mut merged = CountIfAccumulator::new();
        merged.merge_batch(&partial.state((0..4).into())?, &[1, 0, 2, 1], 4)?;
        merged.merge_batch(&partial.state((1..3).into())?, &[0, 2], 4)?;
        let output = merged.evaluate((0..4).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(vec![2, 3, 0, 0])
        );
        Ok(())
    }

    #[test]
    fn count_if_validates_arguments_and_accepts_empty_batches() -> Result<()> {
        let mut accumulator = CountIfAccumulator::new();
        let predicate: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        assert!(accumulator.update_batch(&[], &[], 0).is_err());
        assert!(
            accumulator
                .update_batch(&[predicate.clone(), predicate.clone()], &[0], 1)
                .is_err()
        );
        let integers: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        assert!(accumulator.update_batch(&[integers], &[0], 1).is_err());
        assert!(accumulator.update_batch(&[predicate], &[], 1).is_err());

        let empty: ArrayRef = Arc::new(BooleanArray::from(Vec::<bool>::new()));
        accumulator.update_batch(&[empty], &[], 1)?;
        let output = accumulator.evaluate((0..1).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(vec![0])
        );
        Ok(())
    }
}
