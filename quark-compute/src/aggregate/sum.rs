use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, BooleanBufferBuilder, PrimitiveArray,
};

use crate::{Result, aggregate::Accumulator, internal_err};

#[derive(Debug)]
pub struct SumAccumulator<T: ArrowPrimitiveType> {
    sums: Vec<T::Native>,
    validity: BooleanBufferBuilder,
}

impl<T: ArrowPrimitiveType> SumAccumulator<T> {
    pub fn new() -> Self {
        Self {
            sums: Vec::new(),
            validity: BooleanBufferBuilder::new(0),
        }
    }
    pub fn resize(&mut self, total_groups: usize) -> Result<()> {
        if self.sums.len() > total_groups {
            return internal_err!("Total groups less than number of sums");
        }
        if self.validity.len() > total_groups {
            return internal_err!("Total groups less than validity bits");
        }

        self.sums.resize(total_groups, T::Native::ZERO);
        self.validity.resize(total_groups);

        Ok(())
    }

    fn try_downcast_array(arrays: &[ArrayRef]) -> Result<&PrimitiveArray<T>> {
        let [array] = arrays else {
            return internal_err!("SUM expected 1 argument, got: {}", arrays.len());
        };
        match array.as_any().downcast_ref::<PrimitiveArray<T>>() {
            Some(prim) => Ok(prim),
            None => internal_err!("SUM expected PrimitiveArray"),
        }
    }
}

impl<T: ArrowPrimitiveType> Default for SumAccumulator<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: ArrowPrimitiveType> Accumulator for SumAccumulator<T> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let array = Self::try_downcast_array(values)?;
        if array.len() != group_indices.len() {
            return internal_err!("SUM values and group indices have different lengths");
        }

        self.resize(total_groups)?;

        if array.is_empty() {
            return Ok(());
        }

        if array.null_count() == 0 {
            let vals = array.values();
            if total_groups == 1 {
                let mut acc = self.sums[0];
                for &v in vals {
                    acc = acc.add_checked(v)?;
                }
                self.sums[0] = acc;
                self.validity.set_bit(0, true);
            } else {
                for (&v, &group) in vals.iter().zip(group_indices) {
                    self.sums[group] = self.sums[group].add_checked(v)?;
                    self.validity.set_bit(group, true);
                }
            }
        } else {
            for (value, &group) in array.iter().zip(group_indices) {
                if let Some(v) = value {
                    self.sums[group] = self.sums[group].add_checked(v)?;
                    self.validity.set_bit(group, true);
                }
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
        self.update_batch(values, group_indices, total_groups)
    }

    fn state(&self, groups: std::range::Range<usize>) -> Result<Vec<ArrayRef>> {
        let validity = self
            .validity
            .finish_cloned()
            .slice(groups.start, groups.end - groups.start);

        let array = PrimitiveArray::<T>::new(
            self.sums[groups].to_vec().into(),
            Some(arrow::buffer::NullBuffer::new(validity)),
        );

        Ok(vec![Arc::new(array)])
    }

    fn evaluate(&self, groups: std::range::Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state(groups)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ComputeError;
    use arrow::{
        array::{Float64Array, Int64Array},
        datatypes::{Float64Type, Int64Type},
    };

    fn assert_sums(arrays: &[ArrayRef], expected: &[Option<i64>]) {
        assert_eq!(arrays.len(), 1);
        assert_eq!(
            arrays[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(expected.to_vec())
        );
    }

    #[test]
    fn grouped_sum_preserves_zero_nulls_and_grows_across_batches() -> Result<()> {
        let mut accumulator = SumAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(5),
            None,
            Some(-5),
            Some(7),
            None,
            Some(-2),
        ]));
        accumulator.update_batch(&[values], &[0, 1, 0, 2, 1, 2], 3)?;
        assert_sums(
            &accumulator.evaluate((0..3).into())?,
            &[Some(0), None, Some(5)],
        );
        let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(3), Some(-4), Some(8)]));
        accumulator.update_batch(&[values], &[0, 2, 3, 3], 5)?;
        assert_sums(
            &accumulator.evaluate((0..5).into())?,
            &[Some(0), None, Some(8), Some(4), None],
        );
        assert_sums(
            &accumulator.state((1..4).into())?,
            &[None, Some(8), Some(4)],
        );
        // State export is non-consuming.
        assert_sums(&accumulator.evaluate((2..4).into())?, &[Some(8), Some(4)]);
        Ok(())
    }

    #[test]
    fn sum_merges_nullable_partial_states_with_remapped_groups() -> Result<()> {
        let mut partial = SumAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), None, Some(-5), Some(8)]));
        partial.update_batch(&[values], &[0, 1, 2, 3], 4)?;
        let mut merged = SumAccumulator::<Int64Type>::new();
        merged.merge_batch(&partial.state((0..4).into())?, &[0, 1, 0, 2], 4)?;
        merged.merge_batch(&partial.state((1..4).into())?, &[0, 2, 2], 4)?;
        assert_sums(
            &merged.evaluate((0..4).into())?,
            &[Some(0), None, Some(11), None],
        );
        Ok(())
    }

    #[test]
    fn sum_float_updates_and_merges_sliced_input() -> Result<()> {
        let mut accumulator = SumAccumulator::<Float64Type>::new();
        let values: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(99.0),
            Some(1.5),
            None,
            Some(-0.5),
            Some(2.25),
        ]));
        accumulator.update_batch(&[values.slice(1, 4)], &[0, 1, 0, 2], 3)?;
        let state = accumulator.state((0..3).into())?;
        accumulator.merge_batch(&state, &[2, 1, 0], 3)?;
        let output = accumulator.evaluate((0..3).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<Float64Array>().unwrap(),
            &Float64Array::from(vec![Some(3.25), None, Some(3.25)])
        );
        Ok(())
    }

    #[test]
    fn sum_empty_inputs_produce_null_and_empty_ranges() -> Result<()> {
        let mut accumulator = SumAccumulator::<Int64Type>::new();
        assert_sums(&accumulator.evaluate((0..0).into())?, &[]);
        let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        accumulator.update_batch(std::slice::from_ref(&empty), &[], 1)?;
        accumulator.merge_batch(&[empty], &[], 1)?;
        assert_sums(&accumulator.evaluate((0..1).into())?, &[None]);
        assert_sums(&accumulator.state((1..1).into())?, &[]);
        Ok(())
    }

    #[test]
    fn sum_reports_integer_overflow_during_update_and_merge() -> Result<()> {
        for (initial, delta) in [(i64::MAX, 1), (i64::MIN, -1)] {
            for merge in [false, true] {
                let mut accumulator = SumAccumulator::<Int64Type>::new();
                let values: ArrayRef = Arc::new(Int64Array::from(vec![initial]));
                accumulator.update_batch(&[values], &[0], 1)?;
                let values: ArrayRef = Arc::new(Int64Array::from(vec![delta]));
                let result = if merge {
                    accumulator.merge_batch(&[values], &[0], 1)
                } else {
                    accumulator.update_batch(&[values], &[0], 1)
                };
                assert!(matches!(result, Err(ComputeError::ArrowError(_))));
                assert_sums(&accumulator.evaluate((0..1).into())?, &[Some(initial)]);
            }
        }
        Ok(())
    }

    #[test]
    fn sum_validates_arguments_lengths_and_group_growth() -> Result<()> {
        let mut accumulator = SumAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        assert!(accumulator.update_batch(&[], &[], 0).is_err());
        assert!(
            accumulator
                .update_batch(&[values.clone(), values.clone()], &[0], 1)
                .is_err()
        );
        let wrong: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        assert!(accumulator.update_batch(&[wrong], &[0], 1).is_err());
        assert!(
            accumulator
                .update_batch(std::slice::from_ref(&values), &[], 1)
                .is_err()
        );
        assert!(
            accumulator
                .merge_batch(std::slice::from_ref(&values), &[0, 0], 1)
                .is_err()
        );
        accumulator.update_batch(&[values], &[0], 1)?;
        assert!(accumulator.resize(0).is_err());
        assert_sums(&accumulator.evaluate((0..1).into())?, &[Some(1)]);
        Ok(())
    }
}
