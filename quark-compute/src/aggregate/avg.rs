use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, Float64Array,
        PrimitiveArray, UInt64Array,
    },
    datatypes::UInt64Type,
};

use crate::{Result, aggregate::Accumulator, internal_err};

/// Allows for converting `T::Native` into `f64`
pub trait AvgNative: ArrowNativeTypeOp {
    fn as_f64(self) -> f64;
}

impl AvgNative for i64 {
    fn as_f64(self) -> f64 {
        self as f64
    }
}

impl AvgNative for f64 {
    fn as_f64(self) -> f64 {
        self
    }
}

/// Keeps an average for all groups.
/// Internal state may be represented by either Float64 or Int64,
/// but the output will always be Float64
#[derive(Debug)]
pub struct AvgAccumulator<T: ArrowPrimitiveType> {
    sums: Vec<T::Native>,
    counts: Vec<u64>,
}

impl<T: ArrowPrimitiveType> AvgAccumulator<T> {
    pub fn new() -> Self {
        Self {
            sums: Vec::new(),
            counts: Vec::new(),
        }
    }
    pub fn resize(&mut self, total_groups: usize) -> Result<()> {
        if self.sums.len() > total_groups {
            return internal_err!("Total groups less than number of sums");
        }
        if self.counts.len() > total_groups {
            return internal_err!("Total groups less than number of counts");
        }

        self.sums.resize(total_groups, T::Native::ZERO);
        self.counts.resize(total_groups, 0);

        Ok(())
    }
}

impl<T: ArrowPrimitiveType> Default for AvgAccumulator<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Accumulator for AvgAccumulator<T>
where
    T: ArrowPrimitiveType,
    T::Native: AvgNative,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let [array] = values else {
            return internal_err!("AVG expected 1 argument, got: {}", values.len());
        };
        let array = match array.as_any().downcast_ref::<PrimitiveArray<T>>() {
            Some(prim) => Ok(prim),
            None => internal_err!("AVG expected PrimitiveArray"),
        }?;
        if array.len() != group_indices.len() {
            return internal_err!("AVG values and group indices have different lengths");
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
                self.counts[0] = self.counts[0].add_checked(vals.len() as u64)?;
                self.sums[0] = acc;
            } else {
                for (&v, &group) in vals.iter().zip(group_indices) {
                    self.sums[group] = self.sums[group].add_checked(v)?;
                    self.counts[group] = self.counts[group].add_checked(1)?;
                }
            }
        } else {
            for (value, &group) in array.iter().zip(group_indices) {
                if let Some(v) = value {
                    self.sums[group] = self.sums[group].add_checked(v)?;
                    self.counts[group] = self.counts[group].add_checked(1)?;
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
        let [sums, counts] = values else {
            return internal_err!("AVG merge_batch expected 2 arguments, got {}", values.len());
        };

        if sums.len() != counts.len() {
            return internal_err!("AVG sums and counts have differing lengths");
        }

        if sums.len() != group_indices.len() {
            return internal_err!("AVG sums and group indices have different lengths");
        }

        let sums = match sums.as_primitive_opt::<T>() {
            Some(prim) => prim,
            None => return internal_err!("AVG sums expected to be PrimitiveArray"),
        };

        let counts = match counts.as_primitive_opt::<UInt64Type>() {
            Some(prim) => prim,
            None => return internal_err!("AVG counts expected to be PrimitiveArray"),
        };

        self.resize(total_groups)?;

        for ((sum, count), &group_index) in sums.iter().zip(counts).zip(group_indices) {
            match (sum, count) {
                (Some(sum), Some(count)) => {
                    self.sums[group_index] = self.sums[group_index].add_checked(sum)?;
                    self.counts[group_index] = self.counts[group_index].add_checked(count)?;
                }
                _ => return internal_err!("Unexpected NULL in Sum or Count arrays"),
            }
        }

        Ok(())
    }

    /// The state will contain zeroes for unseen groups
    fn state(&self, groups: std::range::Range<usize>) -> Result<Vec<ArrayRef>> {
        Ok(vec![
            Arc::new(PrimitiveArray::<T>::new(
                self.sums[groups].to_vec().into(),
                None,
            )),
            Arc::new(UInt64Array::from(self.counts[groups].to_vec())),
        ])
    }

    fn evaluate(&self, groups: std::range::Range<usize>) -> Result<Vec<ArrayRef>> {
        let averages = self.sums[groups]
            .iter()
            .zip(&self.counts[groups])
            .map(|(&sum, &count)| {
                if count == 0 {
                    None
                } else {
                    Some(sum.as_f64() / count as f64)
                }
            })
            .collect::<Float64Array>();
        Ok(vec![Arc::new(averages)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ComputeError;
    use arrow::{
        array::Int64Array,
        datatypes::{Float64Type, Int64Type},
    };

    fn assert_averages(arrays: &[ArrayRef], expected: &[Option<f64>]) {
        assert_eq!(arrays.len(), 1);
        assert_eq!(
            arrays[0].as_any().downcast_ref::<Float64Array>().unwrap(),
            &Float64Array::from(expected.to_vec())
        );
    }

    fn int_state(sums: Vec<i64>, counts: Vec<u64>) -> Vec<ArrayRef> {
        vec![
            Arc::new(Int64Array::from(sums)),
            Arc::new(UInt64Array::from(counts)),
        ]
    }

    #[test]
    fn integer_avg_tracks_non_null_counts_and_grows_across_batches() -> Result<()> {
        let mut accumulator = AvgAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(2),
            None,
            Some(3),
            Some(-2),
            Some(2),
            None,
        ]));
        accumulator.update_batch(&[values], &[0, 0, 0, 1, 1, 2], 3)?;
        assert_averages(
            &accumulator.evaluate((0..3).into())?,
            &[Some(2.5), Some(0.0), None],
        );

        let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7), Some(-3)]));
        accumulator.update_batch(&[values], &[0, 0, 3], 5)?;
        assert_averages(
            &accumulator.evaluate((0..5).into())?,
            &[Some(4.0), Some(0.0), None, Some(-3.0), None],
        );

        let state = accumulator.state((1..4).into())?;
        assert_eq!(state.len(), 2);
        assert_eq!(
            state[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(vec![0, 0, -3])
        );
        assert_eq!(
            state[1].as_any().downcast_ref::<UInt64Array>().unwrap(),
            &UInt64Array::from(vec![2, 0, 1])
        );
        assert_averages(
            &accumulator.evaluate((1..4).into())?,
            &[Some(0.0), None, Some(-3.0)],
        );
        // A previously returned state is a snapshot, not a view into mutable state.
        let values: ArrayRef = Arc::new(Int64Array::from(vec![5]));
        accumulator.update_batch(&[values], &[3], 5)?;
        assert_eq!(
            state[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(2),
            -3
        );
        assert_averages(&accumulator.evaluate((3..4).into())?, &[Some(1.0)]);
        Ok(())
    }

    #[test]
    fn avg_merges_unequal_partition_counts_in_either_order() -> Result<()> {
        let mut first = AvgAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None, Some(4)]));
        first.update_batch(&[values], &[0, 0, 1], 3)?;
        let mut second = AvgAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(2),
            Some(4),
            Some(8),
            None,
            None,
        ]));
        second.update_batch(&[values], &[0, 0, 0, 0, 1], 3)?;

        for reverse in [false, true] {
            let mut states = [first.state((0..3).into())?, second.state((0..3).into())?];
            if reverse {
                states.reverse();
            }
            let mut merged = AvgAccumulator::<Int64Type>::new();
            for state in states {
                merged.merge_batch(&state, &[1, 0, 2], 4)?;
            }
            // (10 + 2 + 4 + 8) / 4 = 6, not the mean of the two partial means.
            assert_averages(
                &merged.evaluate((0..4).into())?,
                &[Some(4.0), Some(6.0), None, None],
            );
            // A nonzero-offset state range remains valid merge input.
            let mut final_stage = AvgAccumulator::<Int64Type>::new();
            final_stage.merge_batch(&merged.state((1..4).into())?, &[0, 1, 1], 2)?;
            assert_averages(&final_stage.evaluate((0..2).into())?, &[Some(6.0), None]);
        }
        Ok(())
    }

    #[test]
    fn float_avg_handles_sliced_inputs_and_native_partial_state() -> Result<()> {
        let mut accumulator = AvgAccumulator::<Float64Type>::new();
        let values: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(99.0),
            Some(1.5),
            None,
            Some(-0.5),
            Some(2.25),
        ]));
        accumulator.update_batch(&[values.slice(1, 4)], &[0, 1, 0, 2], 3)?;
        assert_averages(
            &accumulator.evaluate((0..3).into())?,
            &[Some(0.5), None, Some(2.25)],
        );
        let state = accumulator.state((0..3).into())?;
        assert_eq!(
            state[0].as_any().downcast_ref::<Float64Array>().unwrap(),
            &Float64Array::from(vec![1.0, 0.0, 2.25])
        );
        assert_eq!(
            state[1].as_any().downcast_ref::<UInt64Array>().unwrap(),
            &UInt64Array::from(vec![2, 0, 1])
        );

        let mut merged = AvgAccumulator::<Float64Type>::new();
        merged.merge_batch(&state, &[0, 1, 0], 2)?;
        assert_averages(&merged.evaluate((0..2).into())?, &[Some(3.25 / 3.0), None]);
        Ok(())
    }

    #[test]
    fn avg_empty_inputs_and_all_null_groups_produce_null() -> Result<()> {
        let mut accumulator = AvgAccumulator::<Int64Type>::new();
        assert_averages(&accumulator.evaluate((0..0).into())?, &[]);
        let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        accumulator.update_batch(&[empty], &[], 1)?;
        assert_averages(&accumulator.evaluate((0..1).into())?, &[None]);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![None, None]));
        accumulator.update_batch(&[values], &[0, 1], 2)?;
        let state = accumulator.state((0..2).into())?;
        assert_eq!(
            state[0].as_any().downcast_ref::<Int64Array>().unwrap(),
            &Int64Array::from(vec![0, 0])
        );
        assert_eq!(
            state[1].as_any().downcast_ref::<UInt64Array>().unwrap(),
            &UInt64Array::from(vec![0, 0])
        );
        accumulator.merge_batch(&state, &[0, 1], 2)?;
        let empty_state = accumulator.state((1..1).into())?;
        assert!(empty_state.iter().all(|array| array.is_empty()));
        accumulator.merge_batch(&empty_state, &[], 2)?;
        assert_averages(&accumulator.evaluate((0..2).into())?, &[None, None]);
        assert_averages(&accumulator.evaluate((2..2).into())?, &[]);
        Ok(())
    }

    #[test]
    fn avg_validates_update_arguments_and_group_growth() -> Result<()> {
        let mut accumulator = AvgAccumulator::<Int64Type>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![2]));
        assert!(accumulator.update_batch(&[], &[], 0).is_err());
        assert!(
            accumulator
                .update_batch(&[values.clone(), values.clone()], &[0], 1)
                .is_err()
        );
        let wrong: ArrayRef = Arc::new(Float64Array::from(vec![2.0]));
        assert!(accumulator.update_batch(&[wrong], &[0], 1).is_err());
        for groups in [vec![], vec![0, 0]] {
            assert!(
                accumulator
                    .update_batch(std::slice::from_ref(&values), &groups, 1)
                    .is_err()
            );
        }
        accumulator.update_batch(&[values], &[0], 1)?;
        assert!(accumulator.resize(0).is_err());
        assert_averages(&accumulator.evaluate((0..1).into())?, &[Some(2.0)]);
        Ok(())
    }

    #[test]
    fn avg_rejects_malformed_partial_states() {
        let mut invalid = vec![
            vec![],
            vec![Arc::new(Int64Array::from(vec![2])) as ArrayRef],
            int_state(vec![2], vec![]),
            int_state(vec![2, 3], vec![1, 1]),
        ];
        let mut extra = int_state(vec![2], vec![1]);
        extra.push(Arc::new(UInt64Array::from(vec![1])));
        invalid.push(extra);
        invalid.push(vec![
            Arc::new(Float64Array::from(vec![2.0])),
            Arc::new(UInt64Array::from(vec![1])),
        ]);
        invalid.push(vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int64Array::from(vec![1])),
        ]);
        for (sum, count) in [(None, Some(1)), (Some(2), None), (None, None)] {
            invalid.push(vec![
                Arc::new(Int64Array::from(vec![sum])),
                Arc::new(UInt64Array::from(vec![count])),
            ]);
        }
        for state in invalid {
            let mut accumulator = AvgAccumulator::<Int64Type>::new();
            assert!(accumulator.merge_batch(&state, &[0], 1).is_err());
        }
    }

    #[test]
    fn avg_reports_sum_and_count_overflow_on_update_and_merge() -> Result<()> {
        for (initial, delta) in [(i64::MAX, 1), (i64::MIN, -1)] {
            for merge in [false, true] {
                let mut accumulator = AvgAccumulator::<Int64Type>::new();
                accumulator.merge_batch(&int_state(vec![initial], vec![1]), &[0], 1)?;
                let result = if merge {
                    accumulator.merge_batch(&int_state(vec![delta], vec![1]), &[0], 1)
                } else {
                    let values: ArrayRef = Arc::new(Int64Array::from(vec![delta]));
                    accumulator.update_batch(&[values], &[0], 1)
                };
                assert!(matches!(result, Err(ComputeError::ArrowError(_))));
            }
        }
        for merge in [false, true] {
            let mut accumulator = AvgAccumulator::<Int64Type>::new();
            accumulator.merge_batch(&int_state(vec![0], vec![u64::MAX]), &[0], 1)?;
            let result = if merge {
                accumulator.merge_batch(&int_state(vec![0], vec![1]), &[0], 1)
            } else {
                let values: ArrayRef = Arc::new(Int64Array::from(vec![0]));
                accumulator.update_batch(&[values], &[0], 1)
            };
            assert!(matches!(result, Err(ComputeError::ArrowError(_))));
        }
        Ok(())
    }
}
