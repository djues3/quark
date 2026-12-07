use std::{cmp::Ordering, range::Range, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, BooleanBufferBuilder, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    },
    buffer::NullBuffer,
};

use crate::{Result, aggregate::Accumulator, internal_err};

pub trait MinMaxValue: Default + Sized + Send + Sync {
    type Array: Array;
    type Input<'a>: Copy
    where
        Self: 'a;

    fn downcast(array: &ArrayRef) -> Result<&Self::Array>;

    /// Reads a value after the caller has checked that the row is non-null.
    fn value<'a>(array: &'a Self::Array, row: usize) -> Self::Input<'a>;

    /// Compares the incoming value against the current group value.
    fn compare(value: Self::Input<'_>, current: &Self) -> Ordering;
    fn replace(current: &mut Self, value: Self::Input<'_>);

    /// Values and validity must have the same length.
    fn to_array(values: &[Self], validity: NullBuffer) -> Result<ArrayRef>;
}

macro_rules! impl_numeric_value {
    ($native:ty, $array:ty, $compare:expr) => {
        impl MinMaxValue for $native {
            type Array = $array;
            type Input<'a> = Self;

            fn downcast(array: &ArrayRef) -> Result<&Self::Array> {
                match array.as_any().downcast_ref::<Self::Array>() {
                    Some(array) => Ok(array),
                    None => internal_err!("MIN/MAX expected {}", stringify!($array)),
                }
            }

            fn value<'a>(array: &'a Self::Array, row: usize) -> Self::Input<'a> {
                array.value(row)
            }

            fn compare(value: Self::Input<'_>, current: &Self) -> Ordering {
                ($compare)(&value, current)
            }

            fn replace(current: &mut Self, value: Self::Input<'_>) {
                *current = value;
            }

            fn to_array(values: &[Self], validity: NullBuffer) -> Result<ArrayRef> {
                Ok(Arc::new(Self::Array::new(
                    values.to_vec().into(),
                    Some(validity),
                )))
            }
        }
    };
}

impl_numeric_value!(i64, Int64Array, i64::cmp);
// `total_cmp` defines a total ordering over floats
impl_numeric_value!(f64, Float64Array, f64::total_cmp);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimestampMicros(pub i64);

impl MinMaxValue for TimestampMicros {
    type Array = TimestampMicrosecondArray;
    type Input<'a> = i64;

    fn downcast(array: &ArrayRef) -> Result<&Self::Array> {
        match array.as_any().downcast_ref::<Self::Array>() {
            Some(array) => Ok(array),
            None => internal_err!("MIN/MAX expected TimestampMicrosecondArray"),
        }
    }

    fn value<'a>(array: &'a Self::Array, row: usize) -> Self::Input<'a> {
        array.value(row)
    }

    fn compare(value: Self::Input<'_>, current: &Self) -> Ordering {
        value.cmp(&current.0)
    }

    fn replace(current: &mut Self, value: Self::Input<'_>) {
        current.0 = value;
    }

    fn to_array(values: &[Self], validity: NullBuffer) -> Result<ArrayRef> {
        let raw: Vec<i64> = values.iter().map(|v| v.0).collect();
        Ok(Arc::new(TimestampMicrosecondArray::new(
            raw.into(),
            Some(validity),
        )))
    }
}

impl MinMaxValue for String {
    type Array = StringArray;
    type Input<'a> = &'a str;

    fn downcast(array: &ArrayRef) -> Result<&Self::Array> {
        match array.as_any().downcast_ref::<Self::Array>() {
            Some(array) => Ok(array),
            None => internal_err!("MIN/MAX expected StringArray"),
        }
    }

    fn value<'a>(array: &'a Self::Array, row: usize) -> Self::Input<'a> {
        array.value(row)
    }

    fn compare(value: Self::Input<'_>, current: &Self) -> Ordering {
        value.cmp(current.as_str())
    }

    fn replace(current: &mut Self, value: Self::Input<'_>) {
        current.clear();
        current.push_str(value);
    }

    fn to_array(values: &[Self], validity: NullBuffer) -> Result<ArrayRef> {
        let array = StringArray::from_iter(
            values
                .iter()
                .enumerate()
                .map(|(index, value)| validity.is_valid(index).then_some(value.as_str())),
        );
        Ok(Arc::new(array))
    }
}

/// Grouped MIN/MAX state. Invalid groups contain placeholders.
#[derive(Debug)]
pub struct ExtremumAccumulator<T: MinMaxValue, const IS_MIN: bool> {
    values: Vec<T>,
    validity: BooleanBufferBuilder,
}

pub type MinAccumulator<T> = ExtremumAccumulator<T, true>;
pub type MaxAccumulator<T> = ExtremumAccumulator<T, false>;

impl<T: MinMaxValue, const IS_MIN: bool> ExtremumAccumulator<T, IS_MIN> {
    pub fn new() -> Self {
        Self {
            values: Vec::new(),
            validity: BooleanBufferBuilder::new(0),
        }
    }

    fn resize(&mut self, total_groups: usize) -> Result<()> {
        if self.values.len() > total_groups {
            return internal_err!("Total groups less than number of extrema");
        }
        self.values.resize_with(total_groups, T::default);
        self.validity.resize(total_groups);
        Ok(())
    }
}

impl<T: MinMaxValue, const IS_MIN: bool> Default for ExtremumAccumulator<T, IS_MIN> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: MinMaxValue, const IS_MIN: bool> Accumulator for ExtremumAccumulator<T, IS_MIN> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let [array] = values else {
            return internal_err!("MIN/MAX expected 1 argument, got: {}", values.len());
        };

        let array = T::downcast(array)?;
        if array.len() != group_indices.len() {
            return internal_err!("MIN/MAX values and group indices have different lengths");
        }

        self.resize(total_groups)?;

        let direction = if IS_MIN {
            Ordering::Less
        } else {
            Ordering::Greater
        };

        for (row, &group) in group_indices.iter().enumerate() {
            if array.is_null(row) {
                continue;
            }
            let value = T::value(array, row);
            if !self.validity.get_bit(group) || T::compare(value, &self.values[group]) == direction
            {
                T::replace(&mut self.values[group], value);
                self.validity.set_bit(group, true);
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

    fn state(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        let validity = self
            .validity
            .finish_cloned()
            .slice(groups.start, groups.end - groups.start);

        Ok(vec![T::to_array(
            &self.values[groups],
            NullBuffer::new(validity),
        )?])
    }

    fn evaluate(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        self.state(groups)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grouped_integer_extrema_and_partial_merges() -> Result<()> {
        for is_min in [true, false] {
            let mut partial: Box<dyn Accumulator> = if is_min {
                Box::new(MinAccumulator::<i64>::new())
            } else {
                Box::new(MaxAccumulator::<i64>::new())
            };
            let values: ArrayRef = Arc::new(Int64Array::from(vec![
                Some(5),
                Some(9),
                Some(-3),
                Some(-7),
                None,
            ]));
            partial.update_batch(&[values], &[0, 0, 1, 1, 2], 3)?;
            let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(6), Some(-5), Some(12)]));
            partial.update_batch(&[values], &[0, 1, 3], 4)?;
            let output = partial.evaluate((0..4).into())?;
            let expected = if is_min {
                vec![Some(5), Some(-7), None, Some(12)]
            } else {
                vec![Some(9), Some(-3), None, Some(12)]
            };
            assert_eq!(
                output[0].as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(expected)
            );

            let mut merged: Box<dyn Accumulator> = if is_min {
                Box::new(MinAccumulator::<i64>::new())
            } else {
                Box::new(MaxAccumulator::<i64>::new())
            };
            merged.merge_batch(&partial.state((1..4).into())?, &[0, 1, 0], 3)?;
            let output = merged.evaluate((0..3).into())?;
            assert_eq!(
                output[0].as_any().downcast_ref::<Int64Array>().unwrap(),
                &Int64Array::from(vec![Some(if is_min { -7 } else { 12 }), None, None])
            );
        }
        Ok(())
    }

    #[test]
    fn string_extrema_preserve_empty_strings_and_null_groups() -> Result<()> {
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("pear"),
            Some("apple"),
            None,
            Some(""),
            Some("z"),
        ]));
        let mut min = MinAccumulator::<String>::new();
        let mut max = MaxAccumulator::<String>::new();
        min.update_batch(std::slice::from_ref(&values), &[0, 0, 1, 2, 2], 3)?;
        max.update_batch(&[values], &[0, 0, 1, 2, 2], 3)?;
        let output = min.evaluate((0..3).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec![Some("apple"), None, Some("")])
        );
        let output = max.evaluate((0..3).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec![Some("pear"), None, Some("z")])
        );
        min.merge_batch(&max.state((1..3).into())?, &[1, 0], 3)?;
        let output = min.evaluate((0..3).into())?;
        assert_eq!(
            output[0].as_any().downcast_ref::<StringArray>().unwrap(),
            &StringArray::from(vec![Some("apple"), None, Some("")])
        );
        Ok(())
    }

    #[test]
    fn float_extrema_use_total_order_across_merges() -> Result<()> {
        for is_min in [true, false] {
            for reverse in [true, false] {
                let mut accumulator: Box<dyn Accumulator> = if is_min {
                    Box::new(MinAccumulator::<f64>::new())
                } else {
                    Box::new(MaxAccumulator::<f64>::new())
                };
                let mut batches = [vec![f64::NAN, -0.0], vec![1.0, 0.0]];
                if reverse {
                    batches.reverse();
                }
                for batch in batches {
                    let values: ArrayRef = Arc::new(Float64Array::from(batch));
                    accumulator.merge_batch(&[values], &[0, 1], 2)?;
                }
                let output = accumulator.evaluate((0..2).into())?;
                let output = output[0].as_any().downcast_ref::<Float64Array>().unwrap();
                assert_eq!(
                    output.value(0).to_bits(),
                    if is_min { 1.0_f64 } else { f64::NAN }.to_bits()
                );
                assert_eq!(
                    output.value(1).to_bits(),
                    if is_min { -0.0_f64 } else { 0.0_f64 }.to_bits()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn validates_inputs_and_handles_empty_batches() -> Result<()> {
        let mut accumulator = MinAccumulator::<i64>::new();
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        assert!(accumulator.update_batch(&[], &[], 0).is_err());
        assert!(
            accumulator
                .update_batch(&[values.clone(), values.clone()], &[0], 1)
                .is_err()
        );
        assert!(accumulator.update_batch(&[values], &[], 1).is_err());
        let wrong: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        assert!(accumulator.update_batch(&[wrong], &[0], 1).is_err());
        let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        accumulator.update_batch(std::slice::from_ref(&empty), &[], 1)?;
        assert!(accumulator.update_batch(&[empty], &[], 0).is_err());
        let output = accumulator.evaluate((0..1).into())?;
        assert!(output[0].is_null(0));
        assert_eq!(accumulator.state((1..1).into())?[0].len(), 0);
        Ok(())
    }
}
