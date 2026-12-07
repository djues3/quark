//! Deterministic routing of whole partial-state rows, outside the operator tree.
//!
//! Hash contract v2: SHA-256 from the workspace's sha2 crate, over
//! `quark-shuffle-v2\0`, then the key count as little-endian
//! u64, then keys in tuple order. Each key starts with a type tag (Int64=1,
//! Float64=2, Utf8=3, Boolean=4, Timestamp=5) and a validity byte (null=0, present=1).
//! Present numbers use eight little-endian bytes, strings use a little-endian
//! u64 byte length followed by UTF-8, and booleans use one byte (false=0/true=1).
//! Floats preserve all bits, including signed zeros and NaN payloads, matching
//! v2 group identity. Names, metadata, state values, and local group IDs do not
//! participate. The first eight digest bytes are interpreted as a little-endian
//! u64; destination is that value modulo partition count. Global rows bypass
//! hashing and always go to destination 0.
//!
//! This deliberately differs from the row engine's DefaultHasher partition
//! numbers. A job must use one engine and one hash contract throughout. Changes
//! to this encoding require a new contract version and updated contract tests.
//!
//! Only nonempty destinations are returned. Callers accumulate these batches
//! across the complete producer stream and omit artifacts for destinations
//! that received no rows. A neutral global state is a real row, not an empty
//! partition. No IPC, uploads, or empty-input fallback happen here.

use std::{collections::BTreeMap, sync::Arc};

use arrow::array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow::compute::{TakeOptions, take};
use arrow::datatypes::DataType;
use quark_plan::ShuffleSpec;
use sha2::{Digest, Sha256};

use crate::{
    Result, aggregate::physical::AggregateStateLayout, error::ComputeError,
    schema::TIMESTAMP_DATA_TYPE,
};

#[derive(Debug)]
pub struct PartitionBatch {
    pub partition_index: u32,
    pub batch: RecordBatch,
}

pub struct ShufflePartitioner {
    layout: Arc<AggregateStateLayout>,
    partition_count: u32,
}

impl ShufflePartitioner {
    pub fn try_new(layout: Arc<AggregateStateLayout>, partition_count: u32) -> Result<Self> {
        validate_partition_count(partition_count)?;
        for field in &layout.schema().fields()[..layout.group_count()] {
            if !matches!(
                field.data_type(),
                DataType::Int64 | DataType::Float64 | DataType::Utf8 | DataType::Boolean
            ) && *field.data_type() != TIMESTAMP_DATA_TYPE
            {
                return Err(ComputeError::UnsupportedDataType(field.data_type().clone()));
            }
        }
        Ok(Self {
            layout,
            partition_count,
        })
    }

    /// Selects complete rows, retaining the incoming schema and row order within
    /// each destination. Results are sparse and sorted by partition index.
    pub fn partition(&self, batch: &RecordBatch) -> Result<Vec<PartitionBatch>> {
        self.layout.validate_input(&batch.schema())?;
        if batch.num_rows() == 0 {
            return Ok(vec![]);
        }
        if self.layout.group_count() == 0 || self.partition_count == 1 {
            return Ok(vec![PartitionBatch {
                partition_index: 0,
                batch: batch.clone(),
            }]);
        }
        let keys = batch.columns()[..self.layout.group_count()]
            .iter()
            .map(|array| KeyColumn::try_new(array.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        // Avoid allocating partition_count buckets, especially for sparse output.
        let mut rows: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
        for row in 0..batch.num_rows() {
            let partition = (hash_row(&keys, row) % u64::from(self.partition_count)) as u32;
            rows.entry(partition).or_default().push(row as u64);
        }
        rows.into_iter()
            .map(|(partition_index, rows)| {
                let row_count = rows.len();
                let indices = UInt64Array::from(rows);
                let columns = batch
                    .columns()
                    .iter()
                    .map(|array| {
                        take(
                            array.as_ref(),
                            &indices,
                            Some(TakeOptions { check_bounds: true }),
                        )
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let batch = RecordBatch::try_new_with_options(
                    batch.schema(),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(row_count)),
                )?;
                Ok(PartitionBatch {
                    partition_index,
                    batch,
                })
            })
            .collect()
    }
}

/// Stable artifact naming only; this does not create or upload an artifact.
pub fn partition_path(
    shuffle: &ShuffleSpec,
    partition_index: u32,
    task_id: &str,
) -> Result<String> {
    validate_partition_count(shuffle.partition_count)?;
    if partition_index >= shuffle.partition_count {
        return Err(ComputeError::PlanError(
            "Shuffle partition index out of range".into(),
        ));
    }
    if task_id.is_empty()
        || task_id.contains('/')
        || task_id.contains('\\')
        || task_id == "."
        || task_id == ".."
    {
        return Err(ComputeError::PlanError(
            "Shuffle task ID must be a nonempty path segment".into(),
        ));
    }
    Ok(format!(
        "{}/partition-{partition_index}/part-{task_id}.arrow",
        shuffle.base_path.trim_end_matches('/')
    ))
}

fn validate_partition_count(count: u32) -> Result<()> {
    if count == 0 {
        return Err(ComputeError::PlanError(
            "Shuffle partition count must be greater than zero".into(),
        ));
    }
    Ok(())
}

enum KeyColumn<'a> {
    Int64(&'a Int64Array),
    Float64(&'a Float64Array),
    Utf8(&'a StringArray),
    Boolean(&'a BooleanArray),
    Timestamp(&'a TimestampMicrosecondArray),
}

impl<'a> KeyColumn<'a> {
    fn try_new(array: &'a dyn Array) -> Result<Self> {
        let any = array.as_any();
        if let Some(array) = any.downcast_ref::<Int64Array>() {
            return Ok(Self::Int64(array));
        }
        if let Some(array) = any.downcast_ref::<Float64Array>() {
            return Ok(Self::Float64(array));
        }
        if let Some(array) = any.downcast_ref::<StringArray>() {
            return Ok(Self::Utf8(array));
        }
        if let Some(array) = any.downcast_ref::<BooleanArray>() {
            return Ok(Self::Boolean(array));
        }
        if let Some(array) = any.downcast_ref::<TimestampMicrosecondArray>() {
            return Ok(Self::Timestamp(array));
        }
        Err(ComputeError::UnsupportedDataType(array.data_type().clone()))
    }

    fn encode_into(&self, row: usize, hash: &mut Sha256) {
        let (tag, array): (u8, &dyn Array) = match self {
            Self::Int64(a) => (1, *a),
            Self::Float64(a) => (2, *a),
            Self::Utf8(a) => (3, *a),
            Self::Boolean(a) => (4, *a),
            Self::Timestamp(a) => (5, *a),
        };
        hash.update([tag, u8::from(!array.is_null(row))]);
        if array.is_null(row) {
            return;
        }
        match self {
            Self::Int64(a) => hash.update(a.value(row).to_le_bytes()),
            Self::Float64(a) => hash.update(a.value(row).to_bits().to_le_bytes()),
            Self::Utf8(a) => {
                let value = a.value(row).as_bytes();
                hash.update((value.len() as u64).to_le_bytes());
                hash.update(value);
            }
            Self::Boolean(a) => hash.update([u8::from(a.value(row))]),
            Self::Timestamp(a) => hash.update(a.value(row).to_le_bytes()),
        }
    }
}

fn hash_row(keys: &[KeyColumn<'_>], row: usize) -> u64 {
    let mut hash = Sha256::new();
    hash.update(b"quark-shuffle-v2\0");
    hash.update((keys.len() as u64).to_le_bytes());
    for key in keys {
        key.encode_into(row, &mut hash);
    }
    let digest = hash.finalize();
    let mut prefix = [0; 8];
    prefix.copy_from_slice(&digest[..8]);
    u64::from_le_bytes(prefix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::ArrayRef;

    fn hash(arrays: Vec<ArrayRef>, row: usize) -> u64 {
        let keys = arrays
            .iter()
            .map(|array| KeyColumn::try_new(array.as_ref()).unwrap())
            .collect::<Vec<_>>();
        hash_row(&keys, row)
    }

    #[test]
    fn equivalent_keys_hash_identically_across_slices() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![None, Some(-42), None, Some(-42)])),
            Arc::new(StringArray::from(vec![
                None,
                Some("λ🙂"),
                None,
                Some("λ🙂"),
            ])),
            Arc::new(BooleanArray::from(vec![None, Some(true), None, Some(true)])),
            Arc::new(Float64Array::from(vec![None, Some(-0.0), None, Some(-0.0)])),
        ];
        let sliced = arrays
            .iter()
            .map(|array| array.slice(2, 2))
            .collect::<Vec<_>>();
        for row in 0..2 {
            assert_eq!(hash(arrays.clone(), row), hash(arrays.clone(), row + 2));
            assert_eq!(hash(arrays.clone(), row), hash(sliced.clone(), row));
        }
    }

    #[test]
    fn key_encoding_distinguishes_types_nulls_tuple_boundaries_and_float_bits() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![None, Some(0), Some(-42)])),
            Arc::new(StringArray::from(vec![None, Some(""), Some("λ🙂")])),
            Arc::new(BooleanArray::from(vec![None, Some(false), Some(true)])),
            Arc::new(Float64Array::from(vec![None, Some(0.0), Some(-0.0)])),
        ];
        let hashes = arrays
            .iter()
            .flat_map(|array| (0..array.len()).map(|row| hash(vec![array.clone()], row)))
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(
            hashes.len(),
            arrays.iter().map(|array| array.len()).sum::<usize>()
        );

        let first: ArrayRef = Arc::new(StringArray::from(vec!["ab", "a", "c"]));
        let second: ArrayRef = Arc::new(StringArray::from(vec!["c", "bc", "ab"]));
        assert_ne!(
            hash(vec![first.clone(), second.clone()], 0),
            hash(vec![first.clone(), second.clone()], 1)
        );
        assert_ne!(
            hash(vec![first.clone(), second.clone()], 0),
            hash(vec![second, first], 0)
        );

        let floats: ArrayRef = Arc::new(Float64Array::from(vec![
            f64::from_bits(0x7ff8000000000001),
            f64::from_bits(0x7ff8000000000002),
        ]));
        assert_ne!(hash(vec![floats.clone()], 0), hash(vec![floats], 1));
    }
}
