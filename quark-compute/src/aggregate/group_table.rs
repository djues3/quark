//! Append-only, insertion-ordered group identity local to one execution.

use std::ops::Range;

use ahash::RandomState;
use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use arrow_row::{OwnedRow, RowConverter, SortField};
use hashbrown::HashTable;

use crate::Result;
use crate::error::ComputeError;

pub struct GroupTable {
    kind: GroupTableKind,
}

enum GroupTableKind {
    Global,
    Keyed {
        types: Vec<DataType>,
        converter: RowConverter,
        hasher: RandomState,
        table: HashTable<usize>,
        keys: Vec<OwnedRow>,
    },
}

impl GroupTable {
    pub fn try_new(types: Vec<DataType>) -> Result<Self> {
        let kind = if types.is_empty() {
            // One group exists even before consuming any rows.
            GroupTableKind::Global
        } else {
            let fields = types.iter().cloned().map(SortField::new).collect();
            GroupTableKind::Keyed {
                types,
                converter: RowConverter::new(fields)?,
                hasher: RandomState::new(),
                table: HashTable::new(),
                keys: Vec::new(),
            }
        };
        Ok(Self { kind })
    }

    pub fn len(&self) -> usize {
        match &self.kind {
            GroupTableKind::Global => 1,
            GroupTableKind::Keyed { keys, .. } => keys.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Inserts the provided rows into the group table. Returns one group index
    /// per row, in input order. Indices stay stable and are below `self.len()`.
    pub fn intern(&mut self, columns: &[ArrayRef], num_rows: usize) -> Result<Vec<usize>> {
        match &mut self.kind {
            GroupTableKind::Global => {
                if !columns.is_empty() {
                    return Err(ComputeError::InternalError(
                        "Global group expected no key columns".into(),
                    ));
                }
                Ok(vec![0; num_rows])
            }
            GroupTableKind::Keyed {
                types,
                converter,
                hasher,
                table,
                keys,
            } => {
                // Check before Arrow conversion or mutating the table.
                if columns.len() != types.len() {
                    return Err(ComputeError::InternalError(format!(
                        "Group keys expected {} columns, got {}",
                        types.len(),
                        columns.len(),
                    )));
                }
                for (index, (column, data_type)) in columns.iter().zip(types).enumerate() {
                    if column.data_type() != data_type || column.len() != num_rows {
                        return Err(ComputeError::InternalError(format!(
                            "Group key column {index} expected {data_type:?} with {num_rows} rows, got {:?} with {} rows",
                            column.data_type(),
                            column.len(),
                        )));
                    }
                }
                let rows = converter.convert_columns(columns)?;
                let mut group_indices = Vec::with_capacity(num_rows);
                for row in rows.iter() {
                    let row_bytes = row.as_ref();
                    let hash = hasher.hash_one(row_bytes);
                    let index = match table.find(hash, |&idx| keys[idx].as_ref() == row_bytes) {
                        Some(&idx) => idx,
                        None => {
                            let idx = keys.len();
                            keys.push(row.owned());
                            table.insert_unique(hash, idx, |&existing| {
                                hasher.hash_one(keys[existing].as_ref())
                            });
                            idx
                        }
                    };
                    group_indices.push(index);
                }
                Ok(group_indices)
            }
        }
    }

    /// Reconstructs keys in group-ID order using their originating converter.
    /// Global output has no key columns; callers must supply its row count.
    pub fn columns(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>> {
        if groups.start > groups.end || groups.end > self.len() {
            return Err(ComputeError::InternalError(format!(
                "Invalid group range {groups:?} for {} groups",
                self.len(),
            )));
        }
        match &self.kind {
            GroupTableKind::Global => Ok(vec![]),
            GroupTableKind::Keyed {
                converter, keys, ..
            } => Ok(converter.convert_rows(groups.map(|index| keys[index].row()))?),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};

    use super::*;

    #[test]
    fn composite_keys_keep_stable_ids_and_decode_ranges() -> Result<()> {
        let mut table = GroupTable::try_new(vec![DataType::Int64, DataType::Int64])?;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 1, 3])),
            Arc::new(Int64Array::from(vec![2, 1, 2, 3])),
        ];
        let indices = table.intern(&columns, 4)?;
        assert_eq!(indices, [0, 1, 0, 2]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![3, 1, 4])),
            Arc::new(Int64Array::from(vec![3, 2, 4])),
        ];
        let indices = table.intern(&columns, 3)?;
        assert_eq!(indices, [2, 0, 3]);
        assert_eq!(table.len(), 4);
        let output = table.columns(1..3)?;
        assert_eq!(output[0].as_ref(), &Int64Array::from(vec![2, 3]));
        assert_eq!(output[1].as_ref(), &Int64Array::from(vec![1, 3]));
        assert!(table.columns(2..2)?.iter().all(|array| array.is_empty()));
        assert_eq!(table.len(), 4); // Emission never removes or reorders entries.
        Ok(())
    }

    #[test]
    fn null_string_and_boolean_keys_round_trip() -> Result<()> {
        let mut table = GroupTable::try_new(vec![DataType::Utf8, DataType::Boolean])?;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                Some("unused"),
                None,
                None,
                Some(""),
                Some("x"),
                None,
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(false),
                None,
                None,
                Some(false),
                Some(true),
                Some(true),
            ])),
        ];
        let columns = columns
            .iter()
            .map(|array| array.slice(1, 5))
            .collect::<Vec<_>>();
        let indices = table.intern(&columns, 5)?;
        assert_eq!(indices, [0, 0, 1, 2, 3]);
        let output = table.columns(0..4)?;
        assert_eq!(
            output[0].as_ref(),
            &StringArray::from(vec![None, Some(""), Some("x"), None])
        );
        assert_eq!(
            output[1].as_ref(),
            &BooleanArray::from(vec![None, Some(false), Some(true), Some(true)])
        );
        Ok(())
    }

    #[test]
    fn float_keys_preserve_signed_zero_and_nan_bits() -> Result<()> {
        let nan1 = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan2 = f64::from_bits(0x7ff8_0000_0000_0002);
        let values = vec![-0.0, 0.0, nan1, nan2, nan1, -0.0];
        let mut table = GroupTable::try_new(vec![DataType::Float64])?;
        let indices = table.intern(&[Arc::new(Float64Array::from(values))], 6)?;
        assert_eq!(indices, [0, 1, 2, 3, 2, 0]);
        let output = table.columns(0..4)?;
        let floats = output[0].as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(
            floats
                .values()
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>(),
            [-0.0_f64, 0.0, nan1, nan2].map(f64::to_bits)
        );
        Ok(())
    }

    #[test]
    fn global_and_empty_grouped_tables() -> Result<()> {
        let mut global = GroupTable::try_new(vec![])?;
        assert_eq!(global.len(), 1);
        assert!(!global.is_empty());
        let indices = global.intern(&[], 0)?;
        assert!(indices.is_empty());
        let indices = global.intern(&[], 3)?;
        assert_eq!(indices, [0, 0, 0]);
        assert!(global.columns(0..1)?.is_empty());
        assert!(
            global
                .intern(&[Arc::new(Int64Array::from(vec![1]))], 1)
                .is_err()
        );
        assert!(global.columns(0..2).is_err());

        let mut grouped = GroupTable::try_new(vec![DataType::Int64])?;
        assert!(grouped.is_empty());
        let indices = grouped.intern(&[Arc::new(Int64Array::from(Vec::<i64>::new()))], 0)?;
        assert!(indices.is_empty());
        let output = grouped.columns(0..0)?;
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].data_type(), &DataType::Int64);
        assert_eq!(output[0].len(), 0);
        Ok(())
    }

    #[test]
    fn malformed_inputs_do_not_change_groups() -> Result<()> {
        let mut table = GroupTable::try_new(vec![DataType::Int64])?;
        let indices = table.intern(&[Arc::new(Int64Array::from(vec![7]))], 1)?;
        assert_eq!(indices, [0]);
        let invalid: Vec<(Vec<ArrayRef>, usize)> = vec![
            (vec![], 1),
            (vec![Arc::new(BooleanArray::from(vec![true]))], 1),
            (vec![Arc::new(Int64Array::from(vec![8]))], 2),
            (
                vec![
                    Arc::new(Int64Array::from(vec![8])),
                    Arc::new(Int64Array::from(vec![9])),
                ],
                1,
            ),
        ];
        for (columns, rows) in invalid {
            assert!(table.intern(&columns, rows).is_err());
            assert_eq!(table.len(), 1);
            assert_eq!(table.columns(0..1)?[0].as_ref(), &Int64Array::from(vec![7]));
        }
        assert!(table.columns(0..2).is_err());
        assert!(table.columns(2..2).is_err());
        let reversed = Range { start: 1, end: 0 };
        assert!(table.columns(reversed).is_err());
        Ok(())
    }

    #[test]
    fn table_is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<GroupTable>();
    }
}
