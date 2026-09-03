//! Calculates the offset of a block in the data store.

use std::ops::Range;

#[derive(Debug, Clone)]
pub struct BlockOffsetIndex {
    ends: Vec<u64>,
}
impl BlockOffsetIndex {
    /// Create a new `BlockOffsetIndex` from an iterator of block sizes.
    ///
    /// # Panics
    ///
    /// Panics if any of the block sizes are zero or if the sum of the block sizes overflows.
    pub fn new(sizes: impl IntoIterator<Item = u64>) -> Self {
        Self::try_new(sizes).expect("block sizes must be positive and total must be less than 2^64")
    }

    /// Tries to create a new `BlockOffsetIndex` from an iterator of block sizes.
    ///
    /// # Returns
    ///
    /// Returns `None` if any of the block sizes are zero or if the sum of the block sizes overflows.
    ///
    pub fn try_new(sizes: impl IntoIterator<Item = u64>) -> Option<Self> {
        Some(Self {
            ends: sizes
                .into_iter()
                .scan(0_u64, |acc, size| {
                    let item = if size == 0 {
                        None
                    } else if let Some(next_end) = acc.checked_add(size) {
                        *acc = next_end;
                        Some(next_end)
                    } else {
                        None
                    };

                    Some(item)
                })
                .collect::<Option<Vec<_>>>()?,
        })
    }

    /// Locates the block that contains the given offset, returning the block index and offset within the block.
    ///
    /// # Returns
    ///
    /// Returns `None` if the offset is beyond the end of the index.
    pub fn locate(&self, offset: u64) -> Option<(usize, u64)> {
        let i = self.ends.partition_point(|&end| end <= offset);
        if i == self.ends.len() {
            return None;
        }
        let block_start = if i == 0 { 0 } else { self.ends[i - 1] };
        Some((i, offset - block_start))
    }

    pub fn block_count(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Returns the file-relative byte range occupied by a block.
    ///
    /// Returns `None` if `block` is not in the index.
    pub fn block_range(&self, block: usize) -> Option<Range<u64>> {
        let end = *self.ends.get(block)?;
        let start = if block == 0 { 0 } else { self.ends[block - 1] };

        Some(start..end)
    }

    /// Returns the end offset of the file, i.e. the offset of the first byte after the last block.
    ///
    /// # Returns
    ///
    /// Returns `0` if the index is empty.
    pub fn file_end(&self) -> u64 {
        self.ends.last().copied().unwrap_or(0)
    }

    /// Returns an iterator over the blocks that cover the given range of offsets.
    ///
    /// # Returns
    ///
    /// Returns `None` if the range is empty or if the end offset exceeds the file size.
    pub fn cover(
        &self,
        range: Range<u64>,
    ) -> Option<impl Iterator<Item = (usize, Range<u64>)> + '_> {
        if range.is_empty() {
            return None;
        }

        let (start_block, start_offset) = self.locate(range.start)?;
        let (end_block, end_offset) = self.locate(range.end - 1)?;

        Some((start_block..=end_block).map(move |block| {
            let block_start = if block == 0 { 0 } else { self.ends[block - 1] };
            let block_len = self.ends[block] - block_start;

            let range_start = if block == start_block {
                start_offset
            } else {
                0
            };

            // `end_offset` points at the final included byte, whereas Range is
            // end-exclusive.
            let range_end = if block == end_block {
                end_offset + 1
            } else {
                block_len
            };

            (block, range_start..range_end)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_block_range() {
        let index = BlockOffsetIndex::new([3, 5, 2]);

        assert_eq!(index.block_range(0), Some(0..3));
        assert_eq!(index.block_range(1), Some(3..8));
        assert_eq!(index.block_range(2), Some(8..10));
        assert_eq!(index.block_range(3), None);
    }

    #[test]
    fn test_locate_boundaries() {
        let index = BlockOffsetIndex::new([3, 5, 2]);

        assert_eq!(index.locate(0), Some((0, 0)));
        assert_eq!(index.locate(2), Some((0, 2)));
        assert_eq!(index.locate(3), Some((1, 0)));
        assert_eq!(index.locate(7), Some((1, 4)));
        assert_eq!(index.locate(8), Some((2, 0)));
        assert_eq!(index.locate(9), Some((2, 1)));
        assert_eq!(index.locate(10), None);
    }

    #[test]
    fn test_cover() {
        let index = BlockOffsetIndex::new([3, 5, 2]);

        assert_eq!(
            index.cover(2..9).unwrap().collect::<Vec<_>>(),
            vec![(0, 2..3), (1, 0..5), (2, 0..1)]
        );
        assert_eq!(
            index.cover(3..8).unwrap().collect::<Vec<_>>(),
            vec![(1, 0..5)]
        );
        assert!(index.cover(9..11).is_none());
        assert!(index.cover(10..11).is_none());
        assert!(index.cover(3..3).is_none());
    }

    #[test]
    fn test_try_new_rejects_invalid_sizes() {
        assert!(BlockOffsetIndex::try_new([3, 0, 2]).is_none());
        assert!(BlockOffsetIndex::try_new([u64::MAX, 1]).is_none());
    }
}
