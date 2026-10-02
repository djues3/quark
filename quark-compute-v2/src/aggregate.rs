use std::range::Range;

use arrow::array::ArrayRef;

use crate::error::Result;

pub mod avg;
pub mod count;
pub mod group_table;
pub mod min_max;
pub mod physical;
pub mod sum;

/// Implements a single aggregate (e.g. AVG) and stores state for all groups internally.
/// An update or merge error may leave rows partially applied.
pub trait Accumulator: Send + Sync {
    /// Updates the accumulator's state from [`values`]
    /// `values`: the input of the accumulator
    /// Every group index is strictly less than `total_groups`
    /// `total_groups` can never decrease
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()>;
    /// Merges intermeditate state (output of [`Self::State`]) into this accumulator's state.
    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_groups: usize,
    ) -> Result<()>;
    /// Returns the intermeditate aggregate state for this accumulator.
    /// It returns one array per state field with one row per requested group
    fn state(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>>;

    /// Returns the final aggregate value for each group. Returns the groups in the same order as
    /// [`state`]
    fn evaluate(&self, groups: Range<usize>) -> Result<Vec<ArrayRef>>;
}
