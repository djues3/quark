//! Row-group-scoped Parquet reader backed by sparse byte ranges.
use std::collections::HashSet;
use std::io::{self, Read};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    LargeBinaryArray, RecordBatch, RecordBatchOptions, RecordBatchReader, StringBuilder,
    new_null_array,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::DataType as ArrowDataType;
use arrow_select::filter::prep_null_mask_filter;
use bytes::{Bytes, BytesMut};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::{ChunkReader, Length};
use quark_plan::Expr;

use crate::Result;
use crate::error::ComputeError;
use crate::exec::source::BatchSource;
use crate::exec::{BatchIter, RecordBatchIterator};
use crate::physical::{collect_expr_columns, lower_physical_expr};
use crate::physical_expr::{PhysicalExpr, PhysicalExpression};
use crate::schema::{Schema, TIMESTAMP_DATA_TYPE, to_arrow_schema};

/// Maximum byte gap bridged when coalescing projected column-chunk byte ranges.
pub const DEFAULT_COALESCE_GAP_BYTES: u64 = 64 * 1024;

/// A [`ChunkReader`] backed by sorted, non-overlapping byte chunks of a file.
///
/// Reads that lie inside a single loaded chunk are served zero-copy via
/// [`Bytes::slice`]. Reads across contiguous loaded chunks are assembled without
/// I/O, while reads into unloaded gaps or past EOF return a [`ParquetError`].
#[derive(Clone, Debug)]
pub struct SparseChunkReader {
    file_size: u64,
    chunks: Arc<[(u64, Bytes)]>,
}

impl SparseChunkReader {
    /// Creates a new sparse chunk reader for a file of `file_size` bytes.
    ///
    /// Empty chunks are dropped. Remaining chunks are sorted by start offset
    /// and validated to be non-overlapping and within `0..=file_size`.
    pub fn try_new(file_size: u64, chunks: Vec<(u64, Bytes)>) -> Result<Self> {
        let mut chunks: Vec<(u64, Bytes)> = chunks
            .into_iter()
            .filter(|(_, data)| !data.is_empty())
            .collect();
        chunks.sort_by_key(|(start, _)| *start);

        let mut prev_end = 0u64;
        for (start, data) in &chunks {
            let end = start
                .checked_add(data.len() as u64)
                .ok_or_else(|| ComputeError::PlanError("Sparse chunk offset overflow".into()))?;
            if end > file_size {
                return Err(ComputeError::PlanError(format!(
                    "Sparse chunk range {start}..{end} exceeds file size {file_size}"
                )));
            }
            if *start < prev_end {
                return Err(ComputeError::PlanError(format!(
                    "Overlapping sparse chunks at offset {start} (previous ended at {prev_end})"
                )));
            }
            prev_end = end;
        }

        Ok(Self {
            file_size,
            chunks: Arc::from(chunks),
        })
    }

    /// Returns the logical file size in bytes.
    #[must_use]
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Returns the sorted, non-overlapping loaded chunks.
    #[must_use]
    pub fn chunks(&self) -> &[(u64, Bytes)] {
        &self.chunks
    }

    fn chunk_index_covering(&self, offset: u64) -> Option<usize> {
        let idx = self.chunks.partition_point(|(start, _)| *start <= offset);
        let idx = idx.checked_sub(1)?;
        let (chunk_start, data) = &self.chunks[idx];
        let chunk_end = *chunk_start + data.len() as u64;
        (offset < chunk_end).then_some(idx)
    }
}

impl Length for SparseChunkReader {
    fn len(&self) -> u64 {
        self.file_size
    }
}

/// Sequential [`Read`] adapter over a [`SparseChunkReader`].
pub struct SparseSliceReader {
    chunks: Arc<[(u64, Bytes)]>,
    file_size: u64,
    pos: u64,
}

impl Read for SparseSliceReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.pos >= self.file_size {
            return Ok(0);
        }
        let idx = self.chunks.partition_point(|(start, _)| *start <= self.pos);
        let Some(idx) = idx.checked_sub(1) else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "byte offset {} is not loaded in SparseChunkReader",
                    self.pos
                ),
            ));
        };
        let (chunk_start, data) = &self.chunks[idx];
        let rel = (self.pos - *chunk_start) as usize;
        if rel >= data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "byte offset {} is not loaded in SparseChunkReader",
                    self.pos
                ),
            ));
        }
        let to_copy = buf.len().min(data.len() - rel);
        buf[..to_copy].copy_from_slice(&data[rel..rel + to_copy]);
        self.pos += to_copy as u64;
        Ok(to_copy)
    }
}

impl ChunkReader for SparseChunkReader {
    type T = SparseSliceReader;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.file_size {
            return Err(ParquetError::EOF(format!(
                "read offset {start} exceeds file size {}",
                self.file_size
            )));
        }
        if start < self.file_size && self.chunk_index_covering(start).is_none() {
            return Err(ParquetError::General(format!(
                "byte offset {start} is not loaded in SparseChunkReader"
            )));
        }
        Ok(SparseSliceReader {
            chunks: Arc::clone(&self.chunks),
            file_size: self.file_size,
            pos: start,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| ParquetError::EOF("byte range overflow".into()))?;
        if end > self.file_size {
            return Err(ParquetError::EOF(format!(
                "byte range {start}..{end} exceeds file size {}",
                self.file_size
            )));
        }
        if length == 0 {
            return Ok(Bytes::new());
        }

        let Some(mut idx) = self.chunk_index_covering(start) else {
            return Err(ParquetError::General(format!(
                "byte range {start}..{end} is not loaded in SparseChunkReader"
            )));
        };

        let (chunk_start, data) = &self.chunks[idx];
        let chunk_end = *chunk_start + data.len() as u64;
        if end <= chunk_end {
            let rel_start = (start - *chunk_start) as usize;
            let rel_end = (end - *chunk_start) as usize;
            return Ok(data.slice(rel_start..rel_end));
        }

        // Assemble across contiguous loaded chunks.
        let mut out = BytesMut::with_capacity(length);
        let mut cursor = start;
        while cursor < end {
            let Some((c_start, c_data)) = self.chunks.get(idx) else {
                return Err(ParquetError::General(format!(
                    "byte range {start}..{end} is not loaded in SparseChunkReader"
                )));
            };
            let c_end = *c_start + c_data.len() as u64;
            if cursor < *c_start || cursor >= c_end {
                return Err(ParquetError::General(format!(
                    "byte range {start}..{end} is not loaded in SparseChunkReader"
                )));
            }
            let rel_start = (cursor - *c_start) as usize;
            let take_end = end.min(c_end);
            let rel_end = (take_end - *c_start) as usize;
            out.extend_from_slice(&c_data[rel_start..rel_end]);
            cursor = take_end;
            idx += 1;
        }
        Ok(out.freeze())
    }
}

/// Sorts and merges overlapping or nearby byte ranges separated by at most `max_gap` bytes.
///
/// Empty ranges (`start >= end`) are discarded.
#[must_use]
pub fn coalesce_byte_ranges(ranges: Vec<Range<u64>>, max_gap: u64) -> Vec<Range<u64>> {
    let mut ranges: Vec<Range<u64>> = ranges.into_iter().filter(|r| r.start < r.end).collect();
    if ranges.is_empty() {
        return Vec::new();
    }
    ranges.sort_by_key(|r| (r.start, r.end));

    let mut merged: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for range in ranges {
        if let Some(last) = merged.last_mut()
            && range.start <= last.end.saturating_add(max_gap)
        {
            last.end = last.end.max(range.end);
        } else {
            merged.push(range);
        }
    }
    merged
}

/// Computes the coalesced file byte ranges required to decode `column_names`
/// from `row_group_index`.
///
/// When `column_names` is empty (e.g. `COUNT(*)`), returns an empty `Vec` so no
/// column chunks need to be fetched.
pub fn row_group_projected_byte_ranges(
    metadata: &ParquetMetaData,
    row_group_index: usize,
    column_names: &[&str],
) -> Result<Vec<Range<u64>>> {
    if row_group_index >= metadata.num_row_groups() {
        return Err(ComputeError::PlanError(format!(
            "Row group index {row_group_index} out of bounds (file has {} row groups)",
            metadata.num_row_groups()
        )));
    }
    if column_names.is_empty() {
        return Ok(Vec::new());
    }

    let schema_descr = metadata.file_metadata().schema_descr();
    let root_fields = schema_descr.root_schema().get_fields();
    let mut root_indices = Vec::with_capacity(column_names.len());
    for &name in column_names {
        let index = root_fields
            .iter()
            .position(|field| field.name() == name)
            .ok_or_else(|| {
                ComputeError::PlanError(format!("Column `{name}` not found in Parquet schema"))
            })?;
        root_indices.push(index);
    }

    let mask = ProjectionMask::roots(schema_descr, root_indices);
    let row_group = metadata.row_group(row_group_index);
    let mut ranges = Vec::new();
    for leaf_idx in 0..row_group.num_columns() {
        if mask.leaf_included(leaf_idx) {
            let (start, len) = row_group.column(leaf_idx).byte_range();
            let end = start.checked_add(len).ok_or_else(|| {
                ComputeError::InternalError("Parquet column chunk byte range overflow".into())
            })?;
            ranges.push(start..end);
        }
    }

    Ok(coalesce_byte_ranges(ranges, DEFAULT_COALESCE_GAP_BYTES))
}

/// Subtracts `loaded` byte ranges from `needed` byte ranges, returning sorted,
/// non-overlapping ranges covering `needed \ loaded`.
///
/// Used by two-phase Parquet I/O so payload reads never re-fetch byte ranges
/// already loaded during filter evaluation and never produce overlapping chunks
/// for [`SparseChunkReader`].
#[must_use]
pub fn subtract_byte_ranges(needed: Vec<Range<u64>>, loaded: &[Range<u64>]) -> Vec<Range<u64>> {
    let needed = coalesce_byte_ranges(needed, 0);
    if needed.is_empty() || loaded.is_empty() {
        return needed;
    }
    let loaded = coalesce_byte_ranges(loaded.to_vec(), 0);
    let mut result = Vec::with_capacity(needed.len());
    let mut l_idx = 0usize;

    for range in needed {
        let mut cur = range.start;
        while l_idx < loaded.len() && loaded[l_idx].end <= cur {
            l_idx += 1;
        }
        let mut j = l_idx;
        while j < loaded.len() && loaded[j].start < range.end {
            if loaded[j].start > cur {
                result.push(cur..loaded[j].start);
            }
            cur = cur.max(loaded[j].end);
            if cur >= range.end {
                break;
            }
            j += 1;
        }
        if cur < range.end {
            result.push(cur..range.end);
        }
    }
    result
}

fn eval_predicate_to_non_null_bool(
    predicate: &PhysicalExpr,
    batch: &RecordBatch,
) -> Result<BooleanArray> {
    let num_rows = batch.num_rows();
    let array = predicate.evaluate(batch)?.try_into_array(num_rows)?;
    if array.len() != num_rows {
        return Err(ComputeError::PlanError(format!(
            "Filter predicate produced {} values for a batch containing {} rows",
            array.len(),
            num_rows
        )));
    }
    let bool_array = array.as_boolean_opt().ok_or_else(|| {
        ComputeError::PlanError(format!(
            "Filter predicate must be Boolean, got {:?}",
            array.data_type()
        ))
    })?;
    if bool_array.null_count() == 0 {
        Ok(bool_array.clone())
    } else {
        Ok(prep_null_mask_filter(bool_array))
    }
}

/// Evaluates pushed-down filter conjuncts over a single Parquet row group using
/// chained late materialization, returning the [`RowSelection`] of matching rows.
///
/// Each conjunct (or consecutive group of conjuncts referencing the same column
/// set) decodes only its required columns and narrows the [`RowSelection`] via
/// [`RowSelection::and_then`] before subsequent conjuncts run. If any step
/// eliminates all rows, remaining conjuncts and columns are skipped immediately.
///
/// Null predicate results are treated as `false`, matching [`crate::exec::filter::FilterExec`].
pub fn evaluate_parquet_row_filter(
    reader: SparseChunkReader,
    arrow_metadata: ArrowReaderMetadata,
    row_group_index: usize,
    filter_schema: &quark_plan::Schema,
    pushed_filters: &[Expr],
    batch_size: usize,
) -> Result<RowSelection> {
    if batch_size == 0 {
        return Err(ComputeError::PlanError("Batch size must be nonzero".into()));
    }
    let num_row_groups = arrow_metadata.metadata().num_row_groups();
    if row_group_index >= num_row_groups {
        return Err(ComputeError::PlanError(format!(
            "Row group index {row_group_index} out of bounds (file has {num_row_groups} row groups)"
        )));
    }
    let raw_rows = arrow_metadata
        .metadata()
        .row_group(row_group_index)
        .num_rows();
    let total_rows = usize::try_from(raw_rows).map_err(|_| {
        ComputeError::InternalError(format!("Invalid negative row group count: {raw_rows}"))
    })?;

    if total_rows == 0 {
        return Ok(RowSelection::default());
    }
    if pushed_filters.is_empty() {
        return Ok(RowSelection::from(vec![RowSelector::select(total_rows)]));
    }

    // Group consecutive conjuncts referencing the exact same set of filter_schema
    // columns so e.g. `EventDate >= lo AND EventDate <= hi` decodes `EventDate` once.
    let mut groups: Vec<(Vec<usize>, Vec<&Expr>)> = Vec::new();
    for expr in pushed_filters {
        let mut names = HashSet::new();
        collect_expr_columns(expr, &mut names);
        let mut col_indices = Vec::with_capacity(names.len());
        for name in &names {
            let idx = filter_schema
                .fields
                .iter()
                .position(|f| f.name == *name)
                .ok_or_else(|| {
                    ComputeError::PlanError(format!(
                        "Filter column `{name}` not found in filter schema"
                    ))
                })?;
            col_indices.push(idx);
        }
        col_indices.sort_unstable();
        if let Some((last_cols, last_exprs)) = groups.last_mut()
            && *last_cols == col_indices
        {
            last_exprs.push(expr);
        } else {
            groups.push((col_indices, vec![expr]));
        }
    }

    let file_schema = arrow_metadata.schema();
    let mut selection: Option<RowSelection> = None;

    for (col_indices, group_exprs) in groups {
        // Constant (0-column) predicate: evaluate once without touching Parquet.
        if col_indices.is_empty() {
            let empty_schema = to_arrow_schema(&quark_plan::Schema::empty());
            let options = RecordBatchOptions::new().with_row_count(Some(1));
            let one_row =
                RecordBatch::try_new_with_options(Arc::clone(&empty_schema), Vec::new(), &options)?;
            for expr in group_exprs {
                let phys_expr = lower_physical_expr(expr.clone(), Arc::clone(&empty_schema))?;
                let dt = phys_expr.data_type(&empty_schema)?;
                if dt != ArrowDataType::Boolean {
                    return Err(ComputeError::PlanError(format!(
                        "Expected to get datatype boolean, got: {dt:?}"
                    )));
                }
                let mask = eval_predicate_to_non_null_bool(&phys_expr, &one_row)?;
                if !mask.value(0) {
                    return Ok(RowSelection::from(vec![RowSelector::skip(total_rows)]));
                }
            }
            continue;
        }

        let group_plan_schema = quark_plan::Schema {
            fields: col_indices
                .iter()
                .map(|&idx| filter_schema.fields[idx].clone())
                .collect(),
        };
        let group_arrow_schema = to_arrow_schema(&group_plan_schema);
        let mut phys_exprs = Vec::with_capacity(group_exprs.len());
        for expr in group_exprs {
            let phys_expr = lower_physical_expr(expr.clone(), Arc::clone(&group_arrow_schema))?;
            let dt = phys_expr.data_type(&group_arrow_schema)?;
            if dt != ArrowDataType::Boolean {
                return Err(ComputeError::PlanError(format!(
                    "Expected to get datatype boolean, got: {dt:?}"
                )));
            }
            phys_exprs.push(phys_expr);
        }

        let root_indices: Vec<usize> = group_plan_schema
            .fields
            .iter()
            .map(|field| {
                file_schema.index_of(&field.name).map_err(|_| {
                    ComputeError::PlanError(format!(
                        "Column `{}` not found in Parquet schema",
                        field.name
                    ))
                })
            })
            .collect::<Result<_>>()?;
        let mask = ProjectionMask::roots(arrow_metadata.parquet_schema(), root_indices);

        let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            reader.clone(),
            arrow_metadata.clone(),
        )
        .with_row_groups(vec![row_group_index])
        .with_projection(mask)
        .with_batch_size(batch_size);
        if let Some(ref prev) = selection {
            builder = builder.with_row_selection(prev.clone());
        }
        let pq_reader = builder.build()?;

        let reader_schema = pq_reader.schema();
        let column_order: Vec<usize> = group_plan_schema
            .fields
            .iter()
            .map(|field| {
                reader_schema.index_of(&field.name).map_err(|_| {
                    ComputeError::PlanError(format!(
                        "Projected column `{}` missing from Parquet batch schema",
                        field.name
                    ))
                })
            })
            .collect::<Result<_>>()?;

        let expected_rows = selection
            .as_ref()
            .map_or(total_rows, RowSelection::row_count);
        let mut seen_rows = 0usize;
        let mut any_true = false;
        let mut filter_arrays = Vec::new();

        for batch_res in pq_reader {
            let raw_batch = batch_res?;
            if raw_batch.num_rows() == 0 {
                continue;
            }
            let norm = normalize_batch(&raw_batch, &group_arrow_schema, &column_order)?;
            seen_rows += norm.num_rows();

            let mut combined: Option<BooleanArray> = None;
            for phys_expr in &phys_exprs {
                let bool_arr = eval_predicate_to_non_null_bool(phys_expr, &norm)?;
                combined = Some(match combined {
                    None => bool_arr,
                    Some(prev_arr) => arrow::compute::and(&prev_arr, &bool_arr)?,
                });
                if combined.as_ref().is_some_and(|a| a.true_count() == 0) {
                    break;
                }
            }
            let batch_mask = combined.expect("conjunct group is non-empty");
            if batch_mask.true_count() > 0 {
                any_true = true;
            }
            filter_arrays.push(batch_mask);
        }

        if seen_rows != expected_rows {
            return Err(ComputeError::InternalError(format!(
                "Parquet row filter saw {seen_rows} rows, expected {expected_rows}"
            )));
        }

        if !any_true {
            return Ok(RowSelection::from(vec![RowSelector::skip(total_rows)]));
        }

        let step_selection = RowSelection::from_filters(&filter_arrays);
        selection = Some(match selection {
            None => step_selection,
            Some(prev) => prev.and_then(&step_selection),
        });
        if selection.as_ref().is_some_and(|s| !s.selects_any()) {
            return Ok(RowSelection::from(vec![RowSelector::skip(total_rows)]));
        }
    }

    Ok(selection.unwrap_or_else(|| RowSelection::from(vec![RowSelector::select(total_rows)])))
}

/// A [`BatchSource`] that decodes a single Parquet row group from pre-fetched
/// sparse byte ranges and coerces columns to a target Quark schema.
#[derive(Clone)]
pub struct ParquetBatchSource {
    reader: SparseChunkReader,
    arrow_metadata: ArrowReaderMetadata,
    row_group_index: usize,
    target_schema: quark_plan::Schema,
    arrow_schema: Schema,
    batch_size: usize,
    row_selection: Option<RowSelection>,
}

impl ParquetBatchSource {
    /// Creates a row-group Parquet batch source.
    ///
    /// Validates the batch size, row group index, target schema, and that every
    /// field in `target_schema` exists in `arrow_metadata.schema()`.
    pub fn try_new(
        reader: SparseChunkReader,
        arrow_metadata: ArrowReaderMetadata,
        row_group_index: usize,
        target_schema: quark_plan::Schema,
        batch_size: usize,
    ) -> Result<Self> {
        Self::try_new_with_selection(
            reader,
            arrow_metadata,
            row_group_index,
            target_schema,
            batch_size,
            None,
        )
    }

    /// Creates a row-group Parquet batch source with an optional precomputed
    /// [`RowSelection`] (e.g. from [`evaluate_parquet_row_filter`]).
    pub fn try_new_with_selection(
        reader: SparseChunkReader,
        arrow_metadata: ArrowReaderMetadata,
        row_group_index: usize,
        target_schema: quark_plan::Schema,
        batch_size: usize,
        row_selection: Option<RowSelection>,
    ) -> Result<Self> {
        if batch_size == 0 {
            return Err(ComputeError::PlanError("Batch size must be nonzero".into()));
        }
        let num_row_groups = arrow_metadata.metadata().num_row_groups();
        if row_group_index >= num_row_groups {
            return Err(ComputeError::PlanError(format!(
                "Row group index {row_group_index} out of bounds (file has {num_row_groups} row groups)"
            )));
        }
        if let Some(ref selection) = row_selection {
            let raw_rows = arrow_metadata
                .metadata()
                .row_group(row_group_index)
                .num_rows();
            let total_rows = usize::try_from(raw_rows).map_err(|_| {
                ComputeError::InternalError(format!("Invalid negative row group count: {raw_rows}"))
            })?;
            if selection.total_row_count() != total_rows {
                return Err(ComputeError::PlanError(format!(
                    "RowSelection spans {} rows, expected {} for row group {row_group_index}",
                    selection.total_row_count(),
                    total_rows
                )));
            }
        }

        // Validate uniqueness of target schema fields and presence in file schema.
        let _ = quark_plan::Schema::new(target_schema.fields.clone())
            .map_err(|err| ComputeError::PlanError(err.to_string()))?;
        let file_schema = arrow_metadata.schema();
        for field in &target_schema.fields {
            if file_schema.index_of(&field.name).is_err() {
                return Err(ComputeError::PlanError(format!(
                    "Column `{}` not found in Parquet schema",
                    field.name
                )));
            }
        }

        let arrow_schema = to_arrow_schema(&target_schema);
        Ok(Self {
            reader,
            arrow_metadata,
            row_group_index,
            target_schema,
            arrow_schema,
            batch_size,
            row_selection,
        })
    }

    /// Attaches a precomputed [`RowSelection`] to this source.
    pub fn with_row_selection(mut self, selection: RowSelection) -> Result<Self> {
        let raw_rows = self
            .arrow_metadata
            .metadata()
            .row_group(self.row_group_index)
            .num_rows();
        let total_rows = usize::try_from(raw_rows).map_err(|_| {
            ComputeError::InternalError(format!("Invalid negative row group count: {raw_rows}"))
        })?;
        if selection.total_row_count() != total_rows {
            return Err(ComputeError::PlanError(format!(
                "RowSelection spans {} rows, expected {} for row group {}",
                selection.total_row_count(),
                total_rows,
                self.row_group_index
            )));
        }
        self.row_selection = Some(selection);
        Ok(self)
    }

    /// Returns the optional precomputed [`RowSelection`].
    #[must_use]
    pub fn row_selection(&self) -> Option<&RowSelection> {
        self.row_selection.as_ref()
    }

    /// Returns the target Quark schema.
    #[must_use]
    pub fn target_schema(&self) -> &quark_plan::Schema {
        &self.target_schema
    }

    /// Returns the row group index decoded by this source.
    #[must_use]
    pub fn row_group_index(&self) -> usize {
        self.row_group_index
    }
}

impl BatchSource for ParquetBatchSource {
    fn schema(&self) -> Schema {
        Arc::clone(&self.arrow_schema)
    }

    fn open(&self) -> Result<BatchIter> {
        if let Some(ref selection) = self.row_selection {
            // 0 matching rows: return an empty iterator immediately without touching `reader`.
            if !selection.selects_any() {
                return Ok(Box::new(RowCountBatchIter {
                    schema: Arc::clone(&self.arrow_schema),
                    remaining: 0,
                    batch_size: self.batch_size,
                }));
            }
            // 0-column projection with pushed filter (e.g. `SELECT COUNT(*) WHERE ...`):
            // emit empty-column batches with the exact filtered row count without touching payload chunks.
            if self.target_schema.fields.is_empty() {
                return Ok(Box::new(RowCountBatchIter {
                    schema: Arc::clone(&self.arrow_schema),
                    remaining: selection.row_count(),
                    batch_size: self.batch_size,
                }));
            }
        } else if self.target_schema.fields.is_empty() {
            // 0-column projection without filter (e.g. `COUNT(*)`): emit empty-column
            // batches with the exact row group row count without touching any column chunks.
            let raw_rows = self
                .arrow_metadata
                .metadata()
                .row_group(self.row_group_index)
                .num_rows();
            let remaining = usize::try_from(raw_rows).map_err(|_| {
                ComputeError::InternalError(format!("Invalid negative row group count: {raw_rows}"))
            })?;
            return Ok(Box::new(RowCountBatchIter {
                schema: Arc::clone(&self.arrow_schema),
                remaining,
                batch_size: self.batch_size,
            }));
        }

        let file_schema = self.arrow_metadata.schema();
        let root_indices: Vec<usize> = self
            .target_schema
            .fields
            .iter()
            .map(|field| {
                file_schema.index_of(&field.name).map_err(|_| {
                    ComputeError::PlanError(format!(
                        "Column `{}` not found in Parquet schema",
                        field.name
                    ))
                })
            })
            .collect::<Result<_>>()?;
        let mask = ProjectionMask::roots(self.arrow_metadata.parquet_schema(), root_indices);

        let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.reader.clone(),
            self.arrow_metadata.clone(),
        )
        .with_row_groups(vec![self.row_group_index])
        .with_projection(mask)
        .with_batch_size(self.batch_size);
        if let Some(ref selection) = self.row_selection {
            builder = builder.with_row_selection(selection.clone());
        }
        let reader = builder.build()?;

        let reader_schema = reader.schema();
        let column_order: Vec<usize> = self
            .target_schema
            .fields
            .iter()
            .map(|field| {
                reader_schema.index_of(&field.name).map_err(|_| {
                    ComputeError::PlanError(format!(
                        "Projected column `{}` missing from Parquet batch schema",
                        field.name
                    ))
                })
            })
            .collect::<Result<_>>()?;

        Ok(Box::new(ParquetBatchIter {
            reader: Mutex::new(reader),
            target_schema: Arc::clone(&self.arrow_schema),
            column_order,
            failed: false,
        }))
    }
}

struct RowCountBatchIter {
    schema: Schema,
    remaining: usize,
    batch_size: usize,
}

impl Iterator for RowCountBatchIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let rows = self.remaining.min(self.batch_size);
        self.remaining -= rows;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        Some(
            RecordBatch::try_new_with_options(Arc::clone(&self.schema), Vec::new(), &options)
                .map_err(Into::into),
        )
    }
}

impl RecordBatchIterator for RowCountBatchIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
}

struct ParquetBatchIter {
    // ParquetRecordBatchReader is Send but not Sync; Mutex::get_mut avoids
    // locking overhead on &mut self while satisfying RecordBatchIterator: Sync.
    reader: Mutex<ParquetRecordBatchReader>,
    target_schema: Schema,
    column_order: Vec<usize>,
    failed: bool,
}

impl Iterator for ParquetBatchIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let reader = self
            .reader
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let batch = match reader.next()? {
            Ok(batch) => batch,
            Err(err) => {
                self.failed = true;
                return Some(Err(err.into()));
            }
        };
        let result = normalize_batch(&batch, &self.target_schema, &self.column_order);
        if result.is_err() {
            self.failed = true;
        }
        Some(result)
    }
}

impl RecordBatchIterator for ParquetBatchIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.target_schema)
    }
}

fn normalize_batch(
    batch: &RecordBatch,
    target_schema: &Schema,
    column_order: &[usize],
) -> Result<RecordBatch> {
    if target_schema.fields().is_empty() {
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        return RecordBatch::try_new_with_options(Arc::clone(target_schema), Vec::new(), &options)
            .map_err(Into::into);
    }

    let mut columns = Vec::with_capacity(target_schema.fields().len());
    for (target_field, &source_idx) in target_schema.fields().iter().zip(column_order) {
        let array = batch.column(source_idx);
        let coerced = coerce_column(array, target_field.data_type(), target_field.name())?;
        columns.push(coerced);
    }
    RecordBatch::try_new(Arc::clone(target_schema), columns).map_err(Into::into)
}

fn strict_cast_options() -> CastOptions<'static> {
    CastOptions {
        safe: false,
        ..Default::default()
    }
}

fn coerce_column(
    array: &ArrayRef,
    target_type: &ArrowDataType,
    column_name: &str,
) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }

    if let ArrowDataType::Dictionary(_, value_type) = array.data_type() {
        let unpacked = cast_with_options(array.as_ref(), value_type, &strict_cast_options())?;
        return coerce_column(&unpacked, target_type, column_name);
    }

    if matches!(array.data_type(), ArrowDataType::Null) {
        return Ok(new_null_array(target_type, array.len()));
    }

    match (array.data_type(), target_type) {
        // Integer widening/narrowing -> Int64
        (
            ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64,
            ArrowDataType::Int64,
        ) => Ok(cast_with_options(
            array.as_ref(),
            target_type,
            &strict_cast_options(),
        )?),

        // Float/numeric widening -> Float64
        (
            ArrowDataType::Float16
            | ArrowDataType::Float32
            | ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Decimal256(_, _),
            ArrowDataType::Float64,
        ) => Ok(cast_with_options(
            array.as_ref(),
            target_type,
            &strict_cast_options(),
        )?),

        // String variants -> Utf8
        (ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View, ArrowDataType::Utf8) => Ok(
            cast_with_options(array.as_ref(), target_type, &strict_cast_options())?,
        ),

        // Binary variants -> Utf8 (fast-path zero-copy cast for valid UTF-8,
        // lossy UTF-8 fallback for legacy non-UTF-8 byte strings such as ClickBench).
        (
            ArrowDataType::Binary
            | ArrowDataType::LargeBinary
            | ArrowDataType::BinaryView
            | ArrowDataType::FixedSizeBinary(_),
            ArrowDataType::Utf8,
        ) => binary_to_utf8(array),

        // Date32/Date64 -> Utf8 (ISO YYYY-MM-DD) or Timestamp(Microsecond, None)
        (ArrowDataType::Date32 | ArrowDataType::Date64, ArrowDataType::Utf8) => Ok(
            cast_with_options(array.as_ref(), target_type, &strict_cast_options())?,
        ),
        (ArrowDataType::Date32 | ArrowDataType::Date64, dt) if *dt == TIMESTAMP_DATA_TYPE => Ok(
            cast_with_options(array.as_ref(), target_type, &strict_cast_options())?,
        ),

        // Timestamp(any unit, any tz) -> Timestamp(Microsecond, None) or Utf8
        (ArrowDataType::Timestamp(_, _), dt) if *dt == TIMESTAMP_DATA_TYPE => Ok(
            cast_with_options(array.as_ref(), target_type, &strict_cast_options())?,
        ),
        (ArrowDataType::Timestamp(_, _), ArrowDataType::Utf8) => Ok(cast_with_options(
            array.as_ref(),
            target_type,
            &strict_cast_options(),
        )?),

        (source_type, _) => Err(ComputeError::PlanError(format!(
            "Unsupported Parquet column coercion for `{column_name}`: {source_type:?} -> {target_type:?}"
        ))),
    }
}

fn binary_to_utf8(array: &ArrayRef) -> Result<ArrayRef> {
    if let Ok(casted) =
        cast_with_options(array.as_ref(), &ArrowDataType::Utf8, &strict_cast_options())
    {
        return Ok(casted);
    }

    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 16);
    match array.data_type() {
        ArrowDataType::Binary => {
            let bin = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| ComputeError::InternalError("Expected BinaryArray".into()))?;
            for value in bin {
                match value {
                    Some(bytes) => builder.append_value(String::from_utf8_lossy(bytes)),
                    None => builder.append_null(),
                }
            }
        }
        ArrowDataType::LargeBinary => {
            let bin = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| ComputeError::InternalError("Expected LargeBinaryArray".into()))?;
            for value in bin {
                match value {
                    Some(bytes) => builder.append_value(String::from_utf8_lossy(bytes)),
                    None => builder.append_null(),
                }
            }
        }
        ArrowDataType::BinaryView => {
            let bin = array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| ComputeError::InternalError("Expected BinaryViewArray".into()))?;
            for value in bin {
                match value {
                    Some(bytes) => builder.append_value(String::from_utf8_lossy(bytes)),
                    None => builder.append_null(),
                }
            }
        }
        ArrowDataType::FixedSizeBinary(_) => {
            let bin = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    ComputeError::InternalError("Expected FixedSizeBinaryArray".into())
                })?;
            for value in bin {
                match value {
                    Some(bytes) => builder.append_value(String::from_utf8_lossy(bytes)),
                    None => builder.append_null(),
                }
            }
        }
        other => {
            return Err(ComputeError::UnsupportedDataType(other.clone()));
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::sync::Arc;

    use arrow::array::{
        BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array,
        Int64Array, StringArray, TimestampMicrosecondArray, TimestampSecondArray,
    };
    use arrow::datatypes::{Field as ArrowField, Schema as ArrowSchema, TimeUnit};
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;
    use quark_plan::{DataType, Field, Schema as PlanSchema};

    use super::*;

    #[test]
    fn sparse_chunk_reader_reads_coalesced_and_contiguous_ranges_and_errors_on_gaps() {
        let reader = SparseChunkReader::try_new(
            100,
            vec![
                (50, Bytes::from_static(b"world")),
                (10, Bytes::from_static(b"hello")),
                (15, Bytes::from_static(b"_rust")),
            ],
        )
        .unwrap();

        assert_eq!(reader.len(), 100);
        assert_eq!(
            reader.get_bytes(10, 5).unwrap(),
            Bytes::from_static(b"hello")
        );
        assert_eq!(
            reader.get_bytes(12, 6).unwrap(),
            Bytes::from_static(b"llo_ru")
        );
        assert_eq!(
            reader.get_bytes(50, 5).unwrap(),
            Bytes::from_static(b"world")
        );
        assert_eq!(reader.get_bytes(100, 0).unwrap(), Bytes::new());

        let mut slice_reader = reader.get_read(12).unwrap();
        let mut buf = [0u8; 8];
        slice_reader.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"llo_rust");
        // Next read hits the unloaded gap at offset 20.
        let mut extra = [0u8; 1];
        assert!(slice_reader.read(&mut extra).is_err());

        // Unloaded gap and out-of-bounds reads fail.
        assert!(reader.get_bytes(0, 5).is_err());
        assert!(reader.get_bytes(18, 5).is_err());
        assert!(reader.get_bytes(98, 5).is_err());
        assert!(reader.get_read(25).is_err());
        assert!(reader.get_read(101).is_err());

        // Overlapping or overflowing chunks are rejected at construction time.
        assert!(
            SparseChunkReader::try_new(
                100,
                vec![
                    (10, Bytes::from_static(b"abcd")),
                    (13, Bytes::from_static(b"xy"))
                ]
            )
            .is_err()
        );
        assert!(SparseChunkReader::try_new(10, vec![(8, Bytes::from_static(b"abcd"))]).is_err());
    }

    #[test]
    fn coalesce_byte_ranges_sorts_merges_and_drops_empty() {
        #[allow(clippy::reversed_empty_ranges)]
        let ranges = vec![
            100..200,
            50..50,
            250..300,
            10..30,
            25..40,
            500..600,
            100..80,
        ];
        // Gap between 40..100 is 60 (> 50), gap between 200..250 is 50 (<= 50).
        let coalesced = coalesce_byte_ranges(ranges, 50);
        assert_eq!(coalesced, vec![10..40, 100..300, 500..600]);
        assert!(coalesce_byte_ranges(vec![], 64).is_empty());
    }

    fn write_test_parquet(compression: Compression) -> Bytes {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id16", ArrowDataType::Int16, false),
            ArrowField::new("count32", ArrowDataType::Int32, true),
            ArrowField::new("score32", ArrowDataType::Float32, true),
            ArrowField::new("event_date", ArrowDataType::Date32, false),
            ArrowField::new(
                "event_ts",
                ArrowDataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
                true,
            ),
            ArrowField::new("raw_url", ArrowDataType::Binary, true),
            ArrowField::new("title", ArrowDataType::Utf8, true),
            ArrowField::new("active", ArrowDataType::Boolean, false),
        ]));

        // Row group 0: 3 rows
        let batch0 = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int16Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])),
                Arc::new(Float32Array::from(vec![Some(1.5), Some(2.25), None])),
                // 2013-07-14 is 15900 days since 1970-01-01
                Arc::new(Date32Array::from(vec![15900, 15901, 15902])),
                Arc::new(
                    TimestampSecondArray::from(vec![
                        Some(1_373_760_000),
                        None,
                        Some(1_373_846_400),
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"https://example.com/a"),
                    Some(b"bad-\xff-utf8"),
                    None,
                ])),
                Arc::new(StringArray::from(vec![Some("alpha"), Some("beta"), None])),
                Arc::new(BooleanArray::from(vec![true, false, true])),
            ],
        )
        .unwrap();

        // Row group 1: 2 rows
        let batch1 = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int16Array::from(vec![4, 5])),
                Arc::new(Int32Array::from(vec![Some(40), Some(50)])),
                Arc::new(Float32Array::from(vec![Some(4.5), Some(5.5)])),
                Arc::new(Date32Array::from(vec![15903, 15904])),
                Arc::new(
                    TimestampSecondArray::from(vec![Some(1_373_932_800), Some(1_374_019_200)])
                        .with_timezone("UTC"),
                ),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"https://example.com/d"),
                    Some(b"https://example.com/e"),
                ])),
                Arc::new(StringArray::from(vec![Some("delta"), Some("epsilon")])),
                Arc::new(BooleanArray::from(vec![false, true])),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_compression(compression)
            .set_max_row_group_row_count(Some(3))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).unwrap();
        writer.write(&batch0).unwrap();
        writer.flush().unwrap();
        writer.write(&batch1).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    #[test]
    fn sparse_projected_row_group_reads_and_coerces_types_for_snappy_and_zstd() {
        for compression in [Compression::SNAPPY, Compression::ZSTD(ZstdLevel::default())] {
            let file_bytes = write_test_parquet(compression);
            let arrow_metadata =
                ArrowReaderMetadata::load(&file_bytes, ArrowReaderOptions::default()).unwrap();
            assert_eq!(arrow_metadata.metadata().num_row_groups(), 2);

            // Deliberately request columns in a different order than the file schema,
            // omitting `title` and `active` to verify sparse range slicing.
            let target_schema = PlanSchema::new([
                Field::new("raw_url", DataType::Utf8, true),
                Field::new("event_date", DataType::Utf8, false),
                Field::new("event_ts", DataType::Timestamp, true),
                Field::new("score32", DataType::Float64, true),
                Field::new("count32", DataType::Int64, true),
                Field::new("id16", DataType::Int64, false),
            ])
            .unwrap();
            let col_names: Vec<&str> = target_schema
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect();

            // Read ONLY row group 0's projected byte ranges into SparseChunkReader.
            let ranges =
                row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &col_names).unwrap();
            assert!(!ranges.is_empty());
            let chunks: Vec<(u64, Bytes)> = ranges
                .iter()
                .map(|r| (r.start, file_bytes.slice(r.start as usize..r.end as usize)))
                .collect();
            let reader = SparseChunkReader::try_new(file_bytes.len() as u64, chunks).unwrap();

            let source = ParquetBatchSource::try_new(
                reader,
                arrow_metadata.clone(),
                0,
                target_schema.clone(),
                2,
            )
            .unwrap();
            assert_eq!(source.schema(), to_arrow_schema(&target_schema));

            let batches: Vec<RecordBatch> =
                source.open().unwrap().collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(batches.len(), 2);
            assert_eq!(batches[0].num_rows(), 2);
            assert_eq!(batches[1].num_rows(), 1);

            let combined = arrow::compute::concat_batches(&source.schema(), &batches).unwrap();
            assert_eq!(combined.num_rows(), 3);

            assert_eq!(
                combined
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap(),
                &StringArray::from(vec![
                    Some("https://example.com/a"),
                    Some("bad-\u{fffd}-utf8"),
                    None,
                ])
            );
            assert_eq!(
                combined
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap(),
                &StringArray::from(vec!["2013-07-14", "2013-07-15", "2013-07-16"])
            );
            assert_eq!(
                combined
                    .column(2)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap(),
                &TimestampMicrosecondArray::from(vec![
                    Some(1_373_760_000_000_000),
                    None,
                    Some(1_373_846_400_000_000),
                ])
            );
            assert_eq!(
                combined
                    .column(3)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap(),
                &Float64Array::from(vec![Some(1.5), Some(2.25), None])
            );
            assert_eq!(
                combined
                    .column(4)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap(),
                &Int64Array::from(vec![Some(10), None, Some(30)])
            );
            assert_eq!(
                combined
                    .column(5)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap(),
                &Int64Array::from(vec![1, 2, 3])
            );

            // Also verify Date32 -> Timestamp coercion and row group 1 isolation.
            let rg1_schema = PlanSchema::new([
                Field::new("event_date", DataType::Timestamp, false),
                Field::new("active", DataType::Boolean, false),
            ])
            .unwrap();
            let rg1_ranges = row_group_projected_byte_ranges(
                arrow_metadata.metadata(),
                1,
                &["event_date", "active"],
            )
            .unwrap();
            let rg1_chunks = rg1_ranges
                .iter()
                .map(|r| (r.start, file_bytes.slice(r.start as usize..r.end as usize)))
                .collect();
            let rg1_reader =
                SparseChunkReader::try_new(file_bytes.len() as u64, rg1_chunks).unwrap();
            let rg1_source =
                ParquetBatchSource::try_new(rg1_reader, arrow_metadata, 1, rg1_schema, 8).unwrap();
            let rg1_batches: Vec<RecordBatch> = rg1_source
                .open()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert_eq!(rg1_batches.len(), 1);
            assert_eq!(rg1_batches[0].num_rows(), 2);
            assert_eq!(
                rg1_batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap(),
                &TimestampMicrosecondArray::from(vec![
                    15903_i64 * 86_400_000_000,
                    15904_i64 * 86_400_000_000,
                ])
            );
            assert_eq!(
                rg1_batches[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap(),
                &BooleanArray::from(vec![false, true])
            );
        }
    }

    #[test]
    fn zero_column_count_star_projection_reads_no_bytes_and_preserves_row_counts() {
        let file_bytes = write_test_parquet(Compression::SNAPPY);
        let arrow_metadata =
            ArrowReaderMetadata::load(&file_bytes, ArrowReaderOptions::default()).unwrap();

        let ranges = row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &[]).unwrap();
        assert!(ranges.is_empty());

        // Reader has NO chunks loaded at all!
        let reader = SparseChunkReader::try_new(file_bytes.len() as u64, Vec::new()).unwrap();
        let source =
            ParquetBatchSource::try_new(reader, arrow_metadata, 0, PlanSchema::empty(), 2).unwrap();
        assert!(source.schema().fields().is_empty());

        let batches: Vec<RecordBatch> = source.open().unwrap().collect::<Result<Vec<_>>>().unwrap();
        let row_counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(row_counts, vec![2, 1]);
        assert!(batches.iter().all(|b| b.num_columns() == 0));
    }

    #[test]
    fn unknown_column_or_row_group_fails_cleanly() {
        let file_bytes = write_test_parquet(Compression::SNAPPY);
        let arrow_metadata =
            ArrowReaderMetadata::load(&file_bytes, ArrowReaderOptions::default()).unwrap();

        assert!(
            row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &["missing"]).is_err()
        );
        assert!(row_group_projected_byte_ranges(arrow_metadata.metadata(), 2, &["id16"]).is_err());

        let reader = SparseChunkReader::try_new(file_bytes.len() as u64, Vec::new()).unwrap();
        let missing_schema =
            PlanSchema::new([Field::new("missing", DataType::Int64, true)]).unwrap();
        assert!(
            ParquetBatchSource::try_new(
                reader.clone(),
                arrow_metadata.clone(),
                0,
                missing_schema,
                8
            )
            .is_err()
        );
        assert!(
            ParquetBatchSource::try_new(reader, arrow_metadata, 2, PlanSchema::empty(), 8).is_err()
        );
    }

    #[test]
    fn prepare_scan_and_lower_task_execute_pruned_parquet_partial_aggregates() {
        use crate::exec::ExecutionPlan;
        use crate::physical::{TaskInput, lower_task, prepare_scan};
        use quark_plan::{
            LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ShuffleSpec, SourcePartition, col,
            count, sum,
        };

        let file_bytes = write_test_parquet(Compression::SNAPPY);
        let arrow_metadata =
            ArrowReaderMetadata::load(&file_bytes, ArrowReaderOptions::default()).unwrap();
        let full_schema = PlanSchema::new([
            Field::new("id16", DataType::Int64, false),
            Field::new("count32", DataType::Int64, true),
            Field::new("score32", DataType::Float64, true),
            Field::new("event_date", DataType::Utf8, false),
            Field::new("event_ts", DataType::Timestamp, true),
            Field::new("raw_url", DataType::Utf8, true),
            Field::new("title", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, false),
        ])
        .unwrap();

        // 1. COUNT(*) over Parquet row group 0: 0 byte ranges fetched, exact count = 3.
        let mut count_task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "count-0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Parquet {
                    path: "/hits.parquet".into(),
                    schema: full_schema.clone(),
                },
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("n")],
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "/hits.parquet".into(),
                    block_id: "b0".into(),
                    is_last_block: false,
                    row_group_index: Some(0),
                },
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut count_task).unwrap().unwrap();
        assert!(projection.columns.is_empty());
        let PhysicalTaskKind::PartialAggregate {
            input:
                LogicalPlan::Parquet {
                    schema: pruned_schema,
                    ..
                },
            ..
        } = &count_task.kind
        else {
            unreachable!();
        };
        let col_names: Vec<&str> = pruned_schema
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        let ranges =
            row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &col_names).unwrap();
        assert!(ranges.is_empty());

        let reader = SparseChunkReader::try_new(file_bytes.len() as u64, Vec::new()).unwrap();
        let source = ParquetBatchSource::try_new(
            reader,
            arrow_metadata.clone(),
            0,
            pruned_schema.clone(),
            2,
        )
        .unwrap();
        let batches = lower_task(&count_task, TaskInput::Scan(Box::new(source)), 2)
            .unwrap()
            .root
            .execute()
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(batches[0].column(0).as_ref(), &Int64Array::from(vec![3]));

        // 2. Filtered SUM(count32) WHERE active = true over row group 0:
        //    Phase A reads ONLY `active` to compute RowSelection;
        //    Phase B reads ONLY `count32` (minus already-loaded ranges) and decodes with RowSelection!
        let mut sum_task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "sum-0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/hits.parquet".into(),
                        schema: full_schema,
                    }),
                    predicate: col("active").eq(true),
                },
                group_exprs: vec![],
                aggr_exprs: vec![sum(col("count32")).alias("total")],
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "/hits.parquet".into(),
                    block_id: "b0".into(),
                    is_last_block: false,
                    row_group_index: Some(0),
                },
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut sum_task).unwrap().unwrap();
        assert_eq!(projection.columns, vec![1]);
        assert_eq!(projection.pushed_filters, vec![col("active").eq(true)]);
        let PhysicalTaskKind::PartialAggregate {
            input:
                LogicalPlan::Parquet {
                    schema: pruned_schema,
                    ..
                },
            ..
        } = &sum_task.kind
        else {
            unreachable!("Filter directly above Parquet must be stripped");
        };
        assert_eq!(
            pruned_schema
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            vec!["count32"]
        );

        let filter_cols: Vec<&str> = projection
            .filter_schema
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        let filter_ranges =
            row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &filter_cols).unwrap();
        let filter_chunks: Vec<(u64, Bytes)> = filter_ranges
            .iter()
            .map(|r| (r.start, file_bytes.slice(r.start as usize..r.end as usize)))
            .collect();
        let filter_reader =
            SparseChunkReader::try_new(file_bytes.len() as u64, filter_chunks.clone()).unwrap();
        let selection = evaluate_parquet_row_filter(
            filter_reader,
            arrow_metadata.clone(),
            0,
            &projection.filter_schema,
            &projection.pushed_filters,
            2,
        )
        .unwrap();
        assert_eq!(selection.row_count(), 2);

        let payload_cols: Vec<&str> = pruned_schema
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        let needed_payload =
            row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, &payload_cols).unwrap();
        let missing_payload = subtract_byte_ranges(needed_payload, &filter_ranges);
        let mut all_chunks = filter_chunks;
        for r in &missing_payload {
            all_chunks.push((r.start, file_bytes.slice(r.start as usize..r.end as usize)));
        }
        let reader = SparseChunkReader::try_new(file_bytes.len() as u64, all_chunks).unwrap();
        let source = ParquetBatchSource::try_new_with_selection(
            reader,
            arrow_metadata,
            0,
            pruned_schema.clone(),
            2,
            Some(selection),
        )
        .unwrap();
        let batches = lower_task(&sum_task, TaskInput::Scan(Box::new(source)), 2)
            .unwrap()
            .root
            .execute()
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        // Row 0: count32=10, active=true; Row 1: active=false; Row 2: count32=30, active=true => sum = 40
        assert_eq!(batches[0].column(0).as_ref(), &Int64Array::from(vec![40]));
    }

    #[test]
    #[allow(clippy::single_range_in_vec_init)]
    fn subtract_byte_ranges_handles_overlaps_splits_and_subsumption() {
        assert_eq!(subtract_byte_ranges(vec![10..50], &[10..50]), vec![]);
        assert_eq!(subtract_byte_ranges(vec![10..50], &[0..100]), vec![]);
        assert_eq!(
            subtract_byte_ranges(vec![10..50], &[20..30]),
            vec![10..20, 30..50]
        );
        assert_eq!(
            subtract_byte_ranges(vec![10..50], &[0..20, 30..40, 45..60]),
            vec![20..30, 40..45]
        );
        assert_eq!(
            subtract_byte_ranges(vec![10..20, 30..40], &[15..35]),
            vec![10..15, 35..40]
        );
        assert_eq!(subtract_byte_ranges(vec![], &[0..10]), vec![]);
        assert_eq!(subtract_byte_ranges(vec![10..20], &[]), vec![10..20]);
    }

    #[test]
    fn late_materialization_chained_conjuncts_early_exit_nulls_and_count_star() {
        use quark_plan::{col, lit};

        let file_bytes = write_test_parquet(Compression::SNAPPY);
        let arrow_metadata =
            ArrowReaderMetadata::load(&file_bytes, ArrowReaderOptions::default()).unwrap();
        let full_schema = PlanSchema::new([
            Field::new("id16", DataType::Int64, false),
            Field::new("count32", DataType::Int64, true),
            Field::new("score32", DataType::Float64, true),
            Field::new("event_date", DataType::Utf8, false),
            Field::new("event_ts", DataType::Timestamp, true),
            Field::new("raw_url", DataType::Utf8, true),
            Field::new("title", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, false),
        ])
        .unwrap();

        let make_reader = |cols: &[&str]| {
            let ranges =
                row_group_projected_byte_ranges(arrow_metadata.metadata(), 0, cols).unwrap();
            let chunks = ranges
                .iter()
                .map(|r| (r.start, file_bytes.slice(r.start as usize..r.end as usize)))
                .collect();
            SparseChunkReader::try_new(file_bytes.len() as u64, chunks).unwrap()
        };

        // 1. Chained conjuncts: `id16 >= 1 AND id16 <= 3 AND raw_url.contains("example")`
        //    Row 0: id16=1, raw_url="https://example.com/a" -> MATCH
        //    Row 1: id16=2, raw_url="bad-\u{fffd}-utf8"     -> NO MATCH
        //    Row 2: id16=3, raw_url=NULL                     -> NULL treated as false -> NO MATCH
        let filter_schema = PlanSchema::new([
            Field::new("id16", DataType::Int64, false),
            Field::new("raw_url", DataType::Utf8, true),
        ])
        .unwrap();
        let pushed = vec![
            col("id16").gt_eq(1),
            col("id16").lt_eq(3),
            col("raw_url").contains("example"),
        ];
        let sel = evaluate_parquet_row_filter(
            make_reader(&["id16", "raw_url"]),
            arrow_metadata.clone(),
            0,
            &filter_schema,
            &pushed,
            2,
        )
        .unwrap();
        assert_eq!(sel.row_count(), 1);
        assert_eq!(sel.total_row_count(), 3);

        // SELECT * with that RowSelection yields only Row 0.
        let full_cols: Vec<&str> = full_schema.fields.iter().map(|f| f.name.as_str()).collect();
        let source = ParquetBatchSource::try_new_with_selection(
            make_reader(&full_cols),
            arrow_metadata.clone(),
            0,
            full_schema.clone(),
            2,
            Some(sel.clone()),
        )
        .unwrap();
        let batches: Vec<RecordBatch> = source.open().unwrap().collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap(),
            &Int64Array::from(vec![1])
        );
        assert_eq!(
            batches[0]
                .column(6)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap(),
            &StringArray::from(vec![Some("alpha")])
        );

        // 2. COUNT(*) with filter (`target_schema` empty): emits exact filtered row count
        //    WITHOUT touching `reader` at all!
        let empty_reader = SparseChunkReader::try_new(file_bytes.len() as u64, Vec::new()).unwrap();
        let count_source = ParquetBatchSource::try_new_with_selection(
            empty_reader.clone(),
            arrow_metadata.clone(),
            0,
            PlanSchema::empty(),
            1,
            Some(sel),
        )
        .unwrap();
        let count_batches: Vec<RecordBatch> = count_source
            .open()
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            count_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        assert!(count_batches.iter().all(|b| b.num_columns() == 0));

        // 3. Early exit on 0-match first conjunct: ONLY `id16` is loaded in SparseChunkReader
        //    (NOT `raw_url`!). Because `id16 == 999` matches 0 rows, `raw_url` is NEVER read!
        let zero_sel = evaluate_parquet_row_filter(
            make_reader(&["id16"]),
            arrow_metadata.clone(),
            0,
            &filter_schema,
            &[col("id16").eq(999), col("raw_url").contains("example")],
            2,
        )
        .unwrap();
        assert_eq!(zero_sel.row_count(), 0);
        assert!(!zero_sel.selects_any());

        // 0-match RowSelection on wide SELECT * schema never touches `reader`!
        let zero_wide = ParquetBatchSource::try_new_with_selection(
            empty_reader.clone(),
            arrow_metadata.clone(),
            0,
            full_schema,
            2,
            Some(zero_sel),
        )
        .unwrap();
        assert_eq!(zero_wide.schema().fields().len(), 8);
        assert!(
            zero_wide
                .open()
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .is_empty()
        );

        // 4. NULL semantics: `count32 > 0` on [Some(10), None, Some(30)] skips the NULL row.
        let null_sel = evaluate_parquet_row_filter(
            make_reader(&["count32"]),
            arrow_metadata.clone(),
            0,
            &PlanSchema::new([Field::new("count32", DataType::Int64, true)]).unwrap(),
            &[col("count32").gt(0)],
            2,
        )
        .unwrap();
        assert_eq!(null_sel.row_count(), 2);

        // 5. Constant predicates (0 columns referenced) never touch `reader`.
        let const_false = evaluate_parquet_row_filter(
            empty_reader.clone(),
            arrow_metadata.clone(),
            0,
            &PlanSchema::empty(),
            &[lit(false)],
            2,
        )
        .unwrap();
        assert_eq!(const_false.row_count(), 0);

        let const_true = evaluate_parquet_row_filter(
            empty_reader,
            arrow_metadata,
            0,
            &PlanSchema::empty(),
            &[lit(true)],
            2,
        )
        .unwrap();
        assert_eq!(const_true.row_count(), 3);
    }
}
