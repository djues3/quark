//! Bounded top-K operator using Arrow row encodings and a max-heap.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};
use std::fmt;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions, UInt64Array};
use arrow::compute::SortOptions;
use arrow_row::{OwnedRow, RowConverter, SortField};

use crate::Result;
use crate::error::ComputeError;
use crate::exec::{BatchIter, ExecutionPlan, RecordBatchIterator};
use crate::physical_expr::{PhysicalExpr, PhysicalExpression};
use crate::schema::Schema;

#[derive(Clone, Debug, PartialEq)]
pub struct PhysicalSortExpr {
    pub expr: Arc<PhysicalExpr>,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl fmt::Display for PhysicalSortExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {} {}",
            self.expr,
            if self.ascending { "ASC" } else { "DESC" },
            if self.nulls_first {
                "NULLS FIRST"
            } else {
                "NULLS LAST"
            }
        )
    }
}

pub struct TopKExec {
    order_by: Vec<PhysicalSortExpr>,
    sort_fields: Vec<SortField>,
    limit: usize,
    offset: usize,
    fetch: usize,
    batch_size: usize,
    input_schema: Schema,
    input: Arc<dyn ExecutionPlan>,
}

impl TopKExec {
    pub fn try_new(
        order_by: Vec<PhysicalSortExpr>,
        limit: usize,
        offset: usize,
        batch_size: usize,
        input_schema: &Schema,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Self> {
        if batch_size == 0 {
            return Err(ComputeError::PlanError(
                "TopK batch size must be nonzero".into(),
            ));
        }
        if order_by.is_empty() {
            return Err(ComputeError::PlanError(
                "TopK requires at least one sort expression".into(),
            ));
        }
        let fetch = limit
            .checked_add(offset)
            .ok_or_else(|| ComputeError::PlanError("TopK limit + offset overflow".into()))?;

        let mut sort_fields = Vec::with_capacity(order_by.len());
        for sort in &order_by {
            let dtype = sort.expr.data_type(input_schema)?;
            sort_fields.push(SortField::new_with_options(
                dtype,
                SortOptions {
                    descending: !sort.ascending,
                    nulls_first: sort.nulls_first,
                },
            ));
        }
        // Validate sort key types at construction rather than execution.
        let _ = RowConverter::new(sort_fields.clone())?;

        Ok(Self {
            order_by,
            sort_fields,
            limit,
            offset,
            fetch,
            batch_size,
            input_schema: Arc::clone(input_schema),
            input,
        })
    }
}

impl ExecutionPlan for TopKExec {
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        std::slice::from_ref(&self.input)
    }

    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TopKExec: order_by=[")?;
        for (index, expr) in self.order_by.iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            write!(f, "{expr}")?;
        }
        write!(f, "], limit={}", self.limit)?;
        if self.offset > 0 {
            write!(f, ", offset={}", self.offset)?;
        }
        Ok(())
    }

    fn schema(&self) -> Schema {
        Arc::clone(&self.input_schema)
    }

    fn execute(&self) -> Result<BatchIter> {
        let input = self.input.execute()?;
        validate_schema(&self.input_schema, &input.schema())?;
        if self.limit == 0 {
            return Ok(Box::new(TopKIter {
                input,
                schema: Arc::clone(&self.input_schema),
                order_by: self.order_by.clone(),
                converter: RowConverter::new(self.sort_fields.clone())?,
                offset: self.offset,
                fetch: self.fetch,
                batch_size: self.batch_size,
                phase: TopKPhase::Done,
            }));
        }
        Ok(Box::new(TopKIter {
            input,
            schema: Arc::clone(&self.input_schema),
            order_by: self.order_by.clone(),
            converter: RowConverter::new(self.sort_fields.clone())?,
            offset: self.offset,
            fetch: self.fetch,
            batch_size: self.batch_size,
            phase: TopKPhase::Consuming,
        }))
    }
}

enum TopKPhase {
    Consuming,
    Emitting(VecDeque<RecordBatch>),
    Done,
}

struct TopKIter {
    input: BatchIter,
    schema: Schema,
    order_by: Vec<PhysicalSortExpr>,
    converter: RowConverter,
    offset: usize,
    fetch: usize,
    batch_size: usize,
    phase: TopKPhase,
}

struct HeapEntry {
    key: OwnedRow,
    seq: u64,
    batch_idx: usize,
    row_idx: usize,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.key.as_ref() == other.key.as_ref() && self.seq == other.seq
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .as_ref()
            .cmp(other.key.as_ref())
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

impl TopKIter {
    fn consume_all(&mut self) -> Result<VecDeque<RecordBatch>> {
        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::new();
        let mut retained_batches: Vec<RecordBatch> = Vec::new();
        let mut retained_rows = 0usize;
        let mut next_seq = 0u64;
        let compact_threshold = self.fetch.saturating_mul(4).max(8192);

        for batch_result in &mut self.input {
            let batch = batch_result?;
            let num_rows = batch.num_rows();
            if num_rows == 0 {
                continue;
            }
            validate_schema(&self.schema, &batch.schema())?;

            let mut key_arrays = Vec::with_capacity(self.order_by.len());
            for sort in &self.order_by {
                let array = sort.expr.evaluate(&batch)?.try_into_array(num_rows)?;
                if array.len() != num_rows {
                    return Err(ComputeError::InternalError(format!(
                        "Sort expression produced {} values for a batch containing {} rows",
                        array.len(),
                        num_rows
                    )));
                }
                key_arrays.push(array);
            }

            let rows = self.converter.convert_columns(&key_arrays)?;
            let batch_idx = retained_batches.len();
            let mut batch_used = false;

            for (row_idx, row) in rows.iter().enumerate() {
                let seq = next_seq;
                next_seq += 1;

                if heap.len() < self.fetch {
                    heap.push(HeapEntry {
                        key: row.owned(),
                        seq,
                        batch_idx,
                        row_idx,
                    });
                    batch_used = true;
                } else if let Some(worst) = heap.peek()
                    && row.as_ref() < worst.key.as_ref()
                {
                    heap.pop();
                    heap.push(HeapEntry {
                        key: row.owned(),
                        seq,
                        batch_idx,
                        row_idx,
                    });
                    batch_used = true;
                }
            }

            if batch_used {
                retained_rows += num_rows;
                retained_batches.push(batch);
            }

            if retained_rows.saturating_sub(heap.len()) > compact_threshold {
                compact_heap(
                    &self.schema,
                    &mut retained_batches,
                    &mut retained_rows,
                    &mut heap,
                )?;
            }
        }

        let sorted = heap.into_sorted_vec();
        if sorted.len() <= self.offset {
            return Ok(VecDeque::new());
        }
        let mut surviving: Vec<HeapEntry> = sorted.into_iter().skip(self.offset).collect();
        if surviving.is_empty() {
            return Ok(VecDeque::new());
        }

        let mut output = VecDeque::new();
        if self.schema.fields().is_empty() {
            for chunk in surviving.chunks(self.batch_size) {
                output.push_back(RecordBatch::try_new_with_options(
                    Arc::clone(&self.schema),
                    Vec::new(),
                    &RecordBatchOptions::new().with_row_count(Some(chunk.len())),
                )?);
            }
            return Ok(output);
        }

        let source_batch = if retained_batches.len() == 1 {
            retained_batches.pop().expect("single retained batch")
        } else {
            compact_entries(&self.schema, &retained_batches, &mut surviving)?
        };

        for chunk in surviving.chunks(self.batch_size) {
            let indices =
                UInt64Array::from_iter_values(chunk.iter().map(|entry| entry.row_idx as u64));
            let batch = arrow::compute::take_record_batch(&source_batch, &indices)?;
            output.push_back(batch);
        }

        Ok(output)
    }
}

impl Iterator for TopKIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match &mut self.phase {
                TopKPhase::Consuming => match self.consume_all() {
                    Ok(batches) if batches.is_empty() => {
                        self.phase = TopKPhase::Done;
                        return None;
                    }
                    Ok(batches) => {
                        self.phase = TopKPhase::Emitting(batches);
                    }
                    Err(err) => {
                        self.phase = TopKPhase::Done;
                        return Some(Err(err));
                    }
                },
                TopKPhase::Emitting(batches) => {
                    if let Some(batch) = batches.pop_front() {
                        return Some(Ok(batch));
                    }
                    self.phase = TopKPhase::Done;
                    return None;
                }
                TopKPhase::Done => return None,
            }
        }
    }
}

impl RecordBatchIterator for TopKIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
}

fn compact_heap(
    schema: &Schema,
    retained_batches: &mut Vec<RecordBatch>,
    retained_rows: &mut usize,
    heap: &mut BinaryHeap<HeapEntry>,
) -> Result<()> {
    let mut entries: Vec<HeapEntry> = heap.drain().collect();
    if entries.is_empty() {
        retained_batches.clear();
        *retained_rows = 0;
        return Ok(());
    }
    let compacted = compact_entries(schema, retained_batches, &mut entries)?;
    *retained_rows = compacted.num_rows();
    retained_batches.clear();
    retained_batches.push(compacted);
    *heap = BinaryHeap::from(entries);
    Ok(())
}

fn compact_entries(
    schema: &Schema,
    retained_batches: &[RecordBatch],
    entries: &mut [HeapEntry],
) -> Result<RecordBatch> {
    if schema.fields().is_empty() {
        for (new_row_idx, entry) in entries.iter_mut().enumerate() {
            entry.batch_idx = 0;
            entry.row_idx = new_row_idx;
        }
        return Ok(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(entries.len())),
        )?);
    }

    let mut per_batch: Vec<Vec<(usize, u64)>> = vec![Vec::new(); retained_batches.len()];
    for (entry_idx, entry) in entries.iter().enumerate() {
        per_batch[entry.batch_idx].push((entry_idx, entry.row_idx as u64));
    }

    let mut compacted_parts = Vec::new();
    let mut compacted_offset = 0usize;
    for (batch_idx, rows) in per_batch.into_iter().enumerate() {
        if rows.is_empty() {
            continue;
        }
        let indices = UInt64Array::from_iter_values(rows.iter().map(|&(_, row_idx)| row_idx));
        let taken = arrow::compute::take_record_batch(&retained_batches[batch_idx], &indices)?;
        for (local_idx, (entry_idx, _)) in rows.into_iter().enumerate() {
            entries[entry_idx].batch_idx = 0;
            entries[entry_idx].row_idx = compacted_offset + local_idx;
        }
        compacted_offset += taken.num_rows();
        compacted_parts.push(taken);
    }

    Ok(arrow::compute::concat_batches(schema, &compacted_parts)?)
}

fn validate_schema(expected: &Schema, actual: &Schema) -> Result<()> {
    if expected.fields().len() != actual.fields().len()
        || expected
            .fields()
            .iter()
            .zip(actual.fields())
            .any(|(a, b)| a.data_type() != b.data_type() || a.is_nullable() != b.is_nullable())
    {
        return Err(ComputeError::InternalError(
            "TopK input schema changed during execution".into(),
        ));
    }
    Ok(())
}
