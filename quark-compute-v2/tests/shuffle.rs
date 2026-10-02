use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow::compute::{concat_batches, take};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use quark_compute_v2::{
    Result,
    aggregate::physical::{AggregateStateLayout, PhysicalAggregateExpr},
    exec::{
        BatchIter, ExecutionPlan, RecordBatchIterator,
        aggregate::{AggregateMode, HashAggregateExec},
        source::{BatchSource, SourceExec},
    },
    ipc::{IpcBatchSource, encode_stream},
    physical_expr::{PhysicalExpr, column::Column},
    schema::Schema,
    shuffle::{ShufflePartitioner, partition_path},
};
use quark_plan::{AggregateFunction, ShuffleSpec};

fn layout(types: Vec<DataType>) -> Arc<AggregateStateLayout> {
    Arc::new(AggregateStateLayout::new(
        types
            .into_iter()
            .enumerate()
            .map(|(index, ty)| Field::new(format!("k{index}"), ty, true))
            .collect(),
        vec![],
    ))
}

#[test]
fn stable_assignment_preserves_sliced_rows_state_alignment_and_metadata() -> Result<()> {
    let raw_schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        true,
    )]));
    let recipe = Arc::new(PhysicalAggregateExpr::try_new(
        AggregateFunction::Count,
        vec![],
        Some("n".into()),
        &raw_schema,
    )?);
    let layout = Arc::new(AggregateStateLayout::new(
        vec![Field::new("key", DataType::Utf8, true)],
        vec![recipe],
    ));
    // Names/metadata do not participate in routing. Count values identify each row.
    let schema = Arc::new(
        ArrowSchema::new(vec![
            Field::new("renamed_key", DataType::Utf8, true),
            Field::new("renamed_state", DataType::Int64, false),
        ])
        .with_metadata(std::collections::HashMap::from([(
            "note".into(),
            "preserved".into(),
        )])),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                Some("unused"),
                Some("ab"),
                None,
                Some(""),
                Some("λ🙂"),
                Some("ab"),
            ])),
            Arc::new(Int64Array::from(vec![99, 0, 1, 2, 3, 4])),
        ],
    )?
    .slice(1, 5);
    for count in [1, 7, 16, 97, u32::MAX] {
        let partitioner = ShufflePartitioner::try_new(layout.clone(), count)?;
        let parts = partitioner.partition(&batch)?;
        assert!(
            parts
                .windows(2)
                .all(|pair| pair[0].partition_index < pair[1].partition_index)
        );
        assert_eq!(parts.iter().map(|p| p.batch.num_rows()).sum::<usize>(), 5);
        let mut seen = Vec::new();
        let mut assignment = BTreeMap::new();
        for part in &parts {
            assert_eq!(part.batch.schema(), schema);
            let keys = part
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let states = part
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let mut previous = -1;
            for row in 0..part.batch.num_rows() {
                let id = states.value(row);
                assert!(id > previous);
                previous = id;
                seen.push(id);
                let input = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                assert_eq!(keys.is_null(row), input.is_null(id as usize));
                if !keys.is_null(row) {
                    assert_eq!(keys.value(row), input.value(id as usize));
                }
                assignment.insert(id, part.partition_index);
            }
        }
        seen.sort();
        assert_eq!(seen, [0, 1, 2, 3, 4]);
        assert_eq!(assignment[&0], assignment[&4]);
        let indices = arrow::array::UInt64Array::from(vec![4, 3, 2, 1, 0]);
        let reversed = RecordBatch::try_new(
            schema.clone(),
            batch
                .columns()
                .iter()
                .map(|a| take(a.as_ref(), &indices, None))
                .collect::<std::result::Result<Vec<_>, _>>()?,
        )?;
        // Fresh producer/partitioner with a different order and batch boundaries.
        let independent = ShufflePartitioner::try_new(layout.clone(), count)?;
        for batch in [reversed.slice(0, 2), reversed.slice(2, 3)] {
            for part in independent.partition(&batch)? {
                let states = part
                    .batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for id in states.values() {
                    assert_eq!(assignment[id], part.partition_index);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn composite_and_float_keys_keep_their_values_and_route_consistently() -> Result<()> {
    let keyed_layout = layout(vec![DataType::Utf8, DataType::Utf8]);
    let batch = RecordBatch::try_new(
        keyed_layout.schema(),
        vec![
            Arc::new(StringArray::from(vec!["ab", "a", "c"])),
            Arc::new(StringArray::from(vec!["c", "bc", "ab"])),
        ],
    )?;
    let partitioner = ShufflePartitioner::try_new(keyed_layout, 97)?;
    let parts = partitioner.partition(&batch)?;
    let mut tuples = BTreeMap::new();
    for part in parts {
        let first = part
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let second = part
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..part.batch.num_rows() {
            assert!(
                tuples
                    .insert(
                        (first.value(row).to_owned(), second.value(row).to_owned()),
                        part.partition_index
                    )
                    .is_none()
            );
        }
    }
    assert_eq!(tuples.len(), batch.num_rows());
    for row in 0..batch.num_rows() {
        let part = partitioner.partition(&batch.slice(row, 1))?;
        assert_eq!(part.len(), 1);
        let first = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let second = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            part[0].partition_index,
            tuples[&(first.value(row).to_owned(), second.value(row).to_owned())]
        );
    }
    let floats = layout_float_batch()?;
    let partitioner = ShufflePartitioner::try_new(layout(vec![DataType::Float64]), 97)?;
    let mut assignments = BTreeMap::new();
    for part in partitioner.partition(&floats)? {
        let values = part
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for value in values.values() {
            assert!(
                assignments
                    .insert(value.to_bits(), part.partition_index)
                    .is_none()
            );
        }
    }
    assert_eq!(assignments.len(), floats.num_rows());
    let values = floats
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    for row in (0..floats.num_rows()).rev() {
        let part = partitioner.partition(&floats.slice(row, 1))?;
        assert_eq!(part.len(), 1);
        assert_eq!(
            part[0].partition_index,
            assignments[&values.value(row).to_bits()]
        );
    }
    Ok(())
}
fn layout_float_batch() -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        layout(vec![DataType::Float64]).schema(),
        vec![Arc::new(Float64Array::from(vec![
            0.0,
            -0.0,
            f64::from_bits(0x7ff8000000000001),
            f64::from_bits(0x7ff8000000000002),
        ]))],
    )?)
}

#[test]
fn mixed_types_nulls_and_duplicate_keys_route_together() -> Result<()> {
    let layout = layout(vec![
        DataType::Int64,
        DataType::Utf8,
        DataType::Boolean,
        DataType::Float64,
    ]);
    let schema = layout.schema();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(-42), None, Some(-42), None])),
            Arc::new(StringArray::from(vec![
                Some("λ🙂"),
                None,
                Some("λ🙂"),
                None,
            ])),
            Arc::new(arrow::array::BooleanArray::from(vec![
                Some(true),
                None,
                Some(true),
                None,
            ])),
            Arc::new(Float64Array::from(vec![Some(-0.0), None, Some(-0.0), None])),
        ],
    )?;
    let partitioner = ShufflePartitioner::try_new(layout, 97)?;
    let parts = partitioner.partition(&batch)?;
    assert_eq!(parts.iter().map(|p| p.batch.num_rows()).sum::<usize>(), 4);
    let mut assignments = BTreeMap::new();
    for part in parts {
        let ints = part
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for value in ints.iter() {
            let (partition, count) = assignments
                .entry(value)
                .or_insert((part.partition_index, 0));
            assert_eq!(
                *partition, part.partition_index,
                "equivalent keys were split"
            );
            *count += 1;
        }
    }
    assert_eq!(assignments.len(), 2);
    assert!(assignments.values().all(|(_, count)| *count == 2));
    Ok(())
}

#[test]
fn invalid_layouts_counts_and_paths_are_rejected() -> Result<()> {
    let expected = layout(vec![DataType::Int64]);
    assert!(ShufflePartitioner::try_new(expected.clone(), 0).is_err());
    assert!(ShufflePartitioner::try_new(layout(vec![DataType::UInt64]), 2).is_err());
    let partitioner = ShufflePartitioner::try_new(expected.clone(), 2)?;
    for schema in [
        Arc::new(ArrowSchema::empty()),
        Arc::new(ArrowSchema::new(vec![Field::new(
            "key",
            DataType::Int64,
            false,
        )])),
        Arc::new(ArrowSchema::new(vec![Field::new(
            "key",
            DataType::Boolean,
            true,
        )])),
    ] {
        assert!(
            partitioner
                .partition(&RecordBatch::new_empty(schema))
                .is_err()
        );
    }
    let spec = ShuffleSpec {
        partition_count: 3,
        base_path: "/_quark/analysis/job/shuffle/stage-0///".into(),
    };
    assert_eq!(
        partition_path(&spec, 2, "job-0-4")?,
        "/_quark/analysis/job/shuffle/stage-0/partition-2/part-job-0-4.arrow"
    );
    assert!(partition_path(&spec, 3, "id").is_err());
    for id in ["", ".", "..", "a/b", "a\\b"] {
        assert!(partition_path(&spec, 0, id).is_err());
    }
    assert!(
        partition_path(
            &ShuffleSpec {
                partition_count: 0,
                ..spec
            },
            0,
            "id"
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn global_zero_column_rows_and_empty_partitions() -> Result<()> {
    let global = layout(vec![]);
    for count in [1, 7] {
        let partitioner = ShufflePartitioner::try_new(global.clone(), count)?;
        for rows in [0, 1, 5] {
            let batch = RecordBatch::try_new_with_options(
                global.schema(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?;
            let parts = partitioner.partition(&batch)?;
            if rows == 0 {
                assert!(parts.is_empty());
            } else {
                assert_eq!(parts.len(), 1);
                assert_eq!(parts[0].partition_index, 0);
                assert_eq!(parts[0].batch.num_rows(), rows);
                let bytes = encode_stream(global.schema(), [Ok(parts[0].batch.clone())])?;
                assert_eq!(
                    IpcBatchSource::try_new(bytes)?
                        .open()?
                        .next()
                        .unwrap()?
                        .num_rows(),
                    rows
                );
            }
        }
    }
    let grouped = layout(vec![DataType::Boolean]);
    assert!(
        ShufflePartitioner::try_new(grouped.clone(), 7)?
            .partition(&RecordBatch::new_empty(grouped.schema()))?
            .is_empty()
    );
    Ok(())
}

struct Memory {
    schema: Schema,
    batches: Vec<RecordBatch>,
}
struct Batches {
    schema: Schema,
    batches: std::vec::IntoIter<RecordBatch>,
}
impl BatchSource for Memory {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(Batches {
            schema: self.schema.clone(),
            batches: self.batches.clone().into_iter(),
        }))
    }
}
impl Iterator for Batches {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}
impl RecordBatchIterator for Batches {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
fn source(schema: Schema, batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
    Arc::new(SourceExec::new(Box::new(Memory { schema, batches })))
}
fn col(index: usize) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Column(Column::new("column", index)))
}
fn recipes(schema: &Schema) -> Result<Vec<Arc<PhysicalAggregateExpr>>> {
    [
        AggregateFunction::Count,
        AggregateFunction::Sum,
        AggregateFunction::Avg,
        AggregateFunction::Min,
        AggregateFunction::Max,
    ]
    .into_iter()
    .map(|function| {
        Ok(Arc::new(PhysicalAggregateExpr::try_new(
            function,
            if function == AggregateFunction::Count {
                vec![]
            } else {
                vec![col(1)]
            },
            Some(format!("{function:?}")),
            schema,
        )?))
    })
    .collect()
}
type ResultRow = (
    Option<String>,
    i64,
    Option<i64>,
    Option<f64>,
    Option<i64>,
    Option<i64>,
);
fn normalized(batches: Vec<RecordBatch>) -> Vec<ResultRow> {
    let mut rows = Vec::new();
    for batch in batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avgs = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let mins = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let maxs = batch
            .column(5)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                (!keys.is_null(row)).then(|| keys.value(row).to_owned()),
                counts.value(row),
                (!sums.is_null(row)).then(|| sums.value(row)),
                (!avgs.is_null(row)).then(|| avgs.value(row)),
                (!mins.is_null(row)).then(|| mins.value(row)),
                (!maxs.is_null(row)).then(|| maxs.value(row)),
            ));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

#[test]
fn partial_partition_ipc_final_matches_single_across_producers() -> Result<()> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Utf8, true),
        Field::new("x", DataType::Int64, true),
    ]));
    let first = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                Some("a"),
                Some("b"),
                None,
                Some("empty"),
            ])),
            Arc::new(Int64Array::from(vec![Some(1), Some(4), Some(2), None])),
        ],
    )?;
    let second = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                None,
                Some("b"),
                Some("a"),
                Some("c"),
            ])),
            Arc::new(Int64Array::from(vec![Some(6), Some(8), Some(3), Some(10)])),
        ],
    )?;
    for count in [1, 7] {
        for empty in [false, true] {
            let batches = if empty {
                vec![]
            } else {
                vec![first.clone(), second.clone()]
            };
            let single = HashAggregateExec::try_new(
                AggregateMode::Single,
                vec![(col(0), "key".into())],
                recipes(&schema)?,
                source(schema.clone(), batches.clone()),
                2,
            )?;
            let expected = normalized(single.execute()?.collect::<Result<Vec<_>>>()?);
            let mut destinations: BTreeMap<u32, Vec<RecordBatch>> = BTreeMap::new();
            let mut final_layout = None;
            // Include an empty independent producer without creating any artifacts.
            for input in batches
                .iter()
                .cloned()
                .map(|b| vec![b])
                .chain(std::iter::once(vec![]))
            {
                let producer = HashAggregateExec::try_new(
                    AggregateMode::Partial,
                    vec![(col(0), "key".into())],
                    recipes(&schema)?,
                    source(schema.clone(), input),
                    1,
                )?;
                let layout = producer.state_layout();
                let partitioner = ShufflePartitioner::try_new(layout.clone(), count)?;
                for batch in producer.execute()? {
                    for partition in partitioner.partition(&batch?)? {
                        destinations
                            .entry(partition.partition_index)
                            .or_default()
                            .push(partition.batch);
                    }
                }
                final_layout = Some(layout);
            }
            if empty {
                assert!(destinations.is_empty());
            }
            let layout = final_layout.unwrap();
            let mut results = Vec::new();
            for (partition, batches) in destinations {
                assert!(partition < count);
                let bytes = encode_stream(layout.schema(), batches.into_iter().map(Ok))?;
                let input = Arc::new(SourceExec::new(Box::new(IpcBatchSource::try_new(bytes)?)));
                let final_exec = HashAggregateExec::try_new_final(layout.clone(), input, 2)?;
                results.extend(final_exec.execute()?.collect::<Result<Vec<_>>>()?);
            }
            assert_eq!(normalized(results), expected);
        }
    }
    // All global producers (including a neutral empty producer) route to 0.
    for batches in [vec![], vec![first, second]] {
        let producer = HashAggregateExec::try_new(
            AggregateMode::Partial,
            vec![],
            recipes(&schema)?,
            source(schema.clone(), vec![]),
            1,
        )?;
        let layout = producer.state_layout();
        let partitioner = ShufflePartitioner::try_new(layout.clone(), 7)?;
        let mut states = Vec::new();
        for input in batches
            .iter()
            .cloned()
            .map(|b| vec![b])
            .chain(std::iter::once(vec![]))
        {
            let producer = HashAggregateExec::try_new(
                AggregateMode::Partial,
                vec![],
                recipes(&schema)?,
                source(schema.clone(), input),
                1,
            )?;
            for batch in producer.execute()? {
                let parts = partitioner.partition(&batch?)?;
                assert_eq!(parts.len(), 1);
                assert_eq!(parts[0].partition_index, 0);
                states.extend(parts.into_iter().map(|p| p.batch));
            }
        }
        let input = Arc::new(SourceExec::new(Box::new(IpcBatchSource::try_new(
            encode_stream(layout.schema(), states.into_iter().map(Ok))?,
        )?)));
        let final_exec = HashAggregateExec::try_new_final(layout, input, 1)?;
        let single = HashAggregateExec::try_new(
            AggregateMode::Single,
            vec![],
            recipes(&schema)?,
            source(schema.clone(), batches),
            1,
        )?;
        assert_eq!(
            concat_batches(
                &final_exec.schema(),
                &final_exec.execute()?.collect::<Result<Vec<_>>>()?
            )?,
            concat_batches(
                &single.schema(),
                &single.execute()?.collect::<Result<Vec<_>>>()?
            )?
        );
    }
    Ok(())
}
