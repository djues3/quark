use std::sync::Arc;

use arrow::array::{AsArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema as ArrowSchema};
use quark_compute::columnar_value::ScalarValue;
use quark_compute::exec::{
    BatchIter, ExecNode, ExecutionPlan, RecordBatchIterator,
    limit::LimitExec,
    source::{BatchSource, SourceExec},
    top_k::{PhysicalSortExpr, TopKExec},
};
use quark_compute::physical::{TaskInput, lower_task, prepare_scan};
use quark_compute::physical_expr::{PhysicalExpr, column::Column, literal::Literal};
use quark_compute::schema::Schema;
use quark_compute::task::{
    run_final_aggregate_limit, run_merge_limit, run_partial, run_partial_limit,
};
use quark_plan::{
    CsvOptions, DataType as PlanDataType, Field as PlanField, LogicalPlan, OutputFormat,
    PhysicalTaskKind, PhysicalTaskPlan, Schema as PlanSchema, ShuffleSpec, Sink, SourcePartition,
    asc, col, count, desc,
};

struct VecSource {
    schema: Schema,
    batches: Vec<RecordBatch>,
}

impl VecSource {
    fn new(schema: Schema, batches: Vec<RecordBatch>) -> Self {
        Self { schema, batches }
    }
}

struct VecIter {
    schema: Schema,
    batches: std::vec::IntoIter<RecordBatch>,
}

impl Iterator for VecIter {
    type Item = quark_compute::Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}

impl RecordBatchIterator for VecIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
}

impl BatchSource for VecSource {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }

    fn open(&self) -> quark_compute::Result<BatchIter> {
        Ok(Box::new(VecIter {
            schema: Arc::clone(&self.schema),
            batches: self.batches.clone().into_iter(),
        }))
    }
}

fn collect_batches(plan: &dyn ExecutionPlan) -> Vec<RecordBatch> {
    plan.execute()
        .unwrap()
        .collect::<quark_compute::Result<Vec<_>>>()
        .unwrap()
}

fn concat_result(plan: &dyn ExecutionPlan) -> RecordBatch {
    let schema = plan.schema();
    let batches = collect_batches(plan);
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

fn col_expr(name: &str, idx: usize) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Column(Column::new(name, idx)))
}

#[test]
fn top_k_supports_multi_column_asc_desc_and_null_order() {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("grp", DataType::Utf8, true),
        Field::new("val", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
    ]));

    let batch1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                Some("b"),
                Some("a"),
                None,
                Some("a"),
            ])),
            Arc::new(Int64Array::from(vec![Some(10), Some(30), Some(5), None])),
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(3.5),
                Some(0.5),
                Some(2.0),
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
        ],
    )
    .unwrap();

    let batch2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
            Arc::new(Int64Array::from(vec![Some(20), Some(40), Some(1)])),
            Arc::new(Float64Array::from(vec![Some(2.5), None, Some(-1.0)])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
            ])),
        ],
    )
    .unwrap();

    // ORDER BY grp ASC NULLS LAST, val DESC NULLS LAST LIMIT 5
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch1.clone(), batch2.clone()],
    ))));
    let top_k = TopKExec::try_new(
        vec![
            PhysicalSortExpr {
                expr: col_expr("grp", 0),
                ascending: true,
                nulls_first: false,
            },
            PhysicalSortExpr {
                expr: col_expr("val", 1),
                ascending: false,
                nulls_first: false,
            },
        ],
        5,
        0,
        2,
        &schema,
        source,
    )
    .unwrap();

    let batches = collect_batches(&top_k);
    assert_eq!(batches.len(), 3); // 2 + 2 + 1
    let out = arrow::compute::concat_batches(&schema, &batches).unwrap();
    assert_eq!(
        out.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("a"), Some("a"), Some("b"), Some("b")]
    );
    assert_eq!(
        out.column(1)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(30), Some(20), None, Some(40), Some(10)]
    );

    // ORDER BY grp ASC NULLS FIRST, val DESC NULLS FIRST LIMIT 4 OFFSET 1
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch1.clone(), batch2.clone()],
    ))));
    let top_k_nulls_first = TopKExec::try_new(
        vec![
            PhysicalSortExpr {
                expr: col_expr("grp", 0),
                ascending: true,
                nulls_first: true,
            },
            PhysicalSortExpr {
                expr: col_expr("val", 1),
                ascending: false,
                nulls_first: true,
            },
        ],
        4,
        1,
        10,
        &schema,
        source,
    )
    .unwrap();
    let out = concat_result(&top_k_nulls_first);
    // Full order: (None, 5), ("a", None), ("a", 30), ("a", 20), ("b", 40), ("b", 10), ("c", 1)
    // Skip 1, take 4 -> ("a", None), ("a", 30), ("a", 20), ("b", 40)
    assert_eq!(
        out.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("a"), Some("a"), Some("b")]
    );
    assert_eq!(
        out.column(1)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![None, Some(30), Some(20), Some(40)]
    );

    // Float64 DESC NULLS LAST
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch1.clone(), batch2.clone()],
    ))));
    let top_k_float = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: col_expr("score", 2),
            ascending: false,
            nulls_first: false,
        }],
        4,
        0,
        8,
        &schema,
        source,
    )
    .unwrap();
    let out = concat_result(&top_k_float);
    assert_eq!(
        out.column(2)
            .as_primitive::<Float64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(3.5), Some(2.5), Some(2.0), Some(1.5)]
    );

    // Boolean ASC NULLS FIRST
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch1, batch2],
    ))));
    let top_k_bool = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: col_expr("flag", 3),
            ascending: true,
            nulls_first: true,
        }],
        4,
        0,
        8,
        &schema,
        source,
    )
    .unwrap();
    let out = concat_result(&top_k_bool);
    assert_eq!(
        out.column(3).as_boolean().iter().collect::<Vec<_>>(),
        vec![None, Some(false), Some(false), Some(true)]
    );
}

#[test]
fn top_k_handles_limit_zero_empty_input_large_offset_and_scalar_key() {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![3, 1, 2]))],
    )
    .unwrap();

    // limit == 0 returns 0 batches
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch.clone()],
    ))));
    let zero = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: col_expr("x", 0),
            ascending: true,
            nulls_first: false,
        }],
        0,
        0,
        8,
        &schema,
        source,
    )
    .unwrap();
    assert!(collect_batches(&zero).is_empty());

    // empty input returns 0 batches
    let empty_source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![],
    ))));
    let empty = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: col_expr("x", 0),
            ascending: true,
            nulls_first: false,
        }],
        5,
        0,
        8,
        &schema,
        empty_source,
    )
    .unwrap();
    assert!(collect_batches(&empty).is_empty());

    // offset >= total_rows returns 0 batches
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch.clone()],
    ))));
    let past_end = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: col_expr("x", 0),
            ascending: true,
            nulls_first: false,
        }],
        5,
        3,
        8,
        &schema,
        source,
    )
    .unwrap();
    assert!(collect_batches(&past_end).is_empty());

    // scalar sort key broadcasts to batch length and preserves arrival order
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![batch],
    ))));
    let scalar_sort = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
                Some(1),
            )))),
            ascending: true,
            nulls_first: false,
        }],
        2,
        0,
        8,
        &schema,
        source,
    )
    .unwrap();
    let out = concat_result(&scalar_sort);
    assert_eq!(
        out.column(0).as_primitive::<Int64Type>().values().as_ref(),
        &[3, 1]
    );
}

#[test]
fn top_k_compacts_retained_batches_across_more_than_8192_rows() {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        false,
    )]));
    // Create 40 batches of 500 rows = 20,000 rows, with values decreasing across batches
    // so every batch inserts into the heap and forces multiple compactions (> 8192 dead rows).
    let mut batches = Vec::new();
    for b in 0..40_i64 {
        let start = (40 - b) * 500;
        let values: Vec<i64> = (0..500).map(|i| start - i).collect();
        batches.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values))],
            )
            .unwrap(),
        );
    }

    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        batches,
    ))));
    let top_k = TopKExec::try_new(
        vec![PhysicalSortExpr {
            expr: col_expr("x", 0),
            ascending: true,
            nulls_first: false,
        }],
        5,
        2,
        4,
        &schema,
        source,
    )
    .unwrap();
    let out = concat_result(&top_k);
    // Smallest values are 1, 2, 3, 4, 5, 6, 7, ...; skip 2, take 5 -> [3, 4, 5, 6, 7]
    assert_eq!(
        out.column(0).as_primitive::<Int64Type>().values().as_ref(),
        &[3, 4, 5, 6, 7]
    );
}

#[test]
fn limit_exec_supports_offset_across_batches_and_limit_zero() {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "x",
        DataType::Int64,
        false,
    )]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![10, 20, 30]))],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![40, 50]))],
    )
    .unwrap();
    let b3 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![60, 70, 80]))],
    )
    .unwrap();

    // Skip 2, take 4 across batches -> [30, 40, 50, 60]
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![b1.clone(), b2.clone(), b3.clone()],
    ))));
    let limit = ExecNode::Limit(LimitExec::new_with_offset(4, 2, &schema, source));
    assert!(limit.to_string().contains("LimitExec: limit=4, offset=2"));
    let out = concat_result(&limit);
    assert_eq!(
        out.column(0).as_primitive::<Int64Type>().values().as_ref(),
        &[30, 40, 50, 60]
    );

    // Offset >= total rows -> empty
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![b1.clone(), b2.clone()],
    ))));
    let past = LimitExec::new_with_offset(3, 10, &schema, source);
    assert!(collect_batches(&past).is_empty());

    // Limit 0 with offset > 0 -> empty
    let source = Arc::new(SourceExec::new(Box::new(VecSource::new(
        Arc::clone(&schema),
        vec![b1],
    ))));
    let zero = LimitExec::new_with_offset(0, 1, &schema, source);
    assert!(collect_batches(&zero).is_empty());
}

#[test]
fn direct_lowering_maps_limit_sort_to_top_k_bare_limit_to_limit_and_rejects_bare_sort() {
    let plan_schema = PlanSchema::new([PlanField::new("x", PlanDataType::Int64, false)]).unwrap();
    let arrow_schema = quark_compute::schema::to_arrow_schema(&plan_schema);
    let source_plan = LogicalPlan::Csv {
        path: "/data.csv".into(),
        schema: plan_schema.clone(),
        options: CsvOptions::default(),
    };
    let dummy_source_part = SourcePartition {
        partition_index: 0,
        source_path: "/data.csv".into(),
        block_id: "b0".into(),
        is_last_block: true,
        row_group_index: None,
    };
    let sink = Sink::Save {
        path: "/out".into(),
        format: OutputFormat::JsonLines,
    };

    // Limit(Sort(scan)) -> ExecNode::TopK
    let task = PhysicalTaskPlan {
        job_id: "j".into(),
        stage_id: 0,
        task_id: "t".into(),
        kind: PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(source_plan.clone()),
                    exprs: vec![desc(col("x"))],
                }),
                limit: 3,
                offset: 1,
            },
            sink: sink.clone(),
            source: dummy_source_part.clone(),
        },
    };
    let compiled = lower_task(
        &task,
        TaskInput::Scan(Box::new(VecSource::new(Arc::clone(&arrow_schema), vec![]))),
        16,
    )
    .unwrap();
    assert!(matches!(compiled.root, ExecNode::TopK(_)));
    assert!(compiled.root.to_string().contains("TopKExec:"));

    // Bare Limit(scan) -> ExecNode::Limit
    let task = PhysicalTaskPlan {
        job_id: "j".into(),
        stage_id: 0,
        task_id: "t".into(),
        kind: PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Limit {
                input: Box::new(source_plan.clone()),
                limit: 3,
                offset: 1,
            },
            sink: sink.clone(),
            source: dummy_source_part.clone(),
        },
    };
    let compiled = lower_task(
        &task,
        TaskInput::Scan(Box::new(VecSource::new(Arc::clone(&arrow_schema), vec![]))),
        16,
    )
    .unwrap();
    assert!(matches!(compiled.root, ExecNode::Limit(_)));

    // Bare Sort(scan) -> rejected
    let task = PhysicalTaskPlan {
        job_id: "j".into(),
        stage_id: 0,
        task_id: "t".into(),
        kind: PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Sort {
                input: Box::new(source_plan),
                exprs: vec![asc(col("x"))],
            },
            sink,
            source: dummy_source_part,
        },
    };
    let err = lower_task(
        &task,
        TaskInput::Scan(Box::new(VecSource::new(arrow_schema, vec![]))),
        16,
    )
    .err()
    .expect("bare sort must be rejected");
    assert!(
        err.to_string()
            .contains("Unbounded sort is not yet supported; follow sort() with limit()"),
        "unexpected error: {err}"
    );
}

#[test]
fn partial_limit_final_aggregate_limit_and_merge_limit_local_pipeline() {
    let plan_schema = PlanSchema::new([
        PlanField::new("k", PlanDataType::Utf8, false),
        PlanField::new("v", PlanDataType::Int64, false),
    ])
    .unwrap();
    let arrow_schema = quark_compute::schema::to_arrow_schema(&plan_schema);
    let scan_plan = LogicalPlan::Csv {
        path: "/data.csv".into(),
        schema: plan_schema.clone(),
        options: CsvOptions::default(),
    };

    let b0 = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "a"])),
            Arc::new(Int64Array::from(vec![10, 50, 20])),
        ],
    )
    .unwrap();
    let b1 = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(StringArray::from(vec!["c", "b", "c", "c"])),
            Arc::new(Int64Array::from(vec![5, 40, 30, 60])),
        ],
    )
    .unwrap();

    // 1. Two-stage PartialLimit -> MergeLimit (ordered TopK with offset)
    let shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: "/_quark/analysis/job/shuffle/stage-0".into(),
    };
    let make_partial_limit = |idx: u32| PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 0,
        task_id: format!("p-{idx}"),
        kind: PhysicalTaskKind::PartialLimit {
            input: scan_plan.clone(),
            order_by: vec![desc(col("v"))],
            limit: 3, // limit(2) + offset(1)
            source: SourcePartition {
                partition_index: idx,
                source_path: "/data.csv".into(),
                block_id: format!("b-{idx}"),
                is_last_block: idx == 1,
                row_group_index: None,
            },
            shuffle: shuffle.clone(),
        },
    };
    let a0 = run_partial_limit(
        &make_partial_limit(0),
        Box::new(VecSource::new(Arc::clone(&arrow_schema), vec![b0.clone()])),
        16,
    )
    .unwrap();
    let a1 = run_partial_limit(
        &make_partial_limit(1),
        Box::new(VecSource::new(Arc::clone(&arrow_schema), vec![b1.clone()])),
        16,
    )
    .unwrap();
    let a_empty = run_partial_limit(
        &make_partial_limit(2),
        Box::new(VecSource::new(Arc::clone(&arrow_schema), vec![])),
        16,
    )
    .unwrap();
    assert_eq!(a0.len(), 1);
    assert_eq!(a1.len(), 1);
    assert!(a_empty.is_empty());

    let merge = PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 1,
        task_id: "merge".into(),
        kind: PhysicalTaskKind::MergeLimit {
            input_schema: plan_schema.clone(),
            order_by: vec![desc(col("v"))],
            limit: 2,
            offset: 1,
            project: None,
            inputs: vec![],
            sink: Sink::Save {
                path: "/out".into(),
                format: OutputFormat::JsonLines,
            },
        },
    };
    let merged = run_merge_limit(&merge, vec![a0[0].bytes.clone(), a1[0].bytes.clone()], 16)
        .unwrap()
        .into_artifact()
        .unwrap();
    let lines: Vec<serde_json::Value> = std::str::from_utf8(&merged.bytes)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // Values sorted DESC: 60, 50, 40, 30, 20, 10, 5 -> offset 1, limit 2 -> 50, 40
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["v"], 50);
    assert_eq!(lines[1]["v"], 40);

    // 2. Three-stage PartialAggregate -> FinalAggregateLimit -> MergeLimit
    let stage0_shuffle = ShuffleSpec {
        partition_count: 2,
        base_path: "/_quark/analysis/job/shuffle/stage-0".into(),
    };
    let stage1_shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: "/_quark/analysis/job/shuffle/stage-1".into(),
    };
    let p_agg0 = run_partial(
        &PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "pa-0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: scan_plan.clone(),
                group_exprs: vec![col("k")],
                aggr_exprs: vec![count().alias("cnt")],
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "/data.csv".into(),
                    block_id: "b-0".into(),
                    is_last_block: false,
                    row_group_index: None,
                },
                shuffle: stage0_shuffle.clone(),
            },
        },
        Box::new(VecSource::new(Arc::clone(&arrow_schema), vec![b0])),
        16,
    )
    .unwrap();
    let p_agg1 = run_partial(
        &PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "pa-1".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: scan_plan,
                group_exprs: vec![col("k")],
                aggr_exprs: vec![count().alias("cnt")],
                source: SourcePartition {
                    partition_index: 1,
                    source_path: "/data.csv".into(),
                    block_id: "b-1".into(),
                    is_last_block: true,
                    row_group_index: None,
                },
                shuffle: stage0_shuffle,
            },
        },
        Box::new(VecSource::new(arrow_schema, vec![b1])),
        16,
    )
    .unwrap();

    let mut stage1_artifacts = Vec::new();
    for part in 0..2_u32 {
        let part_bytes: Vec<_> = p_agg0
            .iter()
            .chain(p_agg1.iter())
            .filter(|a| a.metadata.shuffle_partition == Some(part))
            .map(|a| a.bytes.clone())
            .collect();
        let out = run_final_aggregate_limit(
            &PhysicalTaskPlan {
                job_id: "job".into(),
                stage_id: 1,
                task_id: format!("fal-{part}"),
                kind: PhysicalTaskKind::FinalAggregateLimit {
                    aggregate_input_schema: plan_schema.clone(),
                    group_exprs: vec![col("k")],
                    aggr_exprs: vec![count().alias("cnt")],
                    having: None,
                    order_by: vec![desc(col("cnt"))],
                    limit: 2,
                    inputs: vec![],
                    shuffle: stage1_shuffle.clone(),
                },
            },
            part_bytes,
            16,
        )
        .unwrap();
        stage1_artifacts.extend(out.into_iter().map(|a| a.bytes));
    }

    let agg_output_schema =
        quark_plan::aggregate_schema(&plan_schema, &[col("k")], &[count().alias("cnt")]).unwrap();
    let final_out = run_merge_limit(
        &PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 2,
            task_id: "merge".into(),
            kind: PhysicalTaskKind::MergeLimit {
                input_schema: agg_output_schema,
                order_by: vec![desc(col("cnt"))],
                limit: 2,
                offset: 0,
                project: None,
                inputs: vec![],
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
            },
        },
        stage1_artifacts,
        16,
    )
    .unwrap()
    .into_artifact()
    .unwrap();
    let rows: Vec<serde_json::Value> = std::str::from_utf8(&final_out.bytes)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // Counts: c -> 3, a -> 2, b -> 2. Top 1 is c=3, second has cnt=2.
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["k"], "c");
    assert_eq!(rows[0]["cnt"], 3);
    assert_eq!(rows[1]["cnt"], 2);
}

#[test]
fn prepare_scan_prunes_csv_under_partial_limit_and_skips_reducer_tasks() {
    let full_schema = PlanSchema::new([
        PlanField::new("unused", PlanDataType::Int64, false),
        PlanField::new("phrase", PlanDataType::Utf8, true),
        PlanField::new("extra", PlanDataType::Utf8, true),
    ])
    .unwrap();
    let shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: "/_quark/analysis/job/shuffle/stage-0".into(),
    };
    let source = SourcePartition {
        partition_index: 0,
        source_path: "/hits.csv".into(),
        block_id: "b0".into(),
        is_last_block: true,
        row_group_index: None,
    };

    // PartialLimit with Project prunes to just column 1 ("phrase")
    let mut projected = PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 0,
        task_id: "t0".into(),
        kind: PhysicalTaskKind::PartialLimit {
            input: LogicalPlan::Project {
                input: Box::new(LogicalPlan::Csv {
                    path: "/hits.csv".into(),
                    schema: full_schema.clone(),
                    options: CsvOptions::default(),
                }),
                exprs: vec![col("phrase")],
            },
            order_by: vec![asc(col("phrase"))],
            limit: 10,
            source: source.clone(),
            shuffle: shuffle.clone(),
        },
    };
    let projection = prepare_scan(&mut projected).unwrap().unwrap();
    assert_eq!(projection.columns, vec![1]);

    // PartialLimit without Project retains all columns
    let mut unprojected = PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 0,
        task_id: "t1".into(),
        kind: PhysicalTaskKind::PartialLimit {
            input: LogicalPlan::Csv {
                path: "/hits.csv".into(),
                schema: full_schema.clone(),
                options: CsvOptions::default(),
            },
            order_by: vec![asc(col("phrase"))],
            limit: 10,
            source,
            shuffle: shuffle.clone(),
        },
    };
    let projection = prepare_scan(&mut unprojected).unwrap().unwrap();
    assert_eq!(projection.columns, vec![0, 1, 2]);

    // FinalAggregateLimit and MergeLimit return Ok(None)
    let mut fal = PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 1,
        task_id: "t2".into(),
        kind: PhysicalTaskKind::FinalAggregateLimit {
            aggregate_input_schema: full_schema.clone(),
            group_exprs: vec![col("phrase")],
            aggr_exprs: vec![count().alias("cnt")],
            having: None,
            order_by: vec![desc(col("cnt"))],
            limit: 10,
            inputs: vec![],
            shuffle,
        },
    };
    assert!(prepare_scan(&mut fal).unwrap().is_none());

    let mut merge = PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 2,
        task_id: "t3".into(),
        kind: PhysicalTaskKind::MergeLimit {
            input_schema: full_schema,
            order_by: vec![asc(col("phrase"))],
            limit: 10,
            offset: 0,
            project: None,
            inputs: vec![],
            sink: Sink::Save {
                path: "/out".into(),
                format: OutputFormat::JsonLines,
            },
        },
    };
    assert!(prepare_scan(&mut merge).unwrap().is_none());
}

#[test]
fn final_aggregate_limit_applies_having_and_merge_limit_applies_post_project() {
    let plan_schema = PlanSchema::new([
        PlanField::new("k", PlanDataType::Utf8, false),
        PlanField::new("v", PlanDataType::Int64, false),
    ])
    .unwrap();
    let arrow_schema = quark_compute::schema::to_arrow_schema(&plan_schema);
    let scan_plan = LogicalPlan::Csv {
        path: "/data.csv".into(),
        schema: plan_schema.clone(),
        options: CsvOptions::default(),
    };
    let batch = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "a", "b", "c", "c"])),
            Arc::new(Int64Array::from(vec![10, 50, 1, 20, 60, 2, 3])),
        ],
    )
    .unwrap();

    let stage0_shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: "/_quark/analysis/job/shuffle/stage-0".into(),
    };
    let stage1_shuffle = ShuffleSpec {
        partition_count: 1,
        base_path: "/_quark/analysis/job/shuffle/stage-1".into(),
    };
    let partial = run_partial(
        &PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "pa-0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: scan_plan,
                group_exprs: vec![col("k")],
                aggr_exprs: vec![
                    count().alias("cnt"),
                    quark_plan::avg(col("v")).alias("avg_v"),
                ],
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "/data.csv".into(),
                    block_id: "b-0".into(),
                    is_last_block: true,
                    row_group_index: None,
                },
                shuffle: stage0_shuffle,
            },
        },
        Box::new(VecSource::new(arrow_schema, vec![batch])),
        16,
    )
    .unwrap();

    // Counts: a=2 (avg 15), b=2 (avg 55), c=3 (avg 2).
    // HAVING cnt >= 2 AND avg_v > 10 keeps only a and b; ORDER BY avg_v DESC LIMIT 1 -> b.
    // Post-TopK Project keeps only k.
    let fal = run_final_aggregate_limit(
        &PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 1,
            task_id: "fal-0".into(),
            kind: PhysicalTaskKind::FinalAggregateLimit {
                aggregate_input_schema: plan_schema.clone(),
                group_exprs: vec![col("k")],
                aggr_exprs: vec![
                    count().alias("cnt"),
                    quark_plan::avg(col("v")).alias("avg_v"),
                ],
                having: Some(
                    col("cnt")
                        .gt_eq(quark_plan::lit(2_i64))
                        .and(col("avg_v").gt(quark_plan::lit(10.0_f64))),
                ),
                order_by: vec![desc(col("avg_v"))],
                limit: 1,
                inputs: vec![],
                shuffle: stage1_shuffle,
            },
        },
        partial.into_iter().map(|a| a.bytes).collect(),
        16,
    )
    .unwrap();

    let agg_schema = quark_plan::aggregate_schema(
        &plan_schema,
        &[col("k")],
        &[
            count().alias("cnt"),
            quark_plan::avg(col("v")).alias("avg_v"),
        ],
    )
    .unwrap();
    let merged = run_merge_limit(
        &PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 2,
            task_id: "merge".into(),
            kind: PhysicalTaskKind::MergeLimit {
                input_schema: agg_schema,
                order_by: vec![desc(col("avg_v"))],
                limit: 1,
                offset: 0,
                project: Some(vec![col("k")]),
                inputs: vec![],
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
            },
        },
        fal.into_iter().map(|a| a.bytes).collect(),
        16,
    )
    .unwrap()
    .into_artifact()
    .unwrap();

    let rows: Vec<serde_json::Value> = std::str::from_utf8(&merged.bytes)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows, vec![serde_json::json!({ "k": "b" })]);
}
