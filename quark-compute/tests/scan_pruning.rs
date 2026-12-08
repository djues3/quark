use std::num::NonZeroUsize;

use arrow::array::{Int64Array, RecordBatch};
use bytes::Bytes;
use quark_compute::{
    Result,
    exec::ExecutionPlan,
    input::{FormatFramer, Framing, Partition, structured::StructuredFormat},
    physical::{TaskInput, lower_task, prepare_scan},
    schema::to_arrow_schema,
};
use quark_plan::{self as plan, col, lit};

fn schema() -> plan::Schema {
    plan::Schema::new([
        plan::Field::new("unused", plan::DataType::Int64, false),
        plan::Field::new("x", plan::DataType::Int64, false),
        plan::Field::new("keep", plan::DataType::Int64, false),
    ])
    .unwrap()
}

fn csv() -> plan::LogicalPlan {
    plan::LogicalPlan::Csv {
        path: "/input".into(),
        schema: schema(),
        options: plan::CsvOptions {
            has_header: false,
            ..Default::default()
        },
    }
}

fn source() -> plan::SourcePartition {
    plan::SourcePartition {
        partition_index: 0,
        source_path: "/input".into(),
        block_id: "block".into(),
        is_last_block: true,
        row_group_index: None,
    }
}

fn partial(
    input: plan::LogicalPlan,
    aggr_exprs: Vec<plan::AggregateExpr>,
) -> plan::PhysicalTaskPlan {
    plan::PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 0,
        task_id: "task".into(),
        kind: plan::PhysicalTaskKind::PartialAggregate {
            input,
            group_exprs: vec![],
            aggr_exprs,
            source: source(),
            shuffle: plan::ShuffleSpec {
                partition_count: 1,
                base_path: "/shuffle".into(),
            },
        },
    }
}

fn execute(mut task: plan::PhysicalTaskPlan, data: &[u8]) -> Result<Vec<RecordBatch>> {
    let projection = prepare_scan(&mut task)?.unwrap();
    let format = StructuredFormat::csv_projected(
        to_arrow_schema(&projection.schema),
        projection.columns,
        &plan::CsvOptions {
            has_header: false,
            ..Default::default()
        },
        &[],
        NonZeroUsize::new(2).unwrap(),
    )?;
    let partition = Partition::new(
        Bytes::copy_from_slice(data),
        0,
        std::range::Range {
            start: 0,
            end: data.len(),
        },
        data.len() as u64,
    );
    let Framing::Complete(source) = format.frame(&partition)? else {
        panic!("complete input");
    };
    lower_task(&task, TaskInput::Scan(source), 2)?
        .root
        .execute()?
        .collect()
}

#[test]
fn count_decodes_no_columns_but_preserves_rows() -> Result<()> {
    let mut task = partial(csv(), vec![plan::count().alias("n")]);
    let projection = prepare_scan(&mut task)?.unwrap();
    assert!(projection.columns.is_empty());
    let result = execute(
        partial(csv(), vec![plan::count().alias("n")]),
        b"bad,2,1\nbad,4,0\nbad,6,1",
    )?;
    assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![3]));
    Ok(())
}

#[test]
fn aggregate_and_filter_dependencies_keep_original_positions() -> Result<()> {
    let input = plan::LogicalPlan::Filter {
        input: Box::new(csv()),
        predicate: col("keep").eq(1),
    };
    let mut task = partial(input, vec![plan::sum(col("x")).alias("sum")]);
    assert_eq!(prepare_scan(&mut task)?.unwrap().columns, vec![1, 2]);
    let result = execute(
        partial(
            plan::LogicalPlan::Filter {
                input: Box::new(csv()),
                predicate: col("keep").eq(1),
            },
            vec![plan::sum(col("x")).alias("sum")],
        ),
        b"bad,2,1\nbad,4,0\nbad,6,1\n",
    )?;
    assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![8]));
    Ok(())
}

#[test]
fn aliases_and_overwritten_columns_resolve_back_to_source() -> Result<()> {
    let input = plan::LogicalPlan::Project {
        input: Box::new(plan::LogicalPlan::WithColumn {
            input: Box::new(csv()),
            name: "unused".into(),
            expr: col("x") + lit(10),
        }),
        exprs: vec![col("unused").alias("renamed"), lit(5).alias("constant")],
    };
    let mut task = partial(input.clone(), vec![plan::sum(col("renamed")).alias("sum")]);
    assert_eq!(prepare_scan(&mut task)?.unwrap().columns, vec![1]);
    let result = execute(
        partial(input, vec![plan::sum(col("renamed")).alias("sum")]),
        b"bad,2,1\nbad,4,0\n",
    )?;
    assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![26]));
    Ok(())
}

#[test]
fn grouping_and_retained_intermediate_expressions_are_dependencies() -> Result<()> {
    let mut grouped = partial(csv(), vec![plan::count().alias("n")]);
    let plan::PhysicalTaskKind::PartialAggregate { group_exprs, .. } = &mut grouped.kind else {
        unreachable!()
    };
    *group_exprs = vec![(col("x") + lit(1)).alias("group")];
    assert_eq!(prepare_scan(&mut grouped)?.unwrap().columns, vec![1]);

    let input = plan::LogicalPlan::Project {
        input: Box::new(csv()),
        exprs: vec![col("x"), col("keep")],
    };
    let mut task = partial(input, vec![plan::count().alias("n")]);
    let plan::PhysicalTaskKind::PartialAggregate { group_exprs, .. } = &mut task.kind else {
        unreachable!()
    };
    *group_exprs = vec![col("x").alias("group")];
    assert_eq!(prepare_scan(&mut task)?.unwrap().columns, vec![1, 2]);
    Ok(())
}

#[test]
fn missing_columns_still_fail_lowering() {
    let task = partial(csv(), vec![plan::sum(col("missing")).alias("sum")]);
    assert!(execute(task, b"1,2,3\n").is_err());
}

#[test]
fn json_sources_and_final_tasks_are_unchanged() -> Result<()> {
    let mut json = partial(
        plan::LogicalPlan::JsonLines {
            path: "/input".into(),
            schema: schema(),
        },
        vec![plan::count().alias("n")],
    );
    let original = json.clone();
    assert!(prepare_scan(&mut json)?.is_none());
    assert_eq!(json, original);
    let mut final_task = plan::PhysicalTaskPlan {
        job_id: "job".into(),
        stage_id: 1,
        task_id: "final".into(),
        kind: plan::PhysicalTaskKind::FinalAggregate {
            aggregate_input_schema: schema(),
            group_exprs: vec![],
            aggr_exprs: vec![plan::sum(col("x")).alias("sum")],
            having: None,
            inputs: vec![],
            sink: plan::Sink::Save {
                path: "/out".into(),
                format: plan::OutputFormat::JsonLines,
            },
        },
    };
    let original = final_task.clone();
    assert!(prepare_scan(&mut final_task)?.is_none());
    assert_eq!(final_task, original);
    Ok(())
}

#[test]
fn scan_write_preserves_all_outputs_unless_explicitly_projected() -> Result<()> {
    for (input, expected) in [
        (csv(), vec![0, 1, 2]),
        (
            plan::LogicalPlan::Project {
                input: Box::new(csv()),
                exprs: vec![col("keep")],
            },
            vec![2],
        ),
    ] {
        let mut task = plan::PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "task".into(),
            kind: plan::PhysicalTaskKind::ScanWrite {
                input,
                source: source(),
                sink: plan::Sink::Save {
                    path: "/out".into(),
                    format: plan::OutputFormat::JsonLines,
                },
            },
        };
        assert_eq!(prepare_scan(&mut task)?.unwrap().columns, expected);
    }
    Ok(())
}

#[test]
fn scalar_function_column_references_are_preserved_by_pruning() -> Result<()> {
    let mut task = partial(
        csv(),
        vec![
            plan::min(plan::date_trunc(
                plan::DatePartUnit::Minute,
                plan::to_timestamp_seconds(col("x")),
            ))
            .alias("min_bucket"),
        ],
    );
    let projection = prepare_scan(&mut task)?.unwrap();
    assert_eq!(projection.columns, vec![1]);
    Ok(())
}
