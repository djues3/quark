use std::fmt::Write;
use std::hint::black_box;
use std::num::NonZero;
use std::range::Range;
use std::sync::Arc;

use arrow::datatypes::DataType;
use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use quark_compute_v2::Result;
use quark_compute_v2::columnar_value::ScalarValue;
use quark_compute_v2::exec::filter::FilterExec;
use quark_compute_v2::exec::limit::LimitExec;
use quark_compute_v2::exec::projection::ProjectionExec;
use quark_compute_v2::exec::source::SourceExec;
use quark_compute_v2::exec::{ExecNode, ExecutionPlan};
use quark_compute_v2::input::text::TextFormat;
use quark_compute_v2::input::{FormatFramer, Framing, Partition};
use quark_compute_v2::physical_expr::binary::Binary;
use quark_compute_v2::physical_expr::cast::Cast;
use quark_compute_v2::physical_expr::column::Column;
use quark_compute_v2::physical_expr::literal::Literal;
use quark_compute_v2::physical_expr::{BinaryOp, PhysicalExpr};
use rand::RngExt;

fn col(name: &str, index: usize) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Column(Column::new(name, index)))
}

fn int(value: i64) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
        Some(value),
    ))))
}

fn text_input(rows: usize) -> Partition {
    let mut text = String::with_capacity(rows * 4);
    for row in 0..rows {
        writeln!(text, "{}", row % 1000).unwrap();
    }
    let len = text.len();
    Partition::new(
        Bytes::from(text),
        0,
        Range { start: 0, end: len },
        len as u64,
    )
}

fn text_input_random(rows: usize) -> Partition {
    let mut text = String::with_capacity(rows * 4);
    let mut rng = rand::rng();
    for _ in 0..rows {
        writeln!(text, "{}", rng.random_range(0..1000)).unwrap();
    }
    let len = text.len();
    Partition::new(
        Bytes::from(text),
        0,
        Range { start: 0, end: len },
        len as u64,
    )
}

fn pipeline(input: &Partition, batch_size: usize) -> Result<ExecNode> {
    let format = TextFormat::new(NonZero::new(batch_size).unwrap());
    let Framing::Complete(source) = format.frame(input)? else {
        panic!("the complete benchmark input must frame without additional bytes");
    };
    let source = Arc::new(ExecNode::Source(SourceExec::new(source)));
    let project = Arc::new(ExecNode::Project(ProjectionExec::try_new(
        vec![
            (col("line", 0), "raw".to_owned()),
            (
                Arc::new(PhysicalExpr::Cast(Cast::new(
                    col("line", 0),
                    DataType::Int64,
                ))),
                "value".to_owned(),
            ),
        ],
        &source.schema(),
        source,
    )?));
    let filter = Arc::new(ExecNode::Filter(FilterExec::try_new(
        Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::GtEq,
            col("value", 1),
            int(500),
        ))),
        &project.schema(),
        project,
    )?));
    let project = Arc::new(ExecNode::Project(ProjectionExec::try_new(
        vec![
            (
                Arc::new(PhysicalExpr::Binary(Binary::new(
                    BinaryOp::Multiply,
                    col("value", 1),
                    int(10),
                ))),
                "scaled".to_owned(),
            ),
            (col("raw", 0), "original".to_owned()),
        ],
        &filter.schema(),
        filter,
    )?));

    // Keep the limit operator in the pipeline without stopping the scan early:
    // reported input-row throughput must account for bytes actually processed.
    Ok(ExecNode::Limit(LimitExec::new(
        usize::MAX,
        &project.schema(),
        project,
    )))
}

fn run_pipeline(plan: &dyn ExecutionPlan) -> Result<usize> {
    let mut rows = 0;
    // execute() alone only creates a lazy iterator. Drain it to measure all
    // decoding and operator work, dropping each batch instead of retaining output.
    for batch in plan.execute()? {
        let batch = batch?;
        rows += batch.num_rows();
        black_box(batch);
    }
    Ok(rows)
}

fn bench_pipeline(c: &mut Criterion) {
    let mut group = c.benchmark_group("text_pipeline");

    for rows in [100_000, 1_000_000] {
        let input = text_input(rows);
        let random_input = text_input_random(rows);
        group.throughput(Throughput::Elements(rows as u64));

        for batch_size in [256, 2048, 8192] {
            // Generate input, frame it, and construct the plan outside timing.
            // Every timed iteration reopens the source and runs the entire plan.
            let plan = pipeline(&input, batch_size).unwrap();
            assert_eq!(run_pipeline(&plan).unwrap(), rows / 2);
            let random_plan = pipeline(&random_input, batch_size).unwrap();

            group.bench_with_input(
                BenchmarkId::new(format!("{rows}_rows"), format!("{batch_size}_batch")),
                &plan,
                |b, plan| b.iter(|| black_box(run_pipeline(black_box(plan)).unwrap())),
            );

            group.bench_with_input(
                BenchmarkId::new(format!("{rows}_rows_random"), format!("{batch_size}_batch")),
                &random_plan,
                |b, plan| b.iter(|| black_box(run_pipeline(black_box(plan)).unwrap())),
            );
        }
    }

    group.finish();
}

criterion_group!(benches, bench_pipeline);
criterion_main!(benches);
