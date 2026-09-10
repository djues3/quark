use std::num::NonZero;
use std::range::Range;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use bytes::Bytes;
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

fn col(name: &str, index: usize) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Column(Column::new(name, index)))
}

fn int(value: i64) -> Arc<PhysicalExpr> {
    Arc::new(PhysicalExpr::Literal(Literal::new(ScalarValue::Int64(
        Some(value),
    ))))
}

#[test]
fn text_project_filter_project_limit_across_batches() -> Result<()> {
    // Source batches: [1, 2, 3], [4, 1, 5], [6, 7, 8], [9].
    // Filtering value > 3 removes the first batch entirely. LIMIT 4 must
    // retain [4, 5] and then slice [6, 7, 8] to [6, 7].
    let data = Bytes::from_static(b"1\r\n2\n3\n4\r\n1\n5\n6\n7\r\n8\n9");
    let len = data.len();
    let input = Partition::new(data, 0, Range { start: 0, end: len }, len as u64);
    let format = TextFormat::new(NonZero::new(3).unwrap());
    let Framing::Complete(source) = format.frame(&input)? else {
        panic!("the complete file must frame without additional data");
    };
    let source = Arc::new(ExecNode::Source(SourceExec::new(source)));

    // Preserve the original text and introduce a numeric column at index 1.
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
            BinaryOp::Gt,
            col("value", 1),
            int(3),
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
    let pipeline = ExecNode::Limit(LimitExec::new(4, &project.schema(), project));

    let expected_display = concat!(
        "LimitExec: limit=4\n",
        "  ProjectionExec: expr=[(value@1 * 10) AS scaled, raw@0 AS original]\n",
        "    FilterExec: (value@1 > 3)\n",
        "      ProjectionExec: expr=[line@0 AS raw, CAST(line@0 AS Int64) AS value]\n",
        "        SourceExec: schema=[line: Utf8]",
    );
    assert_eq!(pipeline.to_string(), expected_display);
    let erased: &dyn ExecutionPlan = &pipeline;
    assert_eq!(erased.to_string(), expected_display);

    let expected_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("scaled", DataType::Int64, true),
        Field::new("original", DataType::Utf8, true),
    ]));
    let expected = RecordBatch::try_new(
        expected_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![40, 50, 60, 70])),
            Arc::new(StringArray::from(vec!["4", "5", "6", "7"])),
        ],
    )?;
    assert_eq!(pipeline.schema(), expected_schema);

    // Reopening must reset both the text cursor and the limit's row budget.
    for _ in 0..2 {
        let output = pipeline.execute()?;
        assert_eq!(output.schema(), expected_schema);
        let batches = output.collect::<Result<Vec<_>>>()?;
        for batch in &batches {
            assert_eq!(batch.schema(), expected_schema);
        }
        let batch_sizes = batches
            .iter()
            .map(RecordBatch::num_rows)
            .filter(|&rows| rows != 0)
            .collect::<Vec<_>>();
        assert_eq!(batch_sizes, [2, 2]);
        assert_eq!(concat_batches(&expected_schema, &batches)?, expected);
    }

    Ok(())
}
