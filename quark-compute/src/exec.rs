use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;

use crate::Result;
use crate::exec::{
    aggregate::HashAggregateExec, filter::FilterExec, limit::LimitExec, projection::ProjectionExec,
    source::SourceExec, top_k::TopKExec,
};
use crate::schema::Schema;

pub mod aggregate;
pub mod filter;
pub mod limit;
pub mod projection;
pub mod source;
pub mod top_k;

pub trait RecordBatchIterator: Iterator<Item = Result<RecordBatch>> + Send + Sync {
    fn schema(&self) -> Schema;
}

pub type BatchIter = Box<dyn RecordBatchIterator>;

pub trait ExecutionPlan: Send + Sync {
    /// Output schema of the operator.
    fn schema(&self) -> Schema;

    fn execute(&self) -> Result<BatchIter>;

    /// Inputs in display order. Leaf nodes have no children.
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        &[]
    }

    /// Formats this node's details, without its children.
    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(std::any::type_name::<Self>())
    }
}

/// A physical operator. [`fmt::Display`] renders an indented `EXPLAIN`-style
/// tree without executing it. Runtime metrics are not collected or displayed.
pub enum ExecNode {
    Source(SourceExec),
    Filter(FilterExec),
    Project(ProjectionExec),
    Limit(LimitExec),
    TopK(TopKExec),
    Aggregate(HashAggregateExec),
}

impl ExecutionPlan for ExecNode {
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        match self {
            Self::Source(exec) => exec.children(),
            Self::Filter(exec) => exec.children(),
            Self::Project(exec) => exec.children(),
            Self::Limit(exec) => exec.children(),
            Self::TopK(exec) => exec.children(),
            Self::Aggregate(exec) => exec.children(),
        }
    }

    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source(exec) => exec.fmt_node(f),
            Self::Filter(exec) => exec.fmt_node(f),
            Self::Project(exec) => exec.fmt_node(f),
            Self::Limit(exec) => exec.fmt_node(f),
            Self::TopK(exec) => exec.fmt_node(f),
            Self::Aggregate(exec) => exec.fmt_node(f),
        }
    }

    fn schema(&self) -> Schema {
        match self {
            ExecNode::Source(exec) => exec.schema(),
            ExecNode::Filter(exec) => exec.schema(),
            ExecNode::Project(exec) => exec.schema(),
            ExecNode::Limit(exec) => exec.schema(),
            ExecNode::TopK(exec) => exec.schema(),
            ExecNode::Aggregate(exec) => exec.schema(),
        }
    }

    fn execute(&self) -> Result<BatchIter> {
        match self {
            ExecNode::Source(source_exec) => source_exec.execute(),
            ExecNode::Filter(filter_exec) => filter_exec.execute(),
            ExecNode::Project(projection_exec) => projection_exec.execute(),
            ExecNode::Limit(limit_exec) => limit_exec.execute(),
            ExecNode::TopK(top_k_exec) => top_k_exec.execute(),
            ExecNode::Aggregate(exec) => exec.execute(),
        }
    }
}

impl fmt::Display for ExecNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_tree(self, f, 0)
    }
}

impl fmt::Display for dyn ExecutionPlan + '_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_tree(self, f, 0)
    }
}

fn fmt_tree(plan: &dyn ExecutionPlan, f: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
    write!(f, "{:indent$}", "", indent = depth * 2)?;
    plan.fmt_node(f)?;
    for child in plan.children() {
        writeln!(f)?;
        fmt_tree(child.as_ref(), f, depth + 1)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};

    use super::*;
    use crate::exec::source::BatchSource;

    struct UnopenedSource;

    impl BatchSource for UnopenedSource {
        fn schema(&self) -> Schema {
            Arc::new(ArrowSchema::new(vec![Field::new(
                "line",
                DataType::Utf8,
                true,
            )]))
        }

        fn open(&self) -> Result<BatchIter> {
            panic!("display must not open a source")
        }
    }

    #[test]
    fn display_walks_concrete_children_without_executing() {
        // The children need not be wrapped in ExecNode for traversal to work.
        let source = Arc::new(SourceExec::new(Box::new(UnopenedSource)));
        let project = Arc::new(ProjectionExec::try_new(vec![], &source.schema(), source).unwrap());
        let plan = ExecNode::Limit(LimitExec::new(0, &project.schema(), project));

        assert_eq!(
            plan.to_string(),
            concat!(
                "LimitExec: limit=0\n",
                "  ProjectionExec: expr=[]\n",
                "    SourceExec: schema=[line: Utf8?]",
            ),
        );
    }
}
