use crate::compute::{
    serialize::{PartitionInfo, RddNode},
    traits::RddGraph,
    types::RddId,
};
use std::collections::HashMap;

#[cfg(feature = "executor")]
use crate::compute::{
    context::{ContextError, QuarkContext},
    rdd::ops::serialized::ExecutionError as OpExecutionError,
    rdd::value::Value,
    serialize::RddKind,
    types::Partition,
};

/// The execution plan for an RDD DAG.
/// Contains all nodes in the graph and the target node to compute.
#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ExecutionPlan {
    pub nodes: HashMap<RddId, RddNode>,
    pub target_id: RddId,
    pub partitions: Vec<PartitionInfo>,
}

/// Error type for execution plan operations
#[cfg(feature = "executor")]
#[derive(Debug, thiserror::Error, PartialEq, Clone)]
pub enum ExecutionError {
    #[error("Unknown RDD ID: {0:?}")]
    UnknownRddId(RddId),
    #[error("Operation error: {0}")]
    OperationError(#[from] OpExecutionError),
    #[error("Context error: {0}")]
    ContextError(#[from] ContextError),
    #[error("Shuffle not implemented")]
    ShuffleNotImplemented,
}

pub type ValueIterator<'a> = Box<dyn Iterator<Item = Result<Value, ExecutionError>> + Send + 'a>;

#[cfg(feature = "executor")]
impl ExecutionPlan {
    /// Compute the values for a given node and partition.
    ///
    /// This is the worker-side execution entry point. It recursively computes
    /// parent RDDs and applies transformations to produce the output values.
    pub fn compute<'a>(
        &'a self,
        node_id: RddId,
        partition: &'a Partition,
        ctx: &'a QuarkContext,
    ) -> Result<ValueIterator<'a>, ExecutionError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(ExecutionError::UnknownRddId(node_id))?;

        match &node.kind {
            RddKind::TextFile { path } => {
                // Read lines from storage via context
                let lines = ctx.read_partition_lines(path, partition)?;
                Ok(Box::new(lines.map(|s| Ok(Value::String(s)))))
            }
            RddKind::Mapped { op } => {
                let parent_id = node.parent_ids[0];
                let parent_values = self.compute(parent_id, partition, ctx)?;
                let op = op.clone();
                Ok(Box::new(parent_values.map(move |res| {
                    let v = res?;
                    op.execute_map(v).map_err(ExecutionError::from)
                })))
            }
            RddKind::FlatMapped { op } => {
                let parent_id = node.parent_ids[0];
                let parent_values = self.compute(parent_id, partition, ctx)?;
                let op = op.clone();
                Ok(Box::new(parent_values.flat_map(move |res| match res {
                    Ok(v) => match op.execute_flat_map(v) {
                        Ok(values) => Box::new(values.into_iter().map(Ok)),
                        Err(e) => {
                            let it: ValueIterator<'_> = Box::new(std::iter::once(Err(e.into())));
                            it
                        }
                    },
                    Err(e) => Box::new(std::iter::once(Err(e))),
                })))
            }
            RddKind::Filtered { predicate } => {
                let parent_id = node.parent_ids[0];
                let parent_values = self.compute(parent_id, partition, ctx)?;
                let pred = predicate.clone();
                Ok(Box::new(parent_values.filter_map(move |res| match res {
                    Ok(v) => match pred.execute_predicate(&v) {
                        Ok(true) => Some(Ok(v)),
                        Ok(false) => None,
                        Err(e) => Some(Err(ExecutionError::from(e))),
                    },
                    Err(e) => Some(Err(e)),
                })))
            }
            RddKind::Shuffled { .. } => Err(ExecutionError::ShuffleNotImplemented),
        }
    }
}

pub fn build_execution_plan(rdd: &dyn RddGraph) -> ExecutionPlan {
    let graph = build_graph(rdd);

    ExecutionPlan {
        nodes: graph,
        target_id: rdd.id(),
        partitions: vec![],
    }
}

pub fn build_graph(rdd: &dyn RddGraph) -> HashMap<RddId, RddNode> {
    let mut nodes = HashMap::new();
    collect_nodes_recursive(rdd, &mut nodes);

    nodes
}

fn collect_nodes_recursive(rdd: &dyn RddGraph, nodes: &mut HashMap<RddId, RddNode>) {
    if nodes.contains_key(&rdd.id()) {
        return;
    }

    nodes.insert(rdd.id(), rdd.to_node());

    for parent in rdd.parents() {
        collect_nodes_recursive(parent.as_ref(), nodes);
    }
}

#[cfg(test)]
mod tests {
    use super::build_graph;
    use crate::compute::rdd::ops::string::{Split, ToUpperCase};
    use crate::compute::rdd::source::TextFileRdd;
    use crate::compute::serialize::RddNode;
    use crate::compute::traits::*;
    use crate::compute::types::RddId;
    use std::collections::HashMap;

    #[test]
    fn test_rdd() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        println!("{:?}", rdd);
        let rdd = rdd.map(ToUpperCase);
        println!("{:?}", rdd);
        let rdd = rdd.map(ToUpperCase);
        println!("{:?}", rdd);
        let rdd = rdd.map(ToUpperCase);
        println!("{:?}", rdd);
        let rdd = rdd.map(ToUpperCase);
        println!("{:?}", rdd);
        let rdd = rdd.map(ToUpperCase);
        println!("{:?}", rdd);
        let rdd = rdd.flat_map(Split {
            delimiter: "abcd".to_string(),
        });
        println!("{:?}", rdd);

        let graph = build_graph(&rdd);

        let json = serde_json::to_string(&graph).unwrap();

        println!("\n{}\n", json);

        let serialized = rkyv::to_bytes::<rkyv::rancor::Error>(&graph).unwrap();

        let deser =
            rkyv::from_bytes::<HashMap<RddId, RddNode>, rkyv::rancor::Error>(&serialized).unwrap();

        for (id, node) in deser.iter() {
            assert!(graph.contains_key(id));
            println!("{:?}", node);
        }
    }
}

#[cfg(all(test, feature = "executor"))]
mod executor_tests {
    use super::build_execution_plan;
    use crate::compute::context::QuarkContext;
    use crate::compute::rdd::ops::string::{IsNotEmpty, Split, ToLowerCase, ToUpperCase};
    use crate::compute::rdd::source::TextFileRdd;
    use crate::compute::rdd::value::Value;
    use crate::compute::traits::*;
    use crate::compute::types::{Partition, RddId};

    fn create_test_partition() -> Partition {
        Partition {
            rdd_id: RddId::new(),
            index: 0,
            preferred_locations: vec![],
        }
    }

    #[test]
    fn test_compute_text_file() {
        // Create a simple TextFileRdd
        let rdd = TextFileRdd::new("test.txt".to_string());
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // The stub returns known test data for "test.txt"
        assert_eq!(result.len(), 5);
        assert_eq!(result[0], Ok(Value::String("hello world".to_string())));
        assert_eq!(result[1], Ok(Value::String("foo bar baz".to_string())));
        assert_eq!(result[2], Ok(Value::String("UPPERCASE TEXT".to_string())));
        assert_eq!(result[3], Ok(Value::String("".to_string())));
        assert_eq!(result[4], Ok(Value::String("another line".to_string())));
    }

    #[test]
    fn test_compute_mapped_to_uppercase() {
        // Create TextFileRdd -> map(ToUpperCase)
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // All strings should be uppercase
        assert_eq!(result.len(), 5);
        assert_eq!(result[0], Ok(Value::String("HELLO WORLD".to_string())));
        assert_eq!(result[1], Ok(Value::String("FOO BAR BAZ".to_string())));
        assert_eq!(result[2], Ok(Value::String("UPPERCASE TEXT".to_string())));
        assert_eq!(result[3], Ok(Value::String("".to_string())));
        assert_eq!(result[4], Ok(Value::String("ANOTHER LINE".to_string())));
    }

    #[test]
    fn test_compute_mapped_to_lowercase() {
        // Create TextFileRdd -> map(ToLowerCase)
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToLowerCase);
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // All strings should be lowercase
        assert_eq!(result.len(), 5);
        assert_eq!(result[0], Ok(Value::String("hello world".to_string())));
        assert_eq!(result[1], Ok(Value::String("foo bar baz".to_string())));
        assert_eq!(result[2], Ok(Value::String("uppercase text".to_string())));
        assert_eq!(result[3], Ok(Value::String("".to_string())));
        assert_eq!(result[4], Ok(Value::String("another line".to_string())));
    }

    #[test]
    fn test_compute_chained_maps() {
        // Create TextFileRdd -> map(ToUpperCase) -> map(ToLowerCase)
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let rdd = rdd.map(ToLowerCase);
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // ToUpperCase then ToLowerCase = all lowercase
        assert_eq!(result.len(), 5);
        assert_eq!(result[0], Ok(Value::String("hello world".to_string())));
        assert_eq!(result[1], Ok(Value::String("foo bar baz".to_string())));
        assert_eq!(result[2], Ok(Value::String("uppercase text".to_string())));
        assert_eq!(result[3], Ok(Value::String("".to_string())));
        assert_eq!(result[4], Ok(Value::String("another line".to_string())));
    }

    #[test]
    fn test_compute_flat_mapped_split() {
        // Create TextFileRdd -> flat_map(Split { delimiter: " " })
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // Input: ["hello world", "foo bar baz", "UPPERCASE TEXT", "", "another line"]
        // Split by space: ["hello", "world", "foo", "bar", "baz", "UPPERCASE", "TEXT", "", "another", "line"]
        assert_eq!(result.len(), 10);
        assert_eq!(result[0], Ok(Value::String("hello".to_string())));
        assert_eq!(result[1], Ok(Value::String("world".to_string())));
        assert_eq!(result[2], Ok(Value::String("foo".to_string())));
        assert_eq!(result[3], Ok(Value::String("bar".to_string())));
        assert_eq!(result[4], Ok(Value::String("baz".to_string())));
        assert_eq!(result[5], Ok(Value::String("UPPERCASE".to_string())));
        assert_eq!(result[6], Ok(Value::String("TEXT".to_string())));
        assert_eq!(result[7], Ok(Value::String("".to_string())));
        assert_eq!(result[8], Ok(Value::String("another".to_string())));
        assert_eq!(result[9], Ok(Value::String("line".to_string())));
    }

    #[test]
    fn test_compute_filtered_is_not_empty() {
        // Create TextFileRdd -> filter(IsNotEmpty)
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.filter(IsNotEmpty);
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // Input: ["hello world", "foo bar baz", "UPPERCASE TEXT", "", "another line"]
        // Filter out empty: ["hello world", "foo bar baz", "UPPERCASE TEXT", "another line"]
        assert_eq!(result.len(), 4);
        assert_eq!(result[0], Ok(Value::String("hello world".to_string())));
        assert_eq!(result[1], Ok(Value::String("foo bar baz".to_string())));
        assert_eq!(result[2], Ok(Value::String("UPPERCASE TEXT".to_string())));
        assert_eq!(result[3], Ok(Value::String("another line".to_string())));
    }

    #[test]
    fn test_compute_complex_pipeline() {
        // Create TextFileRdd -> filter(IsNotEmpty) -> map(ToUpperCase) -> flat_map(Split)
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.filter(IsNotEmpty);
        let rdd = rdd.map(ToUpperCase);
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // Input: ["hello world", "foo bar baz", "UPPERCASE TEXT", "", "another line"]
        // After filter: ["hello world", "foo bar baz", "UPPERCASE TEXT", "another line"]
        // After uppercase: ["HELLO WORLD", "FOO BAR BAZ", "UPPERCASE TEXT", "ANOTHER LINE"]
        // After split: ["HELLO", "WORLD", "FOO", "BAR", "BAZ", "UPPERCASE", "TEXT", "ANOTHER", "LINE"]
        assert_eq!(result.len(), 9);
        assert_eq!(result[0], Ok(Value::String("HELLO".to_string())));
        assert_eq!(result[1], Ok(Value::String("WORLD".to_string())));
        assert_eq!(result[2], Ok(Value::String("FOO".to_string())));
        assert_eq!(result[3], Ok(Value::String("BAR".to_string())));
        assert_eq!(result[4], Ok(Value::String("BAZ".to_string())));
        assert_eq!(result[5], Ok(Value::String("UPPERCASE".to_string())));
        assert_eq!(result[6], Ok(Value::String("TEXT".to_string())));
        assert_eq!(result[7], Ok(Value::String("ANOTHER".to_string())));
        assert_eq!(result[8], Ok(Value::String("LINE".to_string())));
    }

    #[test]
    fn test_compute_split_then_filter() {
        // Create TextFileRdd -> flat_map(Split) -> filter(IsNotEmpty)
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let rdd = rdd.filter(IsNotEmpty);
        let plan = build_execution_plan(&rdd);
        let ctx = QuarkContext::new();
        let partition = create_test_partition();

        let result = plan
            .compute(plan.target_id, &partition, &ctx)
            .unwrap()
            .collect::<Vec<_>>();

        // Input: ["hello world", "foo bar baz", "UPPERCASE TEXT", "", "another line"]
        // After split: ["hello", "world", "foo", "bar", "baz", "UPPERCASE", "TEXT", "", "another", "line"]
        // After filter: ["hello", "world", "foo", "bar", "baz", "UPPERCASE", "TEXT", "another", "line"]
        assert_eq!(result.len(), 9);
        assert_eq!(result[0], Ok(Value::String("hello".to_string())));
        assert_eq!(result[1], Ok(Value::String("world".to_string())));
        assert_eq!(result[2], Ok(Value::String("foo".to_string())));
        assert_eq!(result[3], Ok(Value::String("bar".to_string())));
        assert_eq!(result[4], Ok(Value::String("baz".to_string())));
        assert_eq!(result[5], Ok(Value::String("UPPERCASE".to_string())));
        assert_eq!(result[6], Ok(Value::String("TEXT".to_string())));
        assert_eq!(result[7], Ok(Value::String("another".to_string())));
        assert_eq!(result[8], Ok(Value::String("line".to_string())));
    }

    // Tests for the collect action (blanket impl)
    //
    // Note: The collect() method now follows the client-server architecture:
    // 1. Client builds and serializes the execution plan
    // 2. Client submits job to coordinator
    // 3. Client awaits job completion and deserializes results
    //
    // The stub QuarkContext::await_job() returns fixed mock data.
    // Actual transformation testing is done in ExecutionPlan::compute() tests above,
    // which test worker-side execution.

    #[tokio::test]
    async fn test_collect_submits_job_and_receives_result() {
        // Test that collect properly submits a job and deserializes the result
        let rdd = TextFileRdd::new("test.txt".to_string());
        let ctx = QuarkContext::new();

        let result = rdd.collect(&ctx).await.unwrap();

        // The stub returns known test data (simulating coordinator response)
        assert_eq!(result.len(), 5);
        assert_eq!(result[0], "hello world");
        assert_eq!(result[1], "foo bar baz");
        assert_eq!(result[2], "UPPERCASE TEXT");
        assert_eq!(result[3], "");
        assert_eq!(result[4], "another line");
    }

    #[tokio::test]
    async fn test_collect_with_transformations_builds_correct_plan() {
        // Test that collect works with transformation pipelines
        // Note: The stub returns the same data regardless of transformations,
        // since actual execution happens on workers. This test verifies the
        // client-side flow works correctly.
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.filter(IsNotEmpty);
        let rdd = rdd.map(ToUpperCase);
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let ctx = QuarkContext::new();

        // Collect should succeed - job submission and result deserialization work
        let result: Vec<String> = rdd.collect(&ctx).await.unwrap();

        // Stub returns fixed data (actual transformations happen on workers)
        assert_eq!(result.len(), 5);
    }
}
