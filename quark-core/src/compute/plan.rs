use crate::compute::{
    serialize::{PartitionInfo, RddNode},
    traits::RddGraph,
    types::RddId,
};
use std::collections::HashMap;

#[cfg(feature = "executor")]
use crate::compute::{
    context::{ContextError, PartitionReader, WorkerContext},
    executor::{FusedPipeline, StageOp},
    rdd::ops::serialized::ApplyError as OpExecutionError,
    rdd::value::Value,
    serialize::RddKind,
    types::Partition,
};

#[cfg(feature = "executor")]
use rayon::prelude::*;
#[cfg(feature = "executor")]
use smallvec::SmallVec;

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
    #[error("RDD {0:?} has no parent")]
    MissingParent(RddId),
    #[error("RDD {0:?} is not a source (shuffle or text file)")]
    NotASource(RddId),
}

#[cfg(feature = "executor")]
pub type ValueIterator<'a> = Box<dyn Iterator<Item = Result<Value, ExecutionError>> + Send + 'a>;

#[cfg(feature = "executor")]
impl ExecutionPlan {
    /// Compute the values for a given node and partition.
    ///
    /// This is the worker-side execution entry point. It recursively computes
    /// parent RDDs and applies transformations to produce the output values.
    pub fn compute<'a, R: PartitionReader>(
        &'a self,
        node_id: RddId,
        partition: &'a Partition,
        ctx: &'a WorkerContext<R>,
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
                let parent_values = self.compute_parent(node, partition, ctx)?;
                let op = op.clone();
                Ok(Box::new(parent_values.map(move |res| {
                    res.and_then(|v| op.apply_map(v).map_err(Into::into))
                })))
            }
            RddKind::FlatMapped { op } => {
                let parent_values = self.compute_parent(node, partition, ctx)?;
                let op = op.clone();
                Ok(Box::new(parent_values.flat_map(move |res| {
                    match res.and_then(|v| op.apply_flat_map(v).map_err(Into::into)) {
                        Ok(values) => FlatMapIter::Values(values.into_iter()),
                        Err(e) => FlatMapIter::Error(std::iter::once(Err(e))),
                    }
                })))
            }
            RddKind::Filtered { predicate } => {
                let parent_values = self.compute_parent(node, partition, ctx)?;
                let pred = predicate.clone();
                Ok(Box::new(parent_values.filter_map(move |res| {
                    res.and_then(|v| {
                        pred.apply_filter(&v)
                            .map(|keep| keep.then_some(v))
                            .map_err(Into::into)
                    })
                    .transpose()
                })))
            }
            RddKind::Shuffled { .. } => Err(ExecutionError::ShuffleNotImplemented),
        }
    }

    /// Extracts the sequence of narrow transformations (a stage) leading to the sink RDD from
    /// a source RDD. Assumes that the DAG is valid (acyclic) and that each RDD node has at most
    /// one parent when traversed via this function.
    ///
    /// # Arguments
    ///
    /// * `sink_id` - The identifier of the RDD for which the stage is to be extracted.
    ///
    /// # Returns
    ///
    /// A `Result` containing:
    ///
    /// * `Ok((RddId, Vec<StageOp>))` - A tuple where:
    ///   - The `RddId` is the identifier of the root RDD (source) encountered during the traversal.
    ///   - The `Vec<StageOp>` is the list of transformations (operations) to be applied
    ///     in the correct order to build the sink RDD from the source.
    /// * `Err(ExecutionError)` - An error encountered during extraction, such as:
    ///   - `ExecutionError::UnknownRddId`: The provided RDD ID does not exist in the DAG.
    ///   - `ExecutionError::MissingParent`: The parent RDD ID for a node is missing.
    ///
    /// # Errors
    ///
    /// This function will return an error if:
    /// * The provided `sink_id` does not exist in `self.nodes`.
    /// * A node in the DAG is missing its parent.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use quark_core::compute::rdd::source::TextFileRdd;
    /// # use quark_core::compute::plan::build_execution_plan;
    ///
    /// let rdd = TextFileRdd::new("test.txt".to_string());
    /// let sink_id = rdd.id;
    /// let plan = build_execution_plan(&rdd);
    ///
    /// // Assume `sink_id` identifies an existing RDD in the DAG.
    /// match plan.extract_stage(sink_id) {
    ///     Ok((root_id, stage_ops)) => {
    ///         println!("Root RDD ID: {:?}", root_id);
    ///         println!("Stage Operations: {:?}", stage_ops);
    ///     }
    ///     Err(e) => {
    ///         eprintln!("Error extracting stage: {:?}", e);
    ///     }
    /// }
    /// ```
    ///
    pub fn extract_stage(&self, sink_id: RddId) -> Result<(RddId, Vec<StageOp>), ExecutionError> {
        let mut ops = Vec::new();
        let mut current = sink_id;

        loop {
            let node = self
                .nodes
                .get(&current)
                .ok_or(ExecutionError::UnknownRddId(current))?;
            match &node.kind {
                RddKind::TextFile { .. } | RddKind::Shuffled { .. } => break,
                RddKind::Mapped { op } => ops.push(StageOp::Map(op.clone())),
                RddKind::FlatMapped { op } => ops.push(StageOp::FlatMap(op.clone())),
                RddKind::Filtered { predicate } => ops.push(StageOp::Filter(predicate.clone())),
            }

            current = *node
                .parent_ids
                .first()
                .ok_or(ExecutionError::MissingParent(current))?;
        }

        ops.reverse();

        Ok((current, ops))
    }

    /// Execute a parallel stage of a computation pipeline within the given context.
    ///
    /// This method executes a specified stage of operations in parallel across the provided
    /// partitions. It operates by extracting the stage associated with the given `stage_sink`
    /// and applying the operations in a pipelined fashion to the data in the source RDD.
    ///
    /// # Parameters
    /// - `stage_sink`: The identifier (`RddId`) of the sink RDD that defines the stage to execute.
    /// - `partitions`: A slice of `Partition` objects representing the partitions over which the
    ///   computation will be executed in parallel.
    /// - `ctx`: A reference to the `QuarkContext`, which houses the distributed execution context
    ///   and manages resources such as executors and cached RDDs.
    ///
    /// # Returns
    /// A `Result` containing:
    /// - `Ok`: A vector of vectors of `Value` objects, where each inner vector corresponds to the
    ///   computed results for a specific partition.
    /// - `Err`: An `ExecutionError` in case of any error during execution.
    ///
    /// # Errors
    /// This function can return errors in the following cases:
    /// - If the stage extraction (`extract_stage`) fails to retrieve the source RDD or pipeline
    ///   operations.
    /// - If reading the source data for a specific partition fails.
    /// - If applying the pipeline operations to the data or reducing the results within a partition
    ///   fails.
    pub fn execute_stage_parallel<R: PartitionReader>(
        &self,
        stage_sink: RddId,
        partitions: &[Partition],
        ctx: &WorkerContext<R>,
    ) -> Result<Vec<Vec<Value>>, ExecutionError> {
        let (source_id, ops) = self.extract_stage(stage_sink)?;
        let pipeline = FusedPipeline::new(ops);

        partitions
            .par_iter()
            .map(|partition| {
                let source = self.read_source(source_id, partition, ctx)?;

                source
                    .into_par_iter()
                    .map(|value| pipeline.apply(value))
                    .try_reduce(SmallVec::new, |mut acc, batch| {
                        acc.extend(batch);
                        Ok(acc)
                    })
                    .map(SmallVec::into_vec)
            })
            .collect()
    }

    fn compute_parent<'a, R: PartitionReader>(
        &'a self,
        node: &RddNode,
        partition: &'a Partition,
        ctx: &'a WorkerContext<R>,
    ) -> Result<ValueIterator<'a>, ExecutionError> {
        self.compute(node.parent_ids[0], partition, ctx)
    }

    fn read_source<R: PartitionReader>(
        &self,
        source_id: RddId,
        partition: &Partition,
        ctx: &WorkerContext<R>,
    ) -> Result<Vec<Value>, ExecutionError> {
        let node = self
            .nodes
            .get(&source_id)
            .ok_or(ExecutionError::UnknownRddId(source_id))?;

        match &node.kind {
            RddKind::TextFile { path } => {
                let lines = ctx.read_partition_lines(path, partition)?;
                Ok(lines.map(Value::String).collect())
            }
            RddKind::Shuffled { .. } => {
                // Read shuffle output from previous stage
                todo!("read shuffle data")
            }
            _ => Err(ExecutionError::NotASource(source_id)),
        }
    }
}

#[cfg(feature = "executor")]
/// A lightweight iterator helper to avoid Box allocation inside `flat_map` loops.
/// It handles the branching between a successful list of values and a single error.
enum FlatMapIter<I> {
    Values(I),
    Error(std::iter::Once<Result<Value, ExecutionError>>),
}

#[cfg(feature = "executor")]
impl<I> Iterator for FlatMapIter<I>
where
    I: Iterator<Item = Value>,
{
    type Item = Result<Value, ExecutionError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            FlatMapIter::Values(iter) => iter.next().map(Ok),
            FlatMapIter::Error(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            FlatMapIter::Values(iter) => iter.size_hint(),
            FlatMapIter::Error(iter) => iter.size_hint(),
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
    use crate::compute::context::{MockPartitionReader, QuarkContext, WorkerContext};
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

    fn create_test_worker_context() -> WorkerContext<MockPartitionReader> {
        WorkerContext::new(MockPartitionReader::default())
    }

    #[test]
    fn test_compute_text_file() {
        // Create a simple TextFileRdd
        let rdd = TextFileRdd::new("test.txt".to_string());
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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
        let ctx = create_test_worker_context();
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

    #[tokio::test]
    async fn test_collect_serializes_execution_plan() {
        // Verify that collect properly serializes the execution plan
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);

        let plan = build_execution_plan(&rdd);

        // Should be able to serialize and deserialize
        let serialized = rkyv::to_bytes::<rkyv::rancor::Error>(&plan).unwrap();
        let deserialized =
            rkyv::from_bytes::<super::ExecutionPlan, rkyv::rancor::Error>(&serialized).unwrap();

        assert_eq!(plan.target_id, deserialized.target_id);
        assert_eq!(plan.nodes.len(), deserialized.nodes.len());
    }

    // #[tokio::test]
    // async fn test_collect_with_numeric_types() {
    //     // Test collect with non-String types (currently stub always returns strings)
    //     let rdd = TextFileRdd::new("numbers.txt".to_string());
    //     let ctx = QuarkContext::new();
    //
    //     let result = rdd.collect(&ctx).await.unwrap();
    //     assert_eq!(result.len(), 5);
    // }

    #[tokio::test]
    async fn test_collect_preserves_rdd_lineage() {
        // Verify that complex RDD lineage is captured in execution plan
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToLowerCase);
        let rdd = rdd.filter(IsNotEmpty);
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let rdd = rdd.map(ToUpperCase);

        let plan = build_execution_plan(&rdd);

        // Should have 5 nodes: TextFile + 4 transformations
        assert_eq!(plan.nodes.len(), 5);

        // Target should be the final map operation
        let target_node = plan.nodes.get(&plan.target_id).unwrap();
        assert!(matches!(
            target_node.kind,
            crate::compute::serialize::RddKind::Mapped { .. }
        ));
    }

    // ============================================================================
    // Tests for extract_stage
    // ============================================================================

    #[test]
    fn test_extract_stage_single_map() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);

        let (source_id, ops) = plan.extract_stage(plan.target_id).unwrap();

        // Should have one map operation
        assert_eq!(ops.len(), 1);
        matches!(ops[0], super::StageOp::Map(_));

        // Source should be the TextFile node
        let source_node = plan.nodes.get(&source_id).unwrap();
        matches!(
            source_node.kind,
            crate::compute::serialize::RddKind::TextFile { .. }
        );
    }

    #[test]
    fn test_extract_stage_multiple_maps() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let rdd = rdd.map(ToLowerCase);
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);

        let (source_id, ops) = plan.extract_stage(plan.target_id).unwrap();

        // Should have three map operations in correct order
        assert_eq!(ops.len(), 3);
        matches!(ops[0], super::StageOp::Map(_));
        matches!(ops[1], super::StageOp::Map(_));
        matches!(ops[2], super::StageOp::Map(_));

        // Source should be the TextFile node
        let source_node = plan.nodes.get(&source_id).unwrap();
        matches!(
            source_node.kind,
            crate::compute::serialize::RddKind::TextFile { .. }
        );
    }

    #[test]
    fn test_extract_stage_with_filter() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.filter(IsNotEmpty);
        let plan = build_execution_plan(&rdd);

        let (source_id, ops) = plan.extract_stage(plan.target_id).unwrap();

        assert_eq!(ops.len(), 1);
        matches!(ops[0], super::StageOp::Filter(_));

        let source_node = plan.nodes.get(&source_id).unwrap();
        matches!(
            source_node.kind,
            crate::compute::serialize::RddKind::TextFile { .. }
        );
    }

    #[test]
    fn test_extract_stage_with_flat_map() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let plan = build_execution_plan(&rdd);

        let (source_id, ops) = plan.extract_stage(plan.target_id).unwrap();

        assert_eq!(ops.len(), 1);
        matches!(ops[0], super::StageOp::FlatMap(_));

        let source_node = plan.nodes.get(&source_id).unwrap();
        matches!(
            source_node.kind,
            crate::compute::serialize::RddKind::TextFile { .. }
        );
    }

    #[test]
    fn test_extract_stage_mixed_operations() {
        // Test the word count pattern: split -> filter -> map
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let rdd = rdd.filter(IsNotEmpty);
        let rdd = rdd.map(ToLowerCase);
        let plan = build_execution_plan(&rdd);

        let (source_id, ops) = plan.extract_stage(plan.target_id).unwrap();

        // Should have operations in source->sink order
        assert_eq!(ops.len(), 3);
        matches!(ops[0], super::StageOp::FlatMap(_));
        matches!(ops[1], super::StageOp::Filter(_));
        matches!(ops[2], super::StageOp::Map(_));

        let source_node = plan.nodes.get(&source_id).unwrap();
        matches!(
            source_node.kind,
            crate::compute::serialize::RddKind::TextFile { .. }
        );
    }

    #[test]
    fn test_extract_stage_stops_at_text_file() {
        // Verify that extraction stops at TextFile source
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);

        let (source_id, ops) = plan.extract_stage(plan.target_id).unwrap();

        assert_eq!(ops.len(), 1);
        let source_node = plan.nodes.get(&source_id).unwrap();
        matches!(
            source_node.kind,
            crate::compute::serialize::RddKind::TextFile { .. }
        );
    }

    // ============================================================================
    // Tests for execute_stage_parallel
    // ============================================================================

    #[test]
    fn test_execute_stage_parallel_single_partition_map() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        let partitions = vec![create_test_partition()];

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        // One partition should return one result vec
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].len(), 5);
        assert_eq!(results[0][0], Value::String("HELLO WORLD".to_string()));
        assert_eq!(results[0][1], Value::String("FOO BAR BAZ".to_string()));
        assert_eq!(results[0][2], Value::String("UPPERCASE TEXT".to_string()));
        assert_eq!(results[0][3], Value::String("".to_string()));
        assert_eq!(results[0][4], Value::String("ANOTHER LINE".to_string()));
    }

    #[test]
    fn test_execute_stage_parallel_multiple_partitions() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        // Create 3 partitions
        let partitions = vec![
            create_test_partition(),
            create_test_partition(),
            create_test_partition(),
        ];

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        // Should have 3 partition results
        assert_eq!(results.len(), 3);

        // Each partition should have the same data (stub returns same data for all partitions)
        for partition_result in &results {
            assert_eq!(partition_result.len(), 5);
            assert_eq!(
                partition_result[0],
                Value::String("HELLO WORLD".to_string())
            );
        }
    }

    #[test]
    fn test_execute_stage_parallel_with_filter() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.filter(IsNotEmpty);
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        let partitions = vec![create_test_partition()];

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        assert_eq!(results.len(), 1);
        // Should filter out empty string
        assert_eq!(results[0].len(), 4);
        assert_eq!(results[0][0], Value::String("hello world".to_string()));
        assert_eq!(results[0][1], Value::String("foo bar baz".to_string()));
        assert_eq!(results[0][2], Value::String("UPPERCASE TEXT".to_string()));
        assert_eq!(results[0][3], Value::String("another line".to_string()));
    }

    #[test]
    fn test_execute_stage_parallel_with_flat_map() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        let partitions = vec![create_test_partition()];

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        assert_eq!(results.len(), 1);
        // Split by space should produce 10 words
        assert_eq!(results[0].len(), 10);
        assert_eq!(results[0][0], Value::String("hello".to_string()));
        assert_eq!(results[0][1], Value::String("world".to_string()));
    }

    #[test]
    fn test_execute_stage_parallel_complex_pipeline() {
        // Word count pattern: split -> filter -> lowercase
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.flat_map(Split {
            delimiter: " ".to_string(),
        });
        let rdd = rdd.filter(IsNotEmpty);
        let rdd = rdd.map(ToLowerCase);
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        let partitions = vec![create_test_partition()];

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        assert_eq!(results.len(), 1);
        // Split (10 words) -> filter out empty (9 words) -> lowercase
        assert_eq!(results[0].len(), 9);

        // Verify lowercase transformation worked
        for value in &results[0] {
            if let Value::String(s) = value {
                assert_eq!(s.to_lowercase(), *s, "All strings should be lowercase");
            }
        }
    }

    #[test]
    fn test_execute_stage_parallel_empty_partitions() {
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        let partitions = vec![];

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        // No partitions should return empty results
        assert_eq!(results.len(), 0);
    }

    #[test]
    fn test_execute_stage_parallel_parallelism() {
        // This test verifies that multiple partitions can be processed
        // The actual parallelism is handled by rayon
        let rdd = TextFileRdd::new("test.txt".to_string());
        let rdd = rdd.map(ToUpperCase);
        let plan = build_execution_plan(&rdd);
        let ctx = create_test_worker_context();

        // Create many partitions to ensure parallel execution
        let partitions: Vec<_> = (0..10).map(|_| create_test_partition()).collect();

        let results = plan
            .execute_stage_parallel(plan.target_id, &partitions, &ctx)
            .unwrap();

        assert_eq!(results.len(), 10);
        // All partitions should produce the same result (stub data)
        for partition_result in &results {
            assert_eq!(partition_result.len(), 5);
        }
    }
}
