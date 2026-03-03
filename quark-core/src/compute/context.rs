//! Client and worker contexts for RDD execution.
//!
//! - `QuarkContext`: Client-side context for submitting jobs (matches Spark naming)
//! - `WorkerContext`: Worker-side context for executing tasks with configurable storage

/// Client-side context for submitting RDD jobs to the coordinator.
#[derive(Debug, Clone)]
pub struct QuarkContext {}

/// Job ID returned by the coordinator
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JobId(pub String);

/// Result of a completed job
#[derive(Debug, Clone)]
pub struct JobResult {
    pub data: Vec<u8>,
}

/// Error type for context operations
#[derive(Debug, thiserror::Error, PartialEq, Clone)]
pub enum ContextError {
    #[error("IO error: {0}")]
    Io(String),
    #[error("Partition not found: {0}")]
    PartitionNotFound(String),
    #[error("Job submission failed: {0}")]
    JobSubmissionFailed(String),
    #[error("Job failed: {0}")]
    JobFailed(String),
    #[error("Serialization error: {0}")]
    SerializationError(String),
    #[error("Deserialization error: {0}")]
    DeserializationError(String),
}

impl QuarkContext {
    /// Create a new `QuarkContext` for submitting jobs
    #[must_use]
    pub fn new() -> Self {
        QuarkContext {}
    }

    /// Submits a job for execution based on the provided execution plan.
    ///
    /// # Arguments
    ///
    /// * `_plan` - A reference to an `ExecutionPlan` object that specifies the execution steps for the job.
    ///
    /// # Errors
    /// * `ContextError` - On failure, an error indicating the issue encountered during job submission.
    ///
    /// # Examples
    ///
    /// ```
    /// # use quark_core::compute::{context::QuarkContext, plan::ExecutionPlan};
    /// use quark_core::compute::plan::build_execution_plan;
    /// use quark_core::compute::rdd::source::TextFileRdd;
    /// # let context = QuarkContext::new();
    /// # let rdd = TextFileRdd::new("test.txt");
    ///
    /// let execution_plan = build_execution_plan(&rdd)
    /// let job_id = context.submit_job(&execution_plan).await?;
    /// println!("Job submitted with ID: {}", job_id);
    /// ```
    pub async fn submit_job(&self, _plan: &ExecutionPlan) -> Result<JobId, ContextError> {
        // Stub: return a fake job ID
        Ok(JobId("stub-job-id".to_string()))
    }

    /// Awaits the completion of a job and retrieve its result.
    ///
    /// # Errors
    /// * `ContextError` - If there's an issue retrieving the job result data.
    pub async fn await_job(&self, _job_id: JobId) -> Result<JobResult, ContextError> {
        // Stub: return fake result data
        use crate::compute::rdd::value::Value;

        let test_values = vec![
            Value::String("hello world".to_string()),
            Value::String("foo bar baz".to_string()),
            Value::String("UPPERCASE TEXT".to_string()),
            Value::String(String::new()),
            Value::String("another line".to_string()),
        ];

        let data = rkyv::to_bytes::<rkyv::rancor::Error>(&test_values)
            .map_err(|e| ContextError::SerializationError(e.to_string()))?
            .to_vec();

        Ok(JobResult { data })
    }
}

impl Default for QuarkContext {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Worker Context (for executing tasks)
// =============================================================================

use crate::compute::plan::ExecutionPlan;
#[cfg(feature = "executor")]
pub use worker::*;

#[cfg(feature = "executor")]
mod worker {
    use crate::compute::context::ContextError;
    use crate::compute::types::Partition;

    /// Trait for reading partition data from storage.
    ///
    /// This abstraction allows different storage backends (QFS, local filesystem, mock)
    /// to be used in tests and production.
    pub trait PartitionReader: Send + Sync {
        /// Read lines from a partition of a text file.
        ///
        /// # Errors
        /// * `ContextError` - If there's an issue reading partition lines.
        fn read_partition_lines(
            &self,
            path: &str,
            partition: &Partition,
        ) -> Result<Box<dyn Iterator<Item = String> + Send>, ContextError>;
    }

    /// Worker-side context for executing RDD tasks.
    ///
    /// Uses a generic `PartitionReader` to enable different storage backends
    /// and easy testing with mocks.
    pub struct WorkerContext<R: PartitionReader> {
        reader: R,
    }

    #[cfg(feature = "executor")]
    impl<R: PartitionReader> WorkerContext<R> {
        /// Create a new `WorkerContext` with the given partition reader
        pub fn new(reader: R) -> Self {
            Self { reader }
        }

        /// Read lines from a partition of a text file
        ///
        /// # Errors
        /// * `ContextError` - If there's an issue reading partition lines.
        pub fn read_partition_lines(
            &self,
            path: &str,
            partition: &Partition,
        ) -> Result<Box<dyn Iterator<Item = String> + Send>, ContextError> {
            self.reader.read_partition_lines(path, partition)
        }
    }

    // =============================================================================
    // Production Implementation: QFS Reader
    // =============================================================================

    #[cfg(feature = "executor")]
    /// Production implementation that reads from distributed QFS storage.
    pub struct QfsPartitionReader {
        // TODO: Add QFS client handle when implementing real storage
    }

    #[cfg(feature = "executor")]
    impl QfsPartitionReader {
        #[must_use]
        pub fn new() -> Self {
            Self {}
        }
    }

    #[cfg(feature = "executor")]
    impl Default for QfsPartitionReader {
        fn default() -> Self {
            Self::new()
        }
    }

    #[cfg(feature = "executor")]
    impl PartitionReader for QfsPartitionReader {
        fn read_partition_lines(
            &self,
            _path: &str,
            _partition: &Partition,
        ) -> Result<Box<dyn Iterator<Item = String> + Send>, ContextError> {
            todo!("QFS reading not yet implemented")
        }
    }

    #[cfg(all(feature = "executor", test))]
    /// Mock partition reader for testing.
    ///
    /// Allows tests to configure partition data without needing real storage.
    pub struct MockPartitionReader {
        data: std::collections::HashMap<(String, usize), Vec<String>>,
    }

    #[cfg(all(feature = "executor", test))]
    impl MockPartitionReader {
        pub fn new() -> Self {
            Self {
                data: std::collections::HashMap::new(),
            }
        }

        /// Add data for a specific partition
        pub fn with_partition_data(
            mut self,
            path: &str,
            partition_index: usize,
            lines: Vec<String>,
        ) -> Self {
            self.data.insert((path.to_string(), partition_index), lines);
            self
        }

        /// Add default test data for "test.txt"
        pub fn with_default_test_data(self) -> Self {
            self.with_partition_data(
                "test.txt",
                0,
                vec![
                    "hello world".to_string(),
                    "foo bar baz".to_string(),
                    "UPPERCASE TEXT".to_string(),
                    "".to_string(),
                    "another line".to_string(),
                ],
            )
        }
    }

    #[cfg(all(feature = "executor", test))]
    impl Default for MockPartitionReader {
        fn default() -> Self {
            Self::new().with_default_test_data()
        }
    }

    #[cfg(all(feature = "executor", test))]
    impl PartitionReader for MockPartitionReader {
        fn read_partition_lines(
            &self,
            path: &str,
            partition: &Partition,
        ) -> Result<Box<dyn Iterator<Item = String> + Send>, ContextError> {
            let key = (path.to_string(), partition.index);
            let lines = self
                .data
                .get(&key)
                .cloned()
                .unwrap_or_else(|| vec!["default line".to_string()]);
            Ok(Box::new(lines.into_iter()))
        }
    }
}
