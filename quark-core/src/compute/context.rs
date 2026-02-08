#[cfg(feature = "executor")]
use crate::compute::types::Partition;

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

// Client-side methods (always available)
impl QuarkContext {
    /// Create a new QuarkContext
    pub fn new() -> Self {
        QuarkContext {}
    }

    /// Submit a job to the coordinator.
    ///
    /// This is a stub implementation that returns a fake job ID.
    /// In a real implementation, this would send the serialized execution plan
    /// to the coordinator via gRPC.
    pub async fn submit_job(&self, _plan_bytes: Vec<u8>) -> Result<JobId, ContextError> {
        // Stub: return a fake job ID
        Ok(JobId("stub-job-id".to_string()))
    }

    /// Await the completion of a job and retrieve its result.
    ///
    /// This is a stub implementation that returns known test data.
    /// In a real implementation, this would poll the coordinator for job status
    /// and retrieve the result when complete.
    pub async fn await_job(&self, _job_id: JobId) -> Result<JobResult, ContextError> {
        // Stub: return fake result data
        // In tests, we'll need to set up proper mock data
        // For now, return rkyv-serialized Vec<Value>
        use crate::compute::rdd::value::Value;

        let test_values = vec![
            Value::String("hello world".to_string()),
            Value::String("foo bar baz".to_string()),
            Value::String("UPPERCASE TEXT".to_string()),
            Value::String("".to_string()),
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

// Worker-side methods (only available with executor feature)
#[cfg(feature = "executor")]
impl QuarkContext {
    /// Read lines from a partition of a text file.
    ///
    /// This is a stub implementation that returns known test data.
    /// In a real implementation, this would read from distributed storage.
    pub fn read_partition_lines(
        &self,
        path: &str,
        _partition: &Partition,
    ) -> Result<impl Iterator<Item = String>, ContextError> {
        // Stub implementation: return known test data based on path
        let lines = match path {
            "test.txt" => vec![
                "hello world".to_string(),
                "foo bar baz".to_string(),
                "UPPERCASE TEXT".to_string(),
                "".to_string(),
                "another line".to_string(),
            ],
            "numbers.txt" => vec![
                "1".to_string(),
                "2".to_string(),
                "3".to_string(),
                "4".to_string(),
                "5".to_string(),
            ],
            _ => vec!["default line 1".to_string(), "default line 2".to_string()],
        };
        Ok(lines.into_iter())
    }
}
