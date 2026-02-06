#[cfg(feature = "executor")]
use crate::compute::types::Partition;

#[derive(Debug, Clone)]
pub struct QuarkContext {}

/// Error type for context operations
#[derive(Debug, thiserror::Error)]
pub enum ContextError {
    #[error("IO error: {0}")]
    Io(String),
    #[error("Partition not found: {0}")]
    PartitionNotFound(String),
}

#[cfg(feature = "executor")]
impl QuarkContext {
    /// Create a new QuarkContext
    pub fn new() -> Self {
        QuarkContext {}
    }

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

#[cfg(feature = "executor")]
impl Default for QuarkContext {
    fn default() -> Self {
        Self::new()
    }
}
