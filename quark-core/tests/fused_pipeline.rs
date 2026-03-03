#[cfg(test)]
#[cfg(feature = "executor")]
mod tests {
    use quark_core::compute::executor::{FusedPipeline, StageOp};
    use quark_core::compute::plan::ExecutionError;
    use quark_core::compute::rdd::ops::serialized::{ApplyError, SerializedOp};
    use quark_core::compute::rdd::value::Value;
    // ============================================================================
    // Single Operation Tests
    // ============================================================================

    #[test]
    fn test_single_map_to_lowercase() {
        let pipeline = FusedPipeline::new(vec![StageOp::Map(SerializedOp::ToLowerCase)]);

        let result = pipeline.apply(Value::String("HELLO".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("hello".to_string()));
    }

    #[test]
    fn test_single_map_to_uppercase() {
        let pipeline = FusedPipeline::new(vec![StageOp::Map(SerializedOp::ToUpperCase)]);

        let result = pipeline.apply(Value::String("hello".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("HELLO".to_string()));
    }

    #[test]
    fn test_single_map_length() {
        let pipeline = FusedPipeline::new(vec![StageOp::Map(SerializedOp::Length)]);

        let result = pipeline.apply(Value::String("hello".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::Int64(5));
    }

    #[test]
    fn test_single_map_sqrt() {
        let pipeline = FusedPipeline::new(vec![StageOp::Map(SerializedOp::Sqrt)]);

        let result = pipeline.apply(Value::Float64(16.0)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::Float64(4.0));
    }

    #[test]
    fn test_single_map_mul() {
        let pipeline =
            FusedPipeline::new(vec![StageOp::Map(SerializedOp::Mul { multiplier: 3.0 })]);

        let result = pipeline.apply(Value::Float64(5.0)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::Float64(15.0));
    }

    #[test]
    fn test_single_filter_is_not_empty_pass() {
        let pipeline = FusedPipeline::new(vec![StageOp::Filter(SerializedOp::IsNotEmpty)]);

        let result = pipeline.apply(Value::String("hello".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("hello".to_string()));
    }

    #[test]
    fn test_single_filter_is_not_empty_reject() {
        let pipeline = FusedPipeline::new(vec![StageOp::Filter(SerializedOp::IsNotEmpty)]);

        let result = pipeline.apply(Value::String("".to_string())).unwrap();
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn test_single_flat_map_split() {
        let pipeline = FusedPipeline::new(vec![StageOp::FlatMap(SerializedOp::Split {
            delimiter: ",".to_string(),
        })]);

        let result = pipeline.apply(Value::String("a,b,c".to_string())).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], Value::String("a".to_string()));
        assert_eq!(result[1], Value::String("b".to_string()));
        assert_eq!(result[2], Value::String("c".to_string()));
    }

    #[test]
    fn test_single_flat_map_split_single_element() {
        let pipeline = FusedPipeline::new(vec![StageOp::FlatMap(SerializedOp::Split {
            delimiter: ",".to_string(),
        })]);

        let result = pipeline.apply(Value::String("hello".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("hello".to_string()));
    }

    // ============================================================================
    // Two-Operation Chains
    // ============================================================================

    #[test]
    fn test_map_then_map() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::ToLowerCase),
            StageOp::Map(SerializedOp::Length),
        ]);

        let result = pipeline.apply(Value::String("HELLO".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::Int64(5));
    }

    #[test]
    fn test_map_then_filter_pass() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::ToLowerCase),
            StageOp::Filter(SerializedOp::IsNotEmpty),
        ]);

        let result = pipeline.apply(Value::String("HELLO".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("hello".to_string()));
    }

    #[test]
    fn test_filter_then_map() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Map(SerializedOp::ToUpperCase),
        ]);

        let result = pipeline.apply(Value::String("hello".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("HELLO".to_string()));
    }

    #[test]
    fn test_filter_then_map_rejected() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Map(SerializedOp::ToUpperCase),
        ]);

        let result = pipeline.apply(Value::String("".to_string())).unwrap();
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn test_flat_map_then_map() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: ",".to_string(),
            }),
            StageOp::Map(SerializedOp::ToUpperCase),
        ]);

        let result = pipeline
            .apply(Value::String("hello,world".to_string()))
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Value::String("HELLO".to_string()));
        assert_eq!(result[1], Value::String("WORLD".to_string()));
    }

    #[test]
    fn test_flat_map_then_filter() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: ",".to_string(),
            }),
            StageOp::Filter(SerializedOp::IsNotEmpty),
        ]);

        let result = pipeline
            .apply(Value::String("hello,,world".to_string()))
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Value::String("hello".to_string()));
        assert_eq!(result[1], Value::String("world".to_string()));
    }

    // ============================================================================
    // Complex Multi-Operation Pipelines
    // ============================================================================

    #[test]
    fn test_word_count_pipeline() {
        // Simulates: split -> filter(non-empty) -> lowercase
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: " ".to_string(),
            }),
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Map(SerializedOp::ToLowerCase),
        ]);

        let result = pipeline
            .apply(Value::String("Hello  World HELLO".to_string()))
            .unwrap();
        assert_eq!(result.len(), 3);
        // Note: order might change due to swap_remove in filter, so check contents
        assert!(result.contains(&Value::String("hello".to_string())));
        assert!(result.contains(&Value::String("world".to_string())));
        // Count occurrences of "hello"
        let hello_count = result
            .iter()
            .filter(|v| *v == &Value::String("hello".to_string()))
            .count();
        assert_eq!(hello_count, 2);
    }

    #[test]
    fn test_numeric_pipeline() {
        // Simulates: mul(2.0) -> sqrt
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::Mul { multiplier: 2.0 }),
            StageOp::Map(SerializedOp::Sqrt),
        ]);

        let result = pipeline.apply(Value::Float64(8.0)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::Float64(4.0)); // sqrt(8 * 2) = sqrt(16) = 4
    }

    #[test]
    fn test_long_chain() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::ToLowerCase),
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: ",".to_string(),
            }),
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Map(SerializedOp::ToUpperCase),
        ]);

        let result = pipeline
            .apply(Value::String("Hello,World,,Test".to_string()))
            .unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], Value::String("HELLO".to_string()));
        assert_eq!(result[1], Value::String("WORLD".to_string()));
        assert_eq!(result[2], Value::String("TEST".to_string()));
    }

    // ============================================================================
    // Short-Circuit Tests
    // ============================================================================

    #[test]
    fn test_early_filter_prevents_downstream_execution() {
        // If filter rejects, downstream maps should not execute
        let pipeline = FusedPipeline::new(vec![
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Map(SerializedOp::ToUpperCase),
            StageOp::Map(SerializedOp::Length),
        ]);

        let result = pipeline.apply(Value::String("".to_string())).unwrap();
        assert_eq!(result.len(), 0);
    }

    #[test]
    fn test_filter_after_flat_map_multiple_rejections() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: ",".to_string(),
            }),
            StageOp::Filter(SerializedOp::IsNotEmpty),
        ]);

        let result = pipeline.apply(Value::String(",,,".to_string())).unwrap();
        assert_eq!(result.len(), 0);
    }

    // ============================================================================
    // Error Handling Tests
    // ============================================================================

    #[test]
    fn test_type_error_map_wrong_type() {
        let pipeline = FusedPipeline::new(vec![StageOp::Map(SerializedOp::ToUpperCase)]);

        let result = pipeline.apply(Value::Int64(42));
        assert!(result.is_err());
        match result {
            Err(ExecutionError::OperationError(ApplyError::TypeError { .. })) => {}
            _ => panic!("Expected TypeError"),
        }
    }

    #[test]
    fn test_type_error_filter_wrong_type() {
        let pipeline = FusedPipeline::new(vec![StageOp::Filter(SerializedOp::IsNotEmpty)]);

        let result = pipeline.apply(Value::Int64(42));
        assert!(result.is_err());
        match result {
            Err(ExecutionError::OperationError(ApplyError::TypeError { .. })) => {}
            _ => panic!("Expected TypeError"),
        }
    }

    #[test]
    fn test_type_error_flat_map_wrong_type() {
        let pipeline = FusedPipeline::new(vec![StageOp::FlatMap(SerializedOp::Split {
            delimiter: ",".to_string(),
        })]);

        let result = pipeline.apply(Value::Float64(std::f64::consts::PI));
        assert!(result.is_err());
        match result {
            Err(ExecutionError::OperationError(ApplyError::TypeError { .. })) => {}
            _ => panic!("Expected TypeError"),
        }
    }

    #[test]
    fn test_type_error_in_middle_of_pipeline() {
        // First map succeeds (lowercase), second map fails (sqrt on string)
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::ToLowerCase),
            StageOp::Map(SerializedOp::Sqrt),
        ]);

        let result = pipeline.apply(Value::String("hello".to_string()));
        assert!(result.is_err());
    }

    // ============================================================================
    // Edge Cases
    // ============================================================================

    #[test]
    fn test_empty_pipeline() {
        let pipeline = FusedPipeline::new(vec![]);

        let result = pipeline.apply(Value::String("hello".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("hello".to_string()));
    }

    #[test]
    fn test_flat_map_produces_empty_result() {
        let pipeline = FusedPipeline::new(vec![StageOp::FlatMap(SerializedOp::Split {
            delimiter: ",".to_string(),
        })]);

        // Empty string splits into empty array
        let result = pipeline.apply(Value::String("".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("".to_string()));
    }

    #[test]
    fn test_multiple_filters_in_sequence() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Filter(SerializedOp::IsNotEmpty),
        ]);

        let result = pipeline.apply(Value::String("test".to_string())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("test".to_string()));

        let result2 = pipeline.apply(Value::String("".to_string())).unwrap();
        assert_eq!(result2.len(), 0);
    }

    #[test]
    fn test_flat_map_explosion() {
        // Test that flat_map can significantly increase cardinality
        let pipeline = FusedPipeline::new(vec![StageOp::FlatMap(SerializedOp::Split {
            delimiter: " ".to_string(),
        })]);

        let result = pipeline
            .apply(Value::String("one two three four five".to_string()))
            .unwrap();
        assert_eq!(result.len(), 5);
    }

    #[test]
    fn test_numeric_coercion() {
        // Test that operations properly coerce Int64 to Float64 where needed
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::Mul { multiplier: 2.0 }),
            StageOp::Map(SerializedOp::Sqrt),
        ]);

        let result = pipeline.apply(Value::Int64(8)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::Float64(4.0));
    }

    // ============================================================================
    // Performance-Related Tests (correctness, not benchmarks)
    // ============================================================================

    #[test]
    fn test_smallvec_no_heap_allocation_for_simple_case() {
        // This test verifies the logic works correctly with SmallVec
        // In practice, SmallVec<[Value; 1]> won't allocate for 1:1 operations
        let pipeline = FusedPipeline::new(vec![
            StageOp::Map(SerializedOp::ToUpperCase),
            StageOp::Map(SerializedOp::ToLowerCase),
        ]);

        let result = pipeline.apply(Value::String("Test".to_string())).unwrap();
        assert!(!result.spilled());
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], Value::String("test".to_string()));
    }

    #[test]
    fn test_swap_remove_preserves_all_elements() {
        // Verify that swap_remove in filter doesn't lose elements
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: ",".to_string(),
            }),
            StageOp::Filter(SerializedOp::IsNotEmpty),
        ]);

        let result = pipeline
            .apply(Value::String("a,,b,,c".to_string()))
            .unwrap();
        assert_eq!(result.len(), 3);
        // Order doesn't matter due to swap_remove, just check all are present
        assert!(result.contains(&Value::String("a".to_string())));
        assert!(result.contains(&Value::String("b".to_string())));
        assert!(result.contains(&Value::String("c".to_string())));
    }

    // ============================================================================
    // Real-World Use Case Tests
    // ============================================================================

    #[test]
    fn test_log_parsing_pipeline() {
        // Simulates: split by newline -> filter non-empty -> extract timestamp -> etc.
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: "\n".to_string(),
            }),
            StageOp::Filter(SerializedOp::IsNotEmpty),
            StageOp::Map(SerializedOp::ToLowerCase),
        ]);

        let input = "ERROR: Connection failed\n\nWARN: Retry attempt\n";
        let result = pipeline.apply(Value::String(input.to_string())).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(
            result[0],
            Value::String("error: connection failed".to_string())
        );
        assert_eq!(result[1], Value::String("warn: retry attempt".to_string()));
    }

    #[test]
    fn test_csv_processing_pipeline() {
        let pipeline = FusedPipeline::new(vec![
            StageOp::FlatMap(SerializedOp::Split {
                delimiter: ",".to_string(),
            }),
            StageOp::Map(SerializedOp::ToLowerCase),
            StageOp::Filter(SerializedOp::IsNotEmpty),
        ]);

        let result = pipeline
            .apply(Value::String("Alice,Bob,,Charlie".to_string()))
            .unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], Value::String("alice".to_string()));
        assert_eq!(result[1], Value::String("bob".to_string()));
        assert_eq!(result[2], Value::String("charlie".to_string()));
    }
}
