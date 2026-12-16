use crate::{JobPlan, LogicalPlan, PhysicalTaskPlan};
use serde::{Deserialize, Serialize};

pub const PLAN_CODEC_VERSION: u16 = 3;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct PlanEnvelope<T> {
    pub version: u16,
    /// Only batch execution is currently supported by distributed workers.
    #[serde(default)]
    pub engine: String,
    pub payload: T,
}

impl<T> PlanEnvelope<T> {
    #[must_use]
    pub fn new(payload: T) -> Self {
        Self {
            version: PLAN_CODEC_VERSION,
            engine: "batch".into(),
            payload,
        }
    }
}

pub fn encode_plan(plan: &JobPlan) -> Result<Vec<u8>, CodecError> {
    let envelope = PlanEnvelope::new(plan.clone());
    serde_json::to_vec(&envelope).map_err(|_| CodecError::Serialize)
}

pub fn decode_plan(bytes: &[u8]) -> Result<JobPlan, CodecError> {
    decode_envelope(bytes)
}

pub fn encode_logical_plan(plan: &LogicalPlan) -> Result<Vec<u8>, CodecError> {
    let envelope = PlanEnvelope::new(plan.clone());
    serde_json::to_vec(&envelope).map_err(|_| CodecError::Serialize)
}

pub fn decode_logical_plan(bytes: &[u8]) -> Result<LogicalPlan, CodecError> {
    decode_envelope(bytes)
}

pub fn encode_physical_task_plan(plan: &PhysicalTaskPlan) -> Result<Vec<u8>, CodecError> {
    let envelope = PlanEnvelope::new(plan.clone());
    serde_json::to_vec(&envelope).map_err(|_| CodecError::Serialize)
}

pub fn decode_physical_task_plan(bytes: &[u8]) -> Result<PhysicalTaskPlan, CodecError> {
    decode_envelope(bytes)
}

fn decode_envelope<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, CodecError> {
    let envelope: PlanEnvelope<serde_json::Value> =
        serde_json::from_slice(bytes).map_err(|_| CodecError::Deserialize)?;

    if envelope.version != PLAN_CODEC_VERSION {
        return Err(CodecError::UnsupportedVersion(envelope.version));
    }
    if envelope.engine != "batch" {
        return Err(CodecError::UnsupportedEngine(envelope.engine));
    }

    serde_json::from_value(envelope.payload).map_err(|_| CodecError::Deserialize)
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum CodecError {
    #[error("unsupported execution engine {0}")]
    UnsupportedEngine(String),
    #[error("unsupported plan codec version {0}")]
    UnsupportedVersion(u16),

    #[error("failed to serialize plan")]
    Serialize,

    #[error("failed to deserialize plan")]
    Deserialize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LogicalPlan, OutputFormat, PhysicalTaskKind, Sink, SourcePartition, col, line_schema, lit,
    };

    #[test]
    fn codec_rejects_missing_or_row_execution_engine() {
        let plan = JobPlan {
            input: LogicalPlan::TextFile {
                path: "/input".into(),
            },
            input_schema: line_schema(),
            sink: Sink::Save {
                path: "/output".into(),
                format: OutputFormat::JsonLines,
            },
        };
        let mut json: serde_json::Value =
            serde_json::from_slice(&encode_plan(&plan).unwrap()).unwrap();
        json["engine"] = "row".into();
        assert_eq!(
            decode_plan(&serde_json::to_vec(&json).unwrap()),
            Err(CodecError::UnsupportedEngine("row".into()))
        );
        json.as_object_mut().unwrap().remove("engine");
        assert_eq!(
            decode_plan(&serde_json::to_vec(&json).unwrap()),
            Err(CodecError::UnsupportedEngine(String::new()))
        );
        json["version"] = 2.into();
        assert_eq!(
            decode_plan(&serde_json::to_vec(&json).unwrap()),
            Err(CodecError::UnsupportedVersion(2))
        );
    }

    #[test]
    fn final_schema_round_trip_and_version_checked_before_payload() {
        let task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 1,
            task_id: "final".into(),
            kind: crate::PhysicalTaskKind::FinalAggregate {
                aggregate_input_schema: crate::Schema::new([crate::Field::new(
                    "x",
                    crate::DataType::Int64,
                    true,
                )])
                .unwrap(),
                group_exprs: vec![],
                aggr_exprs: vec![crate::avg(crate::col("x")).alias("avg")],
                having: None,
                inputs: vec![],
                sink: Sink::Save {
                    path: "unused".into(),
                    format: OutputFormat::JsonLines,
                },
            },
        };
        let bytes = encode_physical_task_plan(&task).unwrap();
        assert_eq!(decode_physical_task_plan(&bytes).unwrap(), task);
        let mut json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        json["payload"]["kind"]["FinalAggregate"]
            .as_object_mut()
            .unwrap()
            .remove("aggregate_input_schema");
        assert_eq!(
            decode_physical_task_plan(&serde_json::to_vec(&json).unwrap()),
            Err(CodecError::Deserialize)
        );
        for version in [1, 2, 99] {
            json["version"] = version.into();
            let bytes = serde_json::to_vec(&json).unwrap();
            assert_eq!(
                decode_physical_task_plan(&bytes),
                Err(CodecError::UnsupportedVersion(version))
            );
            assert_eq!(
                decode_plan(&bytes),
                Err(CodecError::UnsupportedVersion(version))
            );
        }
    }

    #[test]
    fn job_plan_round_trips_through_versioned_envelope() {
        let input_schema = line_schema();
        let plan = JobPlan {
            input: LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile {
                        path: "qfs://logs/app.log".to_string(),
                    }),
                }),
                predicate: col("line").contains(lit("ERROR")),
            },
            input_schema,
            sink: Sink::Save {
                path: "qfs://out/errors".to_string(),
                format: OutputFormat::JsonLines,
            },
        };

        let bytes = encode_plan(&plan).unwrap();
        let decoded = decode_plan(&bytes).unwrap();

        assert_eq!(decoded, plan);

        let logical_bytes = encode_logical_plan(&plan.input).unwrap();
        assert_eq!(decode_logical_plan(&logical_bytes).unwrap(), plan.input);
    }

    #[test]
    fn physical_task_plan_round_trips_through_versioned_envelope() {
        let task_plan = PhysicalTaskPlan {
            job_id: "job-1".to_string(),
            stage_id: 0,
            task_id: "job-1-0".to_string(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile {
                        path: "qfs://logs/app.log".to_string(),
                    }),
                },
                sink: Sink::Save {
                    path: "qfs://out/errors".to_string(),
                    format: OutputFormat::JsonLines,
                },
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "qfs://logs/app.log".to_string(),
                    block_id: "block-1".to_string(),
                    is_last_block: true,
                    row_group_index: None,
                },
            },
        };

        let bytes = encode_physical_task_plan(&task_plan).unwrap();
        let decoded = decode_physical_task_plan(&bytes).unwrap();

        assert_eq!(decoded, task_plan);
    }

    #[test]
    fn sort_limit_logical_and_physical_task_plans_round_trip() {
        let job_plan = JobPlan {
            input: LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(LogicalPlan::Lines {
                        input: Box::new(LogicalPlan::TextFile {
                            path: "/logs/app.log".into(),
                        }),
                    }),
                    exprs: vec![crate::desc(col("line")).nulls_first()],
                }),
                limit: 10,
                offset: 5,
            },
            input_schema: line_schema(),
            sink: Sink::Save {
                path: "/out".into(),
                format: OutputFormat::JsonLines,
            },
        };
        assert_eq!(
            decode_plan(&encode_plan(&job_plan).unwrap()).unwrap(),
            job_plan
        );

        let shuffle = crate::ShuffleSpec {
            partition_count: 1,
            base_path: "/_quark/analysis/job/shuffle/stage-0".into(),
        };
        let source = SourcePartition {
            partition_index: 0,
            source_path: "/logs/app.log".into(),
            block_id: "block-0".into(),
            is_last_block: true,
            row_group_index: None,
        };
        for kind in [
            PhysicalTaskKind::PartialLimit {
                input: LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile {
                        path: "/logs/app.log".into(),
                    }),
                },
                order_by: vec![crate::asc(col("line"))],
                limit: 15,
                source,
                shuffle: shuffle.clone(),
            },
            PhysicalTaskKind::FinalAggregateLimit {
                aggregate_input_schema: line_schema(),
                group_exprs: vec![col("line")],
                aggr_exprs: vec![crate::count().alias("count")],
                having: Some(col("count").gt(lit(10_i64))),
                order_by: vec![crate::desc(col("count"))],
                limit: 15,
                inputs: vec![],
                shuffle,
            },
            PhysicalTaskKind::MergeLimit {
                input_schema: line_schema(),
                order_by: vec![crate::desc(col("line"))],
                limit: 10,
                offset: 5,
                project: Some(vec![col("line")]),
                inputs: vec![],
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
            },
        ] {
            let task = PhysicalTaskPlan {
                job_id: "job-1".into(),
                stage_id: 0,
                task_id: "task-0".into(),
                kind,
            };
            let bytes = encode_physical_task_plan(&task).unwrap();
            assert_eq!(decode_physical_task_plan(&bytes).unwrap(), task);
        }
    }
}
