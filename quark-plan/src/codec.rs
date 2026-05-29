use crate::JobPlan;
use serde::{Deserialize, Serialize};

pub const PLAN_CODEC_VERSION: u16 = 1;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct PlanEnvelope<T> {
    pub version: u16,
    pub payload: T,
}

impl<T> PlanEnvelope<T> {
    #[must_use]
    pub fn new(payload: T) -> Self {
        Self {
            version: PLAN_CODEC_VERSION,
            payload,
        }
    }
}

pub fn encode_plan(plan: &JobPlan) -> Result<Vec<u8>, CodecError> {
    let envelope = PlanEnvelope::new(plan.clone());
    serde_json::to_vec(&envelope).map_err(|_| CodecError::Serialize)
}

pub fn decode_plan(bytes: &[u8]) -> Result<JobPlan, CodecError> {
    let envelope: PlanEnvelope<JobPlan> =
        serde_json::from_slice(bytes).map_err(|_| CodecError::Deserialize)?;

    if envelope.version != PLAN_CODEC_VERSION {
        return Err(CodecError::UnsupportedVersion(envelope.version));
    }

    Ok(envelope.payload)
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum CodecError {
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
    use crate::{LogicalPlan, OutputFormat, Sink, col, line_schema, lit};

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
    }
}
