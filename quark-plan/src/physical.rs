use serde::{Deserialize, Serialize};

use crate::{AggregateExpr, Expr, LogicalPlan, Sink, SortExpr};

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct PhysicalTaskPlan {
    pub job_id: String,
    pub stage_id: u32,
    pub task_id: String,
    pub kind: PhysicalTaskKind,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum PhysicalTaskKind {
    ScanWrite {
        input: LogicalPlan,
        sink: Sink,
        source: SourcePartition,
    },
    PartialAggregate {
        input: LogicalPlan,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        source: SourcePartition,
        shuffle: ShuffleSpec,
    },
    FinalAggregate {
        /// Schema immediately before Partial aggregation (after scan transforms).
        aggregate_input_schema: crate::Schema,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<Expr>,
        inputs: Vec<ShuffleInput>,
        sink: Sink,
    },
    PartialLimit {
        input: LogicalPlan,
        order_by: Vec<SortExpr>,
        limit: usize,
        source: SourcePartition,
        shuffle: ShuffleSpec,
    },
    FinalAggregateLimit {
        /// Schema immediately before Partial aggregation (after scan transforms).
        aggregate_input_schema: crate::Schema,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        having: Option<Expr>,
        order_by: Vec<SortExpr>,
        limit: usize,
        inputs: Vec<ShuffleInput>,
        shuffle: ShuffleSpec,
    },
    MergeLimit {
        input_schema: crate::Schema,
        order_by: Vec<SortExpr>,
        limit: usize,
        #[serde(default)]
        offset: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<Vec<Expr>>,
        inputs: Vec<ShuffleInput>,
        sink: Sink,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SourcePartition {
    pub partition_index: u32,
    pub source_path: String,
    pub block_id: String,
    /// Last nominal block of the file. Scans may extend earlier partitions to
    /// complete their owned records; EOF terminates a final unterminated record.
    pub is_last_block: bool,
    /// Row group index when scanning a Parquet file partition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_group_index: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ShuffleSpec {
    pub partition_count: u32,
    pub base_path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ShuffleInput {
    pub stage_id: u32,
    pub partition_index: u32,
    pub path: String,
    pub size_bytes: u64,
    pub format: String,
    pub row_count: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "option_base64"
    )]
    pub inline_data: Option<Vec<u8>>,
}

pub const BATCH_SHUFFLE_FORMAT: &str = "arrow-ipc";

mod option_base64 {
    use serde::{Deserialize, Deserializer, Serializer, de};

    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    pub fn serialize<S: Serializer>(
        value: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(bytes) => serializer.serialize_str(&encode(bytes)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        let encoded = Option::<String>::deserialize(deserializer)?;
        encoded
            .map(|s| decode(&s).map_err(de::Error::custom))
            .transpose()
    }

    fn encode(input: &[u8]) -> String {
        let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
        for chunk in input.chunks(3) {
            let b0 = u32::from(chunk[0]);
            let b1 = chunk.get(1).copied().map_or(0, u32::from);
            let b2 = chunk.get(2).copied().map_or(0, u32::from);
            let triple = (b0 << 16) | (b1 << 8) | b2;
            out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
            if chunk.len() > 1 {
                out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
            } else {
                out.push('=');
            }
            if chunk.len() > 2 {
                out.push(TABLE[(triple & 0x3f) as usize] as char);
            } else {
                out.push('=');
            }
        }
        out
    }

    fn decode(input: &str) -> Result<Vec<u8>, &'static str> {
        let (chunks, remainder) = input.as_bytes().as_chunks::<4>();
        if !remainder.is_empty() {
            return Err("invalid base64 length");
        }
        if chunks.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(chunks.len() * 3);
        let total_chunks = chunks.len();
        for (chunk_idx, chunk) in chunks.iter().enumerate() {
            let is_last = chunk_idx + 1 == total_chunks;
            let c0 = decode_val(chunk[0]).ok_or("invalid base64 character")?;
            let c1 = decode_val(chunk[1]).ok_or("invalid base64 character")?;
            let pad2 = chunk[2] == b'=';
            let pad3 = chunk[3] == b'=';
            if (pad2 || pad3) && !is_last {
                return Err("unexpected base64 padding");
            }
            if pad2 && !pad3 {
                return Err("invalid base64 padding");
            }
            let c2 = if pad2 {
                0
            } else {
                decode_val(chunk[2]).ok_or("invalid base64 character")?
            };
            let c3 = if pad3 {
                0
            } else {
                decode_val(chunk[3]).ok_or("invalid base64 character")?
            };
            let triple = (u32::from(c0) << 18)
                | (u32::from(c1) << 12)
                | (u32::from(c2) << 6)
                | u32::from(c3);
            out.push(((triple >> 16) & 0xff) as u8);
            if !pad2 {
                out.push(((triple >> 8) & 0xff) as u8);
            }
            if !pad3 {
                out.push((triple & 0xff) as u8);
            }
        }
        Ok(out)
    }

    fn decode_val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shuffle_input_inline_data_round_trips_compactly() {
        for payload in [
            None,
            Some(Vec::new()),
            Some(vec![0]),
            Some(vec![1, 2]),
            Some(vec![1, 2, 3]),
            Some((0u8..=255).collect()),
        ] {
            let input = ShuffleInput {
                stage_id: 0,
                partition_index: 1,
                path: "/_quark/analysis/job/shuffle/stage-0/partition-1/part-0.arrow".into(),
                size_bytes: payload.as_ref().map_or(16, |b| b.len() as u64),
                format: BATCH_SHUFFLE_FORMAT.into(),
                row_count: 1,
                inline_data: payload.clone(),
            };
            let json = serde_json::to_string(&input).unwrap();
            if payload.is_none() {
                assert!(!json.contains("inline_data"));
            }
            let decoded: ShuffleInput = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, input);
        }
    }

    #[test]
    fn source_partition_row_group_index_round_trips() {
        for row_group_index in [None, Some(0), Some(7)] {
            let source = SourcePartition {
                partition_index: 2,
                source_path: "/data/hits.parquet".into(),
                block_id: "block-2".into(),
                is_last_block: false,
                row_group_index,
            };
            let json = serde_json::to_string(&source).unwrap();
            if row_group_index.is_none() {
                assert!(!json.contains("row_group_index"));
            }
            let decoded: SourcePartition = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, source);
        }
    }
}
