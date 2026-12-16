use crate::{AggregateExpr, Expr, Schema, SortExpr};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum SourceFormat {
    Text,
    Csv(CsvOptions),
    JsonLines,
    Parquet,
}

/// Options for CSV sources and sinks. Records must not contain embedded
/// newlines: the multi-block scanner splits blocks on `\n` alone, and both the
/// reader (decode) and writer (serialize) reject them.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct CsvOptions {
    pub has_header: bool,
    pub delimiter: u8,
    pub has_embedded_newlines: bool,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            has_header: true,
            delimiter: b',',
            has_embedded_newlines: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum OutputFormat {
    JsonLines,
    Csv,
    Text,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum LogicalPlan {
    TextFile {
        path: String,
    },
    Csv {
        path: String,
        schema: Schema,
        options: CsvOptions,
    },
    JsonLines {
        path: String,
        schema: Schema,
    },
    Parquet {
        path: String,
        schema: Schema,
    },
    Lines {
        input: Box<LogicalPlan>,
    },
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },
    Project {
        input: Box<LogicalPlan>,
        exprs: Vec<Expr>,
    },
    WithColumn {
        input: Box<LogicalPlan>,
        name: String,
        expr: Expr,
    },
    Aggregate {
        input: Box<LogicalPlan>,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
    },
    Sort {
        input: Box<LogicalPlan>,
        exprs: Vec<SortExpr>,
    },
    Limit {
        input: Box<LogicalPlan>,
        limit: usize,
        #[serde(default)]
        offset: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum Sink {
    Save {
        path: String,
        format: OutputFormat,
    },
    /// Execute the plan and count output rows without serializing or writing files.
    Discard,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct JobPlan {
    pub input: LogicalPlan,
    pub input_schema: Schema,
    pub sink: Sink,
}
