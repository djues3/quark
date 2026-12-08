use std::collections::BTreeMap;

use quark_plan::{CsvOptions, LogicalPlan, Schema, line_schema};

/// A registered table backed by a file on QuarkFS.
#[derive(Clone, Debug, PartialEq)]
pub enum TableSource {
    Parquet {
        path: String,
        schema: Schema,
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
    TextFile {
        path: String,
    },
}

impl TableSource {
    /// Builds the leaf [`LogicalPlan`] and its declared [`Schema`] for this table.
    #[must_use]
    pub fn to_logical_plan(&self) -> (LogicalPlan, Schema) {
        match self {
            Self::Parquet { path, schema } => (
                LogicalPlan::Parquet {
                    path: path.clone(),
                    schema: schema.clone(),
                },
                schema.clone(),
            ),
            Self::Csv {
                path,
                schema,
                options,
            } => (
                LogicalPlan::Csv {
                    path: path.clone(),
                    schema: schema.clone(),
                    options: options.clone(),
                },
                schema.clone(),
            ),
            Self::JsonLines { path, schema } => (
                LogicalPlan::JsonLines {
                    path: path.clone(),
                    schema: schema.clone(),
                },
                schema.clone(),
            ),
            Self::TextFile { path } => (
                LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: path.clone() }),
                },
                line_schema(),
            ),
        }
    }

    /// Returns the output schema of this table source.
    #[must_use]
    pub fn schema(&self) -> Schema {
        match self {
            Self::Parquet { schema, .. }
            | Self::Csv { schema, .. }
            | Self::JsonLines { schema, .. } => schema.clone(),
            Self::TextFile { .. } => line_schema(),
        }
    }
}

/// Normalizes a QuarkFS URI or path (e.g. `qfs:///hits/hits.parquet` -> `/hits/hits.parquet`).
#[must_use]
pub fn normalize_remote_path(raw: &str) -> String {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("qfs://")
        .or_else(|| trimmed.strip_prefix("quark://"))
        .unwrap_or(trimmed);
    if stripped.starts_with('/') {
        stripped.to_string()
    } else {
        format!("/{stripped}")
    }
}

/// In-memory table catalog mapping case-insensitive SQL table names to [`TableSource`]s.
#[derive(Clone, Debug, Default)]
pub struct Catalog {
    tables: BTreeMap<String, TableSource>,
}

impl Catalog {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a table under `name` (case-insensitive). Replaces any prior entry.
    pub fn register(&mut self, name: impl AsRef<str>, source: TableSource) {
        self.tables
            .insert(name.as_ref().to_ascii_lowercase(), source);
    }

    /// Convenience helper for registering a Parquet table.
    pub fn register_parquet(
        &mut self,
        name: impl AsRef<str>,
        path: impl AsRef<str>,
        schema: Schema,
    ) {
        self.register(
            name,
            TableSource::Parquet {
                path: normalize_remote_path(path.as_ref()),
                schema,
            },
        );
    }

    /// Convenience helper for registering a CSV table with default options.
    pub fn register_csv(&mut self, name: impl AsRef<str>, path: impl AsRef<str>, schema: Schema) {
        self.register_csv_with_options(name, path, schema, CsvOptions::default());
    }

    /// Convenience helper for registering a CSV table with custom options.
    pub fn register_csv_with_options(
        &mut self,
        name: impl AsRef<str>,
        path: impl AsRef<str>,
        schema: Schema,
        options: CsvOptions,
    ) {
        self.register(
            name,
            TableSource::Csv {
                path: normalize_remote_path(path.as_ref()),
                schema,
                options,
            },
        );
    }

    /// Convenience helper for registering a JSONLines table.
    pub fn register_json_lines(
        &mut self,
        name: impl AsRef<str>,
        path: impl AsRef<str>,
        schema: Schema,
    ) {
        self.register(
            name,
            TableSource::JsonLines {
                path: normalize_remote_path(path.as_ref()),
                schema,
            },
        );
    }

    /// Convenience helper for registering a line-delimited text file table.
    pub fn register_text(&mut self, name: impl AsRef<str>, path: impl AsRef<str>) {
        self.register(
            name,
            TableSource::TextFile {
                path: normalize_remote_path(path.as_ref()),
            },
        );
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&TableSource> {
        self.tables.get(&name.to_ascii_lowercase())
    }

    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.tables.contains_key(&name.to_ascii_lowercase())
    }

    pub fn remove(&mut self, name: &str) -> Option<TableSource> {
        self.tables.remove(&name.to_ascii_lowercase())
    }

    pub fn table_names(&self) -> impl Iterator<Item = &str> {
        self.tables.keys().map(String::as_str)
    }
}
