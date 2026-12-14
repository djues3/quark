use std::time::Duration;

use quark_client::{BlockReader, ClientIdentity, Dataset, QuarkContext};
use quark_core::proto::{AnalysisJobStatus, AnalysisTaskSummary, QueryMetrics};
use quark_plan::{OutputFormat, Schema};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::catalog::{Catalog, TableSource, normalize_remote_path};
use crate::error::{Result, SqlError};
use crate::parquet_schema::infer_parquet_schema;
use crate::planner::{extract_table_names, plan_sql, plan_sql_all};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Result of executing a SQL query against a Quark cluster.
#[derive(Clone, Debug)]
pub struct SqlQueryResult {
    pub job_id: String,
    pub metrics: Option<QueryMetrics>,
    pub tasks: Vec<AnalysisTaskSummary>,
    pub schema: Schema,
    pub rows: Vec<Map<String, Value>>,
}

/// High-level SQL session combining a [`QuarkContext`], a [`Catalog`], Parquet
/// footer schema auto-inference, and end-to-end query execution.
#[derive(Clone, Debug)]
pub struct SqlSession {
    ctx: QuarkContext,
    catalog: Catalog,
}

impl SqlSession {
    pub async fn connect(addr: impl Into<String>) -> Result<Self> {
        let ctx = QuarkContext::connect(addr).await?;
        Ok(Self::from_context(ctx))
    }

    pub async fn connect_with_identity(
        addr: impl Into<String>,
        identity: ClientIdentity,
    ) -> Result<Self> {
        let ctx = QuarkContext::connect_with_identity(addr, identity).await?;
        Ok(Self::from_context(ctx))
    }

    #[must_use]
    pub fn from_context(ctx: QuarkContext) -> Self {
        Self {
            ctx,
            catalog: Catalog::new(),
        }
    }

    #[must_use]
    pub fn context(&self) -> &QuarkContext {
        &self.ctx
    }

    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn catalog_mut(&mut self) -> &mut Catalog {
        &mut self.catalog
    }

    /// Registers a table from a QuarkFS path (e.g. `qfs:///hits/hits.parquet` or
    /// `/hits/hits.parquet`).
    ///
    /// For `.parquet` paths, the schema is inferred automatically from the Parquet
    /// footer without downloading data blocks. For `.txt` / `.log` paths, registers
    /// a line-delimited text source. Other formats (CSV / JSONLines) require an
    /// explicit schema via [`Self::register_table`] or [`Catalog`].
    pub async fn register(&mut self, table_name: &str, remote_path: &str) -> Result<Schema> {
        let normalized = normalize_remote_path(remote_path);
        let lower = normalized.to_ascii_lowercase();
        if lower.ends_with(".parquet") || lower.ends_with(".pq") {
            let mut reader = BlockReader::from_coordinator_client(self.ctx.coordinator().clone());
            let schema = infer_parquet_schema(&mut reader, &normalized).await?;
            self.catalog
                .register_parquet(table_name, &normalized, schema.clone());
            Ok(schema)
        } else if lower.ends_with(".txt") || lower.ends_with(".log") {
            self.catalog.register_text(table_name, &normalized);
            Ok(quark_plan::line_schema())
        } else {
            Err(SqlError::Unsupported(format!(
                "cannot auto-infer schema for `{remote_path}`; use register_table() with an explicit schema"
            )))
        }
    }

    /// Registers a table with an explicit [`TableSource`].
    pub fn register_table(&mut self, table_name: impl AsRef<str>, source: TableSource) {
        self.catalog.register(table_name, source);
    }

    /// Plans a SQL query against the registered catalog and returns a [`Dataset`]
    /// ready for `.save(...)` or further DataFrame transformations.
    pub fn plan(&self, sql: &str) -> Result<Dataset> {
        let planned = plan_sql(&self.catalog, sql)?;
        Ok(self.ctx.from_logical_plan(planned.plan, planned.schema))
    }

    /// Plans one or more semicolon-separated SQL queries against the registered catalog.
    pub fn plan_all(&self, sql: &str) -> Result<Vec<Dataset>> {
        let planned = plan_sql_all(&self.catalog, sql)?;
        Ok(planned
            .into_iter()
            .map(|q| self.ctx.from_logical_plan(q.plan, q.schema))
            .collect())
    }

    /// Plans one or more semicolon-separated SQL queries against the registered catalog,
    /// auto-registering any unregistered inline `.parquet` paths first.
    pub async fn prepare_all(&mut self, sql: &str) -> Result<Vec<Dataset>> {
        self.auto_register_inline_parquet(sql).await?;
        self.plan_all(sql)
    }

    /// Executes a single SQL query on the Quark cluster, reads back the JSONLines
    /// result rows, and cleans up the temporary output directory.
    ///
    /// If the query directly references an unregistered `.parquet` path (e.g.
    /// `SELECT COUNT(*) FROM '/hits/hits.parquet'`), the path is auto-registered
    /// by reading its Parquet footer first.
    pub async fn execute(&mut self, sql: &str) -> Result<SqlQueryResult> {
        self.auto_register_inline_parquet(sql).await?;
        let dataset = self.plan(sql)?;
        self.execute_dataset(dataset).await
    }

    /// Executes one or more semicolon-separated SQL queries sequentially on the
    /// Quark cluster. All queries are parsed and validated up front before the
    /// first job is submitted.
    pub async fn execute_all(&mut self, sql: &str) -> Result<Vec<SqlQueryResult>> {
        let datasets = self.prepare_all(sql).await?;
        let mut results = Vec::with_capacity(datasets.len());
        for dataset in datasets {
            results.push(self.execute_dataset(dataset).await?);
        }
        Ok(results)
    }

    async fn auto_register_inline_parquet(&mut self, sql: &str) -> Result<()> {
        for table_name in extract_table_names(sql)? {
            if !self.catalog.contains(&table_name) {
                let normalized = normalize_remote_path(&table_name);
                if !self.catalog.contains(&normalized)
                    && (normalized.to_ascii_lowercase().ends_with(".parquet")
                        || normalized.to_ascii_lowercase().ends_with(".pq"))
                {
                    self.register(&table_name, &normalized).await?;
                }
            }
        }
        Ok(())
    }

    /// Executes a previously planned [`Dataset`], reads back its JSONLines rows,
    /// and cleans up the temporary output directory.
    pub async fn execute_dataset(&self, dataset: Dataset) -> Result<SqlQueryResult> {
        let schema = dataset.schema().clone();
        let out_dir = format!("/_quark/sql/{}", Uuid::now_v7());
        ensure_dir_tree(&mut self.ctx.coordinator().clone(), &out_dir).await?;

        let submission = dataset.save(&out_dir, OutputFormat::JsonLines).await?;
        let job_id = submission.job_id;
        let run_result = self.wait_and_read(&job_id, &out_dir, schema).await;

        // Best-effort cleanup of temporary SQL output directory.
        let mut cleanup_client = self.ctx.coordinator().clone();
        let _ = delete_dir_best_effort(&mut cleanup_client, &out_dir).await;

        run_result
    }

    async fn wait_and_read(
        &self,
        job_id: &str,
        out_dir: &str,
        schema: Schema,
    ) -> Result<SqlQueryResult> {
        let mut client = self.ctx.coordinator().clone();
        let completed = loop {
            let state = client.get_analysis_job(job_id).await?;
            match AnalysisJobStatus::try_from(state.status).unwrap_or_default() {
                AnalysisJobStatus::Succeeded => break state,
                AnalysisJobStatus::Failed => {
                    return Err(SqlError::JobFailed {
                        job_id: job_id.to_string(),
                        message: state
                            .error
                            .unwrap_or_else(|| format!("terminal status {:?}", state.status)),
                    });
                }
                AnalysisJobStatus::Unspecified
                | AnalysisJobStatus::Pending
                | AnalysisJobStatus::Running => {
                    tokio::time::sleep(DEFAULT_POLL_INTERVAL).await;
                }
            }
        };

        let mut entries = client.list_directory(out_dir).await?;
        entries.sort_by(|a, b| a.name.cmp(&b.name));

        let mut reader = BlockReader::from_coordinator_client(client);
        let mut rows = Vec::new();
        for entry in entries {
            let part_path = format!("{out_dir}/{}", entry.name);
            let bytes = reader.read_to_bytes(&part_path).await?;
            let text = String::from_utf8(bytes).map_err(|err| {
                SqlError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, err))
            })?;
            for line in text.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                let value: Value = serde_json::from_str(line)?;
                match value {
                    Value::Object(map) => rows.push(map),
                    other => {
                        return Err(SqlError::InvalidQuery(format!(
                            "expected JSON object row, got {other}"
                        )));
                    }
                }
            }
        }

        Ok(SqlQueryResult {
            metrics: completed.metrics,
            tasks: completed.tasks,
            job_id: job_id.to_string(),
            schema,
            rows,
        })
    }
}

async fn ensure_dir_tree(client: &mut quark_client::CoordinatorClient, path: &str) -> Result<()> {
    let mut current = String::new();
    for segment in path.split('/').filter(|s| !s.is_empty()) {
        current.push('/');
        current.push_str(segment);
        if client.stat(&current).await.is_err() {
            // Ignore race if another concurrent query created the parent dir.
            let _ = client.create_directory(&current).await;
        }
    }
    Ok(())
}

async fn delete_dir_best_effort(
    client: &mut quark_client::CoordinatorClient,
    dir: &str,
) -> Result<()> {
    let _ = client.delete(dir, true).await;
    Ok(())
}
