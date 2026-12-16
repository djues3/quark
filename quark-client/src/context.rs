//! Local analysis context and dataset plan builders.

use crate::{ClientIdentity, CoordinatorClient};
use quark_core::proto::AnalysisJobStatus;
use quark_plan::{
    AggregateExpr, CsvOptions, Expr, JobPlan, LogicalPlan, OutputFormat, Schema, Sink, SortExpr,
    aggregate_schema, line_schema, project_schema, validate_predicate, validate_sort_exprs,
    with_column_schema,
};

#[derive(Clone, Debug)]
pub struct QuarkContext {
    coordinator: CoordinatorClient,
}

#[derive(Clone, Debug)]
pub struct Dataset {
    ctx: QuarkContext,
    plan: LogicalPlan,
    schema: Schema,
}

#[derive(Clone, Debug)]
pub struct JobSubmission {
    pub job_id: String,
    pub status: AnalysisJobStatus,
}

impl QuarkContext {
    pub async fn connect(addr: impl Into<String>) -> crate::Result<Self> {
        Self::connect_with_identity(addr, ClientIdentity::new_random_client()).await
    }

    pub async fn connect_with_identity(
        addr: impl Into<String>,
        identity: ClientIdentity,
    ) -> crate::Result<Self> {
        CoordinatorClient::connect(addr, identity)
            .await
            .map(Self::from_coordinator)
    }

    #[must_use]
    pub fn from_coordinator(coordinator: CoordinatorClient) -> Self {
        Self { coordinator }
    }

    #[must_use]
    pub fn coordinator(&self) -> &CoordinatorClient {
        &self.coordinator
    }

    /// Wraps a pre-built, validated [`LogicalPlan`] and output [`Schema`] in a [`Dataset`].
    #[must_use]
    pub fn from_logical_plan(&self, plan: LogicalPlan, schema: Schema) -> Dataset {
        Dataset::new(self.clone(), plan, schema)
    }

    #[must_use]
    pub fn text_file(&self, path: impl Into<String>) -> Dataset {
        Dataset::new(
            self.clone(),
            LogicalPlan::TextFile { path: path.into() },
            Schema::empty(),
        )
    }

    #[must_use]
    /// Reads CSV using a header to map columns into the declared schema order.
    /// Extra columns are ignored; missing columns and invalid row widths fail.
    /// Empty fields are null and require a nullable schema field.
    pub fn csv(&self, path: impl Into<String>, schema: Schema) -> Dataset {
        self.csv_with_options(path, schema, CsvOptions::default())
    }

    #[must_use]
    /// Reads CSV with a custom delimiter and optional header. Without a header,
    /// columns are positional. Embedded newlines in CSV fields are unsupported;
    /// `options.has_embedded_newlines` must be false.
    pub fn csv_with_options(
        &self,
        path: impl Into<String>,
        schema: Schema,
        options: CsvOptions,
    ) -> Dataset {
        Dataset::new(
            self.clone(),
            LogicalPlan::Csv {
                path: path.into(),
                schema: schema.clone(),
                options,
            },
            schema,
        )
    }

    #[must_use]
    /// Reads one JSON object per nonblank line against an explicit schema.
    /// Extra fields are ignored; missing/null fields must be nullable. Records
    /// may span storage blocks, but not physical lines (escaped newlines work).
    pub fn json_lines(&self, path: impl Into<String>, schema: Schema) -> Dataset {
        Dataset::new(
            self.clone(),
            LogicalPlan::JsonLines {
                path: path.into(),
                schema: schema.clone(),
            },
            schema,
        )
    }

    #[must_use]
    /// Reads a Parquet file against an explicit schema.
    /// Columns are matched by name and coerced to the declared Quark types.
    pub fn parquet(&self, path: impl Into<String>, schema: Schema) -> Dataset {
        Dataset::new(
            self.clone(),
            LogicalPlan::Parquet {
                path: path.into(),
                schema: schema.clone(),
            },
            schema,
        )
    }
}

impl Dataset {
    fn new(ctx: QuarkContext, plan: LogicalPlan, schema: Schema) -> Self {
        Self { ctx, plan, schema }
    }

    #[must_use]
    pub fn plan(&self) -> &LogicalPlan {
        &self.plan
    }

    #[must_use]
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn lines(self) -> crate::Result<Self> {
        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::Lines {
                input: Box::new(self.plan),
            },
            schema: line_schema(),
        })
    }

    pub fn filter(self, predicate: impl Into<Expr>) -> crate::Result<Self> {
        let predicate = predicate.into();
        validate_predicate(&self.schema, &predicate)?;

        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::Filter {
                input: Box::new(self.plan),
                predicate,
            },
            schema: self.schema,
        })
    }

    pub fn select(self, exprs: impl IntoIterator<Item = Expr>) -> crate::Result<Self> {
        let exprs = exprs.into_iter().collect::<Vec<_>>();
        let schema = project_schema(&self.schema, &exprs)?;

        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::Project {
                input: Box::new(self.plan),
                exprs,
            },
            schema,
        })
    }

    pub fn with_column(
        self,
        name: impl Into<String>,
        expr: impl Into<Expr>,
    ) -> crate::Result<Self> {
        let name = name.into();
        let expr = expr.into();
        let schema = with_column_schema(&self.schema, &name, &expr)?;

        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::WithColumn {
                input: Box::new(self.plan),
                name,
                expr,
            },
            schema,
        })
    }

    pub fn aggregate(
        self,
        group_exprs: impl IntoIterator<Item = Expr>,
        aggr_exprs: impl IntoIterator<Item = AggregateExpr>,
    ) -> crate::Result<Self> {
        let group_exprs = group_exprs.into_iter().collect::<Vec<_>>();
        let aggr_exprs = aggr_exprs.into_iter().collect::<Vec<_>>();
        let schema = aggregate_schema(&self.schema, &group_exprs, &aggr_exprs)?;

        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::Aggregate {
                input: Box::new(self.plan),
                group_exprs,
                aggr_exprs,
            },
            schema,
        })
    }

    pub fn sort(self, exprs: impl IntoIterator<Item = SortExpr>) -> crate::Result<Self> {
        let exprs = exprs.into_iter().collect::<Vec<_>>();
        validate_sort_exprs(&self.schema, &exprs)?;

        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::Sort {
                input: Box::new(self.plan),
                exprs,
            },
            schema: self.schema,
        })
    }

    pub fn limit(self, limit: usize) -> crate::Result<Self> {
        self.limit_with_offset(limit, 0)
    }

    pub fn limit_with_offset(self, limit: usize, offset: usize) -> crate::Result<Self> {
        if limit.checked_add(offset).is_none() {
            return Err(crate::ClientError::InvalidArgument(
                "limit + offset overflow".into(),
            ));
        }

        Ok(Self {
            ctx: self.ctx,
            plan: LogicalPlan::Limit {
                input: Box::new(self.plan),
                limit,
                offset,
            },
            schema: self.schema,
        })
    }

    pub fn top_k(
        self,
        exprs: impl IntoIterator<Item = SortExpr>,
        limit: usize,
    ) -> crate::Result<Self> {
        self.sort(exprs)?.limit(limit)
    }

    /// Explain logical operators, distributed stages and worker execution trees.
    pub async fn explain(&self) -> crate::Result<String> {
        let plan = self.clone().discard_plan();
        self.ctx
            .coordinator
            .clone()
            .explain_analysis_job(quark_plan::encode_plan(&plan)?)
            .await
    }

    pub fn save_plan(
        self,
        path: impl Into<String>,
        format: OutputFormat,
    ) -> crate::Result<JobPlan> {
        Ok(JobPlan {
            input: self.plan,
            input_schema: self.schema,
            sink: Sink::Save {
                path: path.into(),
                format,
            },
        })
    }

    pub fn discard_plan(self) -> JobPlan {
        JobPlan {
            input: self.plan,
            input_schema: self.schema,
            sink: Sink::Discard,
        }
    }

    pub async fn save(
        self,
        path: impl Into<String>,
        format: OutputFormat,
    ) -> crate::Result<JobSubmission> {
        let ctx = self.ctx.clone();
        let plan = self.save_plan(path, format)?;
        submit_job_plan(&ctx, &plan).await
    }

    /// Execute the plan on the cluster and discard its output rows without writing files.
    pub async fn discard(self) -> crate::Result<JobSubmission> {
        let ctx = self.ctx.clone();
        let plan = self.discard_plan();
        submit_job_plan(&ctx, &plan).await
    }
}

async fn submit_job_plan(ctx: &QuarkContext, plan: &JobPlan) -> crate::Result<JobSubmission> {
    let encoded_plan = quark_plan::encode_plan(plan)?;
    let mut coordinator = ctx.coordinator.clone();
    let response = coordinator.submit_analysis_job(encoded_plan).await?;

    Ok(JobSubmission {
        job_id: response.job_id,
        status: AnalysisJobStatus::try_from(response.status).unwrap_or_default(),
    })
}
