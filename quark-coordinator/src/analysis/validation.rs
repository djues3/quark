use quark_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, Expr, JobPlan, LogicalPlan, OutputFormat, Sink,
    SortExpr,
};

use super::AnalysisError;

pub(super) struct LimitClause<'a> {
    pub limit: usize,
    pub offset: usize,
    pub order_by: &'a [SortExpr],
}

pub(super) enum CorePlan<'a> {
    Scan(&'a LogicalPlan),
    Aggregate {
        input: &'a LogicalPlan,
        group_exprs: &'a [Expr],
        aggr_exprs: &'a [AggregateExpr],
        having: Option<Expr>,
    },
}

pub(super) struct DecomposedPlan<'a> {
    pub core: CorePlan<'a>,
    pub limit: Option<LimitClause<'a>>,
    pub post_project: Option<&'a [Expr]>,
}

/// Decomposes a top-level logical plan into its direct-lowerable shape:
/// `[Project] -> [Limit [Sort]] -> ([Filter* (HAVING)] -> Aggregate | Scan)`.
pub(super) fn decompose_plan(plan: &LogicalPlan) -> Result<DecomposedPlan<'_>, AnalysisError> {
    let (after_project, post_project) = match plan {
        LogicalPlan::Project { input, exprs }
            if matches!(
                input.as_ref(),
                LogicalPlan::Limit { .. } | LogicalPlan::Sort { .. }
            ) =>
        {
            (input.as_ref(), Some(exprs.as_slice()))
        }
        other => (other, None),
    };

    let (after_limit, limit) = match after_project {
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            if limit.checked_add(*offset).is_none() {
                return Err(AnalysisError::InvalidPlan("Limit + offset overflow".into()));
            }
            match input.as_ref() {
                LogicalPlan::Sort {
                    input: inner,
                    exprs,
                } => {
                    if exprs.is_empty() {
                        return Err(AnalysisError::InvalidPlan(
                            "Sort requires at least one sort expression".into(),
                        ));
                    }
                    (
                        inner.as_ref(),
                        Some(LimitClause {
                            limit: *limit,
                            offset: *offset,
                            order_by: exprs.as_slice(),
                        }),
                    )
                }
                LogicalPlan::Limit { .. } => {
                    return Err(AnalysisError::InvalidPlan(
                        "Nested Limit is not supported".into(),
                    ));
                }
                other => (
                    other,
                    Some(LimitClause {
                        limit: *limit,
                        offset: *offset,
                        order_by: &[],
                    }),
                ),
            }
        }
        LogicalPlan::Sort { .. } => {
            return Err(AnalysisError::InvalidPlan(
                "Unbounded sort is not yet supported; follow sort() with limit()".into(),
            ));
        }
        other => (other, None),
    };

    let core = extract_core(after_limit);
    Ok(DecomposedPlan {
        core,
        limit,
        post_project,
    })
}

fn extract_core(plan: &LogicalPlan) -> CorePlan<'_> {
    // Collect any Filter layers sitting directly above an Aggregate as HAVING.
    let mut predicates: Vec<&Expr> = Vec::new();
    let mut cursor = plan;
    while let LogicalPlan::Filter { input, predicate } = cursor {
        predicates.push(predicate);
        cursor = input.as_ref();
    }
    if let LogicalPlan::Aggregate {
        input,
        group_exprs,
        aggr_exprs,
    } = cursor
    {
        // Innermost predicate first, combined with AND.
        let having = predicates
            .into_iter()
            .rev()
            .cloned()
            .reduce(|acc, pred| Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(acc),
                right: Box::new(pred),
            });
        CorePlan::Aggregate {
            input: input.as_ref(),
            group_exprs,
            aggr_exprs,
            having,
        }
    } else {
        CorePlan::Scan(plan)
    }
}

pub(super) fn validate_supported_plan(plan: &JobPlan) -> Result<(), AnalysisError> {
    match &plan.sink {
        Sink::Save { format, .. } => match format {
            OutputFormat::JsonLines | OutputFormat::Csv | OutputFormat::Text => {}
        },
    }

    validate_supported_logical_plan(&plan.input)
}

pub(super) fn validate_supported_logical_plan(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    let decomposed = decompose_plan(plan)?;
    let core_schema = match &decomposed.core {
        CorePlan::Scan(scan) => {
            validate_scan_logical_plan(scan)?;
            quark_plan::scan_schema(scan)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?
        }
        CorePlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            having,
        } => {
            for aggr_expr in *aggr_exprs {
                if aggr_expr.function == AggregateFunction::Median {
                    return Err(AnalysisError::InvalidPlan(
                        "Median aggregation is not supported by Plan 4 hash aggregation"
                            .to_string(),
                    ));
                }
            }
            validate_scan_logical_plan(input)?;
            let scan_schema = quark_plan::scan_schema(input)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            let agg_schema = quark_plan::aggregate_schema(&scan_schema, group_exprs, aggr_exprs)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            if let Some(predicate) = having {
                quark_plan::validate_predicate(&agg_schema, predicate)
                    .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            }
            agg_schema
        }
    };

    if let Some(limit) = &decomposed.limit
        && !limit.order_by.is_empty()
    {
        quark_plan::validate_sort_exprs(&core_schema, limit.order_by)
            .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    }

    if let Some(project) = decomposed.post_project {
        quark_plan::project_schema(&core_schema, project)
            .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
    }

    Ok(())
}

fn validate_scan_logical_plan(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    match plan {
        LogicalPlan::TextFile { .. } => Ok(()),
        LogicalPlan::JsonLines { .. } => Ok(()),
        LogicalPlan::Parquet { .. } => Ok(()),
        LogicalPlan::Csv { options, .. } => {
            if options.has_embedded_newlines {
                return Err(AnalysisError::UnsupportedSource(
                    "CSV embedded newlines are not supported".into(),
                ));
            }
            if matches!(options.delimiter, b'\n' | b'\r' | b'"') {
                return Err(AnalysisError::InvalidPlan(
                    "CSV delimiter cannot be a newline or quote".into(),
                ));
            }
            Ok(())
        }
        LogicalPlan::Lines { input } => match input.as_ref() {
            LogicalPlan::TextFile { .. } => Ok(()),
            _ => Err(AnalysisError::InvalidPlan(
                "Lines must read directly from a TextFile source".to_string(),
            )),
        },
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. } => validate_scan_logical_plan(input),
        LogicalPlan::Aggregate { .. } => Err(AnalysisError::InvalidPlan(
            "Aggregate is not supported inside a scan transform".into(),
        )),
        LogicalPlan::Sort { .. } => Err(AnalysisError::InvalidPlan(
            "Sort is only supported directly inside a top-level Limit".into(),
        )),
        LogicalPlan::Limit { .. } => Err(AnalysisError::InvalidPlan(
            "Limit is only supported at the top level of a plan".into(),
        )),
    }
}

pub(super) fn source_path(plan: &LogicalPlan) -> Result<&str, AnalysisError> {
    match plan {
        LogicalPlan::TextFile { path }
        | LogicalPlan::Csv { path, .. }
        | LogicalPlan::JsonLines { path, .. }
        | LogicalPlan::Parquet { path, .. } => Ok(path),
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => source_path(input),
    }
}

pub(super) fn is_parquet_source(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Parquet { .. } => true,
        LogicalPlan::TextFile { .. } | LogicalPlan::Csv { .. } | LogicalPlan::JsonLines { .. } => {
            false
        }
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => is_parquet_source(input),
    }
}
