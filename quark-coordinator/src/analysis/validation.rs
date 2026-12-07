use quark_plan::{AggregateFunction, JobPlan, LogicalPlan, OutputFormat, Sink};

use super::AnalysisError;

pub(super) fn validate_supported_plan(plan: &JobPlan) -> Result<(), AnalysisError> {
    match &plan.sink {
        Sink::Save { format, .. } => match format {
            OutputFormat::JsonLines | OutputFormat::Csv | OutputFormat::Text => {}
        },
    }

    validate_supported_logical_plan(&plan.input)
}

fn validate_supported_logical_plan(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    match plan {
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
                    validate_inner_logical_plan(inner)?;
                    let schema = inner_output_schema(inner)?;
                    quark_plan::validate_sort_exprs(&schema, exprs)
                        .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
                    Ok(())
                }
                LogicalPlan::Limit { .. } => Err(AnalysisError::InvalidPlan(
                    "Nested Limit is not supported".into(),
                )),
                other => validate_inner_logical_plan(other),
            }
        }
        LogicalPlan::Sort { .. } => Err(AnalysisError::InvalidPlan(
            "Unbounded sort is not yet supported; follow sort() with limit()".into(),
        )),
        other => validate_inner_logical_plan(other),
    }
}

fn validate_inner_logical_plan(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    match plan {
        LogicalPlan::TextFile { .. } => Ok(()),
        LogicalPlan::JsonLines { .. } => Ok(()),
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
        | LogicalPlan::WithColumn { input, .. } => validate_inner_logical_plan(input),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
        } => {
            for aggr_expr in aggr_exprs {
                if aggr_expr.function == AggregateFunction::Median {
                    return Err(AnalysisError::InvalidPlan(
                        "Median aggregation is not supported by Plan 4 hash aggregation"
                            .to_string(),
                    ));
                }
            }
            let schema = quark_plan::scan_schema(input)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            quark_plan::aggregate_schema(&schema, group_exprs, aggr_exprs)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            validate_inner_logical_plan(input)
        }
        LogicalPlan::Sort { .. } => Err(AnalysisError::InvalidPlan(
            "Sort is only supported directly inside a top-level Limit".into(),
        )),
        LogicalPlan::Limit { .. } => Err(AnalysisError::InvalidPlan(
            "Limit is only supported at the top level of a plan".into(),
        )),
    }
}

fn inner_output_schema(plan: &LogicalPlan) -> Result<quark_plan::Schema, AnalysisError> {
    match plan {
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
        } => {
            let input_schema = quark_plan::scan_schema(input)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            quark_plan::aggregate_schema(&input_schema, group_exprs, aggr_exprs)
                .map_err(|error| AnalysisError::InvalidPlan(error.to_string()))
        }
        other => quark_plan::scan_schema(other)
            .map_err(|error| AnalysisError::InvalidPlan(error.to_string())),
    }
}

pub(super) fn source_path(plan: &LogicalPlan) -> Result<&str, AnalysisError> {
    match plan {
        LogicalPlan::TextFile { path }
        | LogicalPlan::Csv { path, .. }
        | LogicalPlan::JsonLines { path, .. } => Ok(path),
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => source_path(input),
    }
}
