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
        | LogicalPlan::WithColumn { input, .. } => validate_supported_logical_plan(input),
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
            validate_supported_logical_plan(input)
        }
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
        | LogicalPlan::Aggregate { input, .. } => source_path(input),
    }
}
