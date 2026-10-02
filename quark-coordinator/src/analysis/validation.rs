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
        LogicalPlan::Csv { .. } | LogicalPlan::JsonLines { .. } => Err(AnalysisError::UnsupportedSource(
            "Batch workers currently support text inputs only; JSONL/CSV readers are not implemented".into(),
        )),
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
            input, aggr_exprs, ..
        } => {
            let schema = quark_plan::scan_schema(input).map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
            for aggr_expr in aggr_exprs {
                if aggr_expr.function == AggregateFunction::Count {
                    if aggr_expr.args.len() > 1 {
                        return Err(AnalysisError::InvalidPlan("COUNT expects zero or one argument".into()));
                    }
                    for arg in &aggr_expr.args {
                        quark_plan::infer_expr_type(&schema, arg).map_err(|error| AnalysisError::InvalidPlan(error.to_string()))?;
                    }
                }
                if matches!(aggr_expr.function, AggregateFunction::Min | AggregateFunction::Max)
                    && aggr_expr.args.iter().any(|arg| quark_plan::infer_expr_type(&schema, arg) == Ok(quark_plan::DataType::Boolean)) {
                    return Err(AnalysisError::InvalidPlan("Boolean MIN/MAX is not supported by batch aggregation".into()));
                }
                if aggr_expr.function == AggregateFunction::Median {
                    return Err(AnalysisError::InvalidPlan(
                        "Median aggregation is not supported by Plan 4 hash aggregation"
                            .to_string(),
                    ));
                }
            }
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
