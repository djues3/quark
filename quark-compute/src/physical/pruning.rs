//! Conservative task-local CSV and Parquet column pruning, and Parquet scan
//! filter pushdown / late materialization preparation, before reader construction.
use std::collections::HashSet;

use arrow::datatypes::DataType as ArrowDataType;
use quark_plan::{
    BinaryOp, DataType, Expr, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, ScalarFunction,
    Schema, UnaryOp,
};

use crate::Result;
use crate::physical_expr::PhysicalExpression;

/// Original source layout, projected column positions to decode, and (for
/// Parquet scans) pushed-down filter conjuncts for late materialization.
///
/// The prepared task declares only the projected output fields; this layout
/// preserves headerless CSV positions, original schema metadata, and the
/// columns needed to evaluate `pushed_filters` before materializing payload
/// columns.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanProjection {
    pub schema: Schema,
    pub columns: Vec<usize>,
    /// Parquet filter conjuncts extracted from `LogicalPlan::Filter` node(s)
    /// directly above `LogicalPlan::Parquet`, ordered cheapest-first.
    /// Always empty for non-Parquet sources.
    pub pushed_filters: Vec<Expr>,
    /// Schema of columns referenced by `pushed_filters`, using the original
    /// declared Quark field types from `LogicalPlan::Parquet`.
    /// Always empty when `pushed_filters` is empty.
    pub filter_schema: Schema,
}

/// Backwards-compatible alias for [`ScanProjection`].
pub type CsvScanProjection = ScanProjection;

/// Prune a scan task's CSV or Parquet source declaration and return its
/// physical layout. For Parquet sources, directly-above `Filter` nodes are
/// additionally extracted into [`ScanProjection::pushed_filters`] (and stripped
/// from the logical plan) so the Parquet reader can evaluate them via late
/// materialization before decoding payload columns.
pub fn prepare_scan(task: &mut PhysicalTaskPlan) -> Result<Option<ScanProjection>> {
    let (input, required) = match &mut task.kind {
        PhysicalTaskKind::ScanWrite { input, .. }
        | PhysicalTaskKind::PartialLimit { input, .. } => (input, None),
        PhysicalTaskKind::PartialAggregate {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            let mut columns = HashSet::new();
            for expr in group_exprs
                .iter()
                .chain(aggr_exprs.iter().flat_map(|a| &a.args))
            {
                collect_expr_columns(expr, &mut columns);
            }
            (input, Some(columns))
        }
        PhysicalTaskKind::FinalAggregate { .. }
        | PhysicalTaskKind::FinalAggregateLimit { .. }
        | PhysicalTaskKind::MergeLimit { .. } => return Ok(None),
    };
    prune_source(input, required)
}

pub(crate) fn collect_expr_columns(expr: &Expr, columns: &mut HashSet<String>) {
    match expr {
        Expr::Column(name) => {
            columns.insert(name.clone());
        }
        Expr::Literal(_) => {}
        Expr::Alias { expr, .. } | Expr::Cast { expr, .. } | Expr::Unary { expr, .. } => {
            collect_expr_columns(expr, columns)
        }
        Expr::Binary { left, right, .. } => {
            collect_expr_columns(left, columns);
            collect_expr_columns(right, columns);
        }
        Expr::ScalarFunction { args, .. } => {
            for arg in args {
                collect_expr_columns(arg, columns);
            }
        }
        Expr::Case {
            condition,
            then_expr,
            else_expr,
        } => {
            collect_expr_columns(condition, columns);
            collect_expr_columns(then_expr, columns);
            collect_expr_columns(else_expr, columns);
        }
    }
}

fn is_filter_chain_over_parquet(mut plan: &LogicalPlan) -> bool {
    let mut saw_filter = false;
    loop {
        match plan {
            LogicalPlan::Filter { input, .. } => {
                saw_filter = true;
                plan = input;
            }
            LogicalPlan::Parquet { .. } => return saw_filter,
            _ => return false,
        }
    }
}

fn split_conjuncts(expr: Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::Alias { expr, .. } => split_conjuncts(*expr, out),
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
        } => {
            split_conjuncts(*left, out);
            split_conjuncts(*right, out);
        }
        other => out.push(other),
    }
}

#[derive(Default)]
struct ExprCostFlags {
    has_utf8_col: bool,
    has_contains: bool,
    has_regex: bool,
    has_scalar_fn: bool,
}

fn inspect_expr_cost(expr: &Expr, schema: &Schema, flags: &mut ExprCostFlags) {
    match expr {
        Expr::Column(name) => {
            if schema
                .fields
                .iter()
                .find(|f| f.name == *name)
                .is_some_and(|f| f.data_type == DataType::Utf8)
            {
                flags.has_utf8_col = true;
            }
        }
        Expr::Literal(_) => {}
        Expr::Alias { expr, .. } | Expr::Cast { expr, .. } | Expr::Unary { expr, .. } => {
            inspect_expr_cost(expr, schema, flags);
        }
        Expr::Binary { op, left, right } => {
            if *op == BinaryOp::Contains {
                flags.has_contains = true;
            }
            inspect_expr_cost(left, schema, flags);
            inspect_expr_cost(right, schema, flags);
        }
        Expr::ScalarFunction { func, args } => {
            flags.has_scalar_fn = true;
            if *func == ScalarFunction::RegexpReplace {
                flags.has_regex = true;
            }
            for arg in args {
                inspect_expr_cost(arg, schema, flags);
            }
        }
        Expr::Case {
            condition,
            then_expr,
            else_expr,
        } => {
            inspect_expr_cost(condition, schema, flags);
            inspect_expr_cost(then_expr, schema, flags);
            inspect_expr_cost(else_expr, schema, flags);
        }
    }
}

fn conjunct_cost(expr: &Expr, schema: &Schema) -> (u8, usize) {
    let mut cols = HashSet::new();
    collect_expr_columns(expr, &mut cols);
    let num_cols = cols.len();
    if num_cols == 0 {
        return (0, 0);
    }

    let mut flags = ExprCostFlags::default();
    inspect_expr_cost(expr, schema, &mut flags);
    let is_null_check = matches!(
        expr,
        Expr::Unary {
            op: UnaryOp::IsNull | UnaryOp::IsNotNull,
            ..
        }
    );

    let tier = if flags.has_regex {
        7
    } else if flags.has_contains || (flags.has_utf8_col && flags.has_scalar_fn) {
        6
    } else if flags.has_utf8_col {
        if is_null_check { 4 } else { 5 }
    } else if flags.has_scalar_fn {
        3
    } else if is_null_check {
        1
    } else {
        2
    };
    (tier, num_cols)
}

fn column_decode_weight(data_type: &DataType) -> usize {
    match data_type {
        DataType::Utf8 => 8,
        DataType::Int64 | DataType::Float64 | DataType::Boolean | DataType::Timestamp => 1,
    }
}

fn combine_conjuncts_and(exprs: Vec<Expr>) -> Option<Expr> {
    exprs.into_iter().reduce(|acc, expr| acc.and(expr))
}

// None means every output column is required (e.g. an unprojected scan-write).
fn prune_source(
    plan: &mut LogicalPlan,
    mut required: Option<HashSet<String>>,
) -> Result<Option<ScanProjection>> {
    if is_filter_chain_over_parquet(plan) {
        let mut predicates = Vec::new();
        let mut current = std::mem::replace(
            plan,
            LogicalPlan::Parquet {
                path: String::new(),
                schema: Schema::empty(),
            },
        );
        while let LogicalPlan::Filter { input, predicate } = current {
            predicates.push(predicate);
            current = *input;
        }
        let LogicalPlan::Parquet { path, mut schema } = current else {
            unreachable!("is_filter_chain_over_parquet guaranteed a Parquet leaf");
        };

        let orig_arrow_schema = crate::schema::to_arrow_schema(&schema);
        super::expr::validate_schema(&orig_arrow_schema)?;

        // Split inner-to-outer predicates on top-level AND into individual conjuncts.
        predicates.reverse();
        let mut all_conjuncts = Vec::new();
        for predicate in predicates {
            split_conjuncts(predicate, &mut all_conjuncts);
        }

        // Validate every conjunct against the full Parquet schema before stripping
        // any logical Filter node(s), matching FilterExec::try_new semantics.
        for conjunct in &all_conjuncts {
            let lowered = super::expr::lower_expr(conjunct, &orig_arrow_schema)?;
            let dt = lowered.data_type(&orig_arrow_schema)?;
            if dt != ArrowDataType::Boolean {
                return Err(super::expr::plan_error(format!(
                    "Expected to get datatype boolean, got: {dt:?}"
                )));
            }
        }

        // Decide per conjunct whether to push it into two-phase Parquet late
        // materialization or keep it as a streaming residual `Filter` above the scan.
        //
        // Pushing a conjunct whose columns do not appear in the scan output
        // (`overlap_weight == 0`) never double-decodes any column, so it is always
        // profitable (including `COUNT(*)` where output is empty).
        //
        // Pushing a conjunct that references an output column causes Phase A to
        // decode that column for filtering and Phase B to decode it again for output.
        // Only pay that double-decode cost when the non-filter payload columns
        // deferred from Phase B outweigh the overlapping filter columns (e.g., wide
        // `SELECT * WHERE url LIKE '%google%'`), and keep the conjunct residual
        // otherwise (e.g., `SELECT url WHERE url != ''`, or the `url != ''` conjunct
        // in a multi-conjunct filter whose integer conjuncts still run in Phase A).
        let target_cols: HashSet<String> = match &required {
            Some(cols) => cols.clone(),
            None => schema.fields.iter().map(|f| f.name.clone()).collect(),
        };
        let mut all_filter_cols = HashSet::new();
        for conjunct in &all_conjuncts {
            collect_expr_columns(conjunct, &mut all_filter_cols);
        }
        let deferred_weight: usize = schema
            .fields
            .iter()
            .filter(|field| {
                target_cols.contains(&field.name) && !all_filter_cols.contains(&field.name)
            })
            .map(|field| column_decode_weight(&field.data_type))
            .sum();

        let mut pushed_filters = Vec::new();
        let mut residual_filters = Vec::new();
        for conjunct in all_conjuncts {
            let mut cols = HashSet::new();
            collect_expr_columns(&conjunct, &mut cols);
            let overlap_weight: usize = schema
                .fields
                .iter()
                .filter(|field| cols.contains(&field.name) && target_cols.contains(&field.name))
                .map(|field| column_decode_weight(&field.data_type))
                .sum();
            if overlap_weight == 0 || deferred_weight > overlap_weight {
                pushed_filters.push(conjunct);
            } else {
                residual_filters.push(conjunct);
            }
        }

        // Sort pushed conjuncts cheapest-first (stable sort preserves original order within ties).
        pushed_filters.sort_by_key(|expr| conjunct_cost(expr, &schema));

        let mut pushed_col_names = HashSet::new();
        for conjunct in &pushed_filters {
            collect_expr_columns(conjunct, &mut pushed_col_names);
        }
        let filter_schema = Schema {
            fields: schema
                .fields
                .iter()
                .filter(|field| pushed_col_names.contains(&field.name))
                .cloned()
                .collect(),
        };

        // Any columns needed by residual filters must remain in the Parquet leaf schema.
        let leaf_required = match required {
            Some(mut cols) => {
                for conjunct in &residual_filters {
                    collect_expr_columns(conjunct, &mut cols);
                }
                Some(cols)
            }
            None => None,
        };

        let columns: Vec<_> = schema
            .fields
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                leaf_required
                    .as_ref()
                    .is_none_or(|names| names.contains(&field.name))
            })
            .map(|(index, _)| index)
            .collect();
        let original_schema = schema.clone();
        schema.fields = columns
            .iter()
            .map(|&index| original_schema.fields[index].clone())
            .collect();

        // Rebuild the Parquet leaf, re-attaching any residual conjuncts as a Filter above it.
        let mut rebuilt = LogicalPlan::Parquet { path, schema };
        if let Some(predicate) = combine_conjuncts_and(residual_filters) {
            rebuilt = LogicalPlan::Filter {
                input: Box::new(rebuilt),
                predicate,
            };
        }
        *plan = rebuilt;

        return Ok(Some(ScanProjection {
            schema: original_schema,
            columns,
            pushed_filters,
            filter_schema,
        }));
    }

    match plan {
        LogicalPlan::Csv { schema, .. } | LogicalPlan::Parquet { schema, .. } => {
            super::expr::validate_schema(&crate::schema::to_arrow_schema(schema))?;
            let columns: Vec<_> = schema
                .fields
                .iter()
                .enumerate()
                .filter(|(_, field)| {
                    required
                        .as_ref()
                        .is_none_or(|names| names.contains(&field.name))
                })
                .map(|(index, _)| index)
                .collect();
            let layout = ScanProjection {
                schema: schema.clone(),
                columns,
                pushed_filters: Vec::new(),
                filter_schema: Schema::empty(),
            };
            schema.fields = layout
                .columns
                .iter()
                .map(|&index| layout.schema.fields[index].clone())
                .collect();
            Ok(Some(layout))
        }
        LogicalPlan::Project { input, exprs } => {
            // Every project expression still executes, even if its output is
            // unused. Resolve aliases by walking back through each projection.
            let mut columns = HashSet::new();
            for expr in exprs {
                collect_expr_columns(expr, &mut columns);
            }
            prune_source(input, Some(columns))
        }
        LogicalPlan::Filter { input, predicate } => {
            if let Some(columns) = &mut required {
                collect_expr_columns(predicate, columns);
            }
            prune_source(input, required)
        }
        LogicalPlan::WithColumn { input, name, expr } => {
            if let Some(columns) = &mut required {
                columns.remove(name);
                collect_expr_columns(expr, columns);
            }
            prune_source(input, required)
        }
        LogicalPlan::Sort { input, exprs } => {
            if let Some(columns) = &mut required {
                for sort in exprs {
                    collect_expr_columns(&sort.expr, columns);
                }
            }
            prune_source(input, required)
        }
        LogicalPlan::Limit { input, .. } => prune_source(input, required),
        // Text and JSON sources are intentionally unchanged for now.
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use quark_plan::{
        DataType, Field, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan, Schema, ShuffleSpec,
        Sink, SourcePartition, col, count, lit, sum,
    };

    use super::*;

    fn test_schema() -> Schema {
        Schema::new([
            Field::new("unused", DataType::Int64, false),
            Field::new("x", DataType::Int64, false),
            Field::new("keep", DataType::Utf8, true),
        ])
        .unwrap()
    }

    fn parquet_source() -> LogicalPlan {
        LogicalPlan::Parquet {
            path: "/data/hits.parquet".into(),
            schema: test_schema(),
        }
    }

    fn partition() -> SourcePartition {
        SourcePartition {
            partition_index: 0,
            source_path: "/data/hits.parquet".into(),
            block_id: "block-0".into(),
            is_last_block: true,
            row_group_index: Some(0),
        }
    }

    #[test]
    fn parquet_scan_write_keeps_all_columns_unless_projected() {
        let mut full = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: parquet_source(),
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        let projection = prepare_scan(&mut full).unwrap().unwrap();
        assert_eq!(projection.columns, vec![0, 1, 2]);
        let PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Parquet { schema, .. },
            ..
        } = &full.kind
        else {
            panic!("expected parquet scan");
        };
        assert_eq!(schema.fields.len(), 3);

        let mut projected = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t1".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Project {
                    input: Box::new(parquet_source()),
                    exprs: vec![col("keep")],
                },
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        let projection = prepare_scan(&mut projected).unwrap().unwrap();
        assert_eq!(projection.columns, vec![2]);
        let PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Project { input, .. },
            ..
        } = &projected.kind
        else {
            panic!("expected projected parquet scan");
        };
        let LogicalPlan::Parquet { schema, .. } = input.as_ref() else {
            panic!("expected parquet leaf");
        };
        assert_eq!(schema.fields.len(), 1);
        assert_eq!(schema.fields[0].name, "keep");
    }

    #[test]
    fn parquet_partial_aggregate_pushes_filter_and_prunes_output_to_agg_columns() {
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(parquet_source()),
                    predicate: col("keep").eq(lit("yes")),
                },
                group_exprs: vec![],
                aggr_exprs: vec![sum(col("x")).alias("total")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        assert_eq!(projection.columns, vec![1]);
        assert_eq!(projection.pushed_filters, vec![col("keep").eq(lit("yes"))]);
        assert_eq!(
            projection
                .filter_schema
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            vec!["keep"]
        );
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Parquet { schema, .. },
            ..
        } = &task.kind
        else {
            panic!("expected stripped parquet leaf directly under partial aggregate");
        };
        let names: Vec<_> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["x"]);
    }

    #[test]
    fn parquet_filtered_count_star_prunes_output_to_zero_columns_and_pushes_filter() {
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(parquet_source()),
                    predicate: col("x").not_eq(0),
                },
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("n")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        assert!(projection.columns.is_empty());
        assert_eq!(projection.pushed_filters, vec![col("x").not_eq(0)]);
        assert_eq!(
            projection
                .filter_schema
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            vec!["x"]
        );
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Parquet { schema, .. },
            ..
        } = &task.kind
        else {
            panic!("expected parquet leaf");
        };
        assert!(schema.fields.is_empty());
    }

    #[test]
    fn parquet_chained_filters_split_and_sort_conjuncts_cheapest_first() {
        use quark_plan::regexp_replace;

        let wide_schema = Schema::new([
            Field::new("url", DataType::Utf8, true),
            Field::new("counter_id", DataType::Int64, false),
            Field::new("event_date", DataType::Utf8, false),
            Field::new("nullable_id", DataType::Int64, true),
            Field::new("payload_1", DataType::Utf8, true),
            Field::new("payload_2", DataType::Utf8, true),
        ])
        .unwrap();
        let pq = LogicalPlan::Parquet {
            path: "/data/hits.parquet".into(),
            schema: wide_schema,
        };
        let p_regex = regexp_replace(col("url"), "a", "b").not_eq("");
        let p_contains = col("url").contains("google");
        let p_str_eq = col("event_date").gt_eq("2013-07-01");
        let p_str_le = col("event_date").lt_eq("2013-07-31");
        let p_int_eq = col("counter_id").eq(62);
        let p_is_not_null = col("nullable_id").is_not_null();

        // Nested Filters with ANDs in deliberately expensive-first order.
        let inner = LogicalPlan::Filter {
            input: Box::new(pq),
            predicate: p_regex
                .clone()
                .and(p_contains.clone())
                .and(p_str_eq.clone()),
        };
        let outer = LogicalPlan::Filter {
            input: Box::new(inner),
            predicate: p_str_le
                .clone()
                .and(p_int_eq.clone())
                .and(p_is_not_null.clone()),
        };
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: outer,
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        // SELECT * keeps all 6 payload columns, while Filter chain is stripped because
        // deferred payload weight (2 Utf8 = 16) exceeds every conjunct's overlap weight (<= 8).
        assert_eq!(projection.columns, vec![0, 1, 2, 3, 4, 5]);
        assert!(matches!(
            task.kind,
            PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Parquet { .. },
                ..
            }
        ));
        assert_eq!(
            projection.pushed_filters,
            vec![
                p_is_not_null,
                p_int_eq,
                p_str_eq,
                p_str_le,
                p_contains,
                p_regex,
            ]
        );
        let filter_cols: Vec<_> = projection
            .filter_schema
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(
            filter_cols,
            vec!["url", "counter_id", "event_date", "nullable_id"]
        );
    }

    #[test]
    fn parquet_filter_above_with_column_is_retained_while_inner_filter_is_pushed() {
        let inner_filter = LogicalPlan::Filter {
            input: Box::new(parquet_source()),
            predicate: col("unused").gt(0),
        };
        let with_col = LogicalPlan::WithColumn {
            input: Box::new(inner_filter),
            name: "doubled".into(),
            expr: col("x") * lit(2),
        };
        let outer_filter = LogicalPlan::Filter {
            input: Box::new(with_col),
            predicate: col("doubled").gt(10),
        };
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: outer_filter,
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("n")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        assert_eq!(projection.pushed_filters, vec![col("unused").gt(0)]);
        assert_eq!(projection.columns, vec![1]);
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Filter { input, .. },
            ..
        } = &task.kind
        else {
            panic!("outer filter above WithColumn must be retained");
        };
        let LogicalPlan::WithColumn { input, .. } = input.as_ref() else {
            panic!("expected WithColumn under outer Filter");
        };
        assert!(
            matches!(input.as_ref(), LogicalPlan::Parquet { .. }),
            "inner Filter directly above Parquet must be stripped"
        );
    }

    #[test]
    fn parquet_invalid_filter_fails_prepare_scan() {
        let mut missing_col = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Filter {
                    input: Box::new(parquet_source()),
                    predicate: col("nope").eq(1),
                },
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        assert!(prepare_scan(&mut missing_col).is_err());

        let mut non_bool = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t1".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Filter {
                    input: Box::new(parquet_source()),
                    predicate: col("x") + lit(1),
                },
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        assert!(prepare_scan(&mut non_bool).is_err());
    }

    #[test]
    fn parquet_count_star_prunes_to_zero_columns() {
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: parquet_source(),
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("n")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        assert!(projection.columns.is_empty());
        assert!(projection.pushed_filters.is_empty());
        assert!(projection.filter_schema.fields.is_empty());
        assert_eq!(projection.schema.fields.len(), 3);
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Parquet { schema, .. },
            ..
        } = &task.kind
        else {
            panic!("expected parquet partial aggregate");
        };
        assert!(schema.fields.is_empty());
    }

    #[test]
    fn parquet_overlapping_utf8_filters_without_heavy_payload_stay_residual() {
        // Q22 shape: filter on {url, search_phrase}, output {url, search_phrase} (0 deferred cols).
        let hits = Schema::new([
            Field::new("counter_id", DataType::Int64, false),
            Field::new("search_phrase", DataType::Utf8, true),
            Field::new("url", DataType::Utf8, true),
        ])
        .unwrap();
        let pq = LogicalPlan::Parquet {
            path: "/data/hits.parquet".into(),
            schema: hits.clone(),
        };
        let mut q22 = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(pq),
                    predicate: col("url")
                        .contains("google")
                        .and(col("search_phrase").not_eq("")),
                },
                group_exprs: vec![col("search_phrase")],
                aggr_exprs: vec![quark_plan::min(col("url")).alias("min_url")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let proj = prepare_scan(&mut q22).unwrap().unwrap();
        assert!(proj.pushed_filters.is_empty());
        assert!(proj.filter_schema.fields.is_empty());
        assert_eq!(proj.columns, vec![1, 2]);
        assert!(matches!(
            q22.kind,
            PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter { .. },
                ..
            }
        ));

        // Q28 shape: filter on Utf8 `url`, output `{counter_id, url}` (only 1 fixed-width deferred).
        let mut q28 = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t1".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/data/hits.parquet".into(),
                        schema: hits,
                    }),
                    predicate: col("url").is_not_null().and(col("url").not_eq("")),
                },
                group_exprs: vec![col("counter_id")],
                aggr_exprs: vec![quark_plan::min(col("url")).alias("min_url")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let proj = prepare_scan(&mut q28).unwrap().unwrap();
        assert!(proj.pushed_filters.is_empty());
        assert!(proj.filter_schema.fields.is_empty());
        assert_eq!(proj.columns, vec![0, 2]);
        assert!(matches!(
            q28.kind,
            PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter { .. },
                ..
            }
        ));
    }

    #[test]
    fn parquet_partial_pushdown_splits_non_overlapping_and_overlapping_conjuncts() {
        // Q37 shape: filter on non-output ints + output Utf8 `url`, group by `url`.
        let hits = Schema::new([
            Field::new("counter_id", DataType::Int64, false),
            Field::new("is_refresh", DataType::Int64, false),
            Field::new("url", DataType::Utf8, true),
        ])
        .unwrap();
        let mut q37 = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Parquet {
                        path: "/data/hits.parquet".into(),
                        schema: hits,
                    }),
                    predicate: col("counter_id")
                        .eq(62)
                        .and(col("is_refresh").eq(0))
                        .and(col("url").is_not_null())
                        .and(col("url").not_eq("")),
                },
                group_exprs: vec![col("url")],
                aggr_exprs: vec![count().alias("page_views")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let proj = prepare_scan(&mut q37).unwrap().unwrap();
        assert_eq!(
            proj.pushed_filters,
            vec![col("counter_id").eq(62), col("is_refresh").eq(0)]
        );
        let filter_cols: Vec<_> = proj
            .filter_schema
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(filter_cols, vec!["counter_id", "is_refresh"]);
        // Only `url` remains in the Parquet leaf schema; `url` predicates stay residual.
        assert_eq!(proj.columns, vec![2]);
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Filter { input, predicate },
            ..
        } = &q37.kind
        else {
            panic!("expected residual Filter above Parquet leaf");
        };
        assert_eq!(
            *predicate,
            col("url").is_not_null().and(col("url").not_eq(""))
        );
        let LogicalPlan::Parquet { schema, .. } = input.as_ref() else {
            panic!("expected Parquet leaf beneath residual Filter");
        };
        let leaf_cols: Vec<_> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(leaf_cols, vec!["url"]);
    }
}
