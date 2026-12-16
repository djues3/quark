use std::collections::{HashMap, HashSet};

use quark_plan::{
    AggregateExpr, BinaryOp, Expr, LogicalPlan, Schema, SortExpr, UnaryOp, aggregate_schema,
    project_schema, validate_predicate, validate_sort_exprs,
};
use sqlparser::ast::{
    self as sql, Expr as SqlExpr, GroupByExpr, LimitClause, OrderByExpr, OrderByKind, OrderBySort,
    Query, Select, SelectItem, SetExpr, Statement, TableFactor, Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::catalog::{Catalog, normalize_remote_path};
use crate::error::{Result, SqlError};
use crate::expr::{
    ColumnResolver, contains_aggregate, is_aggregate_function_name, lower_aggregate_function,
    lower_scalar_expr, object_name_lowercase,
};

/// A validated [`LogicalPlan`] and its output [`Schema`] lowered from SQL.
#[derive(Clone, Debug, PartialEq)]
pub struct PlannedQuery {
    pub plan: LogicalPlan,
    pub schema: Schema,
}

/// Parses a single SQL `SELECT` query and lowers it into a validated [`PlannedQuery`].
pub fn plan_sql(catalog: &Catalog, sql_text: &str) -> Result<PlannedQuery> {
    let mut queries = plan_sql_all(catalog, sql_text)?;
    if queries.len() != 1 {
        return Err(SqlError::Unsupported(
            "multiple SQL statements in a single call are not supported; use plan_sql_all() instead".into(),
        ));
    }
    Ok(queries.pop().expect("checked len == 1"))
}

/// Parses one or more semicolon-separated SQL `SELECT` queries and lowers each
/// into a validated [`PlannedQuery`].
pub fn plan_sql_all(catalog: &Catalog, sql_text: &str) -> Result<Vec<PlannedQuery>> {
    parse_queries(sql_text)?
        .iter()
        .map(|query| {
            if query.explain {
                return Err(SqlError::Unsupported(
                    "EXPLAIN cannot produce a dataset; use SqlSession::execute instead".into(),
                ));
            }
            query.plan(catalog)
        })
        .collect()
}

/// Extracts the referenced table names from SELECT and EXPLAIN SELECT statements.
pub fn extract_table_names(sql_text: &str) -> Result<Vec<String>> {
    parse_queries(sql_text)?
        .iter()
        .map(ParsedQuery::table_name)
        .collect()
}

pub(crate) struct ParsedQuery {
    pub explain: bool,
    query: Box<Query>,
}

impl ParsedQuery {
    pub fn table_name(&self) -> Result<String> {
        let (table_name, _) = extract_single_from(extract_select(&self.query)?)?;
        Ok(table_name)
    }

    pub fn plan(&self, catalog: &Catalog) -> Result<PlannedQuery> {
        plan_query(catalog, &self.query)
    }
}

pub(crate) fn parse_queries(sql_text: &str) -> Result<Vec<ParsedQuery>> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql_text)?;
    if statements.is_empty() {
        return Err(SqlError::InvalidQuery("empty SQL statement".into()));
    }
    statements
        .into_iter()
        .map(|stmt| {
            let (explain, statement) = match stmt {
                Statement::Explain {
                    describe_alias: sql::DescribeAlias::Explain,
                    analyze: false,
                    verbose: false,
                    query_plan: false,
                    estimate: false,
                    format: None,
                    options: None,
                    statement,
                } => (true, *statement),
                Statement::Explain { .. } => {
                    return Err(SqlError::Unsupported(
                        "only plain EXPLAIN SELECT is supported".into(),
                    ));
                }
                other => (false, other),
            };
            match statement {
                Statement::Query(query) => Ok(ParsedQuery { explain, query }),
                other => Err(SqlError::Unsupported(format!(
                    "expected SELECT or EXPLAIN SELECT, got `{other}`"
                ))),
            }
        })
        .collect()
}

fn extract_select(query: &Query) -> Result<&Select> {
    if query.with.is_some() {
        return Err(SqlError::Unsupported(
            "CTEs (WITH ...) are not supported".into(),
        ));
    }
    if query.fetch.is_some() || !query.locks.is_empty() {
        return Err(SqlError::Unsupported(
            "FETCH / locking clauses are not supported".into(),
        ));
    }
    match query.body.as_ref() {
        SetExpr::Select(select) => Ok(select),
        other => Err(SqlError::Unsupported(format!(
            "set operations / non-SELECT query body `{other}`"
        ))),
    }
}

fn extract_single_from(select: &Select) -> Result<(String, Option<String>)> {
    if select.from.len() != 1 {
        return Err(SqlError::Unsupported(format!(
            "expected exactly 1 table in FROM clause, got {}",
            select.from.len()
        )));
    }
    let table_with_joins = &select.from[0];
    if !table_with_joins.joins.is_empty() {
        return Err(SqlError::Unsupported("JOIN is not supported".into()));
    }
    match &table_with_joins.relation {
        TableFactor::Table { name, alias, .. } => {
            if name.0.len() != 1 {
                return Err(SqlError::Unsupported(format!(
                    "multi-part table name `{name}`"
                )));
            }
            let table_name = name.0[0]
                .as_ident()
                .ok_or_else(|| SqlError::Unsupported(format!("non-identifier table `{name}`")))?
                .value
                .clone();
            let alias_name = alias.as_ref().map(|a| a.name.value.clone());
            Ok((table_name, alias_name))
        }
        other => Err(SqlError::Unsupported(format!(
            "table factor `{other}` is not supported"
        ))),
    }
}

fn plan_query(catalog: &Catalog, query: &Query) -> Result<PlannedQuery> {
    let select = extract_select(query)?;
    if select.distinct.is_some() {
        return Err(SqlError::Unsupported(
            "SELECT DISTINCT is not supported".into(),
        ));
    }
    if select.top.is_some() || select.into.is_some() || select.qualify.is_some() {
        return Err(SqlError::Unsupported(
            "TOP / INTO / QUALIFY clauses are not supported".into(),
        ));
    }

    let (table_name, table_alias) = extract_single_from(select)?;
    let source = catalog
        .get(&table_name)
        .or_else(|| catalog.get(&normalize_remote_path(&table_name)))
        .ok_or_else(|| SqlError::UnknownTable(table_name.clone()))?;

    let mut qualifiers = vec![table_name.to_ascii_lowercase()];
    if let Some(alias) = table_alias {
        qualifiers.push(alias.to_ascii_lowercase());
    }

    let (mut plan, input_schema) = source.to_logical_plan();
    let resolver = ColumnResolver {
        schema: &input_schema,
        qualifiers: &qualifiers,
    };

    // 1. WHERE
    if let Some(selection) = &select.selection {
        let predicate = lower_scalar_expr(selection, &resolver)?;
        validate_predicate(&input_schema, &predicate)?;
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }

    let order_by_exprs = extract_order_by(query)?;
    let limit_offset = extract_limit_offset(query)?;

    let has_group_by = match &select.group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(exprs, _) => !exprs.is_empty(),
    };
    let has_having = select.having.is_some();
    let has_select_agg = select.projection.iter().any(|item| match item {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
            contains_aggregate(e)
        }
        _ => false,
    });
    let has_order_agg = order_by_exprs.iter().any(|o| contains_aggregate(&o.expr));

    if has_group_by || has_having || has_select_agg || has_order_agg {
        plan_aggregate_query(
            plan,
            &input_schema,
            &resolver,
            select,
            order_by_exprs,
            limit_offset,
        )
    } else {
        plan_scan_query(
            plan,
            &input_schema,
            &resolver,
            select,
            order_by_exprs,
            limit_offset,
        )
    }
}

#[derive(Clone, Debug)]
struct SelectSpec {
    sql_expr: SqlExpr,
    explicit_alias: Option<String>,
    output_name: String,
}

fn expand_select_items(
    projection: &[SelectItem],
    input_schema: &Schema,
    resolver: &ColumnResolver<'_>,
) -> Result<(Vec<SelectSpec>, bool)> {
    if projection.is_empty() {
        return Err(SqlError::InvalidQuery("SELECT list cannot be empty".into()));
    }
    let is_plain_star = projection.len() == 1
        && matches!(
            &projection[0],
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        );

    let mut used_names = HashSet::new();
    let mut specs = Vec::new();
    for item in projection {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                for field in input_schema.fields() {
                    let name = uniquify_name(&field.name, &mut used_names);
                    specs.push(SelectSpec {
                        sql_expr: SqlExpr::Identifier(sql::Ident::new(field.name.clone())),
                        explicit_alias: None,
                        output_name: name,
                    });
                }
            }
            SelectItem::UnnamedExpr(expr) => {
                let raw_name = default_output_name(expr, resolver);
                let name = uniquify_name(&raw_name, &mut used_names);
                specs.push(SelectSpec {
                    sql_expr: expr.clone(),
                    explicit_alias: None,
                    output_name: name,
                });
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let name = alias.value.clone();
                if !used_names.insert(name.clone()) {
                    return Err(SqlError::InvalidQuery(format!(
                        "duplicate output column `{name}`"
                    )));
                }
                specs.push(SelectSpec {
                    sql_expr: expr.clone(),
                    explicit_alias: Some(name.clone()),
                    output_name: name,
                });
            }
            SelectItem::ExprWithAliases { .. } => {
                return Err(SqlError::Unsupported(
                    "multi-alias SELECT items are not supported".into(),
                ));
            }
        }
    }
    Ok((specs, is_plain_star))
}

fn default_output_name(expr: &SqlExpr, resolver: &ColumnResolver<'_>) -> String {
    match expr {
        SqlExpr::Identifier(ident) => resolver
            .resolve_ident(&ident.value)
            .unwrap_or_else(|_| ident.value.clone()),
        SqlExpr::CompoundIdentifier(idents) => resolver
            .resolve_compound_ident(idents)
            .unwrap_or_else(|_| idents.last().map(|i| i.value.clone()).unwrap_or_default()),
        SqlExpr::Function(func) => {
            if let Ok(name) = object_name_lowercase(&func.name)
                && name == "count"
                && let sql::FunctionArguments::List(list) = &func.args
                && list.args.len() == 1
                && matches!(
                    list.args[0],
                    sql::FunctionArg::Unnamed(sql::FunctionArgExpr::Wildcard)
                )
                && func.filter.is_none()
            {
                return "count".to_string();
            }
            expr.to_string()
        }
        other => other.to_string(),
    }
}

fn uniquify_name(base: &str, used: &mut HashSet<String>) -> String {
    if used.insert(base.to_string()) {
        return base.to_string();
    }
    let mut suffix = 1usize;
    loop {
        let candidate = format!("{base}_{suffix}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        suffix += 1;
    }
}

fn plan_scan_query(
    mut plan: LogicalPlan,
    input_schema: &Schema,
    resolver: &ColumnResolver<'_>,
    select: &Select,
    order_by_exprs: &[OrderByExpr],
    limit_offset: Option<(usize, usize)>,
) -> Result<PlannedQuery> {
    let (specs, is_plain_star) = expand_select_items(&select.projection, input_schema, resolver)?;

    let mut select_exprs = Vec::with_capacity(specs.len());
    let mut alias_to_expr: HashMap<String, Expr> = HashMap::new();
    let mut select_output_names: Vec<String> = Vec::with_capacity(specs.len());

    for spec in &specs {
        let lowered = lower_scalar_expr(&spec.sql_expr, resolver)?;
        if let Some(alias) = &spec.explicit_alias {
            alias_to_expr.insert(alias.to_ascii_lowercase(), lowered.clone());
        }
        select_output_names.push(spec.output_name.clone());
        select_exprs.push(attach_output_name(lowered, &spec.output_name));
    }

    if order_by_exprs.is_empty() {
        let schema = if is_plain_star {
            input_schema.clone()
        } else {
            let schema = project_schema(input_schema, &select_exprs)?;
            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs: select_exprs,
            };
            schema
        };
        if let Some((limit, offset)) = limit_offset {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit,
                offset,
            };
        }
        return Ok(PlannedQuery { plan, schema });
    }

    // With ORDER BY:
    // If SELECT is `*`, sort directly against `input_schema`.
    if is_plain_star {
        let sort_exprs = lower_scan_sort_exprs(
            order_by_exprs,
            input_schema,
            resolver,
            &specs,
            &alias_to_expr,
        )?;
        validate_sort_exprs(input_schema, &sort_exprs)?;
        plan = LogicalPlan::Sort {
            input: Box::new(plan),
            exprs: sort_exprs,
        };
        if let Some((limit, offset)) = limit_offset {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit,
                offset,
            };
        }
        return Ok(PlannedQuery {
            plan,
            schema: input_schema.clone(),
        });
    }

    // Check if every ORDER BY expression can be evaluated directly on the projected
    // SELECT schema; if not (e.g. ClickBench Q25/Q27 `SELECT SearchPhrase ORDER BY EventTime LIMIT 10`),
    // project the union of SELECT + sort columns before Sort+Limit, then apply a post-Limit Project.
    let projected_schema = project_schema(input_schema, &select_exprs)?;
    let projected_resolver = ColumnResolver {
        schema: &projected_schema,
        qualifiers: resolver.qualifiers,
    };

    if let Ok(sort_exprs) = lower_scan_sort_exprs_post_project(
        order_by_exprs,
        &projected_schema,
        &projected_resolver,
        &select_output_names,
    ) {
        validate_sort_exprs(&projected_schema, &sort_exprs)?;
        plan = LogicalPlan::Project {
            input: Box::new(plan),
            exprs: select_exprs,
        };
        plan = LogicalPlan::Sort {
            input: Box::new(plan),
            exprs: sort_exprs,
        };
        if let Some((limit, offset)) = limit_offset {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit,
                offset,
            };
        }
        return Ok(PlannedQuery {
            plan,
            schema: projected_schema,
        });
    }

    // ORDER BY needs columns not in SELECT: keep SELECT columns plus any referenced
    // extra sort columns in a pre-sort projection, then strip extra columns after Limit.
    let raw_sort_exprs = lower_scan_sort_exprs(
        order_by_exprs,
        input_schema,
        resolver,
        &specs,
        &alias_to_expr,
    )?;
    let mut pre_exprs = select_exprs.clone();
    let mut pre_names: HashSet<String> = select_output_names.iter().cloned().collect();
    let mut final_sort_exprs = Vec::with_capacity(raw_sort_exprs.len());

    for (idx, sort_expr) in raw_sort_exprs.into_iter().enumerate() {
        let sort_col_name = if let Some(existing_idx) = select_exprs
            .iter()
            .position(|e| strip_alias(e) == strip_alias(&sort_expr.expr))
        {
            select_output_names[existing_idx].clone()
        } else {
            let base = match &sort_expr.expr {
                Expr::Column(name) => name.clone(),
                _ => format!("__sort_{idx}"),
            };
            let name = uniquify_name(&base, &mut pre_names);
            pre_exprs.push(attach_output_name(sort_expr.expr, &name));
            name
        };
        final_sort_exprs.push(SortExpr {
            expr: Expr::Column(sort_col_name),
            ascending: sort_expr.ascending,
            nulls_first: sort_expr.nulls_first,
        });
    }

    let pre_schema = project_schema(input_schema, &pre_exprs)?;
    validate_sort_exprs(&pre_schema, &final_sort_exprs)?;
    plan = LogicalPlan::Project {
        input: Box::new(plan),
        exprs: pre_exprs,
    };
    plan = LogicalPlan::Sort {
        input: Box::new(plan),
        exprs: final_sort_exprs,
    };
    if let Some((limit, offset)) = limit_offset {
        plan = LogicalPlan::Limit {
            input: Box::new(plan),
            limit,
            offset,
        };
    }
    let post_exprs: Vec<Expr> = select_output_names.into_iter().map(Expr::Column).collect();
    let final_schema = project_schema(&pre_schema, &post_exprs)?;
    plan = LogicalPlan::Project {
        input: Box::new(plan),
        exprs: post_exprs,
    };

    Ok(PlannedQuery {
        plan,
        schema: final_schema,
    })
}

fn lower_scan_sort_exprs(
    order_by_exprs: &[OrderByExpr],
    input_schema: &Schema,
    resolver: &ColumnResolver<'_>,
    specs: &[SelectSpec],
    alias_to_expr: &HashMap<String, Expr>,
) -> Result<Vec<SortExpr>> {
    let mut out = Vec::with_capacity(order_by_exprs.len());
    for item in order_by_exprs {
        let expr = if let Some(ord) = extract_positive_ordinal(&item.expr) {
            let spec = specs.get(ord - 1).ok_or_else(|| {
                SqlError::InvalidQuery(format!(
                    "ORDER BY position {ord} is out of range (SELECT has {} item(s))",
                    specs.len()
                ))
            })?;
            lower_scalar_expr(&spec.sql_expr, resolver)?
        } else if let SqlExpr::Identifier(ident) = &item.expr
            && let Some(aliased) = alias_to_expr.get(&ident.value.to_ascii_lowercase())
        {
            aliased.clone()
        } else {
            lower_scalar_expr(&item.expr, resolver)?
        };
        let _ = quark_plan::infer_expr_type(input_schema, &expr)?;
        out.push(make_sort_expr(expr, item)?);
    }
    Ok(out)
}

fn lower_scan_sort_exprs_post_project(
    order_by_exprs: &[OrderByExpr],
    projected_schema: &Schema,
    projected_resolver: &ColumnResolver<'_>,
    select_output_names: &[String],
) -> Result<Vec<SortExpr>> {
    let mut out = Vec::with_capacity(order_by_exprs.len());
    for item in order_by_exprs {
        let expr = if let Some(ord) = extract_positive_ordinal(&item.expr) {
            let name = select_output_names.get(ord - 1).ok_or_else(|| {
                SqlError::InvalidQuery(format!(
                    "ORDER BY position {ord} is out of range (SELECT has {} item(s))",
                    select_output_names.len()
                ))
            })?;
            Expr::Column(name.clone())
        } else {
            lower_scalar_expr(&item.expr, projected_resolver)?
        };
        let _ = quark_plan::infer_expr_type(projected_schema, &expr)?;
        out.push(make_sort_expr(expr, item)?);
    }
    Ok(out)
}

fn plan_aggregate_query(
    mut plan: LogicalPlan,
    input_schema: &Schema,
    resolver: &ColumnResolver<'_>,
    select: &Select,
    order_by_exprs: &[OrderByExpr],
    limit_offset: Option<(usize, usize)>,
) -> Result<PlannedQuery> {
    let (specs, _) = expand_select_items(&select.projection, input_schema, resolver)?;

    let mut alias_to_spec_idx: HashMap<String, usize> = HashMap::new();
    for (idx, spec) in specs.iter().enumerate() {
        if let Some(alias) = &spec.explicit_alias {
            alias_to_spec_idx.insert(alias.to_ascii_lowercase(), idx);
        }
    }

    // 1. Resolve GROUP BY expressions.
    let mut group_exprs: Vec<Expr> = Vec::new();
    let mut group_output_names: Vec<String> = Vec::new();
    let mut group_canonical_exprs: Vec<Expr> = Vec::new();
    let mut used_agg_names: HashSet<String> = HashSet::new();

    match &select.group_by {
        GroupByExpr::All(_) => {
            for spec in &specs {
                if !contains_aggregate(&spec.sql_expr) {
                    let lowered = lower_scalar_expr(&spec.sql_expr, resolver)?;
                    register_group_expr(
                        lowered,
                        Some(spec.output_name.clone()),
                        &mut group_exprs,
                        &mut group_output_names,
                        &mut group_canonical_exprs,
                        &mut used_agg_names,
                    );
                }
            }
        }
        GroupByExpr::Expressions(exprs, _) => {
            for g_expr in exprs {
                if let Some(ord) = extract_positive_ordinal(g_expr) {
                    let spec = specs.get(ord - 1).ok_or_else(|| {
                        SqlError::InvalidQuery(format!(
                            "GROUP BY position {ord} is out of range (SELECT has {} item(s))",
                            specs.len()
                        ))
                    })?;
                    if contains_aggregate(&spec.sql_expr) {
                        return Err(SqlError::InvalidQuery(format!(
                            "GROUP BY position {ord} cannot reference an aggregate expression"
                        )));
                    }
                    let lowered = lower_scalar_expr(&spec.sql_expr, resolver)?;
                    register_group_expr(
                        lowered,
                        Some(spec.output_name.clone()),
                        &mut group_exprs,
                        &mut group_output_names,
                        &mut group_canonical_exprs,
                        &mut used_agg_names,
                    );
                } else if let SqlExpr::Identifier(ident) = g_expr
                    && let Some(&spec_idx) =
                        alias_to_spec_idx.get(&ident.value.to_ascii_lowercase())
                {
                    let spec = &specs[spec_idx];
                    if contains_aggregate(&spec.sql_expr) {
                        return Err(SqlError::InvalidQuery(format!(
                            "GROUP BY alias `{}` cannot reference an aggregate expression",
                            ident.value
                        )));
                    }
                    let lowered = lower_scalar_expr(&spec.sql_expr, resolver)?;
                    register_group_expr(
                        lowered,
                        Some(spec.output_name.clone()),
                        &mut group_exprs,
                        &mut group_output_names,
                        &mut group_canonical_exprs,
                        &mut used_agg_names,
                    );
                } else {
                    let lowered = lower_scalar_expr(g_expr, resolver)?;
                    // Prefer a matching SELECT item's output alias if one exists.
                    let matched_name = specs.iter().find_map(|spec| {
                        if !contains_aggregate(&spec.sql_expr)
                            && let Ok(sel_expr) = lower_scalar_expr(&spec.sql_expr, resolver)
                            && strip_alias(&sel_expr) == strip_alias(&lowered)
                        {
                            Some(spec.output_name.clone())
                        } else {
                            None
                        }
                    });
                    register_group_expr(
                        lowered,
                        matched_name,
                        &mut group_exprs,
                        &mut group_output_names,
                        &mut group_canonical_exprs,
                        &mut used_agg_names,
                    );
                }
            }
        }
    }

    // 2. Collect aggregate expressions from SELECT, and map each SELECT item to its post-agg expr.
    let mut aggr_exprs: Vec<AggregateExpr> = Vec::new();
    let mut aggr_canonical: Vec<AggregateExpr> = Vec::new();
    let mut aggr_output_names: Vec<String> = Vec::new();

    let mut select_post_exprs: Vec<Expr> = Vec::with_capacity(specs.len());
    let mut alias_to_agg_col: HashMap<String, String> = HashMap::new();

    for spec in &specs {
        if let SqlExpr::Function(func) = &spec.sql_expr
            && object_name_lowercase(&func.name).is_ok_and(|name| is_aggregate_function_name(&name))
        {
            let lowered = lower_aggregate_function(func, resolver)?;
            let out_name = register_aggregate(
                lowered,
                Some(spec.output_name.clone()),
                &mut aggr_exprs,
                &mut aggr_canonical,
                &mut aggr_output_names,
                &mut used_agg_names,
            );
            if let Some(alias) = &spec.explicit_alias {
                alias_to_agg_col.insert(alias.to_ascii_lowercase(), out_name.clone());
            }
            select_post_exprs.push(attach_output_name(
                Expr::Column(out_name),
                &spec.output_name,
            ));
        } else if !contains_aggregate(&spec.sql_expr) {
            let lowered = lower_scalar_expr(&spec.sql_expr, resolver)?;
            let stripped = strip_alias(&lowered);
            if let Some(pos) = group_canonical_exprs.iter().position(|e| e == stripped) {
                let col_name = group_output_names[pos].clone();
                if let Some(alias) = &spec.explicit_alias {
                    alias_to_agg_col.insert(alias.to_ascii_lowercase(), col_name.clone());
                }
                select_post_exprs.push(attach_output_name(
                    Expr::Column(col_name),
                    &spec.output_name,
                ));
            } else if is_constant_expr(stripped) {
                // Constant expression in an aggregate SELECT (e.g. `SELECT 1 AS const_1, URL, COUNT(*)`):
                // include it as a constant group key so it is preserved without needing post-project.
                let col_name = register_group_expr(
                    lowered,
                    Some(spec.output_name.clone()),
                    &mut group_exprs,
                    &mut group_output_names,
                    &mut group_canonical_exprs,
                    &mut used_agg_names,
                );
                if let Some(alias) = &spec.explicit_alias {
                    alias_to_agg_col.insert(alias.to_ascii_lowercase(), col_name.clone());
                }
                select_post_exprs.push(attach_output_name(
                    Expr::Column(col_name),
                    &spec.output_name,
                ));
            } else {
                return Err(SqlError::InvalidQuery(format!(
                    "SELECT expression `{}` must appear in GROUP BY or be used in an aggregate function",
                    spec.sql_expr
                )));
            }
        } else {
            return Err(SqlError::Unsupported(format!(
                "compound expression containing an aggregate (`{}`) is not yet supported in SELECT",
                spec.sql_expr
            )));
        }
    }

    // Build rewrite context for HAVING and ORDER BY.
    let mut agg_ctx = PostAggRewriteCtx {
        input_resolver: resolver,
        group_canonical_exprs: &group_canonical_exprs,
        group_output_names: &group_output_names,
        aggr_exprs: &mut aggr_exprs,
        aggr_canonical: &mut aggr_canonical,
        aggr_output_names: &mut aggr_output_names,
        used_agg_names: &mut used_agg_names,
        alias_to_agg_col: &alias_to_agg_col,
    };

    // 3. Lower HAVING (may register additional hidden aggregates).
    let having_expr = select
        .having
        .as_ref()
        .map(|h| agg_ctx.rewrite_expr(h))
        .transpose()?;

    // 4. Lower ORDER BY (may reference ordinals, aliases, group cols, or aggregates).
    let mut sort_exprs = Vec::with_capacity(order_by_exprs.len());
    for item in order_by_exprs {
        let expr = if let Some(ord) = extract_positive_ordinal(&item.expr) {
            let post = select_post_exprs.get(ord - 1).ok_or_else(|| {
                SqlError::InvalidQuery(format!(
                    "ORDER BY position {ord} is out of range (SELECT has {} item(s))",
                    select_post_exprs.len()
                ))
            })?;
            strip_alias(post).clone()
        } else {
            agg_ctx.rewrite_expr(&item.expr)?
        };
        sort_exprs.push(make_sort_expr(expr, item)?);
    }

    // 5. Build Aggregate -> [Filter (HAVING)] -> [Sort] -> [Limit] -> [post Project].
    let agg_schema = aggregate_schema(input_schema, &group_exprs, &aggr_exprs)?;
    plan = LogicalPlan::Aggregate {
        input: Box::new(plan),
        group_exprs,
        aggr_exprs,
    };

    if let Some(having) = having_expr {
        validate_predicate(&agg_schema, &having)?;
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate: having,
        };
    }

    if !sort_exprs.is_empty() {
        validate_sort_exprs(&agg_schema, &sort_exprs)?;
        plan = LogicalPlan::Sort {
            input: Box::new(plan),
            exprs: sort_exprs,
        };
    }

    if let Some((limit, offset)) = limit_offset {
        plan = LogicalPlan::Limit {
            input: Box::new(plan),
            limit,
            offset,
        };
    }

    // Check whether agg_schema already matches SELECT's exact output columns & order.
    let matches_agg_schema = agg_schema.fields().len() == select_post_exprs.len()
        && agg_schema
            .fields()
            .iter()
            .zip(&select_post_exprs)
            .all(|(field, expr)| matches!(expr, Expr::Column(name) if name == &field.name));

    if matches_agg_schema {
        Ok(PlannedQuery {
            plan,
            schema: agg_schema,
        })
    } else {
        let final_schema = project_schema(&agg_schema, &select_post_exprs)?;
        plan = LogicalPlan::Project {
            input: Box::new(plan),
            exprs: select_post_exprs,
        };
        Ok(PlannedQuery {
            plan,
            schema: final_schema,
        })
    }
}

struct PostAggRewriteCtx<'a> {
    input_resolver: &'a ColumnResolver<'a>,
    group_canonical_exprs: &'a [Expr],
    group_output_names: &'a [String],
    aggr_exprs: &'a mut Vec<AggregateExpr>,
    aggr_canonical: &'a mut Vec<AggregateExpr>,
    aggr_output_names: &'a mut Vec<String>,
    used_agg_names: &'a mut HashSet<String>,
    alias_to_agg_col: &'a HashMap<String, String>,
}

impl PostAggRewriteCtx<'_> {
    fn rewrite_expr(&mut self, expr: &SqlExpr) -> Result<Expr> {
        // 1. Direct aggregate function call -> resolve or append to aggr_exprs.
        if let SqlExpr::Function(func) = expr
            && object_name_lowercase(&func.name).is_ok_and(|name| is_aggregate_function_name(&name))
        {
            let lowered = lower_aggregate_function(func, self.input_resolver)?;
            let col_name = register_aggregate(
                lowered,
                None,
                self.aggr_exprs,
                self.aggr_canonical,
                self.aggr_output_names,
                self.used_agg_names,
            );
            return Ok(Expr::Column(col_name));
        }

        // 2. Explicit SELECT alias (e.g. `ORDER BY page_views DESC`, `HAVING c > 100000`).
        if let SqlExpr::Identifier(ident) = expr
            && let Some(col_name) = self.alias_to_agg_col.get(&ident.value.to_ascii_lowercase())
        {
            return Ok(Expr::Column(col_name.clone()));
        }

        // 3. Exact match to a GROUP BY expression.
        if !contains_aggregate(expr)
            && let Ok(lowered) = lower_scalar_expr(expr, self.input_resolver)
            && let Some(pos) = self
                .group_canonical_exprs
                .iter()
                .position(|g| g == strip_alias(&lowered))
        {
            return Ok(Expr::Column(self.group_output_names[pos].clone()));
        }

        // 4. Recurse into composite expressions (e.g. `COUNT(*) > 100000`, `a AND b`).
        match expr {
            SqlExpr::Nested(inner) => self.rewrite_expr(inner),
            SqlExpr::UnaryOp { op, expr: inner } => match op {
                sql::UnaryOperator::Not => Ok(Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(self.rewrite_expr(inner)?),
                }),
                sql::UnaryOperator::Plus => self.rewrite_expr(inner),
                sql::UnaryOperator::Minus => {
                    if let SqlExpr::Value(val) = inner.as_ref()
                        && let Value::Number(raw, _) = &val.value
                    {
                        let neg = format!("-{raw}");
                        if let Ok(i) = neg.parse::<i64>() {
                            return Ok(Expr::Literal(quark_plan::Literal::Int64(i)));
                        }
                        if let Ok(f) = neg.parse::<f64>() {
                            return Ok(Expr::Literal(quark_plan::Literal::Float64(f)));
                        }
                    }
                    Ok(Expr::Binary {
                        op: BinaryOp::Subtract,
                        left: Box::new(Expr::Literal(quark_plan::Literal::Int64(0))),
                        right: Box::new(self.rewrite_expr(inner)?),
                    })
                }
                other => Err(SqlError::Unsupported(format!("unary operator `{other}`"))),
            },
            SqlExpr::IsNull(inner) => Ok(Expr::Unary {
                op: UnaryOp::IsNull,
                expr: Box::new(self.rewrite_expr(inner)?),
            }),
            SqlExpr::IsNotNull(inner) => Ok(Expr::Unary {
                op: UnaryOp::IsNotNull,
                expr: Box::new(self.rewrite_expr(inner)?),
            }),
            SqlExpr::BinaryOp { left, op, right } => {
                let quark_op = match op {
                    sql::BinaryOperator::Eq => BinaryOp::Eq,
                    sql::BinaryOperator::NotEq => BinaryOp::NotEq,
                    sql::BinaryOperator::Gt => BinaryOp::Gt,
                    sql::BinaryOperator::GtEq => BinaryOp::GtEq,
                    sql::BinaryOperator::Lt => BinaryOp::Lt,
                    sql::BinaryOperator::LtEq => BinaryOp::LtEq,
                    sql::BinaryOperator::And => BinaryOp::And,
                    sql::BinaryOperator::Or => BinaryOp::Or,
                    sql::BinaryOperator::Plus => BinaryOp::Add,
                    sql::BinaryOperator::Minus => BinaryOp::Subtract,
                    sql::BinaryOperator::Multiply => BinaryOp::Multiply,
                    sql::BinaryOperator::Divide => BinaryOp::Divide,
                    other => {
                        return Err(SqlError::Unsupported(format!(
                            "binary operator `{other}` in HAVING/ORDER BY"
                        )));
                    }
                };
                Ok(Expr::Binary {
                    op: quark_op,
                    left: Box::new(self.rewrite_expr(left)?),
                    right: Box::new(self.rewrite_expr(right)?),
                })
            }
            SqlExpr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let e = self.rewrite_expr(inner)?;
                let lo = self.rewrite_expr(low)?;
                let hi = self.rewrite_expr(high)?;
                if *negated {
                    Ok(e.clone().lt(lo).or(e.gt(hi)))
                } else {
                    Ok(e.clone().gt_eq(lo).and(e.lt_eq(hi)))
                }
            }
            SqlExpr::Value(_) => lower_scalar_expr(expr, self.input_resolver),
            SqlExpr::Cast {
                expr: inner,
                data_type,
                ..
            } => Ok(Expr::Cast {
                expr: Box::new(self.rewrite_expr(inner)?),
                data_type: crate::expr::map_sql_data_type(data_type)?,
            }),
            SqlExpr::Function(func) => {
                let name = object_name_lowercase(&func.name)?;
                let sql::FunctionArguments::List(arg_list) = &func.args else {
                    return Err(SqlError::Unsupported(format!(
                        "unsupported function arguments in `{func}`"
                    )));
                };
                let args: Vec<&SqlExpr> = arg_list
                    .args
                    .iter()
                    .map(|arg| match arg {
                        sql::FunctionArg::Unnamed(sql::FunctionArgExpr::Expr(e)) => Ok(e),
                        other => Err(SqlError::Unsupported(format!(
                            "unsupported argument `{other}` for {name}"
                        ))),
                    })
                    .collect::<Result<_>>()?;
                match (name.as_str(), args.as_slice()) {
                    ("date_trunc", [unit_arg, ts_arg]) => {
                        let unit = crate::expr::parse_date_part_unit(
                            &crate::expr::extract_string_literal(unit_arg)?,
                        )?;
                        Ok(Expr::ScalarFunction {
                            func: quark_plan::ScalarFunction::DateTrunc(unit),
                            args: vec![self.rewrite_expr(ts_arg)?],
                        })
                    }
                    ("date_part", [unit_arg, ts_arg]) => {
                        let unit = crate::expr::parse_date_part_unit(
                            &crate::expr::extract_string_literal(unit_arg)?,
                        )?;
                        Ok(Expr::ScalarFunction {
                            func: quark_plan::ScalarFunction::DatePart(unit),
                            args: vec![self.rewrite_expr(ts_arg)?],
                        })
                    }
                    ("octet_length" | "strlen", [arg]) => Ok(Expr::ScalarFunction {
                        func: quark_plan::ScalarFunction::OctetLength,
                        args: vec![self.rewrite_expr(arg)?],
                    }),
                    ("to_timestamp" | "to_timestamp_seconds", [arg]) => Ok(Expr::ScalarFunction {
                        func: quark_plan::ScalarFunction::ToTimestampSeconds,
                        args: vec![self.rewrite_expr(arg)?],
                    }),
                    _ => Err(SqlError::InvalidQuery(format!(
                        "function `{func}` in HAVING/ORDER BY is not supported"
                    ))),
                }
            }
            other => Err(SqlError::InvalidQuery(format!(
                "expression `{other}` in HAVING/ORDER BY must reference a GROUP BY key or aggregate"
            ))),
        }
    }
}

fn register_group_expr(
    raw_expr: Expr,
    preferred_name: Option<String>,
    group_exprs: &mut Vec<Expr>,
    group_output_names: &mut Vec<String>,
    group_canonical_exprs: &mut Vec<Expr>,
    used_agg_names: &mut HashSet<String>,
) -> String {
    let stripped = strip_alias(&raw_expr).clone();
    if let Some(pos) = group_canonical_exprs.iter().position(|e| e == &stripped) {
        return group_output_names[pos].clone();
    }
    let base = preferred_name.unwrap_or_else(|| match &stripped {
        Expr::Column(name) => name.clone(),
        _ => format!("__group_{}", group_exprs.len()),
    });
    let name = uniquify_name(&base, used_agg_names);
    group_exprs.push(attach_output_name(stripped.clone(), &name));
    group_output_names.push(name.clone());
    group_canonical_exprs.push(stripped);
    name
}

fn register_aggregate(
    mut aggr: AggregateExpr,
    preferred_name: Option<String>,
    aggr_exprs: &mut Vec<AggregateExpr>,
    aggr_canonical: &mut Vec<AggregateExpr>,
    aggr_output_names: &mut Vec<String>,
    used_agg_names: &mut HashSet<String>,
) -> String {
    aggr.alias = None;
    if let Some(pos) = aggr_canonical.iter().position(|existing| existing == &aggr) {
        return aggr_output_names[pos].clone();
    }
    let base = preferred_name.unwrap_or_else(|| format!("__aggr_{}", aggr_exprs.len()));
    let name = uniquify_name(&base, used_agg_names);
    let mut with_alias = aggr.clone();
    with_alias.alias = Some(name.clone());
    aggr_exprs.push(with_alias);
    aggr_canonical.push(aggr);
    aggr_output_names.push(name.clone());
    name
}

fn extract_order_by(query: &Query) -> Result<&[OrderByExpr]> {
    let Some(order_by) = &query.order_by else {
        return Ok(&[]);
    };
    if order_by.interpolate.is_some() {
        return Err(SqlError::Unsupported(
            "ORDER BY INTERPOLATE is not supported".into(),
        ));
    }
    match &order_by.kind {
        OrderByKind::Expressions(exprs) => Ok(exprs.as_slice()),
        OrderByKind::All(_) => Err(SqlError::Unsupported(
            "ORDER BY ALL is not supported".into(),
        )),
    }
}

fn extract_limit_offset(query: &Query) -> Result<Option<(usize, usize)>> {
    let Some(limit_clause) = &query.limit_clause else {
        return Ok(None);
    };
    match limit_clause {
        LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if !limit_by.is_empty() {
                return Err(SqlError::Unsupported("LIMIT BY is not supported".into()));
            }
            let offset_val = match offset {
                Some(off) => extract_non_negative_usize(&off.value, "OFFSET")?,
                None => 0,
            };
            match limit {
                Some(lim) => {
                    let limit_val = extract_non_negative_usize(lim, "LIMIT")?;
                    Ok(Some((limit_val, offset_val)))
                }
                None if offset.is_some() => Err(SqlError::Unsupported(
                    "OFFSET without LIMIT is not supported".into(),
                )),
                None => Ok(None),
            }
        }
        LimitClause::OffsetCommaLimit { offset, limit } => {
            let offset_val = extract_non_negative_usize(offset, "OFFSET")?;
            let limit_val = extract_non_negative_usize(limit, "LIMIT")?;
            Ok(Some((limit_val, offset_val)))
        }
    }
}

fn extract_non_negative_usize(expr: &SqlExpr, clause: &str) -> Result<usize> {
    match expr {
        SqlExpr::Value(val) => match &val.value {
            Value::Number(raw, _) => raw.parse::<usize>().map_err(|_| {
                SqlError::InvalidQuery(format!(
                    "{clause} expects a non-negative integer, got `{raw}`"
                ))
            }),
            other => Err(SqlError::InvalidQuery(format!(
                "{clause} expects a non-negative integer, got `{other}`"
            ))),
        },
        other => Err(SqlError::InvalidQuery(format!(
            "{clause} expects a non-negative integer literal, got `{other}`"
        ))),
    }
}

fn extract_positive_ordinal(expr: &SqlExpr) -> Option<usize> {
    if let SqlExpr::Value(val) = expr
        && let Value::Number(raw, _) = &val.value
        && let Ok(n) = raw.parse::<usize>()
        && n > 0
    {
        Some(n)
    } else {
        None
    }
}

fn make_sort_expr(expr: Expr, item: &OrderByExpr) -> Result<SortExpr> {
    let ascending = match &item.options.sort {
        None | Some(OrderBySort::Asc) => true,
        Some(OrderBySort::Desc) => false,
        Some(OrderBySort::Using(op)) => {
            return Err(SqlError::Unsupported(format!(
                "ORDER BY ... USING OPERATOR({op}) is not supported"
            )));
        }
    };
    Ok(SortExpr {
        expr,
        ascending,
        nulls_first: item.options.nulls_first.unwrap_or(false),
    })
}

fn attach_output_name(expr: Expr, name: &str) -> Expr {
    match expr {
        Expr::Column(col_name) if col_name == name => Expr::Column(col_name),
        Expr::Alias { expr: inner, .. } => Expr::Alias {
            expr: inner,
            alias: name.to_string(),
        },
        other => Expr::Alias {
            expr: Box::new(other),
            alias: name.to_string(),
        },
    }
}

fn strip_alias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias { expr, .. } => strip_alias(expr),
        other => other,
    }
}

fn is_constant_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => false,
        Expr::Literal(_) => true,
        Expr::Alias { expr, .. } | Expr::Cast { expr, .. } | Expr::Unary { expr, .. } => {
            is_constant_expr(expr)
        }
        Expr::Binary { left, right, .. } => is_constant_expr(left) && is_constant_expr(right),
        Expr::ScalarFunction { args, .. } => args.iter().all(is_constant_expr),
        Expr::Case {
            condition,
            then_expr,
            else_expr,
        } => {
            is_constant_expr(condition)
                && is_constant_expr(then_expr)
                && is_constant_expr(else_expr)
        }
    }
}
