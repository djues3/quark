use anyhow::{Result, bail};
use quark_client::{Dataset, QuarkContext, prelude::*};

use super::schema;

pub const PRUNED_SUPPORTED: &[u8] = &[1, 2, 3, 4, 7, 16, 20, 21, 30, 34, 35];
pub const SUPPORTED: &[u8] = &[
    1, 2, 3, 4, 7, 13, 15, 16, 17, 18, 19, 20, 21, 22, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34,
    35, 36, 37, 38, 39, 40, 41, 42, 43,
];

pub fn parse_query(value: &str) -> Result<u8, String> {
    let id = value.parse::<u8>().map_err(|_| "expected a query number")?;
    if SUPPORTED.contains(&id) {
        Ok(id)
    } else {
        Err(
            "supported queries (1-based ClickBench): 1,2,3,4,7,13,15,16,17,18,19,20,21,22,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43 (unsupported: Q8 unbounded sort; Q5,Q6,Q9,Q10,Q11,Q12,Q14,Q23 COUNT DISTINCT)"
                .into(),
        )
    }
}

pub fn build(
    ctx: &QuarkContext,
    input: &str,
    id: u8,
    pruned: bool,
    parquet: bool,
) -> Result<Dataset> {
    if pruned && !PRUNED_SUPPORTED.contains(&id) {
        bail!(
            "query {id} requires full-width Hits dataset and is not supported with --pruned (pruned queries: {PRUNED_SUPPORTED:?})"
        );
    }
    let schema = match (pruned, parquet) {
        (true, true) => schema::parquet_pruned_schema(),
        (true, false) => schema::pruned_schema(),
        (false, true) => schema::parquet_schema(),
        (false, false) => schema::schema(),
    };
    let source = if parquet {
        ctx.parquet(input, schema)
    } else {
        ctx.csv_with_options(
            input,
            schema,
            CsvOptions {
                has_header: false,
                ..Default::default()
            },
        )
    };
    Ok(match id {
        1 => source
            .select(vec![])?
            .aggregate([], [count().alias("count")])?,
        2 => source
            .filter(col("AdvEngineID").not_eq(0))?
            .aggregate([], [count().alias("count")])?,
        3 => source.aggregate(
            [],
            [
                sum(col("AdvEngineID")).alias("sum_adv_engine_id"),
                count().alias("count"),
                avg(col("ResolutionWidth")).alias("avg_resolution_width"),
            ],
        )?,
        4 => source.aggregate([], [avg(col("UserID")).alias("avg_user_id")])?,
        7 => source.aggregate(
            [],
            [
                min(col("EventDate")).alias("min_event_date"),
                max(col("EventDate")).alias("max_event_date"),
            ],
        )?,
        13 => source
            .filter(non_empty("SearchPhrase"))?
            .aggregate([col("SearchPhrase")], [count().alias("count")])?
            .top_k([desc(col("count"))], 10)?,
        15 => source
            .filter(non_empty("SearchPhrase"))?
            .aggregate(
                [col("SearchEngineID"), col("SearchPhrase")],
                [count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        16 => source
            .aggregate([col("UserID")], [count().alias("count")])?
            .top_k([desc(col("count"))], 10)?,
        17 => source
            .aggregate(
                [col("UserID"), col("SearchPhrase")],
                [count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        18 => source
            .aggregate(
                [col("UserID"), col("SearchPhrase")],
                [count().alias("count")],
            )?
            .limit(10)?,
        19 => source
            .aggregate(
                [
                    col("UserID"),
                    extract(DatePartUnit::Minute, to_timestamp_seconds(col("EventTime")))
                        .alias("m"),
                    col("SearchPhrase"),
                ],
                [count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        20 => source
            .filter(col("UserID").eq(435090932899640449_i64))?
            .select([col("UserID")])?,
        21 => source
            .filter(col("URL").contains("google"))?
            .aggregate([], [count().alias("count")])?,
        22 => source
            .filter(col("URL").contains("google").and(non_empty("SearchPhrase")))?
            .aggregate(
                [col("SearchPhrase")],
                [min(col("URL")).alias("min_url"), count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        24 => source
            .filter(col("URL").contains("google"))?
            .top_k([asc(col("EventTime"))], 10)?,
        25 => source
            .filter(non_empty("SearchPhrase"))?
            .select([col("SearchPhrase"), col("EventTime")])?
            .top_k([asc(col("EventTime"))], 10)?
            .select([col("SearchPhrase")])?,
        26 => source
            .filter(non_empty("SearchPhrase"))?
            .select([col("SearchPhrase")])?
            .top_k([asc(col("SearchPhrase"))], 10)?,
        27 => source
            .filter(non_empty("SearchPhrase"))?
            .select([col("SearchPhrase"), col("EventTime")])?
            .top_k([asc(col("EventTime")), asc(col("SearchPhrase"))], 10)?
            .select([col("SearchPhrase")])?,
        28 => source
            .filter(non_empty("URL"))?
            .aggregate(
                [col("CounterID")],
                [avg(octet_length(col("URL"))).alias("l"), count().alias("c")],
            )?
            .filter(col("c").gt(100_000_i64))?
            .top_k([desc(col("l"))], 25)?,
        29 => source
            .filter(non_empty("Referer"))?
            .aggregate(
                [regexp_replace(
                    col("Referer"),
                    lit(r"^https?://(?:www\.)?([^/]+)/.*$"),
                    lit(r"\1"),
                )
                .alias("k")],
                [
                    avg(octet_length(col("Referer"))).alias("l"),
                    count().alias("c"),
                    min(col("Referer")).alias("min_referer"),
                ],
            )?
            .filter(col("c").gt(100_000_i64))?
            .top_k([desc(col("l"))], 25)?,
        30 => source.aggregate(
            [],
            (0..90).map(|offset| {
                let expr = if offset == 0 {
                    col("ResolutionWidth")
                } else {
                    col("ResolutionWidth") + lit(offset)
                };
                sum(expr).alias(format!("sum_resolution_width_plus_{offset}"))
            }),
        )?,
        31 => source
            .filter(col("SearchPhrase").is_not_null())?
            .aggregate(
                [col("SearchEngineID"), col("ClientIP")],
                [
                    count().alias("count"),
                    sum(col("IsRefresh")).alias("sum_is_refresh"),
                    avg(col("ResolutionWidth")).alias("avg_resolution_width"),
                ],
            )?
            .top_k([desc(col("count"))], 10)?,
        32 => source
            .filter(col("SearchPhrase").is_not_null())?
            .aggregate(
                [col("WatchID"), col("ClientIP")],
                [
                    count().alias("count"),
                    sum(col("IsRefresh")).alias("sum_is_refresh"),
                    avg(col("ResolutionWidth")).alias("avg_resolution_width"),
                ],
            )?
            .top_k([desc(col("count"))], 10)?,
        33 => source
            .aggregate(
                [col("WatchID"), col("ClientIP")],
                [
                    count().alias("count"),
                    sum(col("IsRefresh")).alias("sum_is_refresh"),
                    avg(col("ResolutionWidth")).alias("avg_resolution_width"),
                ],
            )?
            .top_k([desc(col("count"))], 10)?,
        34 => source
            .aggregate([col("URL")], [count().alias("count")])?
            .top_k([desc(col("count"))], 10)?,
        35 => source
            .aggregate(
                [lit(1_i64).alias("const_1"), col("URL")],
                [count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        36 => source
            .aggregate(
                [
                    col("ClientIP"),
                    (col("ClientIP") - lit(1)).alias("client_ip_minus_1"),
                    (col("ClientIP") - lit(2)).alias("client_ip_minus_2"),
                    (col("ClientIP") - lit(3)).alias("client_ip_minus_3"),
                ],
                [count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        37 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("DontCountHits").eq(0))
                    .and(col("IsRefresh").eq(0))
                    .and(non_empty("URL")),
            )?
            .aggregate([col("URL")], [count().alias("page_views")])?
            .top_k([desc(col("page_views"))], 10)?,
        38 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("DontCountHits").eq(0))
                    .and(col("IsRefresh").eq(0))
                    .and(non_empty("Title")),
            )?
            .aggregate([col("Title")], [count().alias("page_views")])?
            .top_k([desc(col("page_views"))], 10)?,
        39 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("IsRefresh").eq(0))
                    .and(col("IsLink").not_eq(0))
                    .and(col("IsDownload").eq(0)),
            )?
            .aggregate([col("URL")], [count().alias("page_views")])?
            .sort([desc(col("page_views"))])?
            .limit_with_offset(10, 1000)?,
        40 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("IsRefresh").eq(0)),
            )?
            .aggregate(
                [
                    col("TraficSourceID"),
                    col("SearchEngineID"),
                    col("AdvEngineID"),
                    case_when(
                        col("SearchEngineID").eq(0).and(col("AdvEngineID").eq(0)),
                        col("Referer"),
                        lit(""),
                    )
                    .alias("src"),
                    col("URL").alias("dst"),
                ],
                [count().alias("page_views")],
            )?
            .sort([desc(col("page_views"))])?
            .limit_with_offset(10, 1000)?,
        41 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("IsRefresh").eq(0))
                    .and(col("TraficSourceID").eq(-1).or(col("TraficSourceID").eq(6)))
                    .and(col("RefererHash").eq(3594120000172545465_i64)),
            )?
            .aggregate(
                [col("URLHash"), col("EventDate")],
                [count().alias("page_views")],
            )?
            .sort([desc(col("page_views"))])?
            .limit_with_offset(10, 100)?,
        42 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("IsRefresh").eq(0))
                    .and(col("DontCountHits").eq(0))
                    .and(col("URLHash").eq(2868770270353813622_i64)),
            )?
            .aggregate(
                [col("WindowClientWidth"), col("WindowClientHeight")],
                [count().alias("page_views")],
            )?
            .sort([desc(col("page_views"))])?
            .limit_with_offset(10, 10000)?,
        43 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(july_2013_event_date(parquet))
                    .and(col("IsRefresh").eq(0))
                    .and(col("DontCountHits").eq(0)),
            )?
            .aggregate(
                [
                    date_trunc(DatePartUnit::Minute, to_timestamp_seconds(col("EventTime")))
                        .alias("m"),
                ],
                [count().alias("page_views")],
            )?
            .sort([asc(col("m"))])?
            .limit_with_offset(10, 1000)?,
        _ => bail!("unsupported query {id}"),
    })
}

fn non_empty(column: &str) -> Expr {
    col(column).is_not_null().and(col(column).not_eq(""))
}

fn july_2013_event_date(parquet: bool) -> Expr {
    if parquet {
        // 2013-07-01 ..= 2013-07-31 in days since 1970-01-01 (matches hits.parquet UInt16 EventDate).
        col("EventDate")
            .gt_eq(15_887_i64)
            .and(col("EventDate").lt_eq(15_917_i64))
    } else {
        col("EventDate")
            .gt_eq("2013-07-01")
            .and(col("EventDate").lt_eq("2013-07-31"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quark_client::{ClientIdentity, CoordinatorClient};

    fn dummy_context() -> QuarkContext {
        let channel = tonic::transport::Endpoint::from_static("http://[::1]:1").connect_lazy();
        QuarkContext::from_coordinator(CoordinatorClient::from_channel(
            channel,
            ClientIdentity::new_client(1),
        ))
    }

    fn contains_parquet_source(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Parquet { .. } => true,
            LogicalPlan::TextFile { .. }
            | LogicalPlan::Csv { .. }
            | LogicalPlan::JsonLines { .. } => false,
            LogicalPlan::Lines { input }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::WithColumn { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => contains_parquet_source(input),
        }
    }

    #[tokio::test]
    async fn all_34_clickbench_queries_build_valid_parquet_plans() {
        assert_eq!(SUPPORTED.len(), 34);
        let ctx = dummy_context();
        for &query in SUPPORTED {
            let dataset = build(&ctx, "/hits/hits.parquet", query, false, true)
                .unwrap_or_else(|err| panic!("query {query} failed to build Parquet plan: {err}"));
            assert!(
                contains_parquet_source(dataset.plan()),
                "query {query} must use LogicalPlan::Parquet"
            );
        }
        for &query in PRUNED_SUPPORTED {
            let dataset = build(&ctx, "/hits/hits-pruned.parquet", query, true, true)
                .unwrap_or_else(|err| {
                    panic!("pruned query {query} failed to build Parquet plan: {err}")
                });
            assert!(
                contains_parquet_source(dataset.plan()),
                "pruned query {query} must use LogicalPlan::Parquet"
            );
        }
    }
}
