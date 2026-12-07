use anyhow::{Result, bail};
use quark_client::{Dataset, QuarkContext, prelude::*};

use super::schema;

pub const PRUNED_SUPPORTED: &[u8] = &[1, 2, 3, 7, 15, 20, 21, 30, 33];
pub const SUPPORTED: &[u8] = &[
    1, 2, 3, 7, 12, 14, 15, 16, 20, 21, 22, 24, 26, 30, 31, 32, 33, 35, 36,
];

pub fn parse_query(value: &str) -> Result<u8, String> {
    let id = value.parse::<u8>().map_err(|_| "expected a query number")?;
    if SUPPORTED.contains(&id) {
        Ok(id)
    } else {
        Err(
            "supported queries: 1,2,3,7,12,14,15,16,20,21,22,24,26,30,31,32,33,35,36 (Q4 requires a wider AVG accumulator)"
                .into(),
        )
    }
}

pub fn build(ctx: &QuarkContext, input: &str, id: u8, pruned: bool) -> Result<Dataset> {
    if pruned && !PRUNED_SUPPORTED.contains(&id) {
        bail!(
            "query {id} requires full-width Hits CSV and is not supported with --pruned (pruned queries: {PRUNED_SUPPORTED:?})"
        );
    }
    let source = ctx.csv_with_options(
        input,
        if pruned {
            schema::pruned_schema()
        } else {
            schema::schema()
        },
        CsvOptions {
            has_header: false,
            ..Default::default()
        },
    );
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
        7 => source.aggregate(
            [],
            [
                min(col("EventDate")).alias("min_event_date"),
                max(col("EventDate")).alias("max_event_date"),
            ],
        )?,
        12 => source
            .filter(col("SearchPhrase").is_not_null())?
            .aggregate([col("SearchPhrase")], [count().alias("count")])?
            .top_k([desc(col("count"))], 10)?,
        14 => source
            .filter(col("SearchPhrase").is_not_null())?
            .aggregate(
                [col("SearchEngineID"), col("SearchPhrase")],
                [count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        15 => source
            .aggregate([col("UserID")], [count().alias("count")])?
            .top_k([desc(col("count"))], 10)?,
        16 => source
            .aggregate(
                [col("UserID"), col("SearchPhrase")],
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
            .filter(
                col("URL")
                    .contains("google")
                    .and(col("SearchPhrase").is_not_null()),
            )?
            .aggregate(
                [col("SearchPhrase")],
                [min(col("URL")).alias("min_url"), count().alias("count")],
            )?
            .top_k([desc(col("count"))], 10)?,
        24 => source
            .filter(col("URL").contains("google"))?
            .top_k([asc(col("EventTime"))], 10)?,
        26 => source
            .filter(col("SearchPhrase").is_not_null())?
            .select([col("SearchPhrase")])?
            .top_k([asc(col("SearchPhrase"))], 10)?,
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
            .aggregate([col("URL")], [count().alias("count")])?
            .top_k([desc(col("count"))], 10)?,
        35 => source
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
        36 => source
            .filter(
                col("CounterID")
                    .eq(62)
                    .and(col("EventDate").gt_eq("2013-07-01"))
                    .and(col("EventDate").lt_eq("2013-07-31"))
                    .and(col("DontCountHits").eq(0))
                    .and(col("IsRefresh").eq(0))
                    .and(col("URL").is_not_null()),
            )?
            .aggregate([col("URL")], [count().alias("page_views")])?
            .top_k([desc(col("page_views"))], 10)?,
        _ => bail!("unsupported query {id}"),
    })
}
