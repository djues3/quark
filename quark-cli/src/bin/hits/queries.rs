use anyhow::{Result, bail};
use quark_client::{Dataset, QuarkContext, prelude::*};

use super::schema;

pub const SUPPORTED: &[u8] = &[1, 2, 3, 7, 20, 21, 30];

pub fn parse_query(value: &str) -> Result<u8, String> {
    let id = value.parse::<u8>().map_err(|_| "expected a query number")?;
    if SUPPORTED.contains(&id) {
        Ok(id)
    } else {
        Err("supported queries: 1,2,3,7,20,21,30 (Q4 requires a wider AVG accumulator)".into())
    }
}

pub fn build(ctx: &QuarkContext, input: &str, id: u8, pruned: bool) -> Result<Dataset> {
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
        20 => source
            .filter(col("UserID").eq(435090932899640449_i64))?
            .select([col("UserID")])?,
        21 => source
            .filter(col("URL").contains("google"))?
            .aggregate([], [count().alias("count")])?,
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
        _ => bail!("unsupported query {id}"),
    })
}
