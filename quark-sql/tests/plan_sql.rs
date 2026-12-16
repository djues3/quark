use std::sync::Arc;

use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit,
};
use quark_plan::{
    AggregateFunction, BinaryOp, DataType, Expr, Field, Literal, LogicalPlan, Schema, UnaryOp,
};
use quark_sql::{
    Catalog, SqlError, extract_table_names, normalize_remote_path, plan_sql, plan_sql_all,
    quark_schema_from_arrow,
};

fn hits_schema() -> Schema {
    Schema::new([
        Field::new("WatchID", DataType::Int64, false),
        Field::new("AdvEngineID", DataType::Int64, false),
        Field::new("ResolutionWidth", DataType::Int64, false),
        Field::new("UserID", DataType::Int64, false),
        Field::new("EventDate", DataType::Int64, false),
        Field::new("EventTime", DataType::Int64, false),
        Field::new("SearchPhrase", DataType::Utf8, true),
        Field::new("SearchEngineID", DataType::Int64, false),
        Field::new("URL", DataType::Utf8, true),
        Field::new("CounterID", DataType::Int64, false),
        Field::new("Referer", DataType::Utf8, true),
        Field::new("ClientIP", DataType::Int64, false),
        Field::new("IsRefresh", DataType::Int64, false),
        Field::new("DontCountHits", DataType::Int64, false),
        Field::new("Title", DataType::Utf8, true),
        Field::new("IsLink", DataType::Int64, false),
        Field::new("IsDownload", DataType::Int64, false),
        Field::new("TraficSourceID", DataType::Int64, false),
        Field::new("RefererHash", DataType::Int64, false),
        Field::new("URLHash", DataType::Int64, false),
        Field::new("WindowClientWidth", DataType::Int64, false),
        Field::new("WindowClientHeight", DataType::Int64, false),
    ])
    .unwrap()
}

fn hits_catalog() -> Catalog {
    let mut catalog = Catalog::new();
    catalog.register_parquet("hits", "qfs:///hits/hits.parquet", hits_schema());
    catalog
}

#[test]
fn all_34_clickbench_sql_queries_plan_cleanly() {
    let catalog = hits_catalog();
    let q30_exprs = (0..90)
        .map(|offset| {
            if offset == 0 {
                r#"SUM("ResolutionWidth"::BIGINT) AS sum_resolution_width_plus_0"#.to_string()
            } else {
                format!(
                    r#"SUM("ResolutionWidth"::BIGINT + {offset}) AS sum_resolution_width_plus_{offset}"#
                )
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let q30 = format!("SELECT {q30_exprs} FROM hits");

    let queries: &[(u8, &str)] = &[
        (1, "SELECT COUNT(*) FROM hits"),
        (
            2,
            r#"SELECT COUNT(*) AS count FROM hits WHERE "AdvEngineID" <> 0"#,
        ),
        (
            3,
            r#"SELECT SUM("AdvEngineID") AS sum_adv_engine_id, COUNT(*) AS count, AVG("ResolutionWidth") AS avg_resolution_width FROM hits"#,
        ),
        (4, r#"SELECT AVG("UserID") AS avg_user_id FROM hits"#),
        (
            7,
            r#"SELECT MIN("EventDate") AS min_event_date, MAX("EventDate") AS max_event_date FROM hits"#,
        ),
        (
            13,
            r#"SELECT "SearchPhrase", COUNT(*) AS count FROM hits WHERE "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            15,
            r#"SELECT "SearchEngineID", "SearchPhrase", COUNT(*) AS count FROM hits WHERE "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> '' GROUP BY "SearchEngineID", "SearchPhrase" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            16,
            r#"SELECT "UserID", COUNT(*) AS count FROM hits GROUP BY "UserID" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            17,
            r#"SELECT "UserID", "SearchPhrase", COUNT(*) AS count FROM hits GROUP BY "UserID", "SearchPhrase" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            18,
            r#"SELECT "UserID", "SearchPhrase", COUNT(*) AS count FROM hits GROUP BY "UserID", "SearchPhrase" LIMIT 10"#,
        ),
        (
            19,
            r#"SELECT "UserID", EXTRACT(MINUTE FROM (to_timestamp("EventTime") AT TIME ZONE 'UTC')) AS m, "SearchPhrase", COUNT(*) AS count FROM hits GROUP BY "UserID", m, "SearchPhrase" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            20,
            r#"SELECT "UserID" FROM hits WHERE "UserID" = 435090932899640449"#,
        ),
        (
            21,
            r#"SELECT COUNT(*) AS count FROM hits WHERE "URL" LIKE '%google%'"#,
        ),
        (
            22,
            r#"SELECT "SearchPhrase", MIN("URL") AS min_url, COUNT(*) AS count FROM hits WHERE contains("URL", 'google') AND "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            24,
            r#"SELECT * FROM hits WHERE "URL" LIKE '%google%' ORDER BY "EventTime" ASC LIMIT 10"#,
        ),
        (
            25,
            r#"SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> '' ORDER BY "EventTime" ASC LIMIT 10"#,
        ),
        (
            26,
            r#"SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> '' ORDER BY "SearchPhrase" ASC LIMIT 10"#,
        ),
        (
            27,
            r#"SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" IS NOT NULL AND "SearchPhrase" <> '' ORDER BY "EventTime" ASC, "SearchPhrase" ASC LIMIT 10"#,
        ),
        (
            28,
            r#"SELECT "CounterID", AVG(strlen("URL")) AS l, COUNT(*) AS c FROM hits WHERE "URL" IS NOT NULL AND "URL" <> '' GROUP BY "CounterID" HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25"#,
        ),
        (
            29,
            r#"SELECT regexp_replace("Referer", '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(octet_length("Referer")) AS l, COUNT(*) AS c, MIN("Referer") AS min_referer FROM hits WHERE "Referer" IS NOT NULL AND "Referer" <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25"#,
        ),
        (30, &q30),
        (
            31,
            r#"SELECT "SearchEngineID", "ClientIP", COUNT(*) AS count, SUM("IsRefresh") AS sum_is_refresh, AVG("ResolutionWidth") AS avg_resolution_width FROM hits WHERE "SearchPhrase" IS NOT NULL GROUP BY "SearchEngineID", "ClientIP" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            32,
            r#"SELECT "WatchID", "ClientIP", COUNT(*) AS count, SUM("IsRefresh") AS sum_is_refresh, AVG("ResolutionWidth") AS avg_resolution_width FROM hits WHERE "SearchPhrase" IS NOT NULL GROUP BY "WatchID", "ClientIP" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            33,
            r#"SELECT "WatchID", "ClientIP", COUNT(*) AS count, SUM("IsRefresh") AS sum_is_refresh, AVG("ResolutionWidth") AS avg_resolution_width FROM hits GROUP BY "WatchID", "ClientIP" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            34,
            r#"SELECT "URL", COUNT(*) AS count FROM hits GROUP BY "URL" ORDER BY count DESC LIMIT 10"#,
        ),
        (
            35,
            r#"SELECT 1::BIGINT AS const_1, "URL", COUNT(*) AS count FROM hits GROUP BY ALL ORDER BY count DESC LIMIT 10"#,
        ),
        (
            36,
            r#"SELECT "ClientIP", "ClientIP"::BIGINT - 1 AS client_ip_minus_1, "ClientIP"::BIGINT - 2 AS client_ip_minus_2, "ClientIP"::BIGINT - 3 AS client_ip_minus_3, COUNT(*) AS count FROM hits GROUP BY ALL ORDER BY count DESC LIMIT 10"#,
        ),
        (
            37,
            r#"SELECT "URL", COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" BETWEEN 15887 AND 15917 AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "URL" IS NOT NULL AND "URL" <> '' GROUP BY "URL" ORDER BY page_views DESC LIMIT 10"#,
        ),
        (
            38,
            r#"SELECT "Title", COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" >= 15887 AND "EventDate" <= 15917 AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "Title" IS NOT NULL AND "Title" <> '' GROUP BY "Title" ORDER BY page_views DESC LIMIT 10"#,
        ),
        (
            39,
            r#"SELECT "URL", COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" >= 15887 AND "EventDate" <= 15917 AND "IsRefresh" = 0 AND "IsLink" <> 0 AND "IsDownload" = 0 GROUP BY "URL" ORDER BY page_views DESC LIMIT 10 OFFSET 1000"#,
        ),
        (
            40,
            r#"SELECT "TraficSourceID", "SearchEngineID", "AdvEngineID", CASE WHEN "SearchEngineID" = 0 AND "AdvEngineID" = 0 THEN "Referer" ELSE '' END AS src, "URL" AS dst, COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" BETWEEN 15887 AND 15917 AND "IsRefresh" = 0 GROUP BY "TraficSourceID", "SearchEngineID", "AdvEngineID", src, dst ORDER BY page_views DESC LIMIT 10 OFFSET 1000"#,
        ),
        (
            41,
            r#"SELECT "URLHash", "EventDate", COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" BETWEEN 15887 AND 15917 AND "IsRefresh" = 0 AND "TraficSourceID" IN (-1, 6) AND "RefererHash" = 3594120000172545465 GROUP BY "URLHash", "EventDate" ORDER BY page_views DESC LIMIT 10 OFFSET 100"#,
        ),
        (
            42,
            r#"SELECT "WindowClientWidth", "WindowClientHeight", COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" BETWEEN 15887 AND 15917 AND "IsRefresh" = 0 AND "DontCountHits" = 0 AND "URLHash" = 2868770270353813622 GROUP BY "WindowClientWidth", "WindowClientHeight" ORDER BY page_views DESC LIMIT 10 OFFSET 10000"#,
        ),
        (
            43,
            r#"SELECT date_trunc('minute', to_timestamp("EventTime") AT TIME ZONE 'UTC') AS m, COUNT(*) AS page_views FROM hits WHERE "CounterID" = 62 AND "EventDate" BETWEEN 15887 AND 15917 AND "IsRefresh" = 0 AND "DontCountHits" = 0 GROUP BY m ORDER BY m ASC LIMIT 10 OFFSET 1000"#,
        ),
    ];

    assert_eq!(queries.len(), 34);
    for &(id, sql) in queries {
        let planned = plan_sql(&catalog, sql)
            .unwrap_or_else(|err| panic!("Q{id:02} failed to plan: {err}\nSQL: {sql}"));
        assert!(!planned.schema.fields().is_empty(), "Q{id:02} empty schema");
    }
}

#[test]
fn like_in_negative_literals_and_case_insensitive_identifiers() {
    let catalog = hits_catalog();
    let planned = plan_sql(
        &catalog,
        "SELECT h.url, COUNT(*) FILTER (WHERE h.isrefresh = 0) AS fresh \
         FROM HITS h \
         WHERE h.url LIKE '%google%' AND h.url NOT LIKE '%ads%' AND h.traficsourceid IN (-1, 6) \
         GROUP BY 1 ORDER BY 2 DESC NULLS FIRST LIMIT 5",
    )
    .unwrap();

    assert_eq!(planned.schema.fields()[0].name, "URL");
    assert_eq!(planned.schema.fields()[1].name, "fresh");

    // Walk to the WHERE filter and verify negative literal folding + Contains + IN desugaring.
    let LogicalPlan::Limit {
        limit: 5,
        offset: 0,
        input,
    } = planned.plan
    else {
        panic!("expected Limit");
    };
    let LogicalPlan::Sort { exprs, input } = *input else {
        panic!("expected Sort");
    };
    assert!(!exprs[0].ascending);
    assert!(exprs[0].nulls_first);

    let LogicalPlan::Aggregate {
        aggr_exprs, input, ..
    } = *input
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(aggr_exprs[0].function, AggregateFunction::CountIf);

    let LogicalPlan::Filter { predicate, .. } = *input else {
        panic!("expected Filter");
    };
    let expected = Expr::Column("URL".into())
        .contains("google")
        .and(Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(Expr::Column("URL".into()).contains("ads")),
        })
        .and(
            Expr::Column("TraficSourceID".into())
                .eq(Literal::Int64(-1))
                .or(Expr::Column("TraficSourceID".into()).eq(Literal::Int64(6))),
        );
    assert_eq!(predicate, expected);
}

#[test]
fn order_by_non_selected_column_adds_pre_and_post_projection() {
    let catalog = hits_catalog();
    let planned = plan_sql(
        &catalog,
        "SELECT searchphrase FROM hits WHERE searchphrase <> '' ORDER BY eventtime ASC LIMIT 10",
    )
    .unwrap();

    assert_eq!(planned.schema.fields().len(), 1);
    assert_eq!(planned.schema.fields()[0].name, "SearchPhrase");
    assert!(matches!(planned.plan, LogicalPlan::Project { .. }));
}

#[test]
fn unsupported_and_invalid_queries_return_clear_errors() {
    let catalog = hits_catalog();

    assert!(matches!(
        plan_sql(&catalog, "SELECT COUNT(DISTINCT UserID) FROM hits"),
        Err(SqlError::Unsupported(_))
    ));
    assert!(matches!(
        plan_sql(&catalog, "SELECT * FROM unknown_table"),
        Err(SqlError::UnknownTable(_))
    ));
    assert!(matches!(
        plan_sql(&catalog, "SELECT nope FROM hits"),
        Err(SqlError::UnknownColumn(_))
    ));
    assert!(matches!(
        plan_sql(&catalog, "SELECT * FROM hits WHERE URL LIKE 'http%'"),
        Err(SqlError::Unsupported(_))
    ));
    assert!(matches!(
        plan_sql(&catalog, "SELECT URL, COUNT(*) FROM hits"),
        Err(SqlError::InvalidQuery(_))
    ));
    assert!(matches!(
        plan_sql(
            &catalog,
            "SELECT * FROM hits a JOIN hits b ON a.UserID = b.UserID"
        ),
        Err(SqlError::Unsupported(_))
    ));
}

#[test]
fn normalize_remote_path_and_arrow_schema_conversion() {
    assert_eq!(
        normalize_remote_path("qfs:///hits/hits.parquet"),
        "/hits/hits.parquet"
    );
    assert_eq!(
        normalize_remote_path("hits/hits.parquet"),
        "/hits/hits.parquet"
    );

    let arrow_schema = ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("event_date", ArrowDataType::UInt16, false),
        ArrowField::new("raw_url", ArrowDataType::Binary, true),
        ArrowField::new("score", ArrowDataType::Float32, true),
        ArrowField::new("ok", ArrowDataType::Boolean, false),
        ArrowField::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
            true,
        ),
        ArrowField::new(
            "dict_str",
            ArrowDataType::Dictionary(
                Box::new(ArrowDataType::Int32),
                Box::new(ArrowDataType::Utf8),
            ),
            true,
        ),
    ]);
    let quark_schema = quark_schema_from_arrow(&arrow_schema).unwrap();
    let types: Vec<_> = quark_schema
        .fields()
        .iter()
        .map(|f| (f.name.as_str(), f.data_type.clone()))
        .collect();
    assert_eq!(
        types,
        vec![
            ("id", DataType::Int64),
            ("event_date", DataType::Int64),
            ("raw_url", DataType::Utf8),
            ("score", DataType::Float64),
            ("ok", DataType::Boolean),
            ("ts", DataType::Timestamp),
            ("dict_str", DataType::Utf8),
        ]
    );
}

#[test]
fn having_and_simple_case_lower_cleanly() {
    let catalog = hits_catalog();
    let planned = plan_sql(
        &catalog,
        "SELECT CASE TraficSourceID WHEN -1 THEN 'direct' WHEN 6 THEN 'ad' ELSE 'other' END AS kind, \
                COUNT(*) AS cnt \
         FROM hits \
         GROUP BY kind \
         HAVING COUNT(*) >= 5 \
         ORDER BY cnt DESC LIMIT 5",
    )
    .unwrap();
    assert_eq!(planned.schema.fields()[0].name, "kind");
    assert_eq!(planned.schema.fields()[0].data_type, DataType::Utf8);
    assert_eq!(planned.schema.fields()[1].name, "cnt");
    assert_eq!(planned.schema.fields()[1].data_type, DataType::Int64);

    // Ensure BinaryOp::GtEq was produced in HAVING against `cnt`.
    let LogicalPlan::Limit { input, .. } = planned.plan else {
        panic!("expected Limit");
    };
    let LogicalPlan::Sort { input, .. } = *input else {
        panic!("expected Sort");
    };
    let LogicalPlan::Filter { predicate, .. } = *input else {
        panic!("expected HAVING Filter");
    };
    assert_eq!(
        predicate,
        Expr::Binary {
            op: BinaryOp::GtEq,
            left: Box::new(Expr::Column("cnt".into())),
            right: Box::new(Expr::Literal(Literal::Int64(5))),
        }
    );
}

#[test]
fn plan_sql_all_handles_semicolon_separated_queries() {
    let catalog = hits_catalog();
    let script = r#"
        -- First query
        SELECT COUNT(*) FROM hits;
        SELECT COUNT(*) AS non_zero FROM hits WHERE "AdvEngineID" <> 0;
        SELECT MIN("EventDate") AS min_d, MAX("EventDate") AS max_d FROM hits;
    "#;
    let plans = plan_sql_all(&catalog, script).unwrap();
    assert_eq!(plans.len(), 3);
    assert_eq!(plans[0].schema.fields()[0].name, "count");
    assert_eq!(plans[1].schema.fields()[0].name, "non_zero");
    assert_eq!(plans[2].schema.fields().len(), 2);

    // Single-query plan_sql rejects multi-statement input cleanly.
    assert!(matches!(
        plan_sql(&catalog, script),
        Err(SqlError::Unsupported(_))
    ));
}

#[test]
fn repo_root_queries_sql_plans_all_34_queries() {
    let catalog = hits_catalog();
    let script = include_str!("../../queries.sql");
    let plans = plan_sql_all(&catalog, script).expect("queries.sql must plan cleanly");
    assert_eq!(plans.len(), 34);
    for (idx, planned) in plans.iter().enumerate() {
        assert!(
            !planned.schema.fields().is_empty(),
            "query #{} produced empty schema",
            idx + 1
        );
    }
}

#[test]
fn explain_recognizes_inline_paths_and_mixed_statements() {
    let sql = "-- inspect first\neXpLaIn /* query */ SELECT COUNT(*) FROM 'qfs:///a;b.parquet'; SELECT * FROM hits";
    assert_eq!(
        extract_table_names(sql).unwrap(),
        ["qfs:///a;b.parquet", "hits"]
    );
    // Dataset-only entry points must never discard EXPLAIN and return a runnable plan.
    assert!(matches!(
        plan_sql(&hits_catalog(), "EXPLAIN SELECT * FROM hits"),
        Err(SqlError::Unsupported(_))
    ));
}

#[test]
fn only_plain_explain_select_is_supported() {
    for statement in [
        "EXPLAIN ANALYZE SELECT * FROM hits",
        "EXPLAIN VERBOSE SELECT * FROM hits",
        "EXPLAIN FORMAT JSON SELECT * FROM hits",
        "EXPLAIN QUERY PLAN SELECT * FROM hits",
        "EXPLAIN ESTIMATE SELECT * FROM hits",
        "EXPLAIN (ANALYZE) SELECT * FROM hits",
        "EXPLAIN DELETE FROM hits",
        "EXPLAIN hits",
        "DESCRIBE SELECT * FROM hits",
        "EXPLAIN EXPLAIN SELECT * FROM hits",
    ] {
        assert!(extract_table_names(statement).is_err(), "{statement}");
    }
}
