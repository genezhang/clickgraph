//! #1573: a bool-and-number list keeps every element's type on a live
//! ClickHouse (`array(CAST(... AS Dynamic))`; the plain spelling reads
//! `[true, 1]` back as `[true, true]`).
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "name: bool_number\n\
         graph_schema:\n  \
         nodes:\n    - label: P\n      database: live_boolnum\n      table: bn_props\n      \
         node_id: id\n      property_mappings: {id: id, flag: flag, cnt: cnt}\n      \
         property_types: {flag: boolean, cnt: integer}\n      \
         column_types: {flag: Bool, cnt: UInt64}\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn post(sql: &str) -> String {
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let response = reqwest::Client::new()
        .post(format!("{url}/?default_format=JSON"))
        .query(&[
            ("user", std::env::var("CLICKHOUSE_USER").unwrap_or_default()),
            (
                "password",
                std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default(),
            ),
        ])
        .query(&clickgraph::sql_generator::session_settings())
        .body(sql.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{sql}: {text}");
    text
}

async fn rows(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn raw_rows(sql: &str) -> Vec<Value> {
    let json: Value = serde_json::from_str(&post(sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

fn live() -> bool {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return false;
    }
    true
}

/// The issue repros (elementwise) and the `Array(Dynamic)` consumer
/// checks of spec §#1573.
#[tokio::test]
async fn bool_number_lists_keep_element_types_on_live_clickhouse() {
    if !live() {
        return;
    }
    let got = rows("RETURN [true, 1] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([true, 1]), "{got:?}");
    let got = rows("RETURN [1, true] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([1, true]), "{got:?}");
    let got = rows("RETURN [true, 1.5] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([true, 1.5]), "{got:?}");
    // One subscript per query: two `Dynamic` scalar columns in one
    // SELECT are serialized with a shared type by ClickHouse itself
    // (`CAST(true AS Dynamic), CAST(1 AS Dynamic)` reads back
    // `true, true` on both versions) — an engine quirk outside this
    // spelling, so each read is a column of its own here.
    let got = rows("RETURN [true, 1][0] AS first").await;
    assert_eq!(got[0]["first"], serde_json::json!(true), "{got:?}");
    let got = rows("RETURN [true, 1][1] AS second").await;
    assert_eq!(got[0]["second"], serde_json::json!(1), "{got:?}");
    let got = rows("UNWIND [true, 1] AS x RETURN x").await;
    let xs: Vec<Value> = got.iter().map(|r| r["x"].clone()).collect();
    assert_eq!(
        xs,
        [serde_json::json!(true), serde_json::json!(1)],
        "{got:?}"
    );

    let got = rows("RETURN [true, 1] = [true, 1] AS e").await;
    assert_eq!(got[0]["e"], serde_json::json!(true), "{got:?}");
    // The reversed Cypher form is refused by the pre-existing
    // bool/number list comparison refusal (#1470, `lists_apart`); the
    // `Array(Dynamic)` equality itself keeps the elements apart, which
    // the raw form proves (the consumer check of spec §#1573).
    let got = raw_rows(
        "SELECT array(CAST(true AS Dynamic), CAST(1 AS Dynamic)) = \
         array(CAST(1 AS Dynamic), CAST(true AS Dynamic)) AS e",
    )
    .await;
    // Raw ClickHouse `=` is a `UInt8` (`0`/`1`), not a JSON boolean.
    assert_eq!(got[0]["e"], serde_json::json!(0), "{got:?}");

    let got = rows(
        "RETURN true IN [true, 1] AS a, 1 IN [true, 1] AS b, \
         2 IN [true, 1] AS c, 1 IN [true] AS d",
    )
    .await;
    assert_eq!(
        got[0],
        serde_json::json!({"a": true, "b": true, "c": false, "d": false}),
        "{got:?}"
    );
}

/// `ORDER BY` and `RETURN DISTINCT` keep `[true, 1]` and `[1, true]`
/// apart (two rows).
#[tokio::test]
async fn bool_number_lists_stay_apart_in_order_and_distinct_on_live_clickhouse() {
    if !live() {
        return;
    }
    for q in [
        "UNWIND [[true, 1], [1, true]] AS l RETURN DISTINCT l",
        "UNWIND [[true, 1], [1, true]] AS l RETURN l ORDER BY l",
    ] {
        let got = rows(q).await;
        let mut lists: Vec<String> = got.iter().map(|r| r["l"].to_string()).collect::<Vec<_>>();
        lists.sort();
        // JSON spellings: `[1,true]` sorts before `[true,1]`.
        assert_eq!(
            lists,
            [
                serde_json::json!([1, true]).to_string(),
                serde_json::json!([true, 1]).to_string()
            ],
            "{q}: {got:?}"
        );
    }
}

/// The property form (`[n.flag, n.cnt]`, spec step 5): typed boolean and
/// numeric properties in one list keep their types.
#[tokio::test]
async fn bool_number_property_lists_keep_element_types_on_live_clickhouse() {
    if !live() {
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_boolnum",
        "DROP TABLE IF EXISTS live_boolnum.bn_props",
        "CREATE TABLE live_boolnum.bn_props (id UInt64, flag Bool, cnt UInt64) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO live_boolnum.bn_props VALUES (1, true, 1), (2, true, 2), (3, false, 1)",
    ] {
        post(sql).await;
    }
    let got = rows("MATCH (n:P) RETURN [n.flag, n.cnt] AS l ORDER BY n.id").await;
    let lists: Vec<Value> = got.iter().map(|r| r["l"].clone()).collect();
    assert_eq!(
        lists,
        [
            serde_json::json!([true, 1]),
            serde_json::json!([true, 2]),
            serde_json::json!([false, 1])
        ],
        "{got:?}"
    );
    let got = rows("MATCH (n:P) RETURN [n.cnt, n.flag] AS l ORDER BY n.id").await;
    let lists: Vec<Value> = got.iter().map(|r| r["l"].clone()).collect();
    assert_eq!(
        lists,
        [
            serde_json::json!([1, true]),
            serde_json::json!([2, true]),
            serde_json::json!([1, false])
        ],
        "{got:?}"
    );
}
