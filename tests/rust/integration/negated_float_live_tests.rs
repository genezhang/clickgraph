//! #1606: a negated float literal in the [2^63, 2^64) band answers as
//! Float64 on a live ClickHouse, not wrapped modulo 2^64.
//!
//! The unit tests only see the SQL text (`0 - 1e19`); only a real
//! ClickHouse shows it parses the scientific token as Float64 and
//! subtracts in float. Skipped without `CLICKHOUSE_URL`, like the
//! schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: M\n      database: live_1606\n      \
         table: m\n      node_id: id\n      property_mappings:\n        id: id\n  edges: []\n",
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

/// (result meta, rows) of the generated SQL for `cypher`, live.
async fn live(cypher: &str) -> (Value, Vec<Value>) {
    live_in(cypher, &schema()).await
}

async fn live_in(cypher: &str, schema: &GraphSchema) -> (Value, Vec<Value>) {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    run_sql(&sql).await
}

/// (result meta, rows) of `sql` posted to ClickHouse.
async fn run_sql(sql: &str) -> (Value, Vec<Value>) {
    let json: Value = serde_json::from_str(&post(sql).await).unwrap();
    (
        json["meta"].clone(),
        json["data"].as_array().unwrap().clone(),
    )
}

fn user_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_1625\n      \
         table: users\n      node_id: user_id\n      property_mappings:\n        user_id: user_id\n  edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

#[tokio::test]
async fn negated_band_float_answers_float_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    // -1e19 answers -1e19, typed Float64 (not the wrapped UInt64
    // subtraction 8446744073709551616).
    let (meta, rows) = live("RETURN -1e19 AS v").await;
    assert_eq!(rows[0]["v"].as_f64(), Some(-1e19_f64), "{rows:?}");
    assert_eq!(meta[0]["type"], "Float64", "{meta:?}");

    let (_, rows) = live("RETURN toString(-1e19) AS s").await;
    let s = rows[0]["s"].as_str().unwrap();
    assert!(s.starts_with('-'), "{rows:?}");

    // Below the band the spelling is unchanged and still answers right.
    let (_, rows) = live("UNWIND [-1.0e18] AS x RETURN x").await;
    assert_eq!(rows[0]["x"].as_f64(), Some(-1e18_f64), "{rows:?}");
}

/// #1625: arithmetic on whole-number float literals answers in Float64
/// on a live ClickHouse (never the wrapped 64-bit integer result),
/// compared against the Neo4j answers in the issue table.
#[tokio::test]
async fn whole_float_arithmetic_answers_float_on_live_clickhouse_1625() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for (cypher, want) in [
        ("RETURN 1e18 * 100 AS v", 1e20_f64),
        ("RETURN 3e9 * 3e9 * 3 AS v", 2.7e19_f64),
        ("RETURN -5e18 - 5e18 AS v", -1e19_f64),
        ("WITH 1e18 AS x RETURN x * 100 AS v", 1e20_f64),
        // List elements carry Float64 too: UNWIND over a whole-float
        // element must not wrap in the multiplication.
        ("UNWIND [1e18] AS x RETURN x * 100 AS v", 1e20_f64),
        // Right-today controls stay right.
        ("RETURN 1e18 * 10 AS v", 1e19_f64),
        ("RETURN 5e18 + 5e18 AS v", 1e19_f64),
        ("RETURN 1e18 * 100.5 AS v", 1e18_f64 * 100.5),
        // Float division (never intDiv) for a float operand.
        ("RETURN 1e18 / 2 AS v", 5e17_f64),
        // Float rounding is kept: 9007199254740993 rounds to ...992.
        ("RETURN 1.0 * 9007199254740993 AS v", 9007199254740992.0_f64),
    ] {
        let (meta, rows) = live(cypher).await;
        assert_eq!(rows[0]["v"].as_f64(), Some(want), "{cypher}: {rows:?}");
        assert_eq!(meta[0]["type"], "Float64", "{cypher}: {meta:?}");
    }

    let (_, rows) = live("RETURN 1e18 * 100 > 1e19 AS v").await;
    assert_eq!(rows[0]["v"], Value::Bool(true), "{rows:?}");

    // The parameter path: $x = 1e18 (f64) substituted as a Float token.
    let sql =
        clickgraph::clickhouse_query_generator::cypher_to_sql("RETURN $x * 100 AS v", &schema())
            .unwrap();
    let params: std::collections::HashMap<String, Value> =
        [("x".to_string(), serde_json::json!(1e18))]
            .into_iter()
            .collect();
    let sql =
        clickgraph::server::parameter_substitution::substitute_parameters(&sql, &params).unwrap();
    assert!(sql.contains("1e18 * 100"), "{sql}");
    let (meta, rows) = run_sql(&sql).await;
    assert_eq!(rows[0]["v"].as_f64(), Some(1e20_f64), "{rows:?}");
    assert_eq!(meta[0]["type"], "Float64", "{meta:?}");

    // The row-losing filter: user_id 1..5 all match `> 5e19`.
    post("CREATE DATABASE IF NOT EXISTS live_1625").await;
    post("DROP TABLE IF EXISTS live_1625.users").await;
    post(
        "CREATE TABLE live_1625.users (user_id UInt64) \
         ENGINE = MergeTree ORDER BY user_id",
    )
    .await;
    post("INSERT INTO live_1625.users VALUES (1), (2), (3), (4), (5)").await;
    let (_, rows) = live_in(
        "MATCH (u:User) WHERE u.user_id * 1e10 * 1e10 > 5e19 \
         RETURN u.user_id AS id ORDER BY u.user_id",
        &user_schema(),
    )
    .await;
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    post("DROP DATABASE IF EXISTS live_1625").await;
    assert_eq!(ids, vec![1, 2, 3, 4, 5], "{rows:?}");
}

fn tag_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Tag\n      database: live_1660\n      \
         table: tags\n      node_id: id\n      \
         property_mappings: { id: id, nums: nums }\n      \
         column_types: { id: UInt64, nums: Array(Int64) }\n  edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// Generated SQL for `cypher` with `params` substituted, live.
async fn live_params(
    cypher: &str,
    schema: &GraphSchema,
    params: &[(&str, Value)],
) -> (Value, Vec<Value>) {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    let params: std::collections::HashMap<String, Value> = params
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let sql = clickgraph::server::parameter_substitution::substitute_parameters(&sql, &params)
        .unwrap_or_else(|e| panic!("{cypher}: {e}"));
    run_sql(&sql).await
}

/// PR #1660 review round 2: a whole-number float spells in float form
/// only where arithmetic needs it. In `range()`/slice bounds (literal
/// or parameter) and in returned/compared/concatenated lists it keeps
/// the integer spelling, so those queries keep working; unwound list
/// elements and arithmetic operands stay float.
#[tokio::test]
async fn whole_float_positions_live_clickhouse_1660() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    // range() bounds: parameter and literal whole floats are integers.
    let (_, rows) = live_params(
        "RETURN range(1, $n) AS v",
        &schema(),
        &[("n", serde_json::json!(2.0))],
    )
    .await;
    assert_eq!(rows[0]["v"], serde_json::json!([1, 2]), "{rows:?}");
    let (_, rows) = live("RETURN range(1.0, 3.0) AS v").await;
    assert_eq!(rows[0]["v"], serde_json::json!([1, 2, 3]), "{rows:?}");
    let (_, rows) = live_params(
        "RETURN range($a, $b, $s) AS v",
        &schema(),
        &[
            ("a", serde_json::json!(5.0)),
            ("b", serde_json::json!(1.0)),
            ("s", serde_json::json!(-1.0)),
        ],
    )
    .await;
    assert_eq!(rows[0]["v"], serde_json::json!([5, 4, 3, 2, 1]), "{rows:?}");

    // Slice bounds: parameter and literal whole floats are integers.
    let (_, rows) = live_params(
        "RETURN [10, 20, 30][0..$n] AS v",
        &schema(),
        &[("n", serde_json::json!(1.0))],
    )
    .await;
    assert_eq!(rows[0]["v"], serde_json::json!([10]), "{rows:?}");
    let (_, rows) = live("RETURN [10, 20, 30][0.0..2.0] AS v").await;
    assert_eq!(rows[0]["v"], serde_json::json!([10, 20]), "{rows:?}");
    let (_, rows) = live_params(
        "RETURN [10, 20, 30][$a..$b] AS v",
        &schema(),
        &[("a", serde_json::json!(1.0)), ("b", serde_json::json!(3.0))],
    )
    .await;
    assert_eq!(rows[0]["v"], serde_json::json!([20, 30]), "{rows:?}");

    // A returned list literal keeps the integer spelling (no Code 386).
    let (_, rows) = live("RETURN [9007199254740993, 1.0] AS v").await;
    assert_eq!(
        rows[0]["v"],
        serde_json::json!([9007199254740993i64, 1]),
        "{rows:?}"
    );

    // count(DISTINCT) over a mixed unwound list: 1 and 1.0 are one value.
    let (_, rows) = live("UNWIND [1, 1.0, 'a'] AS e RETURN count(DISTINCT e) AS c").await;
    assert_eq!(rows[0]["c"].as_u64(), Some(2), "{rows:?}");

    // An unwound parameter list keeps float elements for arithmetic.
    let (_, rows) = live_params(
        "UNWIND $l AS x RETURN x * 100 AS v",
        &schema(),
        &[("l", serde_json::json!([1e18]))],
    )
    .await;
    assert_eq!(rows[0]["v"].as_f64(), Some(1e20_f64), "{rows:?}");

    // Array( Int64) column against / concatenated with a float-element
    // parameter list.
    post("CREATE DATABASE IF NOT EXISTS live_1660").await;
    post("DROP TABLE IF EXISTS live_1660.tags").await;
    post(
        "CREATE TABLE live_1660.tags (id UInt64, nums Array(Int64)) \
         ENGINE = MergeTree ORDER BY id",
    )
    .await;
    post("INSERT INTO live_1660.tags VALUES (1, [1, 2]), (2, [3, 4])").await;
    let list = serde_json::json!([1.0, 2.0]);
    let (_, eq_rows) = live_params(
        "MATCH (t:Tag) WHERE t.nums = $l RETURN t.id AS id",
        &tag_schema(),
        &[("l", list.clone())],
    )
    .await;
    let (_, cat_rows) = live_params(
        "MATCH (t:Tag) RETURN t.nums + $l AS v ORDER BY t.id",
        &tag_schema(),
        &[("l", list)],
    )
    .await;
    post("DROP DATABASE IF EXISTS live_1660").await;
    assert_eq!(eq_rows.len(), 1, "{eq_rows:?}");
    assert_eq!(eq_rows[0]["id"].as_u64(), Some(1), "{eq_rows:?}");
    assert_eq!(
        cat_rows[0]["v"],
        serde_json::json!([1, 2, 1, 2]),
        "{cat_rows:?}"
    );
    assert_eq!(
        cat_rows[1]["v"],
        serde_json::json!([3, 4, 1, 2]),
        "{cat_rows:?}"
    );
}
