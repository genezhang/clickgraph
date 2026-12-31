//! #1419: the three UNWIND facets, live on ClickHouse (25.8 and 26.7).
//!
//! (a) A list literal of lists and NULL (`[[1, 2], [3], null]`) spread by
//! UNWIND meets in `Dynamic` elements: ClickHouse refuses
//! `CAST(NULL AS Array(...))` (Code 70) and `Nullable(Array(...))`
//! (Code 43) on both versions, and a NULL list beside lists reads back
//! as a NULL only as `Dynamic`. Review round 2 scopes that spelling to
//! the spread list only: the same literal returned or WITH-carried
//! keeps main's plain spelling (on 26.7 that is main's Code 386 — a
//! pre-existing main answer, not this PR's regression to fix).
//! (b) `size()` of an unwound string element counts codepoints
//! (`lengthUTF8`), not bytes; an array's `size()` is unchanged.
//! (c) UNWIND of a scalar property whose column type is known (declared
//! `column_types`, as a discovered column reaches lowering) wraps it as a
//! one-element list: one row per user. An `Array` column still spreads,
//! and a proven `Dynamic` column spreads through an `Array(Dynamic)`
//! cast. The unknown-type shape keeps its loud ClickHouse error and is
//! never cast.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers. Run on
//! both versions by pointing `CLICKHOUSE_URL` at each in turn, e.g.:
//! `CLICKHOUSE_URL=http://localhost:8123 cargo test --test integration unwind_facets_live`

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema(table: &str, column_types: &str, property_types: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_unwind\n      \
         table: {table}\n      node_id: id\n      property_mappings:\n        \
         id: id\n        name: name\n        tags: tags\n        dyn: dyn\n{column_types}{property_types}  edges: []\n"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// The column types as discovery would report them (no `property_types`:
/// the property is undeclared, its column known).
const KNOWN: &str =
    "      column_types: {id: UInt64, name: String, tags: 'Array(String)', dyn: Dynamic}\n";
/// No column types at all: the property's type is unknown at lowering.
const UNKNOWN: &str = "";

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

async fn post_error(sql: &str) -> String {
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
    let success = response.status().is_success();
    let text = response.text().await.unwrap();
    assert!(!success, "{sql}: {text}");
    text
}

async fn rows(cypher: &str, schema: &GraphSchema) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup(table: &str) {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_unwind",
        &format!("DROP TABLE IF EXISTS live_unwind.{table}"),
        &format!("CREATE TABLE live_unwind.{table} (id UInt64, name String, tags Array(String), dyn Dynamic) ENGINE = MergeTree ORDER BY id"),
        &format!("INSERT INTO live_unwind.{table} VALUES \
         (1, 'héllo', ['a', 'b'], CAST(['x', 'y'] AS Dynamic)), \
         (2, 'bo', ['c'], CAST(['z'] AS Dynamic)), \
         (3, 'a😀b', [], CAST([] AS Dynamic))"),
    ] {
        post(sql).await;
    }
}

fn live() -> bool {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        false
    } else {
        true
    }
}

/// #1419(a): three rows, the third NULL. (The same literal in RETURN is
/// deliberately not asserted here: review round 2 scopes `Dynamic` to
/// the spread list, so RETURN keeps main's plain spelling — answered on
/// 25.8, Code 386 on 26.7, as on main.)
#[tokio::test]
async fn a_list_literal_with_a_null_list_element_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup("users_a").await;
    let schema = schema("users_a", UNKNOWN, "");
    let got = rows("UNWIND [[1, 2], [3], null] AS l RETURN l", &schema).await;
    let lists: Vec<Value> = got.iter().map(|r| r["l"].clone()).collect();
    assert_eq!(
        lists,
        [
            serde_json::json!([1, 2]),
            serde_json::json!([3]),
            Value::Null
        ],
        "{got:?}"
    );
}

/// #1419 review round 2 (reviewer queries verbatim): a WITH-carried list
/// holding a NULL list compares as on main (NULL both ways it is NULL),
/// and `count(l)` after UNWIND skips the NULL element. The sole returned
/// value is read by position: these queries carry no alias.
#[tokio::test]
async fn reviewer_round2_queries_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup("users_r2").await;
    let schema = schema("users_r2", UNKNOWN, "");
    let sole = |got: &[Value]| -> Value {
        let row = got[0].as_object().unwrap();
        row.values().next().unwrap().clone()
    };
    let got = rows("WITH [[1], null] AS a RETURN a = [[1], [2]]", &schema).await;
    assert_eq!(sole(&got), Value::Null, "{got:?}");
    let got = rows("WITH [[1], null] AS a RETURN a = [[1], null]", &schema).await;
    assert_eq!(sole(&got), Value::Null, "{got:?}");
    let got = rows("UNWIND [[1, 2], [3], null] AS l RETURN count(l)", &schema).await;
    assert_eq!(sole(&got), serde_json::json!(2), "{got:?}");
}

/// #1419(b): codepoints, not bytes: `héllo` is 5 (its `é` is two bytes),
/// `a😀b` is 3 (the emoji is four bytes). An array's size is unchanged.
#[tokio::test]
async fn size_of_an_unwound_string_element_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup("users_b").await;
    let untyped = schema("users_b", UNKNOWN, "");
    let got = rows(
        "UNWIND ['héllo', 'a😀b', 'bo'] AS s RETURN size(s) AS n",
        &untyped,
    )
    .await;
    let sizes: Vec<Value> = got.iter().map(|r| r["n"].clone()).collect();
    assert_eq!(
        sizes,
        [
            serde_json::json!(5),
            serde_json::json!(3),
            serde_json::json!(2)
        ],
        "{got:?}"
    );
    let got = rows("UNWIND [[1, 2], [3]] AS s RETURN size(s) AS n", &untyped).await;
    let sizes: Vec<Value> = got.iter().map(|r| r["n"].clone()).collect();
    assert_eq!(
        sizes,
        [serde_json::json!(2), serde_json::json!(1)],
        "{got:?}"
    );
    // A declared-String property: codepoints too.
    let declared = schema("users_b", KNOWN, "      property_types: {name: string}\n");
    let got = rows(
        "MATCH (u:User) RETURN size(u.name) AS n ORDER BY n",
        &declared,
    )
    .await;
    let sizes: Vec<Value> = got.iter().map(|r| r["n"].clone()).collect();
    assert_eq!(
        sizes,
        [
            serde_json::json!(2),
            serde_json::json!(3),
            serde_json::json!(5)
        ],
        "{got:?}"
    );
}

/// #1419(c): with the column type known, UNWIND of a scalar property is
/// one row per user; an `Array` column spreads element by element.
#[tokio::test]
async fn unwind_of_a_known_scalar_column_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup("users_c").await;
    let schema = schema("users_c", KNOWN, "");
    let got = rows(
        "MATCH (u:User) UNWIND u.name AS n RETURN u.id AS id, n ORDER BY id",
        &schema,
    )
    .await;
    assert_eq!(got.len(), 3, "{got:?}");
    let names: Vec<Value> = got.iter().map(|r| r["n"].clone()).collect();
    assert_eq!(
        names,
        [
            serde_json::json!("héllo"),
            serde_json::json!("bo"),
            serde_json::json!("a😀b")
        ],
        "{got:?}"
    );
    // An Array column still spreads.
    let got = rows("MATCH (u:User) UNWIND u.tags AS t RETURN t", &schema).await;
    let mut tags: Vec<String> = got
        .iter()
        .map(|r| r["t"].as_str().unwrap().to_string())
        .collect();
    tags.sort();
    assert_eq!(tags, ["a", "b", "c"], "{got:?}");
    // A Dynamic column holding lists spreads (never wrapped, which would
    // silently give one row holding the list): proven Dynamic columns are
    // cast to Array(Dynamic) before ARRAY JOIN (#1419 review round 1;
    // `arrayConcat` alone is a Dynamic, refused Code 53 on both versions).
    let got = rows("MATCH (u:User) UNWIND u.dyn AS t RETURN t", &schema).await;
    let mut tags: Vec<String> = got
        .iter()
        .map(|r| r["t"].as_str().unwrap().to_string())
        .collect();
    tags.sort();
    assert_eq!(tags, ["x", "y", "z"], "{got:?}");
}

/// #1419(c): with the type unknown, UNWIND of a String column keeps its
/// loud ClickHouse error (never a silent wrap or spread).
#[tokio::test]
async fn unwind_of_an_unknown_typed_scalar_column_is_loud_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup("users_loud").await;
    let schema = schema("users_loud", UNKNOWN, "");
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "MATCH (u:User) UNWIND u.name AS n RETURN n",
        &schema,
    )
    .unwrap();
    // Never the Dynamic cast: that spelling is for a proven Dynamic
    // column only (a CAST of a String column to Array(Dynamic) would
    // error loudly anyway — Code 130, verified live — but the unknown
    // shape does not reach it).
    assert!(!sql.contains("Array(Dynamic)"), "{sql}");
    let text = post_error(&sql).await;
    assert!(
        text.contains("arrayConcat") && text.contains("String"),
        "{sql}: {text}"
    );
}
