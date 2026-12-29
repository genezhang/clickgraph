//! #1381: `reduce(acc = [], x IN collect(b) | acc + [x])` answers on a
//! live ClickHouse, empty source included.
//!
//! The unit tests only see the typed initial's SQL text. A bare `[]`
//! initial is `Array(Nothing)` to ClickHouse (Code 53/43) — loud only
//! when a fold actually runs, and the empty source (no iterations) is
//! the sharpest case: only a real ClickHouse shows the typed empty
//! array unifies with the fold. Skipped without `CLICKHOUSE_URL`, like
//! the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    // Every slot column of `User` has a declared type, so the element
    // tuple's type (and the accumulator's) is provable at lowering.
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_1381\n      \
         table: users\n      node_id: user_id\n      \
         column_types: {user_id: UInt64, name: String, age: UInt64}\n      \
         property_mappings: {user_id: user_id, name: name, age: age}\n  edges:\n    \
         - type: FOLLOWS\n      database: live_1381\n      table: follows\n      \
         from_id: follower_id\n      to_id: followed_id\n      from_node: User\n      \
         to_node: User\n      \
         column_types: {follower_id: UInt64, followed_id: UInt64}\n      \
         property_mappings: {}\n",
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
        // The session every executor runs the SQL in (`join_use_nulls`,
        // `use_variant_as_common_type`).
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

/// The rows of the generated SQL for `cypher`, live.
async fn rows(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_1381",
        "DROP TABLE IF EXISTS live_1381.follows",
        "DROP TABLE IF EXISTS live_1381.users",
        "CREATE TABLE live_1381.users (user_id UInt64, name String, age UInt64) \
         ENGINE = MergeTree ORDER BY user_id",
        "CREATE TABLE live_1381.follows (follower_id UInt64, followed_id UInt64) \
         ENGINE = MergeTree ORDER BY (follower_id, followed_id)",
        "INSERT INTO live_1381.users VALUES (1, 'Alice', 30), (2, 'Bob', 25), (3, 'Carol', 40)",
        "INSERT INTO live_1381.follows VALUES (1, 2), (1, 3)",
    ] {
        post(sql).await;
    }
}

async fn cleanup() {
    for sql in [
        "DROP TABLE IF EXISTS live_1381.follows",
        "DROP TABLE IF EXISTS live_1381.users",
        "DROP DATABASE IF EXISTS live_1381",
    ] {
        post(sql).await;
    }
}

#[tokio::test]
async fn a_reduce_with_an_empty_accumulator_answers_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    // Over a list of nodes (`collect(b)`), non-empty source: the fold
    // of user 1's follows, as their tuple slots.
    let got = rows(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE a.user_id = 1 \
         RETURN reduce(acc = [], x IN collect(b) | acc + [x]) AS r",
    )
    .await;
    let mut tuples: Vec<Value> = got[0]["r"].as_array().unwrap().clone();
    tuples.sort_by_key(|t| t[0].as_u64().unwrap());
    assert_eq!(
        tuples,
        [
            serde_json::json!([2, 25, "Bob", 2]),
            serde_json::json!([3, 40, "Carol", 3]),
        ],
        "{got:?}"
    );
    // Empty source (user 2 follows nobody): the `Array(Nothing)` repro.
    // A bare `[]` initial would fail Code 53 here.
    let got = rows(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE a.user_id = 2 \
         RETURN reduce(acc = [], x IN collect(b) | acc + [x]) AS r",
    )
    .await;
    assert_eq!(got[0]["r"], serde_json::json!([]), "{got:?}");
    // A list of lists folded with `acc + x`, literal and collected,
    // non-empty and empty sources.
    let got = rows("RETURN reduce(acc = [], x IN [[1, 2], [3]] | acc + x) AS r").await;
    assert_eq!(got[0]["r"], serde_json::json!([1, 2, 3]), "{got:?}");
    let got = rows(
        "MATCH (a:User) WHERE a.user_id = 1 \
         RETURN reduce(acc = [], x IN collect([a.age]) | acc + x) AS r",
    )
    .await;
    assert_eq!(got[0]["r"], serde_json::json!([30]), "{got:?}");
    let got = rows(
        "MATCH (a:User) WHERE a.user_id = 99 \
         RETURN reduce(acc = [], x IN collect([a.age]) | acc + x) AS r",
    )
    .await;
    assert_eq!(got[0]["r"], serde_json::json!([]), "{got:?}");
    cleanup().await;
}
