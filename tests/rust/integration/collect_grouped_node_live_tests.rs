//! #1425: `collect(f) + [u]` of a grouped node runs on a live ClickHouse.
//!
//! The grouping WITH groups `u` by its identity alone while `[u]`'s tuple
//! carries every property column, which ClickHouse refused (Code 215
//! class) before the tuple's non-identity slots were read as `any()` of
//! their group. Only a real ClickHouse shows the refusal is gone and the
//! lists are right; the unit test only sees the SQL text.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_1425\n      \
         table: users\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: name\n        age: age\n        city: city\n  \
         edges:\n    - type: FOLLOWS\n      database: live_1425\n      table: follows\n      \
         from_id: follower_id\n      to_id: followed_id\n      edge_id: follow_id\n      \
         from_node: User\n      to_node: User\n      property_mappings: {}\n",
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
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_1425",
        "DROP TABLE IF EXISTS live_1425.follows",
        "DROP TABLE IF EXISTS live_1425.users",
        "CREATE TABLE live_1425.users (user_id UInt64, name String, age UInt64, city String) \
         ENGINE = MergeTree ORDER BY user_id",
        "INSERT INTO live_1425.users VALUES \
         (1, 'Ann', 31, 'Berlin'), (2, 'Bob', 42, 'Paris'), \
         (3, 'Cid', 53, 'Rome'), (4, 'Dee', 64, 'Oslo')",
        "CREATE TABLE live_1425.follows (follower_id UInt64, followed_id UInt64, \
         follow_id UInt64) ENGINE = MergeTree ORDER BY follow_id",
        "INSERT INTO live_1425.follows VALUES (1, 2, 11), (1, 3, 12)",
    ] {
        post(sql).await;
    }
}

async fn teardown() {
    for sql in [
        "DROP TABLE IF EXISTS live_1425.follows",
        "DROP TABLE IF EXISTS live_1425.users",
    ] {
        post(sql).await;
    }
}

/// The issue repro, lists compared as multisets of ids (the collected
/// part's order is the rows' order). Users 2, 3 and 4 follow nobody: their
/// `collect(f)` is empty and the list is `[u]` alone.
#[tokio::test]
async fn collect_plus_a_grouped_node_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    let got = rows(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         WITH u, collect(f) + [u] AS l RETURN [x IN l | x.user_id] AS ids",
    )
    .await;
    let mut lists: Vec<Vec<u64>> = got
        .iter()
        .map(|r| {
            let mut ids: Vec<u64> = r["ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .collect();
            ids.sort_unstable();
            ids
        })
        .collect();
    lists.sort();
    assert_eq!(lists, [vec![1, 2, 3], vec![2], vec![3], vec![4]], "{got:?}");
    // Fix round 1: a standalone `[u]` item in the aggregating WITH groups by
    // `u`'s identity (its tuple's `any()` slots stay in the SELECT, out of the
    // GROUP BY key, where an engine refuses an aggregate). One test for both
    // shapes: they share the tables, and test threads run in parallel.
    let got = rows(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         WITH u, [u] AS s, collect(f) AS fs \
         RETURN [x IN s | x.user_id] AS ids, size(fs) AS n",
    )
    .await;
    let mut pairs: Vec<(u64, u64)> = got
        .iter()
        .map(|r| (r["ids"][0].as_u64().unwrap(), r["n"].as_u64().unwrap()))
        .collect();
    pairs.sort_unstable();
    assert_eq!(pairs, [(1, 2), (2, 0), (3, 0), (4, 0)], "{got:?}");
    // Fix round 2: the tuple flattened into a comprehension's Raw SQL (here
    // the list it maps over) is a grouping key of its columns just the same.
    let got = rows(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         WITH u, [x IN [u] | x] AS s, collect(f) AS fs \
         RETURN [y IN s | y.user_id] AS ids, size(fs) AS n",
    )
    .await;
    let mut pairs: Vec<(u64, u64)> = got
        .iter()
        .map(|r| (r["ids"][0].as_u64().unwrap(), r["n"].as_u64().unwrap()))
        .collect();
    pairs.sort_unstable();
    assert_eq!(pairs, [(1, 2), (2, 0), (3, 0), (4, 0)], "{got:?}");
    // One that reads a property of the node (a slot past the identity's).
    let got = rows(
        "MATCH (u:User)-[:FOLLOWS]->(f:User) \
         WITH u, [x IN [u] | x.city] AS s, count(f) AS c RETURN s[0] AS s, c",
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        (&got[0]["s"], got[0]["c"].as_u64()),
        (&Value::from("Berlin"), Some(2)),
        "{got:?}"
    );
    teardown().await;
}
