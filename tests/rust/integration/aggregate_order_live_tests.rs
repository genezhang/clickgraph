//! #1416: an impossible pattern returns no rows on a live ClickHouse,
//! and a non-impossible aggregate-constant ORDER BY term (rendered as
//! its expression on ClickHouse) returns its rows.
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_agg1416\n      \
         table: users\n      node_id: user_id\n      property_mappings: {user_id: user_id, name: full_name}\n    \
         - label: Post\n      database: live_agg1416\n      table: posts\n      node_id: post_id\n      \
         property_mappings: {post_id: post_id, author_id: author_id}\n  edges:\n    \
         - type: FOLLOWS\n      database: live_agg1416\n      table: follows\n      from_id: follower_id\n      \
         to_id: followed_id\n      edge_id: follow_id\n      from_node: User\n      to_node: User\n      \
         property_mappings: {}\n    - type: LIKED\n      database: live_agg1416\n      table: likes\n      \
         from_id: user_id\n      to_id: post_id\n      edge_id: like_id\n      from_node: User\n      to_node: Post\n      \
         property_mappings: {}\n    - type: AUTHORED\n      database: live_agg1416\n      table: authored\n      \
         from_id: author_id\n      to_id: post_id\n      edge_id: authored_id\n      from_node: User\n      to_node: Post\n      \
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
        "DROP DATABASE IF EXISTS live_agg1416",
        "CREATE DATABASE live_agg1416",
        "CREATE TABLE live_agg1416.users (user_id UInt64, full_name String) ENGINE = MergeTree ORDER BY user_id",
        "CREATE TABLE live_agg1416.posts (post_id UInt64, author_id UInt64) ENGINE = MergeTree ORDER BY post_id",
        "CREATE TABLE live_agg1416.follows (follow_id UInt64, follower_id UInt64, followed_id UInt64) ENGINE = MergeTree ORDER BY follow_id",
        "CREATE TABLE live_agg1416.likes (like_id UInt64, user_id UInt64, post_id UInt64) ENGINE = MergeTree ORDER BY like_id",
        "CREATE TABLE live_agg1416.authored (authored_id UInt64, author_id UInt64, post_id UInt64) ENGINE = MergeTree ORDER BY authored_id",
        "INSERT INTO live_agg1416.users VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "INSERT INTO live_agg1416.posts VALUES (10, 1), (11, 2)",
        "INSERT INTO live_agg1416.follows VALUES (100, 1, 2), (101, 2, 3)",
        "INSERT INTO live_agg1416.likes VALUES (200, 1, 10)",
        "INSERT INTO live_agg1416.authored VALUES (300, 1, 10), (301, 2, 11)",
    ] {
        post(sql).await;
    }
}

#[tokio::test]
async fn impossible_pattern_and_alias_shape_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    // The repro: `(u2)<-[:LIKED]-(like:Post)` can match nothing (LIKED
    // runs User -> Post), so no rows, on this ClickHouse version.
    let got = rows(
        "MATCH (u1:User {user_id: 1})-[:FOLLOWS*1..2]-(u2:User), \
              (u2)-[:AUTHORED]->(p:Post), \
              (u2)<-[:LIKED]-(like:Post) \
         RETURN u2.user_id AS userId, COUNT(DISTINCT p) AS postCount, \
                COUNT(DISTINCT like) AS likeCount \
         ORDER BY postCount DESC LIMIT 5",
    )
    .await;
    assert!(got.is_empty(), "repro: {got:?}");
    // The non-impossible alias shape: one row per user, count(b) is the
    // aggregate-constant 0 (b:User cannot be a LIKED target), ordered.
    let got = rows(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) \
         RETURN a.name AS name, count(b) AS c ORDER BY c DESC",
    )
    .await;
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(got.iter().all(|r| r["c"].as_u64() == Some(0)), "{got:?}");
    let mut names: Vec<&str> = got.iter().map(|r| r["name"].as_str().unwrap()).collect();
    names.sort_unstable();
    assert_eq!(names, ["a", "b", "c"], "{got:?}");
    post("DROP DATABASE IF EXISTS live_agg1416").await;
}
