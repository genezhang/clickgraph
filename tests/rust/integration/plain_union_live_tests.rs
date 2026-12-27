//! #1362 (S15c): plain `UNION` of a list of nodes built two ways dedups on
//! a live ClickHouse.
//!
//! `[a, b]` exported its tuple list as the identity column and `nodes(p)`
//! the element-id texts: the arms' `UNION ALL` had no common type
//! (Code 386) and the final `GROUP BY` could not group (Code 44). Both now
//! export the canonical identity texts, keyed alike. Only a live
//! ClickHouse shows the dedup.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_union\n      \
         table: users\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: name\n  edges:\n    - type: FOLLOWS\n      \
         database: live_union\n      table: follows\n      from_id: follower_id\n      \
         to_id: followed_id\n      edge_id: follow_id\n      from_node: User\n      \
         to_node: User\n      property_mappings:\n        since: since\n",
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

#[tokio::test]
async fn plain_union_of_a_list_literal_and_nodes_p_dedups_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_union",
        "DROP TABLE IF EXISTS live_union.users",
        "DROP TABLE IF EXISTS live_union.follows",
        "CREATE TABLE live_union.users (user_id UInt64, name String) ENGINE = MergeTree ORDER BY user_id",
        "CREATE TABLE live_union.follows (follower_id UInt64, followed_id UInt64, follow_id UInt64, since String) ENGINE = MergeTree ORDER BY follow_id",
        "INSERT INTO live_union.users VALUES (1, 'Alice'), (2, 'Bob')",
        "INSERT INTO live_union.follows VALUES (1, 2, 10, '2024-01-01')",
    ] {
        post(sql).await;
    }
    // nodes(p): plain UNION dedups the shared list to one row, ALL keeps both.
    let got = rows(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [a, b] AS l \
         UNION MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN nodes(p) AS l",
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    let ids: Vec<Value> = got[0]["l"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["properties"]["user_id"].clone())
        .collect();
    assert_eq!(ids, [serde_json::json!(1), serde_json::json!(2)], "{got:?}");
    let names: Vec<Value> = got[0]["l"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["properties"]["name"].clone())
        .collect();
    assert_eq!(
        names,
        [serde_json::json!("Alice"), serde_json::json!("Bob")],
        "{got:?}"
    );
    let got = rows(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [a, b] AS l \
         UNION ALL MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN nodes(p) AS l",
    )
    .await;
    assert_eq!(got.len(), 2, "{got:?}");
    // relationships(p): likewise.
    let got = rows(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN [r] AS l \
         UNION MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN relationships(p) AS l",
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    let rel = &got[0]["l"][0];
    assert_eq!(rel["type"], serde_json::json!("FOLLOWS"), "{got:?}");
    assert_eq!(
        rel["properties"]["since"],
        serde_json::json!("2024-01-01"),
        "{got:?}"
    );
    assert_eq!(
        rel["startNodeElementId"],
        serde_json::json!("User:1-"),
        "{got:?}"
    );
    assert_eq!(
        rel["endNodeElementId"],
        serde_json::json!("User:2-"),
        "{got:?}"
    );
    let got = rows(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN [r] AS l \
         UNION ALL MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN relationships(p) AS l",
    )
    .await;
    assert_eq!(got.len(), 2, "{got:?}");
}
