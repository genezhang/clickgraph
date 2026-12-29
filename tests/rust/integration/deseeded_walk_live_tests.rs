//! #1443: a shortest path together with a second recursive relation
//! answers on a live ClickHouse, where the second walk's anchor is seeded
//! from the first search (`nested_recursion: true`). The `standard`
//! fixture data (30 users, 20 follows) is seeded from
//! `tests/integration/conftest.py`'s social-integration loader into this
//! suite's own database, like `order_key_live_tests.rs`.
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "name: live_1443\n\
         graph_schema:\n\
         \x20 nodes:\n\
         \x20   - label: User\n\
         \x20     database: live_1443\n\
         \x20     table: users_test\n\
         \x20     node_id: user_id\n\
         \x20     property_mappings:\n\
         \x20       user_id: user_id\n\
         \x20 edges:\n\
         \x20   - type: FOLLOWS\n\
         \x20     database: live_1443\n\
         \x20     table: user_follows_test\n\
         \x20     from_id: follower_id\n\
         \x20     to_id: followed_id\n\
         \x20     edge_id: follow_id\n\
         \x20     from_node: User\n\
         \x20     to_node: User\n\
         \x20     property_mappings:\n\
         \x20       follow_date: follow_date\n",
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

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_1443",
        "DROP TABLE IF EXISTS live_1443.users_test",
        "CREATE TABLE live_1443.users_test (user_id UInt32) ENGINE = Memory",
        "DROP TABLE IF EXISTS live_1443.user_follows_test",
        "CREATE TABLE live_1443.user_follows_test \
         (follow_id UInt32, follower_id UInt32, followed_id UInt32, follow_date Date) \
         ENGINE = Memory",
        "INSERT INTO live_1443.users_test VALUES \
         (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), \
         (11), (12), (13), (14), (15), (16), (17), (18), (19), (20), \
         (21), (22), (23), (24), (25), (26), (27), (28), (29), (30)",
        // The standard fixture's 20 follows (conftest.py).
        "INSERT INTO live_1443.user_follows_test VALUES \
         (1, 1, 2, '2023-01-01'), (2, 1, 3, '2023-01-02'), (3, 1, 5, '2023-01-03'), \
         (4, 2, 1, '2023-01-04'), (5, 2, 4, '2023-01-05'), (6, 2, 6, '2023-01-06'), \
         (7, 3, 1, '2023-01-07'), (8, 3, 7, '2023-01-08'), (9, 3, 8, '2023-01-09'), \
         (10, 4, 2, '2023-01-10'), (11, 4, 9, '2023-01-11'), (12, 4, 10, '2023-01-12'), \
         (13, 5, 1, '2023-01-13'), (14, 5, 11, '2023-01-14'), (15, 5, 12, '2023-01-15'), \
         (16, 6, 2, '2023-01-16'), (17, 6, 13, '2023-01-17'), (18, 6, 14, '2023-01-18'), \
         (19, 7, 3, '2023-01-19'), (20, 7, 15, '2023-01-20')",
    ] {
        post(sql).await;
    }
}

async fn count(cypher: &str) -> i64 {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap()[0]["c"].as_i64().unwrap()
}

/// One test: both queries share one setup (parallel setups would race
/// the DROP/CREATE).
#[tokio::test]
async fn second_recursive_relation_answers_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    // The issue's repro: 49 on the standard fixture.
    assert_eq!(
        count(
            "MATCH p = shortestPath((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4 \
             MATCH (b)-[:FOLLOWS*1..2]->(c:User) RETURN count(*) AS c"
        )
        .await,
        49
    );
    // The undirected component of 4 has 14 other nodes; six of them
    // (`1, 2, 3, 5, 6, 7`) directed-reach the 14 nodes of the component:
    // 6 * 14 = 84 pairs.
    assert_eq!(
        count(
            "MATCH p = shortestPath((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4 \
             MATCH q = shortestPath((b)-[:FOLLOWS*]->(c:User)) RETURN count(*) AS c"
        )
        .await,
        84
    );
}
