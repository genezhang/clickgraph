//! #1607: a key read off a list element of maps (`ms[0].id`) answers on a
//! live ClickHouse: typed where the list proves the key's type, as today's
//! plain read where it does not, and null-safely guarded where an unproved
//! read would otherwise become a `Dynamic` join key (refused there — Code
//! 44 — or joining to no rows on 25.8).
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_subscript\n      \
         table: users\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: full_name\n  edges: []\n",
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

async fn rows(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

#[tokio::test]
async fn subscript_map_key_reads_find_bob_johnson_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_subscript",
        "DROP TABLE IF EXISTS live_subscript.users",
        "CREATE TABLE live_subscript.users (user_id UInt64, full_name String) ENGINE = MergeTree ORDER BY user_id",
        "INSERT INTO live_subscript.users VALUES (1, 'Alice Smith'), (2, 'Bob Johnson'), (3, 'Carol Doe'), (4, 'Dan Roe'), (5, 'Eve Poe')",
    ] {
        post(sql).await;
    }
    for q in [
        "WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id = ms[0].id RETURN u.name",
        "WITH [{id: 2}] AS ms MATCH (u:User {user_id: ms[0].id}) RETURN u.name",
        "WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id IN [ms[0].id] RETURN u.name",
        "WITH collect({k: 2}) AS ks MATCH (u:User) WHERE u.user_id = ks[0].k RETURN u.name",
    ] {
        let got = rows(q).await;
        assert_eq!(
            got,
            [serde_json::json!({"u.name": "Bob Johnson"})],
            "{q}: {got:?}"
        );
    }
    // Unproved as a join key: the null-safe guard keeps the equality a
    // filter, so it answers (user 2) instead of joining to no rows on 25.8
    // or failing Code 44 on 26.7 (#1607 review).
    let got = rows(
        "UNWIND [1, 2] AS x WITH collect({k: x}) AS ms \
         MATCH (u:User) WHERE u.user_id = ms[1].k RETURN u.name",
    )
    .await;
    assert_eq!(
        got,
        [serde_json::json!({"u.name": "Bob Johnson"})],
        "guarded join key: {got:?}"
    );
    // Unproved in projection: today's plain read answers each map's value.
    let got = rows("WITH [{id: 1}, {id: 'a'}] AS ms RETURN ms[0].id AS a, ms[1].id AS b").await;
    assert_eq!(got, [serde_json::json!({"a": 1, "b": "a"})], "{got:?}");
    // A parameter list lowers with the plain read (not executed here: its
    // value is a parameter).
    assert!(clickgraph::clickhouse_query_generator::cypher_to_sql(
        "WITH $ms AS ms RETURN ms[0].id AS a",
        &schema()
    )
    .is_ok());
}
