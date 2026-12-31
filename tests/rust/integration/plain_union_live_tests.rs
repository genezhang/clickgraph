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

/// #1362 review: `Date` nodes met by `DateTime` edge ends — a `*1..2` arm's
/// walk-key texts are cast to `DateTime64(3)` (#1360) where a tuple arm's
/// are raw `Date` texts, so the shared list would key apart into two rows.
/// A plain UNION of the tuple list is refused loud instead, on the live
/// server's behalf (translation never reaches it). The homogeneous `Date`
/// schema (no cast target) still dedups to one row live.
fn day_schema(datetime_edge: bool) -> GraphSchema {
    day_schema_in("live_union", datetime_edge)
}

fn day_schema_in(db: &str, datetime_edge: bool) -> GraphSchema {
    let e1 = match datetime_edge {
        true => format!(
            "    - type: E1\n      database: {db}\n      table: e1\n      \
             from_id: d1\n      to_id: d2\n      from_node: Day\n      to_node: Day\n      \
             column_types: {{d1: DateTime, d2: DateTime}}\n      property_mappings: {{}}\n"
        ),
        false => String::new(),
    };
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: Day\n      database: {db}\n      \
         table: days\n      node_id: d\n      property_mappings:\n        d: d\n        nm: nm\n      \
         column_types: {{d: Date, nm: String}}\n  edges:\n{e1}    - type: E2\n      \
         database: {db}\n      table: e2\n      from_id: d1\n      to_id: d2\n      \
         from_node: Day\n      to_node: Day\n      column_types: {{d1: Date, d2: Date}}\n      \
         property_mappings: {{}}\n"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn day_rows(cypher: &str, datetime_edge: bool) -> Vec<Value> {
    day_rows_in("live_union", cypher, datetime_edge).await
}

async fn day_rows_in(db: &str, cypher: &str, datetime_edge: bool) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(
        cypher,
        &day_schema_in(db, datetime_edge),
    )
    .unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

#[tokio::test]
async fn plain_union_list_on_a_date_id_with_cast_walk_targets_refuses_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_union",
        "DROP TABLE IF EXISTS live_union.days",
        "DROP TABLE IF EXISTS live_union.e1",
        "DROP TABLE IF EXISTS live_union.e2",
        "CREATE TABLE live_union.days (d Date, nm String) ENGINE = MergeTree ORDER BY d",
        "CREATE TABLE live_union.e1 (d1 DateTime, d2 DateTime) ENGINE = MergeTree ORDER BY d1",
        "CREATE TABLE live_union.e2 (d1 Date, d2 Date) ENGINE = MergeTree ORDER BY d1",
        "INSERT INTO live_union.days VALUES ('2024-01-01', 'a'), ('2024-01-02', 'b')",
        "INSERT INTO live_union.e1 VALUES ('2024-01-01 00:00:00', '2024-01-02 00:00:00')",
        "INSERT INTO live_union.e2 VALUES ('2024-01-01', '2024-01-02')",
    ] {
        post(sql).await;
    }
    // The cast row: refused at translation, never two silent rows.
    let q = "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
             UNION MATCH p = (a:Day)-[:E1|E2*1..2]->(b:Day) RETURN nodes(p) AS l";
    match clickgraph::clickhouse_query_generator::cypher_to_sql(q, &day_schema(true)) {
        Err(e) => assert!(e.contains("plain UNION"), "{e}"),
        Ok(sql) => {
            let text = post(&sql).await;
            panic!("expected loud refusal, got live rows: {text}");
        }
    }
    // Homogeneous `Date` (node and E2 ends agree): no cast target, the
    // shared list dedups to one row; UNION ALL keeps both.
    let got = day_rows(
        "MATCH (a:Day)-[:E2]->(b:Day) RETURN [a, b] AS l \
         UNION MATCH p = (a:Day)-[:E2]->(b:Day) RETURN nodes(p) AS l",
        false,
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    let dates: Vec<Value> = got[0]["l"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["properties"]["d"].clone())
        .collect();
    assert_eq!(
        dates,
        [
            serde_json::json!("2024-01-01"),
            serde_json::json!("2024-01-02")
        ],
        "{got:?}"
    );
    let got = day_rows(
        "MATCH (a:Day)-[:E2]->(b:Day) RETURN [a, b] AS l \
         UNION ALL MATCH p = (a:Day)-[:E2]->(b:Day) RETURN nodes(p) AS l",
        false,
    )
    .await;
    assert_eq!(got.len(), 2, "{got:?}");
}

/// #1362 round 2: on the mismatched schema (`Date` ids, `DateTime` E1
/// ends) a plain UNION whose every arm builds its list keeps main's
/// keys and answers (one deduped row), and a mixed arm against a fixed
/// path (no walk keys to cast) still dedups to one row.
#[tokio::test]
async fn plain_union_all_built_and_mixed_fixed_on_mismatched_ids_live() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_union_mismatch",
        "DROP TABLE IF EXISTS live_union_mismatch.days",
        "DROP TABLE IF EXISTS live_union_mismatch.e1",
        "DROP TABLE IF EXISTS live_union_mismatch.e2",
        "CREATE TABLE live_union_mismatch.days (d Date, nm String) ENGINE = MergeTree ORDER BY d",
        "CREATE TABLE live_union_mismatch.e1 (d1 DateTime, d2 DateTime) ENGINE = MergeTree ORDER BY d1",
        "CREATE TABLE live_union_mismatch.e2 (d1 Date, d2 Date) ENGINE = MergeTree ORDER BY d1",
        "INSERT INTO live_union_mismatch.days VALUES ('2024-01-01', 'a'), ('2024-01-02', 'b')",
        "INSERT INTO live_union_mismatch.e1 VALUES ('2024-01-01 00:00:00', '2024-01-02 00:00:00')",
        "INSERT INTO live_union_mismatch.e2 VALUES ('2024-01-01', '2024-01-02')",
    ] {
        post(sql).await;
    }
    // All-built node lists: dedups to one row, as main answered.
    let got = day_rows_in(
        "live_union_mismatch",
        "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
         UNION MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l",
        true,
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    let dates: Vec<Value> = got[0]["l"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["properties"]["d"].clone())
        .collect();
    assert_eq!(
        dates,
        [
            serde_json::json!("2024-01-01"),
            serde_json::json!("2024-01-02")
        ],
        "{got:?}"
    );
    // All-built relationship lists: likewise.
    let got = day_rows_in(
        "live_union_mismatch",
        "MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l \
         UNION MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l",
        true,
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["l"][0]["type"], serde_json::json!("E1"), "{got:?}");
    // Mixed arms against a fixed path: the shared list dedups to one row.
    let got = day_rows_in(
        "live_union_mismatch",
        "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
         UNION MATCH p = (a:Day)-[:E1]->(b:Day) RETURN nodes(p) AS l",
        true,
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    let got = day_rows_in(
        "live_union_mismatch",
        "MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l \
         UNION MATCH p = (a:Day)-[:E1]->(b:Day) RETURN relationships(p) AS l",
        true,
    )
    .await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["l"][0]["type"], serde_json::json!("E1"), "{got:?}");
    for sql in [
        "DROP TABLE IF EXISTS live_union_mismatch.days",
        "DROP TABLE IF EXISTS live_union_mismatch.e1",
        "DROP TABLE IF EXISTS live_union_mismatch.e2",
    ] {
        post(sql).await;
    }
}
