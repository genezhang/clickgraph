//! #1605: integer division truncates and cross-type equality answers
//! false/NULL on a live ClickHouse, for the issue's oracle rows.
//!
//! The unit tests only see the lowering's SQL text; only a real
//! ClickHouse proves the answers (float division 1.5, coerced equality
//! `true`) are gone on both 25.8 and 26.7.
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema(table: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_1605\n      \
         table: {table}\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: name\n      property_types: {{user_id: int}}\n      \
         column_types: {{user_id: UInt64, name: String}}\n  edges: []\n"
    ))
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

/// The same schema with no type declarations: `user_id` is unproved.
fn undeclared_schema(table: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_1605\n      \
         table: {table}\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: name\n  edges: []\n"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn rows(cypher: &str, table: &str) -> Vec<Value> {
    rows_over(cypher, &schema(table)).await
}

async fn rows_over(cypher: &str, schema: &GraphSchema) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup(table: &str) {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_1605".to_string(),
        format!("DROP TABLE IF EXISTS live_1605.{table}"),
        format!(
            "CREATE TABLE live_1605.{table} (user_id UInt64, name String) ENGINE = MergeTree ORDER BY user_id"
        ),
        format!("INSERT INTO live_1605.{table} VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')"),
    ] {
        post(&sql).await;
    }
}

fn col(rows: &[Value], name: &str) -> Vec<Value> {
    rows.iter().map(|r| r[name].clone()).collect()
}

#[tokio::test]
async fn int_division_truncates_on_live_clickhouse_1605() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let t = "t1605_users_div";
    setup(t).await;
    assert_eq!(
        col(&rows("UNWIND [3] AS x RETURN x / 2 AS v", t).await, "v"),
        vec![serde_json::json!(1)]
    );
    assert_eq!(
        col(
            &rows("UNWIND range(1, 4) AS x RETURN x / 2 AS v", t).await,
            "v"
        ),
        vec![
            serde_json::json!(0),
            serde_json::json!(1),
            serde_json::json!(1),
            serde_json::json!(2)
        ]
    );
    assert_eq!(
        col(&rows("UNWIND [-7] AS x RETURN x / 2 AS v", t).await, "v"),
        vec![serde_json::json!(-3)]
    );
    assert_eq!(
        col(&rows("WITH [3, 4] AS l RETURN l[0] / 2 AS v", t).await, "v"),
        vec![serde_json::json!(1)]
    );
    assert_eq!(
        col(&rows("RETURN size([1, 2, 3]) / 2 AS v", t).await, "v"),
        vec![serde_json::json!(1)]
    );
    assert_eq!(
        col(
            &rows(
                "MATCH (u:User) RETURN u.user_id / 2 AS v ORDER BY u.user_id",
                t
            )
            .await,
            "v"
        ),
        vec![
            serde_json::json!(0),
            serde_json::json!(1),
            serde_json::json!(1)
        ]
    );
}

#[tokio::test]
async fn cross_type_equality_answers_false_on_live_clickhouse_1605() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let t = "t1605_users_eq";
    setup(t).await;
    assert_eq!(
        col(&rows("UNWIND [1] AS x RETURN x = '1' AS v", t).await, "v"),
        vec![serde_json::json!(false)]
    );
    assert_eq!(
        col(&rows("UNWIND [1] AS x RETURN x <> '1' AS v", t).await, "v"),
        vec![serde_json::json!(true)]
    );
    assert_eq!(
        col(
            &rows("UNWIND [1] AS x RETURN x IN ['1'] AS v", t).await,
            "v"
        ),
        vec![serde_json::json!(false)]
    );
    assert_eq!(
        col(&rows("UNWIND ['1'] AS s RETURN s = 1 AS v", t).await, "v"),
        vec![serde_json::json!(false)]
    );
    assert_eq!(
        col(
            &rows(
                "MATCH (u:User) WHERE u.user_id = '1' RETURN count(*) AS c",
                t
            )
            .await,
            "c"
        ),
        vec![serde_json::json!(0)]
    );
}

/// Maintainer decision (VALUE_TYPES.md §1): where a type is unproved the
/// lowering keeps today's SQL exactly — float division and the dialect's
/// coercing equality, as on main before #1605.
#[tokio::test]
async fn undeclared_operands_keep_todays_sql_on_live_clickhouse_1605() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let t = "t1605_users_undeclared";
    setup(t).await;
    let schema = undeclared_schema(t);
    assert_eq!(
        col(
            &rows_over(
                "MATCH (u:User) RETURN u.user_id / 2 AS v ORDER BY u.user_id",
                &schema
            )
            .await,
            "v"
        ),
        vec![
            serde_json::json!(0.5),
            serde_json::json!(1),
            serde_json::json!(1.5)
        ]
    );
    assert_eq!(
        col(
            &rows_over(
                "MATCH (u:User) WHERE u.user_id = '1' RETURN count(*) AS c",
                &schema
            )
            .await,
            "c"
        ),
        vec![serde_json::json!(1)]
    );
}

/// A schema declaring NO types, with the column types a server discovers
/// at load: `is_active UInt8` (a flag stored as `UInt8`), a `Date` and a
/// `DateTime`.
fn discovered_schema(table: &str) -> GraphSchema {
    let config = GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live_1605\n      \
         table: {table}\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: name\n        is_active: is_active\n        \
         registration_date: registration_date\n        last_seen: last_seen\n  edges: []\n"
    ))
    .unwrap();
    let col = |n: &str, t: &str| {
        clickgraph::graph_catalog::column_info::ColumnInfo::new(n.to_string(), t.to_string())
    };
    let mut columns = clickgraph::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "live_1605",
        table,
        vec![
            col("user_id", "UInt64"),
            col("name", "String"),
            col("is_active", "UInt8"),
            col("registration_date", "Date"),
            col("last_seen", "DateTime"),
        ],
    );
    config.to_graph_schema_with_columns(&columns).unwrap()
}

/// Maintainer review round 2: a discovered `UInt8` flag compared with a
/// boolean keeps today's SQL and matches (5 active rows, not 0; `NOT`
/// inverts), a date/datetime column against a string keeps today's SQL
/// (5 rows), and division of the flag still truncates.
#[tokio::test]
async fn discovered_flag_and_dates_keep_todays_sql_on_live_clickhouse_1605() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let t = "t1605_users_discovered";
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_1605".to_string(),
        format!("DROP TABLE IF EXISTS live_1605.{t}"),
        format!(
            "CREATE TABLE live_1605.{t} (user_id UInt64, name String, is_active UInt8, \
             registration_date Date, last_seen DateTime) ENGINE = MergeTree ORDER BY user_id"
        ),
        format!(
            "INSERT INTO live_1605.{t} VALUES \
             (1, 'Alice', 1, '2021-01-01', '2021-06-01 10:00:00'), \
             (2, 'Bob', 1, '2022-01-01', '2022-06-01 10:00:00'), \
             (3, 'Carol', 1, '2023-01-01', '2023-06-01 10:00:00'), \
             (4, 'Dave', 1, '2024-01-01', '2024-06-01 10:00:00'), \
             (5, 'Erin', 1, '2025-01-01', '2025-06-01 10:00:00'), \
             (6, 'Frank', 0, '2019-01-01', '2019-06-01 10:00:00')"
        ),
    ] {
        post(&sql).await;
    }
    let schema = discovered_schema(t);
    for (q, want) in [
        (
            "MATCH (u:User) WHERE u.is_active = true RETURN count(u) AS c",
            5,
        ),
        ("MATCH (u:User {is_active: true}) RETURN count(u) AS c", 5),
        (
            "MATCH (u:User) WHERE u.is_active = false RETURN count(u) AS c",
            1,
        ),
        (
            "MATCH (u:User) WHERE NOT u.is_active = true RETURN count(u) AS c",
            1,
        ),
        (
            "MATCH (u:User) WHERE u.registration_date >= '2020-01-01' RETURN count(u) AS c",
            5,
        ),
        (
            "MATCH (u:User) WHERE u.last_seen >= '2021-01-01 00:00:00' RETURN count(u) AS c",
            5,
        ),
    ] {
        assert_eq!(
            col(&rows_over(q, &schema).await, "c"),
            vec![serde_json::json!(want)],
            "{q}"
        );
    }
    assert_eq!(
        col(
            &rows_over(
                "MATCH (u:User) RETURN u.is_active / 2 AS v ORDER BY u.user_id",
                &schema
            )
            .await,
            "v"
        ),
        vec![serde_json::json!(0); 6],
        "discovered UInt8 division must truncate (intDiv), not give 0.5"
    );
}
