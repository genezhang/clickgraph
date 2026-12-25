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

async fn rows(cypher: &str, table: &str) -> Vec<Value> {
    let sql =
        clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema(table)).unwrap();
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
