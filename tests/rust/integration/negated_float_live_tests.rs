//! #1606: a negated float literal in the [2^63, 2^64) band answers as
//! Float64 on a live ClickHouse, not wrapped modulo 2^64.
//!
//! The unit tests only see the SQL text (`0 - 1e19`); only a real
//! ClickHouse shows it parses the scientific token as Float64 and
//! subtracts in float. Skipped without `CLICKHOUSE_URL`, like the
//! schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: M\n      database: live_1606\n      \
         table: m\n      node_id: id\n      property_mappings:\n        id: id\n  edges: []\n",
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

/// (result meta, rows) of the generated SQL for `cypher`, live.
async fn live(cypher: &str) -> (Value, Vec<Value>) {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    (
        json["meta"].clone(),
        json["data"].as_array().unwrap().clone(),
    )
}

#[tokio::test]
async fn negated_band_float_answers_float_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    // -1e19 answers -1e19, typed Float64 (not the wrapped UInt64
    // subtraction 8446744073709551616).
    let (meta, rows) = live("RETURN -1e19 AS v").await;
    assert_eq!(rows[0]["v"].as_f64(), Some(-1e19_f64), "{rows:?}");
    assert_eq!(meta[0]["type"], "Float64", "{meta:?}");

    let (_, rows) = live("RETURN toString(-1e19) AS s").await;
    let s = rows[0]["s"].as_str().unwrap();
    assert!(s.starts_with('-'), "{rows:?}");

    // Below the band the spelling is unchanged and still answers right.
    let (_, rows) = live("UNWIND [-1.0e18] AS x RETURN x").await;
    assert_eq!(rows[0]["x"].as_f64(), Some(-1e18_f64), "{rows:?}");
}
