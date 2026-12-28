//! #504: an array-valued embedded end counts its elements on a live
//! ClickHouse (25.8 and 26.7 alike): `count(rip)` is the answer count,
//! an empty `answers` array counts 0 under OPTIONAL MATCH (the LEFT JOIN
//! NULL-extends it) and gives no row under a plain MATCH, and
//! `collect(rip.ip)` flattens.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: coupled504_live
graph_schema:
  nodes:
    - label: IP
      database: live504
      table: dns
      node_id: id.orig_h
      property_mappings: {}
      from_node_properties: { ip: id.orig_h }
    - label: Domain
      database: live504
      table: dns
      node_id: name
      property_mappings: {}
      from_node_properties: { name: query }
      to_node_properties: { name: query }
    - label: ResolvedIP
      database: live504
      table: dns
      node_id: answers
      property_mappings: {}
      column_types: {answers: "Array(String)"}
      to_node_properties: { ip: answers }
  edges:
    - type: REQUESTED
      database: live504
      table: dns
      from_id: id.orig_h
      to_id: query
      from_node: IP
      to_node: Domain
      edge_id: uid
      property_mappings: { uid: uid }
    - type: RESOLVED_TO
      database: live504
      table: dns
      from_id: query
      to_id: answers
      from_node: Domain
      to_node: ResolvedIP
      edge_id: [uid, answers]
      property_mappings: { uid: uid }
"#,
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
        "CREATE DATABASE IF NOT EXISTS live504",
        "DROP TABLE IF EXISTS live504.dns",
        "CREATE TABLE live504.dns (uid UInt64, `id.orig_h` String, query String, \
         answers Array(String)) ENGINE = MergeTree ORDER BY uid",
        "INSERT INTO live504.dns VALUES \
         (1, '192.168.1.10', 'cdn.example.com', ['93.184.216.34', '93.184.216.35']), \
         (2, '192.168.1.10', 'example.com', ['93.184.216.34']), \
         (3, '192.168.1.10', 'nx.example', []), \
         (4, '10.0.0.1', 'lonely.example', [])",
    ] {
        post(sql).await;
    }
}

#[tokio::test]
async fn an_array_valued_coupled_end_counts_elements_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    // The issue's query (#504): 2 answers count 2, 1 counts 1, an empty
    // array and a domain with no answering row count 0 (Neo4j's values).
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN a.ip, d.name, count(rip) AS cnt ORDER BY d.name",
    )
    .await;
    let counts: Vec<(String, i64)> = got
        .iter()
        .map(|r| {
            (
                r["d.name"].as_str().unwrap().to_string(),
                r["cnt"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("cdn.example.com".to_string(), 2),
            ("example.com".to_string(), 1),
            ("lonely.example".to_string(), 0),
            ("nx.example".to_string(), 0),
        ],
        "{got:?}"
    );
    // The plain MATCH agrees per domain (the empty rows give no edge row),
    // and collect(rip.ip) is the flat list of IPs, not of arrays.
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN d.name, count(rip) AS cnt ORDER BY d.name",
    )
    .await;
    let counts: Vec<(String, i64)> = got
        .iter()
        .map(|r| {
            (
                r["d.name"].as_str().unwrap().to_string(),
                r["cnt"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("cdn.example.com".to_string(), 2),
            ("example.com".to_string(), 1)
        ],
        "{got:?}"
    );
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN d.name, collect(rip.ip) AS ips ORDER BY d.name",
    )
    .await;
    let by_name: std::collections::HashMap<String, Vec<String>> = got
        .iter()
        .map(|r| {
            (
                r["d.name"].as_str().unwrap().to_string(),
                r["ips"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_string())
                    .collect(),
            )
        })
        .collect();
    let mut cdn = by_name["cdn.example.com"].clone();
    cdn.sort();
    assert_eq!(cdn, ["93.184.216.34", "93.184.216.35"], "{got:?}");
    assert_eq!(by_name["example.com"], ["93.184.216.34"], "{got:?}");
    assert!(!by_name.contains_key("nx.example"), "{got:?}");
    post("DROP TABLE IF EXISTS live504.dns").await;
}
