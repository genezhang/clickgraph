//! #1487: component-map temporal constructors and `time()` answer on a
//! live ClickHouse instead of failing in the engine (Code 43/46), and the
//! refused forms stay loud with ClickGraph's own `Unsupported`, never a
//! ClickHouse error code. Skipped without `CLICKHOUSE_URL`, like the
//! negated-float live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: M\n      database: live_1487\n      \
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
async fn temporal_constructors_answer_on_live_clickhouse_1487() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    // The Problem rows return the Neo4j values (not Code 43/46).
    let (_, rows) = live("RETURN date({year: 2024, month: 3, day: 15}) AS v").await;
    assert_eq!(rows[0]["v"].as_str(), Some("2024-03-15"), "{rows:?}");
    let (_, rows) = live("RETURN datetime({year: 2024, month: 3, day: 15}) AS v").await;
    let v = rows[0]["v"].as_str().unwrap();
    assert!(v.starts_with("2024-03-15"), "{rows:?}");
    assert!(v.contains("00:00:00.000"), "{rows:?}");
    // The nanosecond fold lands in the fraction (not dropped, not 3ms).
    let (_, rows) = live(
        "RETURN datetime({year: 2024, month: 3, day: 15, hour: 10, minute: 30, \
         second: 5, nanosecond: 500000000}) AS v",
    )
    .await;
    let v = rows[0]["v"].as_str().unwrap();
    assert!(v.contains("10:30:05.500"), "{rows:?}");
    // The UTC form executes (its argument is the 9th, after precision).
    let (_, rows) = live("RETURN datetime({year: 2024, timezone: 'UTC'}) AS v").await;
    let v = rows[0]["v"].as_str().unwrap();
    assert!(
        v.starts_with("2024-01-01") && v.contains("00:00:00.000"),
        "{rows:?}"
    );
    let (_, rows) = live("RETURN localdatetime({year: 2024, month: 3, day: 15}) AS v").await;
    let v = rows[0]["v"].as_str().unwrap();
    assert!(v.starts_with("2024-03-15"), "{rows:?}");
    // `time()`/`localtime()`: the Neo4j value is the LocalTime 10:30:00.
    // ClickHouse 26.7 has a Time type and renders exactly that; 25.8 has
    // none, so `toTime` encodes the same time-of-day as a DateTime at
    // ClickHouse's fixed date (1970-01-02 on a UTC server). The server
    // forwards ClickHouse JSON values verbatim (no temporal re-shaping),
    // so pin the exact value and meta type per generation — a `contains`
    // check cannot tell the Neo4j value from the fixed-date encoding.
    for cypher in [
        "RETURN time('10:30:00') AS v",
        "RETURN localtime('10:30:00') AS v",
    ] {
        let (meta, rows) = live(cypher).await;
        let ty = meta[0]["type"].as_str().unwrap();
        let v = rows[0]["v"].as_str().unwrap();
        match ty {
            "Time" => assert_eq!(v, "10:30:00", "{cypher}: {meta:?} {rows:?}"),
            "DateTime" => assert_eq!(v, "1970-01-02 10:30:00", "{cypher}: {meta:?} {rows:?}"),
            other => panic!("{cypher}: unexpected meta type {other}: {meta:?} {rows:?}"),
        }
    }
    // Defaults and the full component form.
    let (_, rows) = live("RETURN date({year: 2024}) AS v").await;
    assert_eq!(rows[0]["v"].as_str(), Some("2024-01-01"), "{rows:?}");
    let (_, rows) =
        live("RETURN datetime({year: 2024, month: 3, day: 15, hour: 10, minute: 30}) AS v").await;
    let v = rows[0]["v"].as_str().unwrap();
    assert!(
        v.starts_with("2024-03-15") && v.contains("10:30:00"),
        "{rows:?}"
    );
    // The epochmillis identity path is unchanged (the value itself).
    let (_, rows) = live("RETURN datetime({epochMillis: 1710000000000}) AS v").await;
    assert_eq!(rows[0]["v"].as_i64(), Some(1710000000000), "{rows:?}");

    // Refused forms stay loud with ClickGraph's `Unsupported` at
    // translation — no SQL reaches ClickHouse, so no CH error code.
    for (cypher, why) in [
        (
            "RETURN datetime({year: 2024, timezone: '+01:00'}) AS v",
            "temporal map",
        ),
        ("RETURN datetime({month: 3}) AS v", "temporal map"),
        (
            "RETURN datetime({epochseconds: 1700000000}) AS v",
            "temporal map",
        ),
        ("RETURN time('10:30:00+01:00') AS v", "time()"),
        ("RETURN time('10:30:00Z') AS v", "time()"),
        ("RETURN time({hour: 10, minute: 30}) AS v", "temporal map"),
    ] {
        let err =
            clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap_err();
        assert!(err.contains(why), "{cypher}: {err}");
        assert!(
            !err.contains("Code 43") && !err.contains("Code 46"),
            "{cypher}: {err}"
        );
    }
}
