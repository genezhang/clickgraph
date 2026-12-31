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
         table: m\n      node_id: id\n      property_mappings:\n        id: id\n    - label: User\n      \
         database: live_1487\n      table: users\n      node_id: id\n      property_mappings:\n        \
         id: id\n    - label: TY\n      database: live_1487\n      table: tys\n      node_id: id\n      \
         property_mappings:\n        id: id\n        dt: dt\n  edges: []\n",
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
    // `time()`/`localtime()`: the Neo4j value is the LocalTime 10:30:00,
    // and the server forwards ClickHouse JSON verbatim (no temporal
    // re-shaping), so the spelling must render exactly that here.
    // Plain `toTime` does not: it rejects a String on 25.8 (Code 43)
    // and, through the parse, renders 25.8's fixed-date DateTime
    // (`1970-01-02 10:30:00`); on 26.7 it renders its new Time type.
    // The formatted-String spelling is exact on both generations, so
    // pin exact value + meta per version (discriminated by `version()`):
    // a regression to either typed encoding fails the meta assertion.
    // #1629 round 2: the NULL-safe `OrNull` parse makes the meta type
    // `Nullable(String)` (was `String`); the value is unchanged.
    let version_json: Value =
        serde_json::from_str(&post("SELECT version() AS v FORMAT JSON").await).unwrap();
    let version = version_json["data"][0]["v"].as_str().unwrap().to_string();
    let generation = version.split('.').take(2).collect::<Vec<_>>().join(".");
    for cypher in [
        "RETURN time('10:30:00') AS v",
        "RETURN localtime('10:30:00') AS v",
    ] {
        let (meta, rows) = live(cypher).await;
        let ty = meta[0]["type"].as_str().unwrap();
        let v = rows[0]["v"].as_str().unwrap();
        // Per-generation exact expectation: identical on 25.8 and 26.7
        // because the spelling is version-unified (see above) — spelled
        // out per arm so a typed-encoding regression fails by name.
        match generation.as_str() {
            "25.8" => {
                assert_eq!(
                    ty, "Nullable(String)",
                    "{cypher} on 25.8: {meta:?} {rows:?}"
                );
                assert_eq!(v, "10:30:00", "{cypher} on 25.8: {meta:?} {rows:?}");
            }
            "26.7" => {
                assert_eq!(
                    ty, "Nullable(String)",
                    "{cypher} on 26.7: {meta:?} {rows:?}"
                );
                assert_eq!(v, "10:30:00", "{cypher} on 26.7: {meta:?} {rows:?}");
            }
            other => {
                assert_eq!(
                    ty, "Nullable(String)",
                    "{cypher} on {other}: {meta:?} {rows:?}"
                );
                assert_eq!(v, "10:30:00", "{cypher} on {other}: {meta:?} {rows:?}");
            }
        }
    }
    // A component of `time()` reads the typed form (exact value live).
    let (_, rows) = live("RETURN time('10:30:00').hour AS v").await;
    assert_eq!(rows[0]["v"].as_i64(), Some(10), "{rows:?}");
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

    // #1629 round 2: the time spelling is NULL-safe — a NULL input (a
    // literal null, an UNWIND element, or an unmatched OPTIONAL MATCH
    // property) answers NULL, never a ClickHouse Code 70/41/349.
    let (_, rows) = live("RETURN localtime(null) AS v").await;
    assert!(rows[0]["v"].is_null(), "localtime(null): {rows:?}");
    let (_, rows) = live("UNWIND ['10:30:15', null] AS s RETURN localtime(s) AS v").await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["v"].as_str(), Some("10:30:15"), "{rows:?}");
    assert!(rows[1]["v"].is_null(), "{rows:?}");
    post("CREATE DATABASE IF NOT EXISTS live_1487").await;
    post("DROP TABLE IF EXISTS live_1487.users").await;
    post("CREATE TABLE live_1487.users (id UInt64) ENGINE = MergeTree ORDER BY id").await;
    post("INSERT INTO live_1487.users VALUES (1)").await;
    post("DROP TABLE IF EXISTS live_1487.tys").await;
    post(
        "CREATE TABLE live_1487.tys (id UInt64, dt Nullable(String)) ENGINE = MergeTree ORDER BY id",
    )
    .await;
    let (_, rows) =
        live("MATCH (u:User) OPTIONAL MATCH (t:TY {id: 99}) RETURN localtime(t.dt) AS v").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0]["v"].is_null(), "OPTIONAL MATCH localtime: {rows:?}");
    // A component of a NULL time is NULL too.
    let (_, rows) = live("RETURN time(null).hour AS v").await;
    assert!(rows[0]["v"].is_null(), "time(null).hour: {rows:?}");

    // #1629 round 2: duration arithmetic on a time wraps at midnight and
    // stays a time (the interval applies before the time-of-day format).
    for (cypher, want) in [
        (
            "RETURN localtime('10:30:15') + duration({hours: 1}) AS v",
            "11:30:15",
        ),
        (
            "RETURN localtime('10:30:15') - duration({hours: 1}) AS v",
            "09:30:15",
        ),
        (
            "RETURN duration({hours: 1}) + localtime('10:30:15') AS v",
            "11:30:15",
        ),
        (
            "RETURN localtime('23:30:15') + duration({hours: 2}) AS v",
            "01:30:15",
        ),
    ] {
        let (_, rows) = live(cypher).await;
        assert_eq!(rows[0]["v"].as_str(), Some(want), "{cypher}: {rows:?}");
    }

    // #1629 round 2: `makeDate32` spells 1900 exactly (the old `makeDate`
    // clamped it to 1970-01-01).
    let (_, rows) = live("RETURN date({year: 1900, month: 1, day: 1}) AS v").await;
    assert_eq!(rows[0]["v"].as_str(), Some("1900-01-01"), "{rows:?}");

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
        // #1629 round 2: literal out-of-range components are refused at
        // lowering, never silently clamped/rolled by the engine.
        (
            "RETURN date({year: 2024, month: 13, day: 1}) AS v",
            "temporal map",
        ),
        (
            "RETURN date({year: 2024, month: 2, day: 30}) AS v",
            "temporal map",
        ),
        (
            "RETURN date({year: 2023, month: 2, day: 29}) AS v",
            "temporal map",
        ),
        (
            "RETURN datetime({year: 1800, month: 1, day: 1}) AS v",
            "temporal map",
        ),
        (
            "RETURN datetime({year: 2024, month: 1, day: 1, hour: 25}) AS v",
            "temporal map",
        ),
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
