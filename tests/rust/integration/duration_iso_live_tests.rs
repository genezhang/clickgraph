//! #1068 remainder: ISO duration values and datetime fraction trimming on a
//! live ClickHouse.
//!
//! The flag-off rows run in this process (the ISO flag is default-off; the
//! process-wide opt-in is set once at server startup from
//! `CLICKGRAPH_DATETIME_ISO8601`, the production path the flag-on rows in
//! the PR report exercise through the server binary). Flag-off output must
//! be byte-identical to before #1068's remainder; the bare duration is
//! `P2DT3H` on every transport; `datetime + duration` is unchanged.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt; // for `oneshot`

use clickgraph::config::ServerConfig;
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;
use clickgraph::server::bolt_protocol::handler::BoltHandler;
use clickgraph::server::bolt_protocol::messages::{signatures, BoltMessage, BoltValue};
use clickgraph::server::bolt_protocol::{BoltConfig, BoltContext, BOLT_VERSION_5_1};
use clickgraph::server::{build_router, AppState, GLOBAL_SCHEMAS};

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: M\n      database: live_1068\n      \
         table: m\n      node_id: id\n      property_mappings:\n        id: id\n  edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// An executor that really posts the SQL to the live ClickHouse, in the
/// session every production executor runs (the `session_settings()` of the
/// active dialect context, flag included when opted in).
struct PostingExecutor;

#[async_trait]
impl QueryExecutor for PostingExecutor {
    async fn execute_json(
        &self,
        sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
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
            .map_err(|e| ExecutorError::Io(e.to_string()))?;
        let text = response
            .text()
            .await
            .map_err(|e| ExecutorError::Io(e.to_string()))?;
        let parsed: Value = serde_json::from_str(&text)
            .map_err(|e| ExecutorError::QueryFailed(format!("{e}: {text}")))?;
        Ok(parsed["data"].as_array().cloned().unwrap_or_default())
    }

    async fn execute_text(
        &self,
        sql: &str,
        _format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        Ok(serde_json::to_string(&self.execute_json(sql, None).await?).unwrap())
    }
}

async fn live_rows(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    PostingExecutor.execute_json(&sql, None).await.unwrap()
}

/// Whether CH rejects `cypher` (25.8 answers a JSON exception envelope →
/// no rows; 26.7 answers plain text → executor error). The composed
/// interval-product spelling is main-identical either way.
async fn live_rejected(cypher: &str) -> bool {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    match PostingExecutor.execute_json(&sql, None).await {
        Ok(rows) => rows.is_empty(),
        Err(_) => true,
    }
}

async fn ensure_default_schema() {
    let _ = GLOBAL_SCHEMAS.set(tokio::sync::RwLock::new(HashMap::new()));
    let schema = GraphSchemaConfig::from_yaml_file(
        "benchmarks/social_network/schemas/social_benchmark.yaml",
    )
    .expect("load benchmark schema")
    .to_graph_schema()
    .expect("convert benchmark schema");
    let mut map = GLOBAL_SCHEMAS.get().unwrap().write().await;
    map.entry("default".to_string()).or_insert(schema);
}

fn test_state() -> AppState {
    AppState {
        executor: Arc::new(PostingExecutor),
        clickhouse_client: None,
        config: ServerConfig::default(),
        query_semaphore: None,
        pool: None,
        schema_store: Arc::new(clickgraph::server::schema_registry::SchemaStore::Off),
        schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
        schema_restore: std::sync::Arc::new(
            clickgraph::server::schema_registry::SchemaRestoreProgress::new(),
        ),
        security: Arc::new(clickgraph::server::security::SecurityServices::env_default()),
    }
}

#[tokio::test]
async fn duration_and_datetime_iso_values_on_live_clickhouse_1068() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    // This process never opted in: the flag is off, so datetime output is
    // byte-identical to before the #1068 remainder (space separator,
    // untrimmed `.000` fraction).
    assert!(!clickgraph::server::query_context::datetime_iso8601());

    let rows = live_rows("RETURN toString(datetime('2024-03-15T10:30:00')) AS s").await;
    assert_eq!(rows[0]["s"], json!("2024-03-15 10:30:00.000"), "{rows:?}");

    let rows = live_rows("RETURN datetime('2024-03-15T10:30:00') AS d").await;
    assert_eq!(rows[0]["d"], json!("2024-03-15 10:30:00.000"), "{rows:?}");

    // Bare duration: the ISO string, flag-independent (#1068).
    let rows = live_rows("RETURN duration({days: 2, hours: 3}) AS d").await;
    assert_eq!(rows[0]["d"], json!("P2DT3H"), "{rows:?}");

    // datetime + duration is unchanged (interval arithmetic).
    let rows = live_rows("RETURN datetime('2024-03-15T10:30:00') + duration({days: 1}) AS d").await;
    assert_eq!(rows[0]["d"], json!("2024-03-16 10:30:00.000"), "{rows:?}");

    // Round 1: products/quotients of one duration keep main's interval
    // spelling and compose into temporal `+` at the SQL level — verified
    // live: CH itself rejects `Interval * Int` / `Interval / Int`
    // (Code 43), exactly as main's identical SQL did. The spelling is
    // main-identical; making the product execute would need
    // component-scalar folding (semantics drift for `/`), out of F1 scope.
    assert!(
        live_rejected("RETURN datetime('2024-03-15T10:30:00') + duration({days: 1}) * 2 AS d")
            .await
    );
    assert!(
        live_rejected("RETURN datetime('2024-03-15T10:30:00') + duration({days: 2}) / 2 AS d")
            .await
    );
    // Bare `-duration` keeps main's interval spelling end-to-end (the
    // epoch-millis round-trip of `0 - toIntervalDay(1)`).
    let rows = live_rows("RETURN -duration({days: 1}) AS d").await;
    assert_eq!(rows[0]["d"], json!(-86400000), "{rows:?}");

    // Round 1: weeks fold into `.days` access, agreeing with the bare value.
    let rows = live_rows("RETURN duration({weeks: 2}).days AS d").await;
    assert_eq!(rows[0]["d"], json!(14), "{rows:?}");
    let rows = live_rows("RETURN duration({weeks: 2}).weeks AS d").await;
    assert_eq!(rows[0]["d"], json!(2), "{rows:?}");

    // Round 2 (review): a carried duration stays an interval inside the
    // query, so date arithmetic works however the duration arrived.
    for (q, want) in [
        (
            "WITH duration({days: 2}) AS x RETURN date('2024-01-01') + x AS d",
            "2024-01-03",
        ),
        (
            "UNWIND [duration({days: 1})] AS x RETURN date('2024-01-01') + x AS d",
            "2024-01-02",
        ),
        (
            "WITH [duration({days: 1})] AS l RETURN date('2024-01-01') + l[0] AS d",
            "2024-01-02",
        ),
        (
            "RETURN date('2024-01-01') + CASE WHEN true THEN duration({days: 1}) \
             ELSE duration({days: 2}) END AS d",
            "2024-01-02",
        ),
        (
            "RETURN date('2024-01-01') + coalesce(null, duration({days: 1})) AS d",
            "2024-01-02",
        ),
    ] {
        let rows = live_rows(q).await;
        assert_eq!(rows[0]["d"], json!(want), "{q}\n{rows:?}");
    }

    // Round 2 (review): component reads convert within their group.
    for (q, want) in [
        ("RETURN duration({minutes: 90}).hours AS d", 1),
        ("RETURN duration({hours: 2}).minutes AS d", 120),
        ("RETURN duration({years: 2}).months AS d", 24),
        ("RETURN duration({months: 14}).years AS d", 1),
        ("RETURN duration({hours: 1}).seconds AS d", 3600),
        (
            "RETURN duration({seconds: 1, milliseconds: 500}).nanoseconds AS d",
            1500000000,
        ),
    ] {
        let rows = live_rows(q).await;
        assert_eq!(rows[0]["d"], json!(want), "{q}\n{rows:?}");
    }

    // Round 2 (review): equality compares normalized group totals, and
    // toString(duration) is still the ISO text.
    let rows = live_rows("RETURN duration({years: 1}) = duration({months: 12}) AS e").await;
    assert_eq!(rows[0]["e"], json!(true), "{rows:?}");
    let rows = live_rows("RETURN duration({years: 1}) IN [duration({months: 12})] AS e").await;
    assert_eq!(rows[0]["e"], json!(true), "{rows:?}");
    let rows = live_rows("RETURN toString(duration({days: 2, hours: 3})) AS s").await;
    assert_eq!(rows[0]["s"], json!("P2DT3H"), "{rows:?}");

    // HTTP transport: the same production router seam, live executor.
    ensure_default_schema().await;
    let app = build_router(test_state(), &ServerConfig::default());
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/query")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "query": "RETURN duration({days: 2, hours: 3}) AS d" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["results"][0]["d"], json!("P2DT3H"), "{body}");

    // Bolt transport: RUN/PULL over the real handler, live executor.
    let context = Arc::new(std::sync::Mutex::new(BoltContext::new()));
    context.lock().unwrap().set_version(BOLT_VERSION_5_1);
    let config = Arc::new(BoltConfig::default());
    let authenticator = Arc::new(clickgraph::server::bolt_protocol::auth::Authenticator::new(
        config.enable_auth,
        config.default_user.clone(),
    ));
    let mut handler = BoltHandler::new(
        context,
        config,
        Arc::new(PostingExecutor),
        Arc::new(clickgraph::server::security::SecurityServices::env_default()),
        authenticator,
        Arc::new(clickgraph::server::schema_registry::SchemaRestoreProgress::new()),
        "127.0.0.1:0".to_string(),
    );
    let hello = BoltMessage::new(
        signatures::HELLO,
        vec![BoltValue::Json(Value::Object(serde_json::Map::from_iter(
            [(
                "user_agent".to_string(),
                Value::String("test/1".to_string()),
            )],
        )))],
    );
    let r = handler.handle_message(hello).await.unwrap();
    assert_eq!(r[0].signature, signatures::SUCCESS);
    let r = handler
        .handle_message(BoltMessage::new(signatures::LOGON, vec![]))
        .await
        .unwrap();
    assert_eq!(r[0].signature, signatures::SUCCESS);
    let r = handler
        .handle_message(BoltMessage::run(
            "RETURN duration({days: 2, hours: 3}) AS d".to_string(),
            HashMap::new(),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r[0].signature, signatures::SUCCESS, "{r:?}");
    let r = handler
        .handle_message(BoltMessage::pull(-1, None))
        .await
        .unwrap();
    let record = r
        .iter()
        .find(|m| m.signature == signatures::RECORD)
        .expect("a RECORD");
    assert!(
        matches!(
            &record.fields[0],
            BoltValue::Json(Value::String(s)) if s == "P2DT3H"
        ),
        "{record:?}"
    );
}
