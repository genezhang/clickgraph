//! `GET /capabilities` + the additive `config_content` on
//! `GET /schemas/{name}` (schema bundle export/import). Drives the real
//! router via `tower::ServiceExt::oneshot` with a stub executor — no
//! ClickHouse needed.

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt; // for `oneshot`

use clickgraph::config::ServerConfig;
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::procedures::ProcedureRegistry;
use clickgraph::server::{build_router, AppState};

struct StubExecutor;

#[async_trait]
impl QueryExecutor for StubExecutor {
    async fn execute_json(
        &self,
        _sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        Ok(vec![])
    }
    async fn execute_text(
        &self,
        _sql: &str,
        _format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        Ok(String::new())
    }
}

fn test_state(config: ServerConfig) -> AppState {
    AppState {
        executor: Arc::new(StubExecutor),
        clickhouse_client: None,
        config,
        query_semaphore: None,
        pool: None,
        schema_store: Arc::new(clickgraph::server::schema_registry::SchemaStore::Off),
        schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
        schema_restore: Arc::new(clickgraph::server::schema_registry::SchemaRestoreProgress::new()),
        security: std::sync::Arc::new(clickgraph::server::security::SecurityServices::env_default()),
    }
}

async fn get_json(config: ServerConfig, uri: &str) -> (StatusCode, Value) {
    let app = build_router(test_state(config.clone()), &config);
    let resp = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("read body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn capabilities_echoes_live_config_and_registry() {
    let config = ServerConfig {
        http_port: 17475,
        bolt_port: 17687,
        bolt_enabled: false,
        max_concurrent_queries: 7,
        max_request_body_bytes: 12345,
        query_timeout_secs: 42,
        max_bolt_connections: 9,
        schema_replay_max_rows: 11,
        schema_replay_max_bytes: 999,
        ..ServerConfig::default()
    };
    let (status, body) = get_json(config, "/capabilities").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    assert_eq!(body["version"], json!(env!("CARGO_PKG_VERSION")));
    assert_eq!(body["http"]["port"], json!(17475));
    assert_eq!(body["bolt"]["port"], json!(17687));
    assert_eq!(body["bolt"]["enabled"], json!(false));

    // Dialects: what was compiled in, plus the ACTIVE server dialect
    // (the `query_context` server dialect this process serves with).
    let compiled = body["dialects"]["compiled"]
        .as_array()
        .expect("dialects.compiled array");
    assert!(compiled.iter().any(|d| d == "clickhouse"), "{compiled:?}");
    if cfg!(feature = "databricks") {
        assert!(compiled.iter().any(|d| d == "databricks"), "{compiled:?}");
    }
    let active = body["dialects"]["active"]
        .as_str()
        .expect("dialects.active");
    assert_eq!(
        active,
        clickgraph::server::query_context::get_server_dialect().as_str(),
        "active dialect is the process server dialect: {body}"
    );

    let limits = &body["limits"];
    assert_eq!(limits["max_concurrent_queries"], json!(7));
    assert_eq!(limits["max_request_body_bytes"], json!(12345));
    assert_eq!(limits["query_timeout_secs"], json!(42));
    assert_eq!(limits["max_bolt_connections"], json!(9));
    assert_eq!(limits["schema_replay_max_rows"], json!(11));
    assert_eq!(limits["schema_replay_max_bytes"], json!(999));

    for key in ["tls_compiled", "tls_enabled", "embedded", "databricks"] {
        assert!(body["features"][key].is_boolean(), "features.{key}: {body}");
    }
    assert_eq!(
        body["features"]["tls_compiled"],
        json!(cfg!(feature = "tls"))
    );

    // Procedures: the live registry PLUS the non-registry procedures
    // people look for (SQL-routed search/export, in-query
    // subgraphNodes, gds.* host segments) — sorted, name only (the
    // registry carries no argument metadata, so no fake `name()`
    // signatures), each entry marking where it is served from.
    let mut expected: Vec<String> = ProcedureRegistry::new()
        .names()
        .into_iter()
        .map(str::to_string)
        .collect();
    for extra in [
        "db.index.vector.queryNodes",
        "db.index.fulltext.queryNodes",
        "apoc.export.csv.query",
        "apoc.export.json.query",
        "apoc.export.parquet.query",
        "apoc.path.subgraphNodes",
        "gds.graph.project.cypher",
        "gds.graph.drop",
        "gds.shortestPath.dijkstra.stream",
    ] {
        assert!(
            !expected.iter().any(|n| n == extra),
            "{extra} must be a non-registry procedure (else this pin is stale)"
        );
        expected.push(extra.to_string());
    }
    expected.sort();
    expected.dedup();
    let procs = body["procedures"].as_array().expect("procedures array");
    assert!(!procs.is_empty());
    let got: Vec<String> = procs
        .iter()
        .map(|p| p["name"].as_str().expect("procedure name").to_string())
        .collect();
    assert_eq!(
        got, expected,
        "procedures must cover the registry + non-registry lookups, sorted, unique"
    );
    for p in procs {
        assert!(
            p.get("signature").is_none(),
            "no fabricated signature field: {p}"
        );
        assert!(
            p["source"].as_str().is_some_and(|s| !s.is_empty()),
            "every entry marks its source: {p}"
        );
    }
    let source_of = |name: &str| {
        procs
            .iter()
            .find(|p| p["name"] == name)
            .and_then(|p| p["source"].as_str())
            .map(str::to_string)
    };
    assert_eq!(source_of("db.labels").as_deref(), Some("registry"));
    assert_eq!(
        source_of("db.index.vector.queryNodes").as_deref(),
        Some("sql")
    );
    assert_eq!(source_of("gds.graph.drop").as_deref(), Some("host_segment"));
}

/// The globals a POST /schemas/load needs (same get_or_init pattern the
/// schema-registry suite uses).
async fn ensure_globals() {
    use clickgraph::server::{GLOBAL_SCHEMAS, GLOBAL_SCHEMA_CONFIGS};
    let _ = GLOBAL_SCHEMAS
        .get_or_init(|| async { tokio::sync::RwLock::new(std::collections::HashMap::new()) })
        .await;
    let _ = GLOBAL_SCHEMA_CONFIGS
        .get_or_init(|| async { tokio::sync::RwLock::new(std::collections::HashMap::new()) })
        .await;
    let _ = clickgraph::server::graph_catalog::initialize_global_schema(None, false).await;
}

fn tiny_yaml(name: &str) -> String {
    format!(
        "name: {name}\n\
         graph_schema:\n\
         \x20 nodes:\n\
         \x20   - label: Doc\n\
         \x20     database: mutation_tests\n\
         \x20     table: it_dummy_table\n\
         \x20     node_id: id\n\
         \x20     property_mappings:\n\
         \x20       id: id\n\
         \x20 edges: []"
    )
}

#[tokio::test]
async fn get_schema_carries_config_content_that_round_trips() {
    ensure_globals().await;
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let name = format!(
        "cap_bundle_{}_{}",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );

    let config = ServerConfig::default();
    let app = build_router(test_state(config.clone()), &config);
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/schemas/load")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "schema_name": name, "config_content": tiny_yaml(&name) }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Default GET is config-free (the pre-bundle shape — a read-tier
    // caller must never see embedded credentials).
    let (status, body) = get_json(ServerConfig::default(), &format!("/schemas/{name}")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body.get("config_content").is_none(),
        "default GET carries no config_content: {body}"
    );

    // Only ?config=true asks for the config (admin-gated under RBAC; this
    // state has RBAC off, which is the trusted single-tenant mode).
    let (status, body) = get_json(
        ServerConfig::default(),
        &format!("/schemas/{name}?config=true"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let yaml = body["config_content"]
        .as_str()
        .expect("config_content present when ?config=true for an loaded schema");
    let parsed: GraphSchemaConfig =
        serde_yaml::from_str(yaml).expect("config_content is valid schema YAML");
    assert_eq!(parsed.graph_schema.nodes.len(), 1);
    assert_eq!(parsed.graph_schema.nodes[0].label, "Doc");

    for value in ["TRUE", "True"] {
        let (status, body) = get_json(
            ServerConfig::default(),
            &format!("/schemas/{name}?config={value}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "config={value} body: {body}");
        assert!(
            body.get("config_content").is_some(),
            "config_content present when ?config={value}: {body}"
        );
    }
    let (status, body) = get_json(
        ServerConfig::default(),
        &format!("/schemas/{name}?config=garbage"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body.get("config_content").is_none(),
        "garbage config value excludes config_content: {body}"
    );

    // Unknown schema keeps the pre-existing 404 shape.
    let (status, _) = get_json(
        ServerConfig::default(),
        "/schemas/no_such_schema_cap_bundle_xyz",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
