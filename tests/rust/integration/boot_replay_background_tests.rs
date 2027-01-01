//! Background boot replay (`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND`): with the
//! flag on, `/health` carries `schema_restore`, `/ready` reports progress,
//! and a named-schema request for a not-yet-restored schema answers 503
//! instead of 404. With the flag off, `/health` is byte-identical to a
//! server without the feature. Drives the real router via
//! `tower::ServiceExt::oneshot` with a stub executor — no ClickHouse or
//! live listener required (the progress state is driven directly).

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::Value;
use tower::ServiceExt; // for `oneshot`

use clickgraph::config::{CliConfig, ServerConfig};
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::server::schema_registry::{SchemaRestoreProgress, SchemaStore};
use clickgraph::server::{build_router, AppState};

/// Minimal executor — these endpoints never invoke it.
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

fn flag_on_config() -> ServerConfig {
    ServerConfig {
        schema_replay_background: true,
        ..ServerConfig::default()
    }
}

fn test_state(config: ServerConfig, progress: Arc<SchemaRestoreProgress>) -> AppState {
    AppState {
        executor: Arc::new(StubExecutor),
        clickhouse_client: None,
        config,
        query_semaphore: None,
        pool: None,
        schema_store: Arc::new(SchemaStore::Off),
        schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
        schema_restore: progress,
        security: std::sync::Arc::new(clickgraph::server::security::SecurityServices::env_default()),
    }
}

/// Ensure the global schema registries exist (idempotent across the shared
/// test binary; same pattern the schema-registry suite uses).
async fn ensure_global_schemas() {
    use clickgraph::server::graph_catalog::initialize_global_schema;
    use clickgraph::server::{GLOBAL_SCHEMAS, GLOBAL_SCHEMA_CONFIGS};
    let _ = GLOBAL_SCHEMAS
        .get_or_init(|| async { tokio::sync::RwLock::new(std::collections::HashMap::new()) })
        .await;
    let _ = GLOBAL_SCHEMA_CONFIGS
        .get_or_init(|| async { tokio::sync::RwLock::new(std::collections::HashMap::new()) })
        .await;
    let _ = initialize_global_schema(None, false).await;
}

async fn get_json(
    app: axum::Router,
    method: &str,
    uri: &str,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("read body");
    let json: Value = serde_json::from_slice(&bytes).expect("JSON body");
    (status, headers, json)
}

#[test]
#[serial_test::serial]
fn schema_replay_background_env_parses_in_from_cli_and_from_env() {
    // The `rbac_http_header_trust` pattern: env-only knob read by BOTH
    // startup paths, default off.
    fn test_cli_config() -> CliConfig {
        CliConfig {
            http_host: "127.0.0.1".to_string(),
            http_port: 17475,
            bolt_host: "127.0.0.1".to_string(),
            bolt_port: 17687,
            bolt_enabled: true,
            max_cte_depth: 100,
            validate_schema: false,
            neo4j_compat_mode: false,
            daemon: false,
            embedded: false,
            databricks: false,
            query_timeout_secs: 300,
            max_request_body_bytes: 1_048_576,
            max_concurrent_queries: 64,
            max_bolt_connections: 256,
        }
    }
    // SAFETY: `#[serial]` keeps this test from overlapping another test
    // that mutates the process environment.
    unsafe { std::env::remove_var("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND") };
    assert!(!ServerConfig::from_env().unwrap().schema_replay_background);
    assert!(
        !ServerConfig::from_cli(test_cli_config())
            .unwrap()
            .schema_replay_background
    );
    // SAFETY: still inside the serialized test.
    unsafe { std::env::set_var("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND", "true") };
    assert!(ServerConfig::from_env().unwrap().schema_replay_background);
    assert!(
        ServerConfig::from_cli(test_cli_config())
            .unwrap()
            .schema_replay_background,
        "from_cli reads the same env knob"
    );
    // SAFETY: still serialized; the test restores the variable.
    unsafe { std::env::remove_var("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND") };
}

#[tokio::test]
async fn health_flag_off_has_no_schema_restore_field() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let app = build_router(
        test_state(ServerConfig::default(), progress),
        &ServerConfig::default(),
    );
    let (status, _, body) = get_json(app, "GET", "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        serde_json::json!({
            "service": "clickgraph",
            "status": "healthy",
            "version": env!("CARGO_PKG_VERSION")
        }),
        "flag off: /health stays byte-identical (no schema_restore field)"
    );
}

#[tokio::test]
async fn health_flag_on_reports_off_in_progress_complete() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let cfg = flag_on_config();
    let app = build_router(test_state(cfg.clone(), progress.clone()), &cfg);
    let (_, _, body) = get_json(app.clone(), "GET", "/health").await;
    assert_eq!(body["schema_restore"], "off");

    progress.begin();
    progress.set_total(3);
    progress.note_restored();
    let (_, _, body) = get_json(app.clone(), "GET", "/health").await;
    assert_eq!(body["schema_restore"], "in_progress");

    progress.finish();
    let (_, _, body) = get_json(app, "GET", "/health").await;
    assert_eq!(body["schema_restore"], "complete");
}

#[tokio::test]
async fn ready_transitions_with_progress() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let cfg = flag_on_config();
    let app = build_router(test_state(cfg.clone(), progress.clone()), &cfg);

    // Not needed / not started: ready.
    let (status, _, body) = get_json(app.clone(), "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({ "status": "ready" }));

    progress.begin();
    progress.set_total(3);
    progress.note_restored();
    let (status, _, body) = get_json(app.clone(), "GET", "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({ "status": "restoring", "restored": 1, "total": 3 })
    );

    progress.finish();
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({ "status": "ready" }));
}

#[tokio::test]
async fn ready_flag_off_always_200() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let app = build_router(
        test_state(ServerConfig::default(), progress),
        &ServerConfig::default(),
    );
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({ "status": "ready" }));
}

#[tokio::test]
async fn unknown_schema_503_while_restoring_then_404() {
    ensure_global_schemas().await;
    let progress = Arc::new(SchemaRestoreProgress::new());
    let cfg = flag_on_config();
    let app = build_router(test_state(cfg.clone(), progress.clone()), &cfg);
    let uri = "/schemas/definitely-not-registered-restore-probe";

    progress.begin();
    progress.set_total(1);
    let (status, headers, body) = get_json(app.clone(), "GET", uri).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        headers.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("5"),
        "503 while restoring carries Retry-After: 5"
    );
    assert_eq!(body["error"], "schema restore in progress");

    // DELETE of the same unknown name gets the same treatment.
    let (status, headers, body) = get_json(app.clone(), "DELETE", uri).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        headers.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("5")
    );
    assert_eq!(body["error"], "schema restore in progress");

    progress.finish();
    let (status, _, _) = get_json(app.clone(), "GET", uri).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = get_json(app, "DELETE", uri).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_schema_list_says_when_it_is_not_complete_yet() {
    ensure_global_schemas().await;
    let progress = Arc::new(SchemaRestoreProgress::new());
    let cfg = flag_on_config();
    let app = build_router(test_state(cfg.clone(), progress.clone()), &cfg);

    progress.begin();
    let (status, _, body) = get_json(app.clone(), "GET", "/schemas").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["schema_restore"], "in_progress");

    progress.finish();
    let (_, _, body) = get_json(app, "GET", "/schemas").await;
    assert!(body.get("schema_restore").is_none(), "{body}");
}
