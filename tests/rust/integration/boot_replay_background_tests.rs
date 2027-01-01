//! Background boot replay (`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND`): with the
//! flag on, `/health` carries `schema_restore`, `/ready` reports progress,
//! and a named-schema request for a not-yet-restored schema answers 503
//! instead of 404. With the flag off, `/health` is byte-identical to a
//! server without the feature. `/ready` also pings the backend executor
//! (`SELECT 1`, role `None`, bounded): ping ok adds `"clickhouse":"ok"`,
//! ping failure/timeout answers 503 `unavailable` when not restoring, and
//! restoring keeps its 503 `restoring` status while the body still
//! distinguishes the ping outcome. Drives the real router via
//! `tower::ServiceExt::oneshot` with a stub executor — no ClickHouse or
//! live listener required (the progress state is driven directly).

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::Value;
use tower::ServiceExt; // for `oneshot`

use clickgraph::config::{CliConfig, ServerConfig};
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::server::schema_registry::{SchemaRestoreProgress, SchemaStore};
use clickgraph::server::{build_router, AppState};

/// Minimal executor — these endpoints never invoke it except the
/// `/ready` ping, which treats any `Ok` as healthy.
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

/// Executor whose every call fails — the `/ready` ping must map this to
/// 503 `unavailable` (or `restoring` + `"clickhouse":"error"`).
struct FailingExecutor;

#[async_trait]
impl QueryExecutor for FailingExecutor {
    async fn execute_json(
        &self,
        _sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        Err(ExecutorError::QueryFailed("boom".to_string()))
    }
    async fn execute_text(
        &self,
        _sql: &str,
        _format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        Err(ExecutorError::QueryFailed("boom".to_string()))
    }
}

/// Executor that sleeps far past the 1s ping bound before answering.
struct SlowExecutor;

#[async_trait]
impl QueryExecutor for SlowExecutor {
    async fn execute_json(
        &self,
        _sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        tokio::time::sleep(Duration::from_secs(5)).await;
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

type PingCalls = Arc<std::sync::Mutex<Vec<(String, Option<String>)>>>;

/// Executor recording the exact `(sql, role)` of every ping.
struct RecordingExecutor {
    calls: PingCalls,
}

#[async_trait]
impl QueryExecutor for RecordingExecutor {
    async fn execute_json(
        &self,
        sql: &str,
        role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        self.calls
            .lock()
            .unwrap()
            .push((sql.to_string(), role.map(str::to_string)));
        Ok(vec![serde_json::json!({ "1": 1 })])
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
    test_state_with_executor(config, progress, Arc::new(StubExecutor))
}

fn test_state_with_executor(
    config: ServerConfig,
    progress: Arc<SchemaRestoreProgress>,
    executor: Arc<dyn QueryExecutor>,
) -> AppState {
    AppState {
        executor,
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

    // Not needed / not started: ready (flag on, so counts ride along).
    let (status, _, body) = get_json(app.clone(), "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        serde_json::json!({
            "status": "ready", "clickhouse": "ok", "restored": 0, "total": 0
        })
    );

    progress.begin();
    progress.set_total(3);
    progress.note_restored();
    let (status, _, body) = get_json(app.clone(), "GET", "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({
            "status": "restoring", "restored": 1, "total": 3, "clickhouse": "ok"
        })
    );

    progress.finish();
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        serde_json::json!({
            "status": "ready", "clickhouse": "ok", "restored": 1, "total": 3
        })
    );
}

#[tokio::test]
async fn ready_flag_off_ok_ping_200_no_counts() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let app = build_router(
        test_state(ServerConfig::default(), progress),
        &ServerConfig::default(),
    );
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        serde_json::json!({ "status": "ready", "clickhouse": "ok" })
    );
}

#[tokio::test]
async fn ready_ping_is_select_1_with_no_role() {
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let progress = Arc::new(SchemaRestoreProgress::new());
    let app = build_router(
        test_state_with_executor(
            ServerConfig::default(),
            progress,
            Arc::new(RecordingExecutor {
                calls: calls.clone(),
            }),
        ),
        &ServerConfig::default(),
    );
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["clickhouse"], "ok");
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [("SELECT 1".to_string(), None)],
        "the ping is exactly SELECT 1 through execute_json with role None"
    );
}

#[tokio::test]
async fn ready_ping_failure_flag_off_503_unavailable() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let app = build_router(
        test_state_with_executor(ServerConfig::default(), progress, Arc::new(FailingExecutor)),
        &ServerConfig::default(),
    );
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({ "status": "unavailable", "clickhouse": "error" })
    );
}

#[tokio::test]
async fn ready_ping_failure_flag_on_complete_includes_counts() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    progress.begin();
    progress.set_total(3);
    progress.note_restored();
    progress.finish();
    let cfg = flag_on_config();
    let app = build_router(
        test_state_with_executor(cfg.clone(), progress, Arc::new(FailingExecutor)),
        &cfg,
    );
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({
            "status": "unavailable",
            "clickhouse": "error",
            "restored": 1,
            "total": 3
        })
    );
}

#[tokio::test]
async fn ready_ping_timeout_slow_executor_503_within_bound() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    let app = build_router(
        test_state_with_executor(ServerConfig::default(), progress, Arc::new(SlowExecutor)),
        &ServerConfig::default(),
    );
    // The stub sleeps 5s; the ping bound is 1s, so the answer must come
    // back unavailable well before the stub wakes.
    let started = Instant::now();
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    let elapsed = started.elapsed();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({ "status": "unavailable", "clickhouse": "error" })
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "ping timeout must bound the wait (~1s), took {elapsed:?}"
    );
}

#[tokio::test]
async fn ready_restoring_plus_ping_failure_restoring_wins() {
    let progress = Arc::new(SchemaRestoreProgress::new());
    progress.begin();
    progress.set_total(3);
    progress.note_restored();
    let cfg = flag_on_config();
    let app = build_router(
        test_state_with_executor(cfg.clone(), progress, Arc::new(FailingExecutor)),
        &cfg,
    );
    let (status, _, body) = get_json(app, "GET", "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({
            "status": "restoring",
            "restored": 1,
            "total": 3,
            "clickhouse": "error"
        }),
        "restoring keeps its status; the body distinguishes the ping failure"
    );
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

async fn post_query_sql(
    app: axum::Router,
    body: serde_json::Value,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/query/sql")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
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

/// Register the benchmark schema as "default" (the pattern
/// `sql_generation_handler_comment_tests` uses) so a known-schema
/// `/query/sql` translation can succeed without ClickHouse.
async fn ensure_benchmark_default_schema() {
    let _ = clickgraph::server::GLOBAL_SCHEMAS
        .set(tokio::sync::RwLock::new(std::collections::HashMap::new()));
    let schema = clickgraph::graph_catalog::GraphSchemaConfig::from_yaml_file(
        "benchmarks/social_network/schemas/social_benchmark.yaml",
    )
    .expect("load benchmark schema")
    .to_graph_schema()
    .expect("convert benchmark schema");
    let mut map = clickgraph::server::GLOBAL_SCHEMAS
        .get()
        .expect("GLOBAL_SCHEMAS set above")
        .write()
        .await;
    map.entry("default".to_string()).or_insert(schema);
}

#[tokio::test]
async fn query_sql_unknown_schema_503_while_restoring_then_400() {
    ensure_global_schemas().await;
    let progress = Arc::new(SchemaRestoreProgress::new());
    let cfg = flag_on_config();
    let app = build_router(test_state(cfg.clone(), progress.clone()), &cfg);
    let body = serde_json::json!({
        "query": "MATCH (n) RETURN n",
        "target_database": "clickhouse",
        "schema_name": "definitely-not-registered-restore-probe",
    });

    progress.begin();
    progress.set_total(1);
    let (status, headers, resp_body) = post_query_sql(app.clone(), body.clone()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        headers.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("5"),
        "503 while restoring carries Retry-After: 5"
    );
    assert_eq!(resp_body["error"], "schema restore in progress");
    assert_eq!(resp_body["error_type"], "SchemaError");

    progress.finish();
    let (status, _, resp_body) = post_query_sql(app, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(resp_body["error_type"], "SchemaError");
    assert!(
        resp_body["error"].as_str().unwrap_or_default() != "schema restore in progress",
        "after the restore, an absent schema is the plain schema error: {resp_body}"
    );
}

#[tokio::test]
async fn query_sql_known_schema_unaffected_while_restoring() {
    ensure_global_schemas().await;
    ensure_benchmark_default_schema().await;
    let progress = Arc::new(SchemaRestoreProgress::new());
    let cfg = flag_on_config();
    let app = build_router(test_state(cfg.clone(), progress.clone()), &cfg);

    progress.begin();
    let (status, _, body) = post_query_sql(
        app,
        serde_json::json!({
            "query": "MATCH (n:User) RETURN n.user_id AS id",
            "target_database": "clickhouse",
            "schema_name": "default",
        }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a live-registered schema translates normally while restoring: {body}"
    );
    assert!(body["sql"].as_array().is_some(), "{body}");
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

/// A backend that must not be pinged (a Databricks warehouse, chdb).
struct NoPingExecutor;

#[async_trait]
impl QueryExecutor for NoPingExecutor {
    async fn execute_json(
        &self,
        sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        panic!("/ready sent `{sql}` to a backend that must not be pinged");
    }
    async fn execute_text(
        &self,
        _sql: &str,
        _format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        Ok(String::new())
    }
    fn can_ping(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn ready_does_not_ping_a_backend_that_must_not_be_pinged() {
    let cfg = ServerConfig::default();
    let state = test_state_with_executor(
        cfg.clone(),
        Arc::new(SchemaRestoreProgress::new()),
        Arc::new(NoPingExecutor),
    );
    let (status, _, body) = get_json(build_router(state, &cfg), "GET", "/ready").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({ "status": "ready" }));
}
