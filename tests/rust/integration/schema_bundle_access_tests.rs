//! `config_content` gating on `GET /schemas/{name}` (PR #1676 round 2):
//! the schema YAML can embed source credentials, so it is returned only
//! when explicitly asked (`?config=true`) AND only to the admin tier
//! under RBAC. Default GET stays config-free at the read tier. During a
//! background boot restore, `?config=true` follows the existing 503
//! pattern. Drives the real router with a stub executor — no
//! ClickHouse needed.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt; // for `oneshot`

use clickgraph::config::ServerConfig;
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::server::security::{AuditEvent, AuditSink, SecurityServices, StaticRolePolicy};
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

struct CaptureSink(Arc<Mutex<Vec<AuditEvent>>>);

impl AuditSink for CaptureSink {
    fn record(&self, event: &AuditEvent) {
        self.0.lock().unwrap().push(event.clone());
    }
}

fn rbac_security(events: Arc<Mutex<Vec<AuditEvent>>>) -> Arc<SecurityServices> {
    let mut services = SecurityServices::env_default();
    services.authz = Some(Arc::new(
        StaticRolePolicy::parse("alice=admin,bob=write,carol=read").expect("policy parses"),
    ));
    services.http_header_trust = true;
    services.audit = Some(Arc::new(CaptureSink(events)) as Arc<dyn AuditSink>);
    Arc::new(services)
}

type RestoreProgress = Arc<clickgraph::server::schema_registry::SchemaRestoreProgress>;

fn test_state(security: Arc<SecurityServices>, restore: RestoreProgress) -> AppState {
    AppState {
        executor: Arc::new(StubExecutor),
        clickhouse_client: None,
        config: ServerConfig::default(),
        query_semaphore: None,
        pool: None,
        schema_store: Arc::new(clickgraph::server::schema_registry::SchemaStore::Off),
        schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
        schema_restore: restore,
        security,
    }
}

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
    // A source credential stands in for what a real schema can carry
    // (e.g. an s3 table_function); the point is that it must not leak.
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

static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn unique_name(tag: &str) -> String {
    format!(
        "bacc_{tag}_{}_{}",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    )
}

/// POST the schema as alice (admin), then run `checks` against a fresh
/// router over the same globals.
async fn loaded_schema(security: Arc<SecurityServices>) -> String {
    ensure_globals().await;
    let name = unique_name("s");
    let restore: RestoreProgress =
        Arc::new(clickgraph::server::schema_registry::SchemaRestoreProgress::new());
    let config = ServerConfig::default();
    let app = build_router(test_state(security, restore), &config);
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/schemas/load")
                .header("content-type", "application/json")
                .header("X-ClickGraph-Principal", "alice")
                .body(Body::from(
                    json!({ "schema_name": name, "config_content": tiny_yaml(&name) }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "load as admin");
    name
}

async fn get_as(
    security: Arc<SecurityServices>,
    restore: RestoreProgress,
    uri: &str,
    principal: Option<&str>,
) -> (StatusCode, Value) {
    let config = ServerConfig::default();
    let app = build_router(test_state(security, restore), &config);
    let mut builder = Request::builder().uri(uri);
    if let Some(p) = principal {
        builder = builder.header("X-ClickGraph-Principal", p);
    }
    let resp = app
        .oneshot(builder.body(Body::empty()).unwrap())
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

fn fresh_restore() -> RestoreProgress {
    Arc::new(clickgraph::server::schema_registry::SchemaRestoreProgress::new())
}

#[tokio::test]
async fn read_user_gets_no_config_content_by_default_or_when_asking() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let security = rbac_security(events.clone());
    let name = loaded_schema(security.clone()).await;

    // Default GET at the read tier: 200, config-free (pre-bundle shape).
    let (status, body) = get_as(
        security.clone(),
        fresh_restore(),
        &format!("/schemas/{name}"),
        Some("carol"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body.get("config_content").is_none(),
        "read tier must never see config_content: {body}"
    );

    // Explicitly asking is an admin action: read tier gets 403, no field.
    let (status, body) = get_as(
        security.clone(),
        fresh_restore(),
        &format!("/schemas/{name}?config=true"),
        Some("carol"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert!(
        body.get("config_content").is_none(),
        "403 leaks nothing: {body}"
    );

    // The denial is audited (like other admin-action denials).
    let recorded = events.lock().unwrap();
    assert!(
        recorded.iter().any(|e| {
            e.action == Some(clickgraph::server::security::Action::SchemaConfigRead)
                && e.decision == Some(clickgraph::server::security::AuditDecision::Deny)
        }),
        "config-read denial must be audited: {recorded:?}"
    );
}

#[tokio::test]
async fn admin_gets_config_content_only_when_asking() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let security = rbac_security(events);
    let name = loaded_schema(security.clone()).await;

    let (status, body) = get_as(
        security.clone(),
        fresh_restore(),
        &format!("/schemas/{name}"),
        Some("alice"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body.get("config_content").is_none(),
        "even admin default GET is config-free (opt-in only): {body}"
    );

    for value in ["true", "TRUE", "True", "1"] {
        let (status, body) = get_as(
            security.clone(),
            fresh_restore(),
            &format!("/schemas/{name}?config={value}"),
            Some("alice"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "config={value} body: {body}");
        let yaml = body["config_content"]
            .as_str()
            .unwrap_or_else(|| panic!("admin ?config={value} carries config_content: {body}"));
        assert!(yaml.contains("label: Doc"), "{yaml}");
    }

    for value in ["garbage", "yes", "false", ""] {
        let uri = if value.is_empty() {
            format!("/schemas/{name}?config")
        } else {
            format!("/schemas/{name}?config={value}")
        };
        let (status, body) = get_as(security.clone(), fresh_restore(), &uri, Some("alice")).await;
        assert_eq!(status, StatusCode::OK, "config={value} body: {body}");
        assert!(
            body.get("config_content").is_none(),
            "admin ?config={value} must exclude config: {body}"
        );
    }
}

#[tokio::test]
async fn config_during_background_restore_is_503() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let security = rbac_security(events);
    let name = loaded_schema(security.clone()).await;

    let restore = fresh_restore();
    restore.begin();
    let (status, body) = get_as(
        security.clone(),
        restore,
        &format!("/schemas/{name}?config=true"),
        Some("alice"),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body: {body}");
    assert!(
        body.get("config_content").is_none(),
        "no config mid-restore: {body}"
    );
}
