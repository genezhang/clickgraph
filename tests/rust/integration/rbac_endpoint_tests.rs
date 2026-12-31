//! RBAC HTTP rows (#1562, SERVER_SECURITY §3): drives the real router via
//! `tower::ServiceExt::oneshot` with a stub executor recording the CH role
//! it was handed, and a capturing audit sink.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use serial_test::serial;
use tower::ServiceExt; // for `oneshot`

use clickgraph::config::{CliConfig, ServerConfig};
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::server::security::{AuditEvent, AuditSink, SecurityServices, StaticRolePolicy};
use clickgraph::server::{build_router, AppState, GLOBAL_SCHEMAS};

#[derive(Clone, Default)]
struct RecordingExecutor {
    roles: Arc<Mutex<Vec<Option<String>>>>,
}

#[async_trait]
impl QueryExecutor for RecordingExecutor {
    async fn execute_json(
        &self,
        _sql: &str,
        role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        self.roles.lock().unwrap().push(role.map(str::to_string));
        Ok(vec![json!({"n": "Ada"})])
    }
    async fn execute_text(
        &self,
        _sql: &str,
        _format: &str,
        role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        self.roles.lock().unwrap().push(role.map(str::to_string));
        Ok(String::new())
    }
}

struct CaptureSink(Arc<Mutex<Vec<AuditEvent>>>);

impl AuditSink for CaptureSink {
    fn record(&self, event: &AuditEvent) {
        self.0.lock().unwrap().push(event.clone());
    }
}

fn rbac_security_trust(
    events: Arc<Mutex<Vec<AuditEvent>>>,
    http_header_trust: bool,
) -> Arc<SecurityServices> {
    let mut services = SecurityServices::env_default();
    services.authz = Some(Arc::new(
        StaticRolePolicy::parse("alice=admin,bob=write,carol=read").expect("policy parses"),
    ));
    services.http_header_trust = http_header_trust;
    services.audit = Some(Arc::new(CaptureSink(events)) as Arc<dyn AuditSink>);
    Arc::new(services)
}

fn test_state(security: Arc<SecurityServices>, executor: RecordingExecutor) -> AppState {
    AppState {
        executor: Arc::new(executor),
        clickhouse_client: None,
        config: ServerConfig::default(),
        query_semaphore: None,
        pool: None,
        schema_store: Arc::new(clickgraph::server::schema_registry::SchemaStore::Off),
        schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
        schema_restore: std::sync::Arc::new(
            clickgraph::server::schema_registry::SchemaRestoreProgress::new(),
        ),
        security,
    }
}

async fn ensure_default_schema() {
    let _ = GLOBAL_SCHEMAS.set(tokio::sync::RwLock::new(HashMap::new()));
    let yaml = "graph_schema:\n  nodes:\n    - label: User\n      database: rbac_test\n      table: users\n      \
                node_id: user_id\n      property_mappings:\n        user_id: user_id\n        name: full_name\n  edges: []\n";
    let schema = GraphSchemaConfig::from_yaml_str(yaml)
        .expect("yaml parses")
        .to_graph_schema()
        .expect("schema converts");
    let mut map = GLOBAL_SCHEMAS.get().unwrap().write().await;
    map.entry("default".to_string()).or_insert(schema);
}

struct Harness {
    security: Arc<SecurityServices>,
    executor: RecordingExecutor,
    events: Arc<Mutex<Vec<AuditEvent>>>,
}

impl Harness {
    fn new() -> Self {
        Self::with_trust(true)
    }

    fn untrusted() -> Self {
        Self::with_trust(false)
    }

    fn with_trust(http_header_trust: bool) -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let executor = RecordingExecutor::default();
        Self {
            security: rbac_security_trust(events.clone(), http_header_trust),
            executor,
            events,
        }
    }

    async fn request(
        &self,
        method: &str,
        uri: &str,
        principal: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let app = build_router(
            test_state(self.security.clone(), self.executor.clone()),
            &ServerConfig::default(),
        );
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(p) = principal {
            builder = builder.header("X-ClickGraph-Principal", p);
        }
        let req = if let Some(body) = body {
            builder
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        } else {
            builder.body(Body::empty()).unwrap()
        };
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("read body");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn request_with_headers(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let app = build_router(
            test_state(self.security.clone(), self.executor.clone()),
            &ServerConfig::default(),
        );
        let mut builder = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let req = if let Some(body) = body {
            builder
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        } else {
            builder.body(Body::empty()).unwrap()
        };
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("read body");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    fn events(&self) -> Vec<AuditEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn rbac_http_rows() {
    ensure_default_schema().await;
    let h = Harness::new();

    // Read principal: read query not 403.
    let (status, body) = h
        .request(
            "POST",
            "/query",
            Some("carol"),
            Some(json!({ "query": "MATCH (u:User) RETURN u.name", "sql_only": true })),
        )
        .await;
    assert_ne!(status, StatusCode::FORBIDDEN, "read query: {status} {body}");

    // Read principal CREATE -> 403 before the DDL 400, with the §3.3 body.
    let (status, body) = h
        .request(
            "POST",
            "/query",
            Some("carol"),
            Some(json!({ "query": "CREATE (u:User {name: 'x'})" })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"], "forbidden", "{body}");
    assert_eq!(
        body["reason"], "principal 'carol' may not query_write",
        "{body}"
    );
    // The denial was audited (decision deny) before the response returned.
    let deny = h
        .events()
        .into_iter()
        .rev()
        .find(|e| e.principal == "carol")
        .expect("deny event recorded");
    assert_eq!(
        serde_json::to_value(deny.decision).unwrap(),
        serde_json::json!("deny")
    );

    // Read principal DELETE schema -> 403; admin load+delete -> not 403.
    let (status, _) = h
        .request("DELETE", "/schemas/rbac_no_such", Some("carol"), None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = h
        .request(
            "POST",
            "/schemas/load",
            Some("alice"),
            Some(json!({
                "schema_name": "rbac_loaded",
                "config_content": "graph_schema:\n  nodes: []\n  edges: []\n"
            })),
        )
        .await;
    assert_ne!(status, StatusCode::FORBIDDEN, "admin load: {status} {body}");
    let (status, _) = h
        .request("DELETE", "/schemas/rbac_no_such", Some("alice"), None)
        .await;
    assert_ne!(status, StatusCode::FORBIDDEN, "admin delete");

    // COPY / export rows on HTTP.
    for (principal, expect_forbidden) in [("carol", true), ("bob", false), ("alice", false)] {
        let (status, body) = h
            .request(
                "POST",
                "/query",
                Some(principal),
                Some(json!({
                    "query": "COPY (MATCH (u:User) RETURN u.name) TO '/tmp/rbac_out.csv'",
                    "sql_only": true
                })),
            )
            .await;
        assert_eq!(
            status == StatusCode::FORBIDDEN,
            expect_forbidden,
            "COPY as {principal}: {status} {body}"
        );
        let (status, body) = h
            .request(
                "POST",
                "/query",
                Some(principal),
                Some(json!({
                    "query": "CALL apoc.export.csv.query(\"MATCH (u:User) RETURN u.name\", '/tmp/rbac_out.csv', {})",
                    "sql_only": true
                })),
            )
            .await;
        assert_eq!(
            status == StatusCode::FORBIDDEN,
            expect_forbidden,
            "export as {principal}: {status} {body}"
        );
    }

    // No header: 403 on /query, 200 on /health.
    let (status, _) = h
        .request(
            "POST",
            "/query",
            None,
            Some(json!({ "query": "MATCH (u:User) RETURN u.name", "sql_only": true })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = h.request("GET", "/health", None, None).await;
    assert_eq!(status, StatusCode::OK);

    // Read principal on the admin-only endpoints -> 403; admin -> not 403.
    for uri in ["/metrics", "/stats"] {
        let (status, _) = h.request("GET", uri, Some("carol"), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri} as carol");
        let (status, _) = h.request("GET", uri, Some("alice"), None).await;
        assert_ne!(status, StatusCode::FORBIDDEN, "{uri} as alice");
    }
    // Introspection/discovery: admin-only (§3.3) — they enumerate any
    // database the service user can see, not just graph schemas.
    for uri in ["/schemas/introspect", "/schemas/discover-prompt"] {
        for principal in ["carol", "bob"] {
            let (status, body) = h
                .request(
                    "POST",
                    uri,
                    Some(principal),
                    Some(json!({ "database": "other_db" })),
                )
                .await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "{uri} as {principal}: {status} {body}"
            );
            assert_eq!(body["error"], "forbidden", "{body}");
            assert_eq!(
                body["reason"],
                format!("principal '{principal}' may not schema_introspect"),
                "{body}"
            );
        }
        let (status, body) = h
            .request(
                "POST",
                uri,
                Some("alice"),
                Some(json!({ "database": "other_db" })),
            )
            .await;
        assert_ne!(
            status,
            StatusCode::FORBIDDEN,
            "{uri} as alice: {status} {body}"
        );
    }
    // Draft stays read-tier.
    let (status, body) = h
        .request(
            "POST",
            "/schemas/draft",
            Some("carol"),
            Some(json!({
                "database": "other_db",
                "schema_name": "drafty",
                "nodes": []
            })),
        )
        .await;
    assert_ne!(
        status,
        StatusCode::FORBIDDEN,
        "draft as carol: {status} {body}"
    );

    // /query/sql: read tier.
    let (status, _) = h
        .request(
            "POST",
            "/query/sql",
            Some("carol"),
            Some(json!({
                "query": "MATCH (u:User) RETURN u.name",
                "target_database": "clickhouse"
            })),
        )
        .await;
    assert_ne!(status, StatusCode::FORBIDDEN, "sql gen as carol");
    let (status, _) = h
        .request(
            "POST",
            "/query/sql",
            None,
            Some(json!({
                "query": "MATCH (u:User) RETURN u.name",
                "target_database": "clickhouse"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "sql gen anonymous");
}

#[tokio::test]
async fn rbac_on_ignores_payload_ch_role_and_audits_attempt() {
    ensure_default_schema().await;
    let h = Harness::new();
    let (status, body) = h
        .request(
            "POST",
            "/query",
            Some("carol"),
            Some(json!({
                "query": "MATCH (u:User) RETURN u.name",
                "role": "ch_admin_role"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // The executor never saw the payload role.
    let roles = h.executor.roles.lock().unwrap().clone();
    assert!(!roles.is_empty(), "query executed via the stub");
    assert!(
        roles.iter().all(|r| r.is_none()),
        "RBAC on must pass role None to the executor: {roles:?}"
    );
    // The attempt is in the audit event, with the allow decision + role.
    let event = h
        .events()
        .into_iter()
        .rev()
        .find(|e| e.principal == "carol")
        .expect("terminal audit event");
    assert_eq!(event.attempted_ch_role.as_deref(), Some("ch_admin_role"));
    assert_eq!(
        serde_json::to_value(event.decision).unwrap(),
        serde_json::json!("allow")
    );
    assert_eq!(
        serde_json::to_value(event.server_role).unwrap(),
        serde_json::json!("read")
    );
}

#[tokio::test]
async fn rbac_http_header_ignored_without_trust() {
    ensure_default_schema().await;
    let h = Harness::untrusted();
    // Admin header without trust: caller is anonymous, so 403 everywhere
    // except /health (which passes for anonymous too).
    let (status, body) = h
        .request(
            "POST",
            "/query",
            Some("alice"),
            Some(json!({ "query": "MATCH (u:User) RETURN u.name", "sql_only": true })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["reason"], "principal 'anonymous' may not query_read",
        "{body}"
    );
    let (status, _) = h.request("GET", "/health", Some("alice"), None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = h
        .request(
            "POST",
            "/schemas/introspect",
            Some("alice"),
            Some(json!({ "database": "other_db" })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["reason"], "principal 'anonymous' may not schema_introspect",
        "{body}"
    );
}

#[tokio::test]
async fn rbac_duplicate_principal_header_refused() {
    ensure_default_schema().await;
    let h = Harness::new();
    let (status, body) = h
        .request_with_headers(
            "POST",
            "/query",
            &[
                ("X-ClickGraph-Principal", "alice"),
                ("X-ClickGraph-Principal", "carol"),
            ],
            Some(json!({ "query": "MATCH (u:User) RETURN u.name", "sql_only": true })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    // Refused before handlers: the executor never ran.
    assert!(
        h.executor.roles.lock().unwrap().is_empty(),
        "duplicate header must be refused before execution"
    );
    // Without trust the header is not read at all, so duplicates are not
    // a 400 — the caller is just anonymous (403 on /query).
    let h = Harness::untrusted();
    let (status, body) = h
        .request_with_headers(
            "POST",
            "/query",
            &[
                ("X-ClickGraph-Principal", "alice"),
                ("X-ClickGraph-Principal", "carol"),
            ],
            Some(json!({ "query": "MATCH (u:User) RETURN u.name", "sql_only": true })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

const RBAC_ENV_VARS: &[&str] = &[
    "CLICKGRAPH_RBAC_ENABLED",
    "CLICKGRAPH_RBAC_PRINCIPALS",
    "CLICKGRAPH_RBAC_HTTP_HEADER_TRUST",
];

fn clear_rbac_env() {
    // SAFETY: the test below is `#[serial]`.
    unsafe {
        for var in RBAC_ENV_VARS {
            std::env::remove_var(var);
        }
    }
}

fn test_cli_config() -> CliConfig {
    CliConfig {
        max_bolt_connections: 256,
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
    }
}

#[test]
#[serial]
fn rbac_env_parses_in_from_cli_and_from_env() {
    clear_rbac_env();
    for cfg in [ServerConfig::from_env().unwrap(), ServerConfig::default()] {
        assert!(!cfg.rbac_enabled);
        assert!(!cfg.rbac_http_header_trust);
        assert_eq!(cfg.rbac_principals, None);
    }
    // SAFETY: still inside the serialized test.
    unsafe {
        std::env::set_var("CLICKGRAPH_RBAC_ENABLED", "true");
        std::env::set_var(
            "CLICKGRAPH_RBAC_PRINCIPALS",
            "alice=admin,bob=write,carol=read",
        );
        std::env::set_var("CLICKGRAPH_RBAC_HTTP_HEADER_TRUST", "true");
    }
    let from_env = ServerConfig::from_env().expect("from_env parses RBAC");
    let from_cli = ServerConfig::from_cli(test_cli_config()).expect("from_cli parses RBAC");
    for cfg in [&from_env, &from_cli] {
        assert!(cfg.rbac_enabled);
        assert!(cfg.rbac_http_header_trust);
        assert_eq!(
            cfg.rbac_principals.as_deref(),
            Some("alice=admin,bob=write,carol=read")
        );
    }
    let mut merged = ServerConfig::default();
    merged.merge(from_env);
    assert!(merged.rbac_enabled);
    assert!(merged.rbac_http_header_trust);
    assert_eq!(
        merged.rbac_principals.as_deref(),
        Some("alice=admin,bob=write,carol=read")
    );
    clear_rbac_env();
}
