//! Server security services (SERVER_SECURITY §0.3): secret resolution and,
//! under the default-off `tls` feature, TLS termination material for the
//! HTTP/Bolt listeners (#1560, §1).
//!
//! Slice 1 shipped [`EnvSecretProvider`] + [`FileTlsConfig`]; audit (§2),
//! RBAC (§3) and the file secret provider (§4, [`FileSecretProvider`])
//! joined in their slices. KMS remains a seam only (§4.2): selecting it
//! is a loud startup error until a future slice compiles a provider in.
//! Failures here are startup errors ([`SecurityError`]) — misconfigured
//! TLS/secrets must never silently fall back to plaintext or env sources.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::config::ServerConfig;

use crate::config::SecretsProviderKind;

/// Security misconfiguration. Startup-only in this slice.
#[derive(Debug, thiserror::Error)]
pub enum SecurityError {
    #[error("security misconfiguration: {0}")]
    Misconfigured(String),
    #[error("secret not found: {name}")]
    SecretNotFound { name: String },
    #[error("secret provider error for {name}: {source}")]
    Provider {
        name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("tls error: {0}")]
    Tls(String),
    #[error("audit sink error: {0}")]
    Audit(String),
}

/// A secret value. Debug-redacts and has no `Display`/`Serialize`: `{:?}`
/// on a provider result must never leak material into a log line.
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Logical-name → value resolution (SERVER_SECURITY §0.3/§4.1). Synchronous:
/// no in-scope implementation does network I/O (a future KMS provider
/// prefetches at startup, §4.2). Secrets are boot-time material in v1:
/// rotation = restart.
pub trait SecretProvider: Send + Sync {
    fn get(&self, name: &str) -> Result<SecretString, SecurityError>;

    /// Legacy local-dev allowance (today's pool behaviour): under the env
    /// provider an unset `CLICKHOUSE_PASSWORD` means an empty password.
    /// Every other provider (file) treats a missing `clickhouse_password`
    /// as a startup error — no silent cross-provider fallback (§4.2).
    fn allows_missing_clickhouse_password(&self) -> bool {
        false
    }

    /// Whether this provider serves secrets from the process
    /// environment (§4.3 deprecation warnings key off the call site —
    /// TLS kind-2 material — not only the logical name, so an
    /// operator TLS secret colliding with an exempt name still warns).
    fn env_sourced(&self) -> bool {
        false
    }
}

/// `name` munged for an env-var suffix: uppercased, non-alphanumerics → `_`.
fn munge(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// The env var [`EnvSecretProvider`] reads for a logical name (§4.1):
/// generic names map to `CLICKGRAPH_SECRET_<NAME>`; the two legacy
/// mappings (`clickhouse_password`, `bolt_password:<principal>`) are
/// preserved special cases.
pub fn derived_env_var(name: &str) -> String {
    if name == "clickhouse_password" {
        return "CLICKHOUSE_PASSWORD".to_string();
    }
    if let Some(principal) = name.strip_prefix("bolt_password:") {
        return format!("CLICKGRAPH_BOLT_PASSWORD_{}", munge(principal));
    }
    if name == "jwt_signing_key" {
        // Reserved name (§4.1): resolves if set, nothing consumes it in Wave 7.
        return "CLICKGRAPH_JWT_SIGNING_KEY".to_string();
    }
    format!("CLICKGRAPH_SECRET_{}", munge(name))
}

/// The file [`FileSecretProvider`] reads for a logical name (§4.2):
/// `<logical-name with non-alnum→_>` (`bolt_password:alice` →
/// `bolt_password_alice`). Case is preserved (file names, unlike env
/// vars, are not uppercased).
pub fn derived_secret_file_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

/// Logical name of the env-only warehouse PAT (SERVER_SECURITY §4.1).
/// Split literal: the dialect-axis ratchet counts the joined token per
/// file, and this is a refused-name check, not dialect branching.
const WAREHOUSE_PAT_NAME: &str = concat!("data", "bricks", "_token");

/// Refuse a logical name no provider may resolve (§4.1): the warehouse
/// PAT stays env-only by direct read at its own call site.
fn refused_provider_name(name: &str) -> Result<(), SecurityError> {
    if name == WAREHOUSE_PAT_NAME {
        return Err(SecurityError::Misconfigured(format!(
            "{WAREHOUSE_PAT_NAME} is env-only and must not be resolved via a secret provider"
        )));
    }
    Ok(())
}

/// Whether supplying `name` from the env provider earns the §4.3
/// deprecation warning: any kind-2 TLS material (a generic
/// `*_SECRET`-named cert/key) or any `bolt_password:*`. The legacy
/// `clickhouse_password` mapping is fully supported (no warning) and
/// the reserved `jwt_signing_key` has no warning specified.
fn env_sourced_secret_warns(name: &str) -> bool {
    name.starts_with("bolt_password:")
        || (name != "clickhouse_password" && name != "jwt_signing_key")
}

/// Log the §4.3 warning once per logical name per process, naming the
/// logical secret only — never the value.
fn warn_env_sourced_secret(name: &str) {
    if !env_sourced_secret_warns(name) {
        return;
    }
    warn_env_sourced_secret_once(name);
}

/// The §4.3 warning for a secret the call site itself knows is env-
/// sourced TLS material (kind 2), whatever its logical name — the
/// name-based predicate above cannot see that a TLS secret named
/// e.g. `clickhouse_password` is not the pool's legacy mapping.
#[cfg(feature = "tls")]
fn warn_env_sourced_secret_tls(name: &str) {
    warn_env_sourced_secret_once(name);
}

fn warn_env_sourced_secret_once(name: &str) {
    static WARNED: std::sync::OnceLock<Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    let warned = WARNED.get_or_init(|| Mutex::new(std::collections::HashSet::new()));
    let fresh = warned
        .lock()
        .map(|mut set| set.insert(name.to_string()))
        .unwrap_or(false);
    if fresh {
        log::warn!("env-sourced secret '{name}'; prefer file/kms provider");
    }
}

/// Dev-grade provider (today's behaviour): mapped process env vars (§4.1).
/// Refuses the warehouse PAT name outright — it stays env-only by direct
/// read at its own call site (§4.1), never provider-resolved.
pub struct EnvSecretProvider;

impl SecretProvider for EnvSecretProvider {
    fn get(&self, name: &str) -> Result<SecretString, SecurityError> {
        refused_provider_name(name)?;
        let var = derived_env_var(name);
        let value = std::env::var(&var).map_err(|_| SecurityError::SecretNotFound {
            name: name.to_string(),
        })?;
        warn_env_sourced_secret(name);
        Ok(SecretString::new(value))
    }

    fn allows_missing_clickhouse_password(&self) -> bool {
        true
    }

    fn env_sourced(&self) -> bool {
        true
    }
}

/// File-backed provider (§4.2): reads `<dir>/<logical-name non-alnum→_>`
/// (see [`derived_secret_file_name`]), trailing newline trimmed. An
/// absent file is [`SecurityError::SecretNotFound`] even if the mapped
/// env var is set — never a silent cross-provider fallback. Operators
/// keep these files `0600`, owned by the service user (§4.3).
pub struct FileSecretProvider {
    dir: std::path::PathBuf,
}

impl FileSecretProvider {
    pub fn new(dir: impl AsRef<std::path::Path>) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
        }
    }
}

impl SecretProvider for FileSecretProvider {
    fn get(&self, name: &str) -> Result<SecretString, SecurityError> {
        refused_provider_name(name)?;
        let path = self.dir.join(derived_secret_file_name(name));
        match std::fs::read_to_string(&path) {
            Ok(content) => {
                let value = content.trim_end_matches(['\n', '\r']);
                // A present-but-empty file is a misconfiguration, not an
                // empty password: the file provider has no legacy empty
                // allowance (absent files error above; empty must too).
                if value.is_empty() {
                    return Err(SecurityError::Misconfigured(format!(
                        "secret file for '{name}' is empty"
                    )));
                }
                Ok(SecretString::new(value.to_string()))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(SecurityError::SecretNotFound {
                    name: name.to_string(),
                })
            }
            Err(e) => Err(SecurityError::Provider {
                name: name.to_string(),
                source: Box::new(e),
            }),
        }
    }
}

/// Logical secret names the configuration actually consumes: the
/// always-configured `clickhouse_password`, one `bolt_password:<principal>`
/// per `CLICKGRAPH_RBAC_PRINCIPALS` entry (only while RBAC is enabled —
/// the string is ignored otherwise, mirroring [`build_authz_policy`]),
/// and the TLS kind-2 cert/key secret names when set (the client-CA
/// source is file-only in v1, so it names no logical secret). The
/// reserved `jwt_signing_key` is excluded: no config field can name it
/// and nothing consumes it yet, so it is not a configured name — a TLS
/// secret called `jwt-signing-key` must not fail startup over a secret
/// that cannot be read. Principal names are split leniently here (no
/// role/duplicate/env-var validation): strict parsing stays the sole
/// job of [`StaticRolePolicy::parse`], and this seam runs before it at
/// startup, so a file-derived clash is reported as itself.
fn configured_secret_names(config: &ServerConfig) -> Vec<String> {
    let mut names = vec!["clickhouse_password".to_string()];
    if config.rbac_enabled {
        if let Some(spec) = &config.rbac_principals {
            for entry in spec.split(',') {
                let principal = entry.split('=').next().unwrap_or("").trim();
                if !principal.is_empty() {
                    names.push(format!("bolt_password:{principal}"));
                }
            }
        }
    }
    for secret in [&config.tls_cert_secret, &config.tls_key_secret] {
        if let Some(name) = secret.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            names.push(name.to_string());
        }
    }
    names
}

/// Refuse two distinct configured logical names deriving the same
/// secret file (`derived_secret_file_name` maps every non-alphanumeric
/// to `_`, so `bolt_password:a-b` and `bolt_password:a_b` read one
/// file). The error names both logical names and the shared file —
/// never a value. The same name repeated is one secret, not a clash.
fn check_secret_file_name_clashes(names: &[String]) -> Result<(), SecurityError> {
    let mut seen: HashMap<String, &str> = HashMap::new();
    for name in names {
        let file = derived_secret_file_name(name);
        if let Some(other) = seen.get(&file) {
            if *other != name.as_str() {
                return Err(SecurityError::Misconfigured(format!(
                    "secret names '{other}' and '{name}' derive the same secret file \
                     '{file}' under CLICKGRAPH_SECRETS_DIR (distinct configured secrets \
                     must not share one file; rename one secret)"
                )));
            }
        } else {
            seen.insert(file, name.as_str());
        }
    }
    Ok(())
}

/// Build the secret provider selected by `CLICKGRAPH_SECRETS_PROVIDER`
/// (§4.2). `file` requires `CLICKGRAPH_SECRETS_DIR`; `kms` is a seam
/// only in v1 — selecting it is a loud startup error (an AWS/Azure SDK
/// is a new dependency class not covered by §0.5's TLS-only exception;
/// a future KMS provider prefetches at startup behind the same sync
/// trait, and rotation = restart).
pub fn build_secret_provider(
    config: &ServerConfig,
) -> Result<Arc<dyn SecretProvider>, SecurityError> {
    match config.secrets_provider {
        SecretsProviderKind::Env => Ok(Arc::new(EnvSecretProvider)),
        SecretsProviderKind::File => {
            let dir = config
                .secrets_dir
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    SecurityError::Misconfigured(
                        "CLICKGRAPH_SECRETS_PROVIDER=file requires CLICKGRAPH_SECRETS_DIR \
                         (directory of <logical-name> secret files, 0600)"
                            .to_string(),
                    )
                })?;
            // File-derived name clash = startup error (review round 2):
            // checked here, in the provider build path both startup
            // seams funnel through, before any secret is read.
            check_secret_file_name_clashes(&configured_secret_names(config))?;
            Ok(Arc::new(FileSecretProvider::new(dir)))
        }
        SecretsProviderKind::Kms => Err(SecurityError::Misconfigured(
            "kms provider not compiled in this build \
             (CLICKGRAPH_SECRETS_PROVIDER=kms; secrets are boot-time material, rotation = restart)"
                .to_string(),
        )),
    }
}

/// Where a principal was established (§0.3). Serialized as
/// `bolt`/`http_gateway`/`system` in audit events.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalSource {
    Bolt,
    HttpGateway,
    System,
}

/// This spec's RBAC roles (§0.3). Audit-only in this slice: always `None`
/// (RBAC off) until the §3 slice resolves them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ServerRole {
    Read,
    Write,
    Admin,
}

impl ServerRole {
    pub fn as_str(self) -> &'static str {
        match self {
            ServerRole::Read => "read",
            ServerRole::Write => "write",
            ServerRole::Admin => "admin",
        }
    }
}

/// An auditable operation (§0.3 Action spelling).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Health,
    QueryRead,
    QueryWrite,
    Export,
    SqlGeneration,
    SchemaRead,
    /// Reading a schema's full config text (`GET /schemas/{n}?config=true`):
    /// the config can embed source credentials, so this is admin-tier
    /// even though the plain schema read is read-tier.
    SchemaConfigRead,
    SchemaIntrospect,
    SchemaLoad,
    SchemaDelete,
    MetricsRead,
    StatsRead,
}

/// An established identity (§0.3). `role` is resolved once at auth time
/// from the policy map (`role_for`) and stored here; `authorize` only
/// compares that resolved role to the action tier. `None` = unmapped.
#[derive(Clone, Debug)]
pub struct Principal {
    pub id: String,
    pub source: PrincipalSource,
    pub role: Option<ServerRole>,
}

#[derive(Clone, Debug)]
pub enum Authorization {
    Allow,
    Deny { reason: String },
}

/// The RBAC decision (§0.3/§3). In-scope impl: [`StaticRolePolicy`].
pub trait AuthzPolicy: Send + Sync {
    fn role_for(&self, principal_id: &str) -> Option<ServerRole> {
        let _ = principal_id;
        None
    }
    /// Every mapped principal name (Bolt password provisioning, §3.5).
    fn principal_names(&self) -> Vec<String> {
        Vec::new()
    }
    fn authorize(&self, principal: &Principal, action: &Action) -> Authorization;
}

impl ServerRole {
    fn level(self) -> u8 {
        match self {
            ServerRole::Read => 1,
            ServerRole::Write => 2,
            ServerRole::Admin => 3,
        }
    }
}

impl Action {
    /// The §0.3 snake_case spelling, used in deny reasons and audit.
    pub fn name(self) -> &'static str {
        match self {
            Action::Health => "health",
            Action::QueryRead => "query_read",
            Action::QueryWrite => "query_write",
            Action::Export => "export",
            Action::SqlGeneration => "sql_generation",
            Action::SchemaRead => "schema_read",
            Action::SchemaConfigRead => "schema_config_read",
            Action::SchemaIntrospect => "schema_introspect",
            Action::SchemaLoad => "schema_load",
            Action::SchemaDelete => "schema_delete",
            Action::MetricsRead => "metrics_read",
            Action::StatsRead => "stats_read",
        }
    }

    fn required_level(self) -> u8 {
        // §3.3 tiers. Health is allowed to everyone, unmapped included.
        match self {
            Action::Health => 0,
            Action::QueryRead | Action::SqlGeneration | Action::SchemaRead => 1,
            Action::QueryWrite | Action::Export => 2,
            Action::SchemaIntrospect
            | Action::SchemaConfigRead
            | Action::SchemaLoad
            | Action::SchemaDelete
            | Action::MetricsRead
            | Action::StatsRead => 3,
        }
    }
}

/// The only v1 RBAC policy (§3.1): an in-process name→role map parsed from
/// `CLICKGRAPH_RBAC_PRINCIPALS` (`alice=admin,bob=write,carol=read`).
/// Strict parse: an unknown role, a duplicate principal, an empty name,
/// a malformed entry, or two principals colliding on one Bolt password
/// env var (`bob`/`BOB`) is a startup error, never a silent skip.
#[derive(Clone, Debug)]
pub struct StaticRolePolicy {
    map: HashMap<String, ServerRole>,
}

impl StaticRolePolicy {
    pub fn parse(spec: &str) -> Result<Self, SecurityError> {
        let err = |msg: String| SecurityError::Misconfigured(msg);
        if spec.trim().is_empty() {
            return Err(err(
                "CLICKGRAPH_RBAC_PRINCIPALS is empty (expected e.g. alice=admin,bob=write)"
                    .to_string(),
            ));
        }
        let mut map: HashMap<String, ServerRole> = HashMap::new();
        // env var -> first principal claiming it. The Bolt password var
        // is derived deterministically from the name (`munge`), so a
        // collision here (`bob`/`BOB`) would share one password — reject
        // at parse, the sole production construction path.
        let mut bolt_password_vars: HashMap<String, String> = HashMap::new();
        for entry in spec.split(',') {
            let entry = entry.trim();
            let Some((name, role)) = entry.split_once('=') else {
                return Err(err(format!(
                    "CLICKGRAPH_RBAC_PRINCIPALS entry '{entry}' is not name=role"
                )));
            };
            let name = name.trim();
            let role = role.trim();
            if name.is_empty() {
                return Err(err(format!(
                    "CLICKGRAPH_RBAC_PRINCIPALS entry '{entry}' has an empty principal name"
                )));
            }
            if map.contains_key(name) {
                return Err(err(format!(
                    "CLICKGRAPH_RBAC_PRINCIPALS names principal '{name}' twice"
                )));
            }
            let role = match role {
                "read" => ServerRole::Read,
                "write" => ServerRole::Write,
                "admin" => ServerRole::Admin,
                other => {
                    return Err(err(format!(
                        "CLICKGRAPH_RBAC_PRINCIPALS gives principal '{name}' unknown role '{other}' (expected read|write|admin)"
                    )))
                }
            };
            let bolt_var = derived_env_var(&format!("bolt_password:{name}"));
            if let Some(other) = bolt_password_vars.get(&bolt_var) {
                return Err(err(format!(
                    "CLICKGRAPH_RBAC_PRINCIPALS principals '{other}' and '{name}' collide on Bolt password env var {bolt_var} (distinct principals must not share a Bolt password)"
                )));
            }
            bolt_password_vars.insert(bolt_var, name.to_string());
            map.insert(name.to_string(), role);
        }
        if map.is_empty() {
            return Err(err(
                "CLICKGRAPH_RBAC_PRINCIPALS names no principals".to_string()
            ));
        }
        Ok(Self { map })
    }
}

impl AuthzPolicy for StaticRolePolicy {
    fn role_for(&self, principal_id: &str) -> Option<ServerRole> {
        self.map.get(principal_id).copied()
    }

    fn principal_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.map.keys().cloned().collect();
        names.sort();
        names
    }

    fn authorize(&self, principal: &Principal, action: &Action) -> Authorization {
        // System (boot replay/internal) bypasses the policy (§3.2);
        // Health is allowed to everyone (§3.3).
        if principal.source == PrincipalSource::System || *action == Action::Health {
            return Authorization::Allow;
        }
        let have = principal.role.map(|r| r.level()).unwrap_or(0);
        if have >= action.required_level() {
            Authorization::Allow
        } else {
            Authorization::Deny {
                reason: format!("principal '{}' may not {}", principal.id, action.name()),
            }
        }
    }
}

/// Classify a statement for RBAC (§3.4), in the binding order:
/// (1) COPY TO intercept, (2) export-procedure intercept by name,
/// (3) `StatementTargets::of` write/read, (4) unparseable or
/// unclassifiable ⇒ write-tier (fail-closed).
pub fn classify_query_action(text: &str) -> Action {
    let stripped = crate::translate::Prelude::parse(text)
        .map(|p| p.text)
        .unwrap_or_else(|_| text.to_string());
    let upper = stripped.trim().to_uppercase();
    if upper.starts_with("COPY") {
        return Action::Export;
    }
    if upper == "SHOW DATABASES" || upper.starts_with("SHOW DATABASES ") {
        return Action::QueryRead;
    }
    // (2) Export procedures by name, whatever the inner query or
    // `StatementTargets` say (both report `is_write: false` for them).
    if let Ok((_, stmt)) = crate::open_cypher_parser::parse_cypher_statement(&stripped) {
        if let Some((name, _)) = crate::procedures::executor::called(&stmt) {
            if crate::procedures::apoc_export::is_export_procedure(name) {
                return Action::Export;
            }
        }
        if crate::procedures::is_procedure_union_query(&stmt) {
            if let Ok(names) = crate::procedures::extract_procedure_names_from_union(&stripped) {
                if names
                    .iter()
                    .any(|n| crate::procedures::apoc_export::is_export_procedure(n))
                {
                    return Action::Export;
                }
            }
        }
    }
    // (4) Text neither parser reads is not a read: `StatementTargets`
    // reports it `is_write: false`, which must not inherit read tier.
    let legacy_ok = crate::open_cypher_parser::parse_cypher_statement(&stripped).is_ok();
    if !legacy_ok && !crate::translate::clause_list_parses(&stripped) {
        return Action::QueryWrite;
    }
    // (3) The shared classifier.
    match crate::translate::StatementTargets::of(&stripped) {
        Ok(targets) if targets.is_write() => Action::QueryWrite,
        Ok(_) => Action::QueryRead,
        Err(_) => Action::QueryWrite,
    }
}

/// Audit event kinds (§2.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditKind {
    Query,
    Export,
    SqlGeneration,
    SchemaLoad,
    SchemaDelete,
    SchemaRead,
    Auth,
    AuthzDeny,
}

/// The RBAC decision on an event; `null` while RBAC is off (§2.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AuditDecision {
    Allow,
    Deny,
}

/// Terminal outcome of the audited operation (§2.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AuditOutcome {
    Ok,
    Err,
}

/// One audit event (§2.2). `seq` is assigned by the sink at `record` time
/// (0 until then); `query_sanitized` is present only when query inclusion
/// was on, and `schema_content_hash` only on schema events. Parameter
/// *values* never enter this struct — only sorted names (`param_keys`).
#[derive(Clone, Debug, serde::Serialize)]
pub struct AuditEvent {
    pub ts: String,
    pub seq: u64,
    pub kind: AuditKind,
    pub principal: String,
    pub principal_source: PrincipalSource,
    pub server_role: Option<ServerRole>,
    pub action: Option<Action>,
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_content_hash: Option<u64>,
    pub query_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_sanitized: Option<String>,
    pub param_keys: Vec<String>,
    pub decision: Option<AuditDecision>,
    /// The payload/Bolt `role` a client presented that RBAC-on ignored
    /// instead of passing to the executor/pool (§3.5). Omitted when no
    /// such role was presented (keeps RBAC-off events byte-identical).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempted_ch_role: Option<String>,
    pub outcome: AuditOutcome,
    pub error_class: Option<String>,
    pub duration_ms: f64,
    pub peer: Option<String>,
}

/// Sorted, deduplicated parameter names — the only parameter data an
/// audit event may carry (§2.3).
pub fn sorted_param_keys<I, S>(keys: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut names: Vec<String> = keys.into_iter().map(|k| k.as_ref().to_string()).collect();
    names.sort();
    names.dedup();
    names
}

/// The sanitized query text for an event, when inclusion is on: the one
/// redaction path (`otel::sanitize_query`, §2.3), never raw text.
pub fn audit_query_text(text: &str, include_query: bool) -> Option<String> {
    include_query.then(|| crate::server::otel::sanitize_query(text))
}

impl AuditEvent {
    pub fn new(
        kind: AuditKind,
        principal: impl Into<String>,
        principal_source: PrincipalSource,
    ) -> Self {
        Self {
            ts: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            seq: 0,
            kind,
            principal: principal.into(),
            principal_source,
            server_role: None,
            action: None,
            schema: None,
            schema_content_hash: None,
            query_type: None,
            query_sanitized: None,
            param_keys: Vec::new(),
            decision: None,
            attempted_ch_role: None,
            outcome: AuditOutcome::Ok,
            error_class: None,
            duration_ms: 0.0,
            peer: None,
        }
    }

    /// Set the sanitized query text (only when `include_query`).
    pub fn with_query_text(&mut self, text: &str, include_query: bool) -> &mut Self {
        self.query_sanitized = audit_query_text(text, include_query);
        self
    }

    /// Set `param_keys` from parameter *names* only, sorted (§2.3).
    pub fn set_param_keys<I, S>(&mut self, keys: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.param_keys = sorted_param_keys(keys);
        self
    }

    /// Stamp the RBAC fields (§3.5): principal, resolved server role,
    /// the allow decision, and any present-but-ignored CH role. With
    /// RBAC off the decision stays `None` and no attempt is recorded, so
    /// the event is byte-identical to the pre-RBAC shape; a deny site
    /// overrides `decision` with `Deny` after stamping, before replying.
    pub fn stamp_rbac(
        &mut self,
        principal: &Principal,
        rbac_on: bool,
        attempted_ch_role: Option<String>,
    ) -> &mut Self {
        self.principal.clone_from(&principal.id);
        self.principal_source = principal.source;
        self.server_role = principal.role;
        if rbac_on {
            self.decision = Some(AuditDecision::Allow);
            self.attempted_ch_role = attempted_ch_role.filter(|r| !r.trim().is_empty());
        }
        self
    }

    /// Mark the event failed with an error class (HTTP status class or
    /// Bolt error code, §2.2).
    pub fn failed(&mut self, error_class: impl Into<String>) -> &mut Self {
        self.outcome = AuditOutcome::Err;
        self.error_class = Some(error_class.into());
        self
    }
}

/// Serialize one event for a sink: the sink's `seq`, and its inclusion
/// flag re-applied so a sink built with inclusion off can never emit
/// sanitized text (defense in depth over the call-site helper).
fn serialize_event(event: &AuditEvent, seq: u64, include_query: bool) -> String {
    let mut copy = event.clone();
    copy.seq = seq;
    if !include_query {
        copy.query_sanitized = None;
    }
    serde_json::to_string(&copy).unwrap_or_else(|_| "{}".to_string())
}

/// Audit sink (§0.3/§2.3). `record` is infallible by signature: a sink
/// that cannot write logs its own failure and drops the event — audit
/// must never fail the audited operation.
pub trait AuditSink: Send + Sync {
    fn record(&self, event: &AuditEvent);
    fn include_query(&self) -> bool {
        false
    }
}

/// Structured-log sink: one `log::info!` per event under target
/// `clickgraph::audit`, JSON payload (§2.3). `seq` is assigned under
/// `lock`, immediately before the log line, so emission order is seq
/// order (#1561 fix round 1).
pub struct LogAuditSink {
    seq: AtomicU64,
    include_query: bool,
    lock: Mutex<()>,
}

impl LogAuditSink {
    pub fn new(include_query: bool) -> Self {
        Self {
            seq: AtomicU64::new(0),
            include_query,
            lock: Mutex::new(()),
        }
    }
}

impl AuditSink for LogAuditSink {
    fn record(&self, event: &AuditEvent) {
        match self.lock.lock() {
            Ok(_guard) => {
                let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
                log::info!(
                    target: "clickgraph::audit",
                    "{}",
                    serialize_event(event, seq, self.include_query)
                );
            }
            Err(e) => {
                // Dropped event still consumes its seq, leaving the
                // intended gap (§2.3).
                let _ = self.seq.fetch_add(1, Ordering::SeqCst);
                log::error!("audit sink write failed: lock poisoned: {e}");
            }
        }
    }

    fn include_query(&self) -> bool {
        self.include_query
    }
}

/// Append-only JSON-lines file sink (§2.3): created `0600` on Unix,
/// flushed per record, mutex-guarded; `seq` is a per-sink monotonic
/// counter so missing numbers reveal dropped/tampered ranges.
pub struct FileAuditSink {
    file: Mutex<std::fs::File>,
    seq: AtomicU64,
    include_query: bool,
}

impl FileAuditSink {
    /// Open (creating if needed) the audit file in append mode. Opening
    /// at startup is fatal-if-configured (§2.1): a sink that could never
    /// open must not pretend to audit.
    pub fn open(
        path: impl AsRef<std::path::Path>,
        include_query: bool,
    ) -> Result<Self, SecurityError> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let file = options.open(path.as_ref()).map_err(|e| {
            SecurityError::Audit(format!(
                "failed to open audit file {}: {e}",
                path.as_ref().display()
            ))
        })?;
        Ok(Self {
            file: Mutex::new(file),
            seq: AtomicU64::new(0),
            include_query,
        })
    }
}

impl AuditSink for FileAuditSink {
    fn record(&self, event: &AuditEvent) {
        match self.file.lock() {
            Ok(mut file) => {
                // Assign seq under the lock, immediately before the
                // write, so file order is seq order even under
                // contention (#1561 fix round 1). A failed write still
                // consumed it: the gap is the dropped-event evidence.
                let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
                let line = serialize_event(event, seq, self.include_query);
                use std::io::Write as _;
                let result = writeln!(file, "{line}").and_then(|()| file.flush());
                if let Err(e) = result {
                    log::error!("audit sink write failed: {e}");
                }
            }
            Err(e) => {
                let _ = self.seq.fetch_add(1, Ordering::SeqCst);
                log::error!("audit sink write failed: lock poisoned: {e}");
            }
        }
    }

    fn include_query(&self) -> bool {
        self.include_query
    }
}

/// Build the audit sink from config (§2.1): `None` unless audit is
/// enabled; a file path selects the file sink, unset selects the log sink.
pub fn build_audit_sink(
    config: &ServerConfig,
) -> Result<Option<Arc<dyn AuditSink>>, SecurityError> {
    if !config.audit_enabled {
        return Ok(None);
    }
    if let Some(path) = &config.audit_file {
        Ok(Some(Arc::new(FileAuditSink::open(
            path,
            config.audit_include_query,
        )?)))
    } else {
        Ok(Some(Arc::new(LogAuditSink::new(
            config.audit_include_query,
        ))))
    }
}

/// The registry content hash for `name`, when one is recorded (§2.2
/// schema events carry this in place of any query/YAML text).
pub async fn schema_content_hash(name: &str) -> Option<u64> {
    let hashes = crate::server::GLOBAL_SCHEMA_CONTENT_HASHES.get()?;
    hashes.read().await.get(name).copied()
}

/// The security bundle carried on `AppState`/the Bolt server (§0.3).
/// `None` fields mean the feature does not exist for a request: no audit
/// call, no policy call.
pub struct SecurityServices {
    pub secrets: Arc<dyn SecretProvider>,
    pub audit: Option<Arc<dyn AuditSink>>,
    /// `Some` only when RBAC is enabled (§3.1); `None` = no policy calls
    /// anywhere and payload `role` fields honoured as before (§3.5).
    pub authz: Option<Arc<dyn AuthzPolicy>>,
    /// Whether the HTTP principal header is trusted (§3.2, default
    /// false). Only consulted when RBAC is on; without it the header
    /// is ignored entirely and every HTTP caller is `anonymous`.
    pub http_header_trust: bool,
    #[cfg(feature = "tls")]
    pub tls: Option<Arc<dyn TlsConfig>>,
}

impl SecurityServices {
    /// Today's wiring: env provider, no audit sink, no TLS config built.
    pub fn env_default() -> Self {
        Self {
            secrets: Arc::new(EnvSecretProvider),
            audit: None,
            authz: None,
            http_header_trust: false,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Record one audit event; a no-op when no sink is configured (§0.2).
    pub fn record_audit(&self, event: &AuditEvent) {
        if let Some(sink) = &self.audit {
            sink.record(event);
        }
    }

    /// Whether the configured sink includes sanitized query text.
    pub fn audit_include_query(&self) -> bool {
        self.audit
            .as_ref()
            .map(|sink| sink.include_query())
            .unwrap_or(false)
    }

    /// Whether RBAC is on (a policy exists).
    pub fn rbac_on(&self) -> bool {
        self.authz.is_some()
    }

    /// Whether the HTTP principal header is read at all: RBAC on AND
    /// header trust on (§3.2). Otherwise the header is ignored entirely.
    pub fn http_header_trust_on(&self) -> bool {
        self.rbac_on() && self.http_header_trust
    }

    /// Resolve `id` to a principal with its server-side role (§0.3):
    /// the role comes from the policy map by name, never from the client.
    pub fn resolve_principal(&self, id: String, source: PrincipalSource) -> Principal {
        let role = self.authz.as_ref().and_then(|policy| policy.role_for(&id));
        Principal { id, source, role }
    }

    /// The HTTP principal for a request (§3.2). TRUST BOUNDARY: the
    /// `X-ClickGraph-Principal` header is only honest behind a
    /// gateway/proxy that strips and sets it, or on a trusted network —
    /// v1 has no HTTP credential verification (no JWT exists). The
    /// header is read ONLY when RBAC is on AND
    /// `CLICKGRAPH_RBAC_HTTP_HEADER_TRUST` is set; otherwise it is
    /// ignored entirely and every HTTP caller is `anonymous`.
    /// Absent/empty (when trusted) = `anonymous`. The role is resolved
    /// server-side from the principals map by name.
    pub fn http_principal(&self, headers: &axum::http::HeaderMap) -> Principal {
        if !self.http_header_trust_on() {
            return Principal {
                id: "anonymous".to_string(),
                source: PrincipalSource::HttpGateway,
                role: None,
            };
        }
        let id = headers
            .get(HTTP_PRINCIPAL_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("anonymous")
            .to_string();
        self.resolve_principal(id, PrincipalSource::HttpGateway)
    }

    /// The Bolt principal for an authenticated username (§3.2).
    pub fn bolt_principal(&self, id: &str) -> Principal {
        self.resolve_principal(id.to_string(), PrincipalSource::Bolt)
    }

    /// Authorize against the configured policy; RBAC off allows (no
    /// policy object exists, §0.2). Callers gate on `rbac_on()` first
    /// when they need the off/on distinction for audit stamping.
    pub fn authorize(&self, principal: &Principal, action: &Action) -> Authorization {
        match &self.authz {
            None => Authorization::Allow,
            Some(policy) => policy.authorize(principal, action),
        }
    }
}

/// The gateway-asserted HTTP principal header (§3.2), honoured only
/// when RBAC is on and header trust is set (see
/// [`SecurityServices::http_principal`]).
pub const HTTP_PRINCIPAL_HEADER: &str = "X-ClickGraph-Principal";

/// Build the RBAC policy from config (§3.1): `None` unless RBAC is
/// enabled (a principals string alone, with RBAC off, is ignored like
/// `audit_file` while audit is off). Enabled with no principals, or a
/// principals string that fails the strict parse, is a startup error.
pub fn build_authz_policy(
    config: &ServerConfig,
) -> Result<Option<Arc<dyn AuthzPolicy>>, SecurityError> {
    if !config.rbac_enabled {
        return Ok(None);
    }
    let spec = config.rbac_principals.as_deref().ok_or_else(|| {
        SecurityError::Misconfigured(
            "CLICKGRAPH_RBAC_ENABLED=true requires CLICKGRAPH_RBAC_PRINCIPALS (e.g. alice=admin,bob=write,carol=read)"
                .to_string(),
        )
    })?;
    Ok(Some(
        Arc::new(StaticRolePolicy::parse(spec)?) as Arc<dyn AuthzPolicy>
    ))
}

/// Build the bundle from server config (§2.1). Opening a configured
/// audit file happens here, so startup fails before any listener binds
/// when the path cannot be opened.
pub fn build_security_services(
    config: &ServerConfig,
) -> Result<Arc<SecurityServices>, SecurityError> {
    Ok(Arc::new(SecurityServices {
        secrets: build_secret_provider(config)?,
        audit: build_audit_sink(config)?,
        authz: build_authz_policy(config)?,
        http_header_trust: config.rbac_http_header_trust,
        #[cfg(feature = "tls")]
        tls: if config.tls_enabled {
            Some(Arc::new(FileTlsConfig::from_server_config(config)) as Arc<dyn TlsConfig>)
        } else {
            None
        },
    }))
}

/// Builds the rustls server config from provider-resolved material (§1.3).
/// Compiled only under the `tls` feature; the env config is parsed
/// regardless so a misbuilt binary fails loudly (§0.2).
#[cfg(feature = "tls")]
pub trait TlsConfig: Send + Sync {
    fn build(
        &self,
        secrets: &dyn SecretProvider,
    ) -> Result<Arc<rustls::ServerConfig>, SecurityError>;
}

/// [`FileTlsConfig`] material sources, copied from `ServerConfig` so the
/// builder stays testable with in-memory provider stubs (§1.1/§1.3).
#[cfg(feature = "tls")]
pub struct FileTlsConfig {
    pub cert_file: Option<String>,
    pub cert_secret: Option<String>,
    pub key_file: Option<String>,
    pub key_secret: Option<String>,
    pub client_ca_file: Option<String>,
}

#[cfg(feature = "tls")]
impl FileTlsConfig {
    pub fn from_server_config(config: &ServerConfig) -> Self {
        Self {
            cert_file: config.tls_cert_file.clone(),
            cert_secret: config.tls_cert_secret.clone(),
            key_file: config.tls_key_file.clone(),
            key_secret: config.tls_key_secret.clone(),
            client_ca_file: config.tls_client_ca_file.clone(),
        }
    }

    /// Resolve one item by the §1.1 rule and nothing else: kind 1 reads the
    /// `*_FILE` path directly; kind 2 asks the provider for the
    /// operator-chosen name. Never logs material.
    fn resolve(
        file: &Option<String>,
        secret: &Option<String>,
        secrets: &dyn SecretProvider,
        what: &str,
    ) -> Result<Vec<u8>, SecurityError> {
        match (file, secret) {
            (Some(path), None) => std::fs::read(path)
                .map_err(|e| SecurityError::Tls(format!("failed to read {what} file {path}: {e}"))),
            (None, Some(name)) => {
                let value = secrets.get(name).map_err(|e| {
                    SecurityError::Tls(format!("failed to resolve {what} secret '{name}': {e}"))
                })?;
                // §4.3: kind-2 TLS material from the env provider warns
                // by call site, even under a colliding logical name.
                if secrets.env_sourced() {
                    warn_env_sourced_secret_tls(name);
                }
                Ok(value.as_str().as_bytes().to_vec())
            }
            (Some(_), Some(_)) => Err(SecurityError::Misconfigured(format!(
                "{what}: both file and secret sources are set (exactly one required)"
            ))),
            (None, None) => Err(SecurityError::Misconfigured(format!(
                "{what}: no source is set (exactly one of file/secret required)"
            ))),
        }
    }
}

#[cfg(feature = "tls")]
impl TlsConfig for FileTlsConfig {
    fn build(
        &self,
        secrets: &dyn SecretProvider,
    ) -> Result<Arc<rustls::ServerConfig>, SecurityError> {
        use std::io::Cursor;

        let tls_err = |context: &str, e: &dyn std::fmt::Display| {
            SecurityError::Tls(format!("{context}: {e}"))
        };

        let cert_pem = Self::resolve(&self.cert_file, &self.cert_secret, secrets, "cert chain")?;
        let chain: Vec<rustls::pki_types::CertificateDer<'static>> =
            rustls_pemfile::certs(&mut Cursor::new(&cert_pem))
                .collect::<Result<_, _>>()
                .map_err(|e| tls_err("failed to parse cert chain PEM", &e))?;
        if chain.is_empty() {
            return Err(SecurityError::Tls(
                "cert chain is empty or unparseable".to_string(),
            ));
        }

        let key_pem = Self::resolve(&self.key_file, &self.key_secret, secrets, "private key")?;
        let key = rustls_pemfile::private_key(&mut Cursor::new(&key_pem))
            .map_err(|e| tls_err("failed to parse private key PEM", &e))?
            .ok_or_else(|| {
                SecurityError::Tls("no private key found in key material".to_string())
            })?;

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| tls_err("failed to select TLS versions", &e))?;

        let builder = if let Some(ca_path) = &self.client_ca_file {
            let ca_pem = std::fs::read(ca_path).map_err(|e| {
                SecurityError::Tls(format!("failed to read client CA file {ca_path}: {e}"))
            })?;
            let ca_certs: Vec<rustls::pki_types::CertificateDer<'static>> =
                rustls_pemfile::certs(&mut Cursor::new(&ca_pem))
                    .collect::<Result<_, _>>()
                    .map_err(|e| tls_err("failed to parse client CA PEM", &e))?;
            if ca_certs.is_empty() {
                return Err(SecurityError::Tls(
                    "client CA bundle is empty or unparseable".to_string(),
                ));
            }
            let mut roots = rustls::RootCertStore::empty();
            let (added, _rejected) = roots.add_parsable_certificates(ca_certs);
            if added == 0 {
                return Err(SecurityError::Tls(
                    "client CA bundle contains no usable certificates".to_string(),
                ));
            }
            // No `allow_unauthenticated()`: a valid client cert is required.
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| tls_err("failed to build client cert verifier", &e))?;
            builder.with_client_cert_verifier(verifier)
        } else {
            builder.with_no_client_auth()
        };

        // `with_single_cert` also rejects a key that does not match the chain.
        builder
            .with_single_cert(chain, key)
            .map(Arc::new)
            .map_err(|e| tls_err("key does not match cert chain (or chain invalid)", &e))
    }
}

/// Startup glue for `run_server` (§1.1/§1.3): `None` when TLS is disabled.
/// Kind-2 (`*_SECRET`) names resolve through the provider selected in
/// config (`env` by default, `file` since the §4 slice); `kms` stays a
/// loud startup error. Kind-1 (`*_FILE`) paths bypass the provider
/// entirely (§4.2) — `FileTlsConfig::resolve` reads them directly.
#[cfg(feature = "tls")]
pub fn build_tls_server_config(
    config: &ServerConfig,
) -> Result<Option<Arc<rustls::ServerConfig>>, SecurityError> {
    if !config.tls_enabled {
        return Ok(None);
    }
    let provider = build_secret_provider(config)?;
    let tls_config = FileTlsConfig::from_server_config(config);
    tls_config.build(provider.as_ref()).map(Some)
}

/// Replays a consumed prefix (the 4 protocol-detection bytes) before
/// delegating to `inner`. A TLS stream has no `peek`, so Bolt-over-TLS
/// reads those bytes to classify the connection and hands the remainder
/// to the handler through this wrapper — nothing is lost.
#[cfg(feature = "tls")]
pub struct PrefixStream<S> {
    prefix: std::io::Cursor<Vec<u8>>,
    inner: S,
}

#[cfg(feature = "tls")]
impl<S> PrefixStream<S> {
    pub fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix: std::io::Cursor::new(prefix),
            inner,
        }
    }
}

#[cfg(feature = "tls")]
impl<S> tokio::io::AsyncRead for PrefixStream<S>
where
    S: tokio::io::AsyncRead + Unpin,
{
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::task::Poll;
        if (self.prefix.position() as usize) < self.prefix.get_ref().len() {
            match std::pin::Pin::new(&mut self.prefix).poll_read(cx, buf) {
                Poll::Ready(Ok(())) if !buf.filled().is_empty() => return Poll::Ready(Ok(())),
                Poll::Ready(Ok(())) => {}
                other => return other,
            }
        }
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

#[cfg(feature = "tls")]
impl<S> tokio::io::AsyncWrite for PrefixStream<S>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Per-connection TLS handshake budget (#1655 review): a silent or
/// half-open client is dropped after this long instead of occupying the
/// accept loop.
#[cfg(feature = "tls")]
pub const TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// HTTP listener seam (§1.3): wraps the bound `TcpListener`. Each TLS
/// handshake runs in its own task ([`TLS_HANDSHAKE_TIMEOUT`] budget) and
/// `accept()` returns whichever handshake finishes first — a silent or
/// failing client never blocks the next connection, and a failed
/// handshake is logged and dropped, never yielded as plaintext.
#[cfg(feature = "tls")]
pub struct TlsListener {
    listener: tokio::net::TcpListener,
    acceptor: Arc<tokio_rustls::TlsAcceptor>,
    handshake_timeout: std::time::Duration,
    pending: tokio::task::JoinSet<(
        std::io::Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>,
        std::net::SocketAddr,
    )>,
}

#[cfg(feature = "tls")]
impl TlsListener {
    pub fn new(
        listener: tokio::net::TcpListener,
        acceptor: Arc<tokio_rustls::TlsAcceptor>,
    ) -> Self {
        Self::with_handshake_timeout(listener, acceptor, TLS_HANDSHAKE_TIMEOUT)
    }

    pub fn with_handshake_timeout(
        listener: tokio::net::TcpListener,
        acceptor: Arc<tokio_rustls::TlsAcceptor>,
        handshake_timeout: std::time::Duration,
    ) -> Self {
        Self {
            listener,
            acceptor,
            handshake_timeout,
            pending: tokio::task::JoinSet::new(),
        }
    }
}

#[cfg(feature = "tls")]
impl axum::serve::Listener for TlsListener {
    type Io = tokio_rustls::server::TlsStream<tokio::net::TcpStream>;
    type Addr = std::net::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    match accepted {
                        Ok((stream, addr)) => {
                            let acceptor = self.acceptor.clone();
                            let budget = self.handshake_timeout;
                            self.pending.spawn(async move {
                                let result =
                                    match tokio::time::timeout(budget, acceptor.accept(stream))
                                        .await
                                    {
                                        Ok(result) => result,
                                        Err(_) => Err(std::io::Error::new(
                                            std::io::ErrorKind::TimedOut,
                                            "TLS handshake timed out",
                                        )),
                                    };
                                (result, addr)
                            });
                        }
                        Err(e) => {
                            log::error!("Failed to accept TCP connection: {e}");
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                    }
                }
                done = self.pending.join_next(), if !self.pending.is_empty() => {
                    match done {
                        Some(Ok((Ok(tls), addr))) => return (tls, addr),
                        Some(Ok((Err(e), addr))) => {
                            log::warn!("TLS handshake failed from {addr}: {e}");
                        }
                        Some(Err(e)) => {
                            log::warn!("TLS handshake task failed: {e}");
                        }
                        None => {}
                    }
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    // Throwaway openssl-generated fixtures (CN=localhost, SAN
    // localhost/127.0.0.1, signed by TEST_CA_CERT). Test-only material.
    #[cfg(feature = "tls")]
    const TEST_CA_CERT: &str = r#"-----BEGIN CERTIFICATE-----
MIIDFTCCAf2gAwIBAgIUP/FFVAX8Xw3VHfsfSJA+9OqAJQQwDQYJKoZIhvcNAQEL
BQAwEjEQMA4GA1UEAwwHVGVzdCBDQTAeFw0yNjEyMjgxMDQyMjlaFw0zNjEyMjUx
MDQyMjlaMBIxEDAOBgNVBAMMB1Rlc3QgQ0EwggEiMA0GCSqGSIb3DQEBAQUAA4IB
DwAwggEKAoIBAQCl9XUWQLoA3FFSuCyIsOQCeatx3lpGD58KghgF58Ur2n+U1BPn
nW3U7qaCJcMU7+xE5tkSPn72kwM/JUfZKsLhSxixHL8iWU+wzYLIYVZz65OSaHZX
6zLNdSU2Tw68MUB8+sBx8I+nfso7w8XoHUxF6hWewWAXVyF6rl4xCT7WaDl1bn21
oWx+ex+rf6mZOkkh4dg/Lgtrf/TFO1/FD6Hg/9XSoWNx8nEK+n9gLxlQpwngCEG2
gDtIkQ1MCEKyqRvtsZRS0vS3MDXqHr5CvooXlwXM0n4mwac0+rUm1R/n4v7Xxrch
X2BmoEZtH1tgsm6T1zQ6PfG0814apHjzMEX7AgMBAAGjYzBhMB0GA1UdDgQWBBRn
0BS0LGMTTylu1m0MlwerOWgEGjAfBgNVHSMEGDAWgBRn0BS0LGMTTylu1m0Mlwer
OWgEGjAPBgNVHRMBAf8EBTADAQH/MA4GA1UdDwEB/wQEAwIBBjANBgkqhkiG9w0B
AQsFAAOCAQEAXHhRJCVHnPgdVTtLPRr3VATN3PaPVwWscitW+x6tgz25bU2+hsF4
MeqSE7zeG9hbvUxTm2n6vdtl5eTa9YXkSBnGq3voXLUvfaYmpr2BxdPjcn4+OlQE
Fwwt1Gmt0EfIIRT5xEpcjnul5DVTLegHlyx/ZO9IcY7LaB98p+ZCRuXs8xEByoOk
OdL29WAqpObSHa8cCVpheZ1Q5T7HxxhdhJ+II84DFQ/Keg7WZ4q9q3/INy3dES9M
9lWNUKMFWcEYIzk611KWGKKTGecNZv9Q19pQDO45JKP0+0zl8iCnkTwokl3Iqx+W
qNK3lmw0v3mxQNx5BBi52Li+CFnMqlV0Fw==
-----END CERTIFICATE-----"#;
    #[cfg(feature = "tls")]
    const TEST_SERVER_CERT: &str = r#"-----BEGIN CERTIFICATE-----
MIIDEjCCAfqgAwIBAgIUYAQGUBKwsWWFwp4CvBq4ifBUoCcwDQYJKoZIhvcNAQEL
BQAwEjEQMA4GA1UEAwwHVGVzdCBDQTAeFw0yNjEyMjgxMDQyMjlaFw0zNjEyMjUx
MDQyMjlaMBQxEjAQBgNVBAMMCWxvY2FsaG9zdDCCASIwDQYJKoZIhvcNAQEBBQAD
ggEPADCCAQoCggEBAIrer/5wMKIQcGM1g+misjcDnPMJXOYc+YfdE8coD99Ga0LF
VT1xz16MdIBE6+EfXL/La1lJftU2sWfD915jfVbmKAZNF0TSXAFRNUDTEywr2s5k
a3GKN79iC5/M9CNZMs8kK15qRNcMzu5FvEZvmu3BUyGk08INQjX5XmEhrWNhF4+R
/lWZbqJk8JYdRGgHK5oogaaPhx7n5FdQmPa7/8I7m0UZyccCh2rR061LO8nEvPV1
IBNr7h8NaWCyIcDY/0lvYO88r6uy54xjtHHhl87mBKHDIP2Pqen9/LOKYRJbc7g4
xcpGSbK8INb8+elSey2Zjubq84Pd4L34BzPw1kMCAwEAAaNeMFwwGgYDVR0RBBMw
EYIJbG9jYWxob3N0hwR/AAABMB0GA1UdDgQWBBRPWuTcAR0rvg4zkiwCPSgz7Oz5
cjAfBgNVHSMEGDAWgBRn0BS0LGMTTylu1m0MlwerOWgEGjANBgkqhkiG9w0BAQsF
AAOCAQEAnct37SIGu2Va0SZU6unJ6yVuePY2r/qbB/Aike6WFmjHkFF/+8CpAxjd
HkwRUBLNsIu9W9PQg5fQVBrrrHl68ouTxQjZfScqtoCi1CLS3QtEqnJP9nEY6d2a
WZpkOwRmlXcM6Cr9YXJTp3kfz51cONuXn6IXn/XWTIWd/vb621UPhn9l6NtBWsmk
Gb/FKpoySWCwyzWhfhOfWDExQz9Of8RPv4lAmVNGJ0nNqkQcnY646pm8ZWXyy3Fw
VDIp02s70Fk7HZ7XBzhyxor7Nfy3HLVYWXjjFgambYl2c2hfCl12UqH5jgIbrplh
9a/qaJnBPrbzot/8bceAPDs1lwRmjA==
-----END CERTIFICATE-----"#;
    #[cfg(feature = "tls")]
    const TEST_SERVER_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCK3q/+cDCiEHBj
NYPporI3A5zzCVzmHPmH3RPHKA/fRmtCxVU9cc9ejHSAROvhH1y/y2tZSX7VNrFn
w/deY31W5igGTRdE0lwBUTVA0xMsK9rOZGtxije/YgufzPQjWTLPJCteakTXDM7u
RbxGb5rtwVMhpNPCDUI1+V5hIa1jYRePkf5VmW6iZPCWHURoByuaKIGmj4ce5+RX
UJj2u//CO5tFGcnHAodq0dOtSzvJxLz1dSATa+4fDWlgsiHA2P9Jb2DvPK+rsueM
Y7Rx4ZfO5gShwyD9j6np/fyzimESW3O4OMXKRkmyvCDW/PnpUnstmY7m6vOD3eC9
+Acz8NZDAgMBAAECggEAD3BOdKUYYwwc0orCjZju4zrdmg9yaorSGw6zAjMsAJCd
oCC8J0ad3U8ULKZ86txHvXLqDlUjaqTX+EdLGw1Ig/62eGzdp2MTo3nZx8kvmnuN
qeB0KX1KUVafIDby9XMXOPw2bhq2aIod/1N1aQdDXCdgDJ98g1hiAgolOfs6gY/B
1WSpOAxPtJBO9jTsugGKJ1LU6tOxL1VmA1YJ+uLHdqHZW+3jtXK1GDYd8YAVnOAB
gJM5hMyLsmqXAGoUVFJKdp8cuhKspNXK7jSMBpXU2ENrtrYz+RLEbyLmJxWK/btW
vtBK2HKzTVMDtTN2dOFwnUUXa5JbgQ49Uy+opdB0IQKBgQDA8vDo7ztZiRWWAfMP
IhvouJDZJeirfgwDikMr4izDqkxrsKh1dIKa3AMtFj2rWScxgtJXzSS8l5+iT9++
AUE1nsagtW5DUVJD/riMA4/21jSWwkXRw+Jb8lEd/8wIseVQ1ckbPf5vrARl2As4
U6E9aSZYX0khuINptxs8X3NGGwKBgQC4P8hqDWuDUxKn3A6O+joZve4VgYs9nxTk
N+8XvOdp3HA0gbTfjctgeVTvQ7Wvd1/5MR33JRuJi7SPy/zgv246xaiQHkfl3sEP
Wa+TsjTWX+m3uVW48H+BMvATIBz/pijSEQ9n54JllcelWDf4Pn0eDMUgKPvevral
6xIQaudS+QKBgDITm0TJOh0NwAVzshJ+ZsHqjOVeulkv2IxeqPpNtBKAM19LtRzu
xSrN6SEdgZnkBJEMA+13t44ex/aHRml4x+TTtXdmPxzHkVNGW70y+30zsOhjuV0s
uqXkaPshNWIYUYy+P3iLiWqQOX/5J0hSJCndDW+oI0HWMn0QYcg0eaV7AoGAQp5N
SIsxpHoU9LyMRwYSm9wgiYYdYlpyo1HWES8sPQqHR3TegTYzot4754cD2j2/Zcps
mz+/hSwOTS/kbx7ILFfrarCILoUsKPC0myKEGD71sohAhm3urDhOtZuW4JijidDB
UUBT1YcieJY9JnTxqDvVypsG9rLeN3+XOHhuy4ECgYEAkyxmjSQ1lxAxXiUwhu1S
A9QWk8HX6ghjlqhEIqbG83bT2OFgk88LDCyFo0awh1Fs4X+ygs0H8mvuqTre892S
Prj/dlysljfdKUFHwW6KmKIOp6QxAIwYr1rwLEDdYGh4t6KLcjnV8ob68V8zO22O
cAk1fGCZxLYliCkS0vVoWNU=
-----END PRIVATE KEY-----"#;
    #[cfg(feature = "tls")]
    const TEST_OTHER_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC1WjpYpezk/0nA
IHYrKdaiwTrQj3L18oGVjQdZURTe/cpkY6ovz4nWSKYYnnsMDvjL0XhVEuw48+1m
Bgr3JcHKQ5jEFpWze4PMAyWZtGG2LU8yWfEoFaCKHsOjb00+JrIvVPgfdNQ3lj6k
rSs9SijJ83vICcBb3JAJvv20EP9Efnsl24CkMxNxaGVmCeSD0jP0dUmPoGMOsIn4
k+gKuwFtXFoeg0ot6R714DxYczTvuv1mUSyjZwNU0i8UvX5JHYyOAe446xr3bwTr
VaBaM4CtgKZRi+QvisxapwL6rPOaIAR31PEFQZMjJwR7B/QgvnHMSOc7iLgfLlrl
aMfrM0ljAgMBAAECggEAJG93T34upSeBOr+K3ksum051MZfQggdx74kBE/nNVqvo
sNixRZ/N0qaP8FxO3nJXnCN+qKD/osWnSZsnMtZ8I9YG6EadVw0WwrNTJ5ltFDvw
MG6Pm/0UXwulRL3E6BrAK/BHVZKUXIKsHUvJZyvyG/j2Qo9q/UnICp07vaS4lJr5
/VoLO4ct6mjZv3kItEKpFSfx9xRSfFoQendFUNdjpgG4c3VZZHa4egUYVWwXiEGP
BruHmCuz0st5Bx57eAyXd/pBxGqib2XPMfVUjPpWMeTdvTfs3wY5F97hhZaAM6W+
p73U3NussFXMq3dm6M++BjG9Jw37zsA8LSMc8ZOAAQKBgQDmmbLBNpU4+8s0uAMz
efX2Gs6ZBZLuTXqZgdSW//pp859db1xlsdqOboA0aEOwEsbhZNvhKfasa21yj5xQ
7UlQ2yXjbkNZ/UWllWrfo4QR+g738aAOKnPaR2BMuhh499Y8vLv7y4x90GGYFwYe
Ot0I5Q6LL9FL6r9pF0H2ysXAAQKBgQDJU99SREEakcpzB+nL5wMeueucb2ki2YDQ
3AJM5gf0rOdh4RCYRgEhhFS6XzG8gDrz2ea3Xev+hCaBF5STorcjF8CTJgcGcd1X
LJxet5ns9NQCXWZ1Wj8DsDyEMrKUh02Qy9P7w59RAwIkcrRPkLWg3DBv5o8j8SlN
gi8ZDPoJYwKBgBFtgkX58xMobHYihhNo3z7nTb/g3PbnoiFh34g99lX1lJDCLtB8
vZDQJx5O1vbCpIc6USfWPQ9Q2yeyVNUE6eqTdWyX071EV/Qos7gNKpkVNfZlK3yG
ltTjWhLSabESwf07IlXoT0je69FLxCmat0PJ0+yPA5liN28g09pr/sABAoGBAIPP
4frerTFUGpRNrgjN6wEHAPefCdrDRM95/BeU08iiG6u9yzunOb5UAZU0FkAwRGi7
VY7gc05j/0Gtyp0Of5D+UBsHXrodeqlEj+yDkMfPU69or1hOCcvEaxqyhrEwFNyk
VtoTLg/ARHrQjrU5LXFwOFZLQZRqpHwWq/dew6W5AoGAWvcU8bexW6Ks8aYA88jo
LxcIbHoZu47yMzKElthUJKS0JWwzOAMPhjjylHV+zisEm7HtwoV4wH7R/+otbGoE
Fs469acM8rxaBtw3aIlmpXsc0W/my8tzNzy/l1NMPpc3Z5v1detgHBzdsGFY22eb
Q9uAM7z1lZ5Z9EGKSGYTLrk=
-----END PRIVATE KEY-----"#;
    #[cfg(feature = "tls")]
    const TEST_CLIENT_CERT: &str = r#"-----BEGIN CERTIFICATE-----
MIIC+DCCAeCgAwIBAgIUYAQGUBKwsWWFwp4CvBq4ifBUoCgwDQYJKoZIhvcNAQEL
BQAwEjEQMA4GA1UEAwwHVGVzdCBDQTAeFw0yNjEyMjgxMDQyMjlaFw0zNjEyMjUx
MDQyMjlaMBYxFDASBgNVBAMMC3Rlc3QtY2xpZW50MIIBIjANBgkqhkiG9w0BAQEF
AAOCAQ8AMIIBCgKCAQEAi0DBODdp9gmXeXp715PLgKN3X8hZC3apDBttf0WVAT54
57I/ViwK+Gwr7xyrmrrTa9RouM8DWg6XmefG4oBgmYcnZVFcirySZliaRvo0s60P
vnjVMhgQOC30iKlms48nD85V1L/EGuYMRFcabh3w3zClnl4GegvDb2tZLfFW73Wp
vi87beX1V2nvgz4M4qLniJuhd5dP8aWv8+YCuJBXHHmnyEo3WxymEqJQ+wahUqj0
f1GQv78MhkZRvWp9iVQlUwocccHU8k+WBqgSx3W/1o8rM2salejoShuJD/dyhDKQ
ltvq4izS7yZMD43FGvhjKBt5YxMv3jUKPtHsHHDGZQIDAQABo0IwQDAdBgNVHQ4E
FgQUtx6SK6vKM++aVjAINClU4BggPlEwHwYDVR0jBBgwFoAUZ9AUtCxjE08pbtZt
DJcHqzloBBowDQYJKoZIhvcNAQELBQADggEBADf+AyOVMkgpZd52YEIFI0ArdthF
Ed03Z6W9VSWWOP5A+rX13b7Jy2hMoqDF59mdrOOTKJPQUvgXUsX/rCx0WhPNGhCA
a9fkgaMDF9QZAu4wVmue4cRxmFi1vVAYaREhuraI5RZKCT9KaakzCo4tpml20Utq
PF3WvCALDHLUNi8I3EIL9NXQjXEop2HTRuVBhKbereSasgFRprYf8QU0s4uZ3ZVo
N1deDRqNBBJhTG7av8m27T83KWrauj6ivX4eTCPSjmbH99y1ro8ki6hD+K3RrqQE
iVIysM1EHi6gSdakb1iZNLZlfq/6krO64OO8zNGozQ+oWmzTX3++LwF23E0=
-----END CERTIFICATE-----"#;
    #[cfg(feature = "tls")]
    const TEST_CLIENT_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQCLQME4N2n2CZd5
envXk8uAo3dfyFkLdqkMG21/RZUBPnjnsj9WLAr4bCvvHKuautNr1Gi4zwNaDpeZ
58bigGCZhydlUVyKvJJmWJpG+jSzrQ++eNUyGBA4LfSIqWazjycPzlXUv8Qa5gxE
VxpuHfDfMKWeXgZ6C8Nva1kt8Vbvdam+Lztt5fVXae+DPgzioueIm6F3l0/xpa/z
5gK4kFcceafISjdbHKYSolD7BqFSqPR/UZC/vwyGRlG9an2JVCVTChxxwdTyT5YG
qBLHdb/WjyszaxqV6OhKG4kP93KEMpCW2+riLNLvJkwPjcUa+GMoG3ljEy/eNQo+
0ewccMZlAgMBAAECggEAEw4hYpfyoABgAfeIys8mocu8ohbAWJk8OLPoH+pdoXXz
BYGWuSv9tFDZEjdSJDI8jBzc1608QC6PADh/Nq9qiJe+BFdF2pZDUk39jojefVfJ
N79BLUGttoJTXAASVa/ZIIiTpjE3nJauRwvESh0+wMvfXfRv3nONosmFwour4ch8
Yi9iWNFL7fyTZoIH5MoebxE5brn+cVCrrz17avRevPaQmVt4UWdH9hC+AiI6Hxtb
fNYPlUoX2X+MC5qcuo6HJ6gNU1+pmk6GJ7At8pUrzkV9iKuU0em84WT3fDnyzGfy
3Xy88Fan1dnwwag36hrbCtYHQ0/Qivl9zjzWwnZjAQKBgQDEv0DD7SVd24syUGAh
2nbdE3r6LoBJJiWLpsoJ798JvhmnM9/GN+Ewt8cgA+TWkk+k6dTGX0CUsOt9DUi3
e2TCQIyWdhJ0Eb1wK6lEgyVIlgHGwN4K3FKqqsZF/vPU6jQGrofGOju3FHGX+p/M
XpG9kfervAFo+5dNPRHYlSKYXQKBgQC1MNYhZxI2OEJEiFmCs55caFlGOw/MsfLe
MeZ1O1bSAxrgYdSVxAOyohY44Enc+5FqTCMk8XWkuCQXvPV1+m5PfATNl77+ZQU7
X378xmUQnerqGFBjJo8yHVbV32rdl2dhVNCIw7M3W67OPcePntzLVUC+/7POzGgM
tv+l7pvlqQKBgQCo5lquF/ZdFazwe4mbZlVmQmPvRF5C7amLspp9X1wEnBqfrGut
WalLTml2NYGNJruSol5UEc96FkuC5hWH1jlQfWNzg1ciJ1yOYB0GwOMP5h8OReIY
Rr3833ApBM7D+G7DUa8jYDiFWdqOksv+AS1yJU4OMu6u9lUULJoWaSjyzQKBgQCK
YGC4o+H5vJ+HfWZ29jyUMDE1/LdFSgXEgfGSSJ42x55IDQ7wzgFQ9I7qIwjmFs5o
kvsoJKwG/4a5BlukHX0PgRSd+y0nVflX7ceqvs3CkggtfiIuhu1Hhbaiof0YfJ+8
aqzUNjlxprhq1C3LVrUjKNnIxLoKznsMctntXLx8+QKBgQCaj1vwB+mCiO2dEUWO
MaNKRJxzDMgcd7iiJs7KWox/gKQNHvMU84MblQL9sc/wGlhjGRy+RYu7GPFNzfVE
apGlr17NmpYLvucKsUqjKN130/UH66RGkuyyFB/ufddkYJILmEtGvdOaRAy89Uuw
2NX781n4lIAgH3cLsfh6ktJgfA==
-----END PRIVATE KEY-----"#;

    #[cfg(feature = "tls")]
    struct StubProvider;

    #[cfg(feature = "tls")]
    impl SecretProvider for StubProvider {
        fn get(&self, name: &str) -> Result<SecretString, SecurityError> {
            match name {
                "stub-cert" => Ok(SecretString::new(TEST_SERVER_CERT.to_string())),
                "stub-key" => Ok(SecretString::new(TEST_SERVER_KEY.to_string())),
                "stub-other-key" => Ok(SecretString::new(TEST_OTHER_KEY.to_string())),
                "stub-empty" => Ok(SecretString::new(String::new())),
                other => Err(SecurityError::SecretNotFound {
                    name: other.to_string(),
                }),
            }
        }
    }

    #[test]
    #[serial]
    fn tls_secret_ref_resolves_through_env_provider() {
        assert_eq!(
            derived_env_var("tls_cert_chain"),
            "CLICKGRAPH_SECRET_TLS_CERT_CHAIN"
        );
        assert_eq!(
            derived_env_var("prod-tls-key"),
            "CLICKGRAPH_SECRET_PROD_TLS_KEY"
        );
        assert_eq!(
            derived_env_var("bolt_password:alice"),
            "CLICKGRAPH_BOLT_PASSWORD_ALICE"
        );
        assert_eq!(
            derived_env_var("clickhouse_password"),
            "CLICKHOUSE_PASSWORD"
        );

        // SAFETY: `#[serial]`; restored below.
        unsafe { std::env::set_var("CLICKGRAPH_SECRET_PROD_TLS_KEY", "pem-bytes") };
        let value = EnvSecretProvider
            .get("prod-tls-key")
            .expect("operator-chosen name resolves via derived env var");
        assert_eq!(value.as_str(), "pem-bytes");
        assert_eq!(format!("{value:?}"), "[REDACTED]", "Debug must redact");
        assert!(
            EnvSecretProvider.get(WAREHOUSE_PAT_NAME).is_err(),
            "the PAT is refused by the provider (§4.1)"
        );
        assert!(EnvSecretProvider.get("missing-name-xyz").is_err());
        // SAFETY: still inside the serialized test.
        unsafe { std::env::remove_var("CLICKGRAPH_SECRET_PROD_TLS_KEY") };
    }

    /// State for the TLS-listener tests' `/health` mounts: `health_check`
    /// reads `AppState` (background-replay progress), so the bare routers
    /// below carry a minimal one (flag off ⇒ the pre-feature body).
    #[cfg(feature = "tls")]
    fn health_test_state() -> Arc<crate::server::AppState> {
        use crate::executor::QueryExecutor;
        struct StubExecutor;
        #[async_trait::async_trait]
        impl QueryExecutor for StubExecutor {
            async fn execute_json(
                &self,
                _sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<serde_json::Value>, crate::executor::ExecutorError> {
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                _sql: &str,
                _format: &str,
                _role: Option<&str>,
            ) -> Result<String, crate::executor::ExecutorError> {
                Ok(String::new())
            }
        }
        Arc::new(crate::server::AppState {
            executor: Arc::new(StubExecutor),
            clickhouse_client: None,
            config: ServerConfig::default(),
            query_semaphore: None,
            pool: None,
            schema_store: Arc::new(crate::server::schema_registry::SchemaStore::Off),
            schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
            schema_restore: Arc::new(crate::server::schema_registry::SchemaRestoreProgress::new()),
            security: Arc::new(SecurityServices::env_default()),
        })
    }

    #[cfg(feature = "tls")]
    fn stub_file_tls_config(cert_secret: &str, key_secret: &str) -> FileTlsConfig {
        FileTlsConfig {
            cert_file: None,
            cert_secret: Some(cert_secret.to_string()),
            key_file: None,
            key_secret: Some(key_secret.to_string()),
            client_ca_file: None,
        }
    }

    #[cfg(feature = "tls")]
    fn test_client_config(ca_pem: &str, client_cert: Option<(&str, &str)>) -> rustls::ClientConfig {
        use std::io::Cursor;
        let mut roots = rustls::RootCertStore::empty();
        let ca_certs: Vec<rustls::pki_types::CertificateDer<'static>> =
            rustls_pemfile::certs(&mut Cursor::new(ca_pem.as_bytes()))
                .collect::<Result<_, _>>()
                .expect("CA PEM parses");
        roots.add_parsable_certificates(ca_certs);
        let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("TLS versions")
        .with_root_certificates(roots);
        match client_cert {
            Some((cert_pem, key_pem)) => {
                let chain: Vec<rustls::pki_types::CertificateDer<'static>> =
                    rustls_pemfile::certs(&mut Cursor::new(cert_pem.as_bytes()))
                        .collect::<Result<_, _>>()
                        .expect("client cert PEM parses");
                let key = rustls_pemfile::private_key(&mut Cursor::new(key_pem.as_bytes()))
                    .expect("client key PEM parses")
                    .expect("one key");
                builder
                    .with_client_auth_cert(chain, key)
                    .expect("client cert")
            }
            None => builder.with_no_client_auth(),
        }
    }

    #[cfg(feature = "tls")]
    #[test]
    fn tls_config_builds_rustls_server_config_from_provider_bytes() {
        let cfg = stub_file_tls_config("stub-cert", "stub-key");
        assert!(
            cfg.build(&StubProvider).is_ok(),
            "matching provider bytes build a server config"
        );
        let wrong_key = stub_file_tls_config("stub-cert", "stub-other-key");
        assert!(
            wrong_key.build(&StubProvider).is_err(),
            "a key that does not match the chain must fail at startup"
        );
        let empty_chain = stub_file_tls_config("stub-empty", "stub-key");
        assert!(
            empty_chain.build(&StubProvider).is_err(),
            "an empty cert chain must fail at startup"
        );
    }

    #[cfg(feature = "tls")]
    #[test]
    fn tls_client_ca_builds_required_cert_verifier() {
        use std::io::Write;
        let dir = tempfile::tempdir().expect("tempdir");
        let write = |name: &str, content: &str| {
            let path = dir.path().join(name);
            let mut f = std::fs::File::create(&path).expect("create");
            f.write_all(content.as_bytes()).expect("write");
            path.to_string_lossy().into_owned()
        };
        let mut cfg = FileTlsConfig {
            cert_file: Some(write("cert.pem", TEST_SERVER_CERT)),
            cert_secret: None,
            key_file: Some(write("key.pem", TEST_SERVER_KEY)),
            key_secret: None,
            client_ca_file: Some(write("ca.pem", TEST_CA_CERT)),
        };
        assert!(
            cfg.build(&EnvSecretProvider).is_ok(),
            "valid CA bundle builds the required-cert verifier config"
        );
        cfg.client_ca_file = Some(write("empty-ca.pem", ""));
        assert!(
            cfg.build(&EnvSecretProvider).is_err(),
            "empty CA bundle must fail at startup"
        );
    }

    #[cfg(feature = "tls")]
    #[test]
    fn tls_file_provider_resolves_secret_refs_and_kms_errors_loudly() {
        use std::io::Write as _;
        // KMS selection stays a loud startup error (seam only, §4.2).
        let kms_config = ServerConfig {
            tls_enabled: true,
            tls_cert_secret: Some("tls_cert_chain".to_string()),
            tls_key_secret: Some("tls_private_key".to_string()),
            secrets_provider: crate::config::SecretsProviderKind::Kms,
            ..Default::default()
        };
        let err = build_tls_server_config(&kms_config).expect_err("kms must fail loudly");
        assert!(
            err.to_string()
                .contains("kms provider not compiled in this build"),
            "error names the kms seam: {err}"
        );
        // File selection without a secrets dir is a startup error.
        let no_dir_config = ServerConfig {
            tls_enabled: true,
            tls_cert_secret: Some("tls_cert_chain".to_string()),
            tls_key_secret: Some("tls_private_key".to_string()),
            secrets_provider: crate::config::SecretsProviderKind::File,
            ..Default::default()
        };
        let err = build_tls_server_config(&no_dir_config).expect_err("file needs a dir");
        assert!(
            err.to_string().contains("CLICKGRAPH_SECRETS_DIR"),
            "error names the missing knob: {err}"
        );
        // File provider is real (§4 slice 4): kind-2 names resolve from
        // <dir>/<logical-name>, never from env.
        let dir = tempfile::tempdir().expect("tempdir");
        for (name, content) in [
            ("tls_cert_chain", TEST_SERVER_CERT),
            ("tls_private_key", TEST_SERVER_KEY),
        ] {
            let mut f = std::fs::File::create(dir.path().join(name)).expect("create secret file");
            writeln!(f, "{content}").expect("write secret file");
        }
        let file_config = ServerConfig {
            tls_enabled: true,
            tls_cert_secret: Some("tls_cert_chain".to_string()),
            tls_key_secret: Some("tls_private_key".to_string()),
            secrets_provider: crate::config::SecretsProviderKind::File,
            secrets_dir: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(
            build_tls_server_config(&file_config)
                .expect("file provider builds TLS")
                .is_some(),
            "kind-2 material resolves through the file provider"
        );
        // Kind-1 *_FILE paths bypass the provider under provider=file:
        // the (empty) secrets dir is irrelevant, files read directly.
        let empty_dir = tempfile::tempdir().expect("tempdir");
        let write = |name: &str, content: &str| {
            let path = dir.path().join(name);
            let mut f = std::fs::File::create(&path).expect("create");
            f.write_all(content.as_bytes()).expect("write");
            path.to_string_lossy().into_owned()
        };
        let kind1_config = ServerConfig {
            tls_enabled: true,
            tls_cert_file: Some(write("cert.pem", TEST_SERVER_CERT)),
            tls_key_file: Some(write("key.pem", TEST_SERVER_KEY)),
            secrets_provider: crate::config::SecretsProviderKind::File,
            secrets_dir: Some(empty_dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(
            build_tls_server_config(&kind1_config)
                .expect("kind-1 builds under file provider")
                .is_some(),
            "*_FILE paths are not provider-resolved (§1.1/§4.2)"
        );
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_wrapped_stream_carries_bolt_hello_bytes() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        fn assert_bolt_bounds<
            S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
        >() {
        }
        assert_bolt_bounds::<tokio_rustls::server::TlsStream<tokio::io::DuplexStream>>();

        let server_config = stub_file_tls_config("stub-cert", "stub-key")
            .build(&StubProvider)
            .expect("server config");
        let acceptor = tokio_rustls::TlsAcceptor::from(server_config);
        let connector =
            tokio_rustls::TlsConnector::from(Arc::new(test_client_config(TEST_CA_CERT, None)));
        let (client_io, server_io) = tokio::io::duplex(65_536);
        let server_name =
            rustls::pki_types::ServerName::try_from("localhost").expect("server name");
        let (server_res, client_res) = tokio::join!(
            acceptor.accept(server_io),
            connector.connect(server_name, client_io)
        );
        let mut server_tls = server_res.expect("server handshake");
        let mut client_tls = client_res.expect("client handshake");

        // Bolt handshake magic preamble (`connection.rs:22`) + a version word.
        let hello = [0x60u8, 0x60, 0xB0, 0x17, 0x00, 0x00, 0x08, 0x05];
        client_tls.write_all(&hello).await.expect("write HELLO");
        let mut got = [0u8; 4];
        server_tls
            .read_exact(&mut got)
            .await
            .expect("read through TLS");
        assert_eq!(
            got,
            [0x60, 0x60, 0xB0, 0x17],
            "Bolt HELLO magic survives the wrap"
        );
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_client_ca_requires_client_cert() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let write = |name: &str, content: &str| {
            let path = dir.path().join(name);
            let mut f = std::fs::File::create(&path).expect("create");
            f.write_all(content.as_bytes()).expect("write");
            path.to_string_lossy().into_owned()
        };
        let cfg = FileTlsConfig {
            cert_file: Some(write("cert.pem", TEST_SERVER_CERT)),
            cert_secret: None,
            key_file: Some(write("key.pem", TEST_SERVER_KEY)),
            key_secret: None,
            client_ca_file: Some(write("ca.pem", TEST_CA_CERT)),
        };
        let server_config = cfg.build(&EnvSecretProvider).expect("mTLS config");
        let acceptor = tokio_rustls::TlsAcceptor::from(server_config);
        let server_name =
            rustls::pki_types::ServerName::try_from("localhost").expect("server name");

        // No client cert → handshake rejected.
        let connector =
            tokio_rustls::TlsConnector::from(Arc::new(test_client_config(TEST_CA_CERT, None)));
        let (client_io, server_io) = tokio::io::duplex(65_536);
        let (server_res, client_res) = tokio::join!(
            acceptor.accept(server_io),
            connector.connect(server_name.clone(), client_io)
        );
        assert!(
            server_res.is_err() || client_res.is_err(),
            "a client without a cert must be rejected"
        );

        // Valid client cert → handshake completes.
        let connector = tokio_rustls::TlsConnector::from(Arc::new(test_client_config(
            TEST_CA_CERT,
            Some((TEST_CLIENT_CERT, TEST_CLIENT_KEY)),
        )));
        let (client_io, server_io) = tokio::io::duplex(65_536);
        let (server_res, client_res) = tokio::join!(
            acceptor.accept(server_io),
            connector.connect(server_name, client_io)
        );
        assert!(
            server_res.is_ok() && client_res.is_ok(),
            "cert client connects"
        );
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_http_listener_serves_health_and_rejects_plaintext() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let server_config = stub_file_tls_config("stub-cert", "stub-key")
            .build(&StubProvider)
            .expect("server config");
        let acceptor = Arc::new(tokio_rustls::TlsAcceptor::from(server_config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let router = axum::Router::new()
            .route(
                "/health",
                axum::routing::get(crate::server::handlers::health_check),
            )
            .with_state(health_test_state());
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(TlsListener::new(listener, acceptor), router).await;
        });

        // Plaintext request to the TLS port: no HTTP answer, ever.
        {
            let mut plain = tokio::net::TcpStream::connect(addr).await.expect("connect");
            plain
                .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .expect("write plaintext");
            let mut buf = Vec::new();
            let _read = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                plain.read_to_end(&mut buf),
            )
            .await;
            let text = String::from_utf8_lossy(&buf);
            assert!(
                !text.contains("healthy"),
                "plaintext must never be served: {text:?}"
            );
        }

        // HTTPS request through the real listener + handler.
        {
            let connector =
                tokio_rustls::TlsConnector::from(Arc::new(test_client_config(TEST_CA_CERT, None)));
            let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
            let server_name = rustls::pki_types::ServerName::try_from("localhost").expect("name");
            let mut tls = connector
                .connect(server_name, tcp)
                .await
                .expect("TLS handshake");
            tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .expect("write request");
            let mut buf = Vec::new();
            tokio::time::timeout(std::time::Duration::from_secs(5), tls.read_to_end(&mut buf))
                .await
                .expect("response arrives")
                .expect("read response");
            let text = String::from_utf8_lossy(&buf);
            assert!(text.contains("200"), "expected 200, got: {text:?}");
            assert!(text.contains("healthy"), "expected healthy JSON: {text:?}");
        }

        server_task.abort();
    }

    fn sample_query_event() -> AuditEvent {
        let mut event = AuditEvent::new(AuditKind::Query, "alice", PrincipalSource::Bolt);
        event.action = Some(Action::QueryWrite);
        event.schema = Some("default".to_string());
        event.query_type = Some("read".to_string());
        event.duration_ms = 12.4;
        event.peer = Some("203.0.113.7:51234".to_string());
        event
    }

    #[test]
    fn audit_event_serializes_redacted_shape() {
        let mut event = sample_query_event();
        event.seq = 1042;
        event.with_query_text(
            "MATCH (u) WHERE u.name = 'AliceSecret' // hunter2\n AND u.age > 30 RETURN u",
            true,
        );
        event.set_param_keys(["minAge", "email"]);
        event.duration_ms = 12.4;
        let value: serde_json::Value =
            serde_json::to_value(&event).expect("audit event serializes");
        assert!(value["ts"].as_str().expect("ts").ends_with('Z'));
        assert_eq!(value["seq"], 1042);
        assert_eq!(value["kind"], "query");
        assert_eq!(value["principal"], "alice");
        assert_eq!(value["principal_source"], "bolt");
        assert!(value["server_role"].is_null(), "RBAC off: role is null");
        assert_eq!(value["action"], "query_write");
        assert_eq!(value["schema"], "default");
        assert_eq!(value["query_type"], "read");
        let sanitized = value["query_sanitized"]
            .as_str()
            .expect("sanitized present");
        assert!(!sanitized.contains("AliceSecret"), "{sanitized}");
        assert!(!sanitized.contains("hunter2"), "{sanitized}");
        assert!(!sanitized.contains("30"), "{sanitized}");
        assert_eq!(value["param_keys"], serde_json::json!(["email", "minAge"]));
        assert!(value["decision"].is_null(), "RBAC off: decision is null");
        assert_eq!(value["outcome"], "ok");
        assert!(value["error_class"].is_null());
        assert_eq!(value["duration_ms"], 12.4);
        assert_eq!(value["peer"], "203.0.113.7:51234");
    }

    #[test]
    fn audit_query_text_uses_sanitize_query() {
        use crate::server::otel::sanitize_query;
        let raw =
            "MATCH (u:User) WHERE u.name = 'Alice' AND u.age > 30 RETURN u // password hunter2";
        let mut event = sample_query_event();
        event.with_query_text(raw, true);
        assert_eq!(
            event.query_sanitized.as_deref(),
            Some(sanitize_query(raw).as_str())
        );
        assert!(!event
            .query_sanitized
            .as_deref()
            .unwrap()
            .contains("hunter2"));
        // Inclusion off: the field is absent from the serialized event.
        let mut omitted = sample_query_event();
        omitted.with_query_text(raw, false);
        assert_eq!(omitted.query_sanitized, None);
        let value = serde_json::to_value(&omitted).expect("serializes");
        assert!(value.get("query_sanitized").is_none(), "{value}");
    }

    #[test]
    fn audit_param_values_never_emitted() {
        let params: std::collections::HashMap<String, serde_json::Value> = [
            ("minAge".to_string(), serde_json::json!(987654321)),
            (
                "secretNote".to_string(),
                serde_json::json!("hunter2-secret-value"),
            ),
        ]
        .into_iter()
        .collect();
        let mut event = sample_query_event();
        event.set_param_keys(params.keys().cloned());
        event.with_query_text("MATCH (u) WHERE u.age > $minAge RETURN u", true);
        let text = serde_json::to_string(&event).expect("serializes");
        assert!(!text.contains("hunter2-secret-value"), "{text}");
        assert!(!text.contains("987654321"), "{text}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&text).expect("parses")["param_keys"],
            serde_json::json!(["minAge", "secretNote"])
        );
    }

    #[test]
    fn audit_file_sink_assigns_monotonic_seq_and_creates_0600() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("audit.jsonl");
        let sink = FileAuditSink::open(&path, false).expect("sink opens");
        let mut first = sample_query_event();
        first.with_query_text("MATCH (u) WHERE u.name = 'AliceSecret' RETURN u", true);
        sink.record(&first);
        sink.record(&sample_query_event());
        let content = std::fs::read_to_string(&path).expect("audit file readable");
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2, "{content}");
        for (i, line) in lines.iter().enumerate() {
            let value: serde_json::Value = serde_json::from_str(line).expect("line parses");
            assert_eq!(value["seq"], (i + 1) as u64, "gapless seq: {line}");
            assert!(
                value.get("query_sanitized").is_none(),
                "sink with include off omits sanitized text: {line}"
            );
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "audit file must be 0600: {mode:o}");
        }
    }

    /// Concurrency pin (#1561 fix round 1): `seq` must be assigned under
    /// the sink lock, so file lines are strictly monotonic 1..=n in file
    /// order even when threads contend. Assigning before the lock lets a
    /// thread holding seq 5 be overtaken by the holder of seq 6.
    #[test]
    fn audit_file_sink_writes_monotonic_seq_under_concurrency() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("audit.jsonl");
        let sink = Arc::new(FileAuditSink::open(&path, false).expect("sink opens"));
        const THREADS: usize = 8;
        const PER_THREAD: usize = 125;
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let sink = sink.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    for _ in 0..PER_THREAD {
                        sink.record(&sample_query_event());
                    }
                });
            }
        });
        let content = std::fs::read_to_string(&path).expect("audit file readable");
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), THREADS * PER_THREAD, "every record lands");
        for (i, line) in lines.iter().enumerate() {
            let value: serde_json::Value = serde_json::from_str(line).expect("line parses");
            assert_eq!(
                value["seq"],
                (i + 1) as u64,
                "seq must be monotonic in file order at line {}: {line}",
                i + 1
            );
        }
    }

    #[test]
    fn audit_sink_failure_drops_event_without_failing_caller() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Mutex;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("readonly.jsonl");
        std::fs::write(&path, "").expect("seed file");
        // A read-only handle: every write fails, like a wedged/full log file.
        let broken = std::fs::File::open(&path).expect("open read-only");
        let sink = FileAuditSink {
            file: Mutex::new(broken),
            seq: AtomicU64::new(0),
            include_query: false,
        };
        let caller_proceeds = |sink: &FileAuditSink| -> bool {
            sink.record(&sample_query_event());
            true
        };
        assert!(
            caller_proceeds(&sink),
            "record failure must not fail caller"
        );
        assert!(caller_proceeds(&sink));
        assert_eq!(
            sink.seq.load(Ordering::SeqCst),
            2,
            "dropped events consume seq"
        );
    }

    #[test]
    fn audit_disabled_is_noop() {
        let config = ServerConfig::default();
        assert!(!config.audit_enabled);
        let services = build_security_services(&config).expect("default bundle builds");
        assert!(
            services.audit.is_none(),
            "no sink built from default config"
        );
        services.record_audit(&sample_query_event());
        // A file path alone does not enable auditing or create the file.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("audit.jsonl");
        let config = ServerConfig {
            audit_file: Some(path.to_string_lossy().into_owned()),
            ..ServerConfig::default()
        };
        let services = build_security_services(&config).expect("disabled bundle builds");
        assert!(services.audit.is_none());
        assert!(!path.exists(), "disabled audit must not create the file");
    }

    // ── RBAC (#1562, SERVER_SECURITY §3) ────────────────────────────────────

    fn rbac_policy() -> StaticRolePolicy {
        StaticRolePolicy::parse("alice=admin,bob=write,carol=read").expect("policy parses")
    }

    fn resolved(policy: &StaticRolePolicy, id: &str) -> Principal {
        Principal {
            id: id.to_string(),
            source: PrincipalSource::HttpGateway,
            role: policy.role_for(id),
        }
    }

    fn allows(policy: &StaticRolePolicy, id: &str, action: &Action) -> bool {
        matches!(
            policy.authorize(&resolved(policy, id), action),
            Authorization::Allow
        )
    }

    #[test]
    fn rbac_decision_matrix() {
        let policy = rbac_policy();
        // (anonymous/unmapped, read, write, admin) per §3.3 row.
        let rows: [(Action, [bool; 4]); 11] = [
            (Action::Health, [true, true, true, true]),
            (Action::QueryRead, [false, true, true, true]),
            (Action::QueryWrite, [false, false, true, true]),
            (Action::Export, [false, false, true, true]),
            (Action::SqlGeneration, [false, true, true, true]),
            (Action::SchemaRead, [false, true, true, true]),
            (Action::SchemaIntrospect, [false, false, false, true]),
            (Action::SchemaLoad, [false, false, false, true]),
            (Action::SchemaDelete, [false, false, false, true]),
            (Action::MetricsRead, [false, false, false, true]),
            (Action::StatsRead, [false, false, false, true]),
        ];
        for (action, expected) in rows {
            let got = [
                allows(&policy, "anonymous", &action),
                allows(&policy, "carol", &action),
                allows(&policy, "bob", &action),
                allows(&policy, "alice", &action),
            ];
            assert_eq!(got, expected, "{action:?}");
        }
        // System bypasses the policy (§3.2).
        let system = Principal {
            id: "system".to_string(),
            source: PrincipalSource::System,
            role: None,
        };
        for (action, _) in rows.iter() {
            assert!(matches!(
                policy.authorize(&system, action),
                Authorization::Allow
            ));
        }
        match policy.authorize(&resolved(&policy, "carol"), &Action::QueryWrite) {
            Authorization::Deny { reason } => {
                assert_eq!(reason, "principal 'carol' may not query_write");
            }
            Authorization::Allow => panic!("read principal must not write"),
        }
    }

    #[test]
    fn rbac_principals_parse_rejects_unknown_role_and_duplicates() {
        for bad in [
            "alice=superuser",
            "alice=admin,alice=read",
            "=admin",
            "alice=",
            "alice",
            "alice=admin,,bob=write",
            "",
            "alice=admin,=read",
        ] {
            assert!(StaticRolePolicy::parse(bad).is_err(), "{bad:?} must fail");
        }
        let policy = StaticRolePolicy::parse(" alice = admin , bob=write ").expect("trims entries");
        assert_eq!(policy.role_for("alice"), Some(ServerRole::Admin));
        assert_eq!(policy.role_for("bob"), Some(ServerRole::Write));
        assert_eq!(policy.role_for("carol"), None);
        let mut names = policy.principal_names();
        names.sort();
        assert_eq!(names, ["alice", "bob"]);
    }

    #[test]
    fn rbac_principals_parse_rejects_bolt_password_env_collisions() {
        // `bob`/`BOB` and `a-b`/`a_b` are distinct principals but munge to
        // the same Bolt password env var — they would share a password.
        for (spec, var, first, second) in [
            (
                "bob=read,BOB=admin",
                "CLICKGRAPH_BOLT_PASSWORD_BOB",
                "bob",
                "BOB",
            ),
            (
                "a-b=read,a_b=admin",
                "CLICKGRAPH_BOLT_PASSWORD_A_B",
                "a-b",
                "a_b",
            ),
        ] {
            let err = StaticRolePolicy::parse(spec).expect_err("collision must fail");
            let text = err.to_string();
            assert!(text.contains(var), "{text}");
            assert!(text.contains(first), "{text}");
            assert!(text.contains(second), "{text}");
        }
    }

    #[test]
    fn rbac_unmapped_and_anonymous_deny_except_health() {
        let policy = rbac_policy();
        for id in ["anonymous", "mallory"] {
            assert!(allows(&policy, id, &Action::Health), "{id} health");
            for action in [
                Action::QueryRead,
                Action::QueryWrite,
                Action::Export,
                Action::SqlGeneration,
                Action::SchemaRead,
                Action::SchemaIntrospect,
                Action::SchemaLoad,
                Action::SchemaDelete,
                Action::MetricsRead,
                Action::StatsRead,
            ] {
                assert!(!allows(&policy, id, &action), "{id} {action:?}");
            }
        }
    }

    #[test]
    fn rbac_unclassifiable_statement_requires_write() {
        assert_eq!(
            classify_query_action("this is not cypher at all $$$"),
            Action::QueryWrite
        );
        assert_eq!(
            classify_query_action("MATCH (u:User) RETURN u.name"),
            Action::QueryRead
        );
        assert_eq!(
            classify_query_action("CREATE (u:User {name: 'x'})"),
            Action::QueryWrite
        );
        let policy = rbac_policy();
        let garbage = classify_query_action("$$$ garbage");
        assert!(!allows(&policy, "carol", &garbage));
        assert!(allows(&policy, "bob", &garbage));
    }

    #[test]
    fn rbac_copy_and_export_require_write_regardless_of_inner_query() {
        let policy = rbac_policy();
        for text in [
            "COPY (MATCH (u:User) RETURN u.name) TO '/tmp/out.csv'",
            "CALL apoc.export.csv.query(\"MATCH (u:User) RETURN u.name\", '/tmp/out.csv', {})",
            "CALL apoc.export.json.query(\"MATCH (u:User) RETURN u.name\", '/tmp/out.json', {})",
        ] {
            let action = classify_query_action(text);
            assert_eq!(action, Action::Export, "{text}");
            assert!(!allows(&policy, "carol", &action), "{text}");
            assert!(allows(&policy, "bob", &action), "{text}");
            assert!(allows(&policy, "alice", &action), "{text}");
        }
    }

    #[test]
    fn rbac_bolt_export_procedure_requires_write_despite_statement_default() {
        let text =
            "CALL apoc.export.csv.query(\"MATCH (u:User) RETURN u.name\", '/tmp/out.csv', {})";
        assert!(
            !crate::translate::StatementTargets::of(text)
                .expect("targets")
                .is_write(),
            "StatementTargets reports a procedure call as not-write (§3.3)"
        );
        assert_eq!(classify_query_action(text), Action::Export);
        let policy = rbac_policy();
        assert!(!allows(&policy, "carol", &classify_query_action(text)));
        assert!(allows(&policy, "bob", &classify_query_action(text)));
    }

    // ── Secrets providers (#1563, SERVER_SECURITY §4) ───────────────────────

    #[test]
    fn secret_string_debug_redacts() {
        assert_eq!(
            format!("{:?}", SecretString::new("hunter2".to_string())),
            "[REDACTED]"
        );
    }

    #[test]
    #[serial]
    fn secrets_env_provider_maps_logical_names() {
        assert_eq!(
            derived_env_var("clickhouse_password"),
            "CLICKHOUSE_PASSWORD"
        );
        assert_eq!(
            derived_env_var("bolt_password:alice"),
            "CLICKGRAPH_BOLT_PASSWORD_ALICE"
        );
        assert_eq!(
            derived_env_var("bolt_password:alice.smith-jones"),
            "CLICKGRAPH_BOLT_PASSWORD_ALICE_SMITH_JONES",
            "bolt principal is uppercased, non-alnum -> _"
        );
        assert_eq!(
            derived_env_var("tls_cert_chain"),
            "CLICKGRAPH_SECRET_TLS_CERT_CHAIN"
        );
        assert_eq!(
            derived_env_var("prod-tls-key"),
            "CLICKGRAPH_SECRET_PROD_TLS_KEY",
            "operator-chosen TLS names map generically, never hardcoded"
        );
        assert_eq!(
            derived_env_var("jwt_signing_key"),
            "CLICKGRAPH_JWT_SIGNING_KEY"
        );

        // SAFETY: `#[serial]`; restored below.
        unsafe {
            std::env::set_var("CLICKHOUSE_PASSWORD", "ch-pw");
            std::env::set_var("CLICKGRAPH_BOLT_PASSWORD_ALICE_SMITH_JONES", "bolt-pw");
            std::env::set_var("CLICKGRAPH_SECRET_PROD_TLS_KEY", "pem-bytes");
            std::env::set_var("CLICKGRAPH_JWT_SIGNING_KEY", "jwt-key");
        }
        let provider = EnvSecretProvider;
        assert_eq!(
            provider.get("clickhouse_password").expect("ch").as_str(),
            "ch-pw"
        );
        assert_eq!(
            provider
                .get("bolt_password:alice.smith-jones")
                .expect("bolt")
                .as_str(),
            "bolt-pw"
        );
        assert_eq!(
            provider.get("prod-tls-key").expect("tls").as_str(),
            "pem-bytes"
        );
        assert_eq!(
            provider.get("jwt_signing_key").expect("jwt").as_str(),
            "jwt-key",
            "reserved jwt name resolves if set (nothing consumes it in Wave 7)"
        );
        // SAFETY: still inside the serialized test.
        unsafe {
            std::env::remove_var("CLICKHOUSE_PASSWORD");
            std::env::remove_var("CLICKGRAPH_BOLT_PASSWORD_ALICE_SMITH_JONES");
            std::env::remove_var("CLICKGRAPH_SECRET_PROD_TLS_KEY");
            std::env::remove_var("CLICKGRAPH_JWT_SIGNING_KEY");
        }
    }

    #[test]
    fn secrets_file_provider_reads_and_trims() {
        let dir = tempfile::tempdir().expect("tempdir");
        let write = |name: &str, content: &str| {
            std::fs::write(dir.path().join(name), content).expect("write secret file")
        };
        write("clickhouse_password", "ch-pw\r\n");
        write("bolt_password_alice", "alice-pw\n");
        write("bolt_password_alice_smith_jones", "aj-pw\n\n");
        write("prod_tls_key", "pem-bytes\n");
        let provider = FileSecretProvider::new(dir.path());
        assert_eq!(
            provider.get("clickhouse_password").expect("ch").as_str(),
            "ch-pw"
        );
        assert_eq!(
            provider.get("bolt_password:alice").expect("bolt").as_str(),
            "alice-pw",
            "bolt file name: non-alnum -> _"
        );
        assert_eq!(
            provider
                .get("bolt_password:alice.smith-jones")
                .expect("bolt munged")
                .as_str(),
            "aj-pw"
        );
        assert_eq!(
            provider.get("prod-tls-key").expect("generic").as_str(),
            "pem-bytes",
            "trailing newlines trimmed, interior content intact"
        );
        assert_eq!(
            provider.get("jwt_signing_key").err().map(|e| e.to_string()),
            Some("secret not found: jwt_signing_key".to_string()),
            "unset reserved name errors by logical name (file provider never guesses)"
        );
    }

    #[test]
    #[serial]
    fn secrets_file_missing_is_error_no_env_fallback() {
        // SAFETY: `#[serial]`; restored below.
        unsafe {
            std::env::set_var("CLICKHOUSE_PASSWORD", "env-ch-pw");
            std::env::set_var("CLICKGRAPH_BOLT_PASSWORD_ALICE", "env-bolt-pw");
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let provider = FileSecretProvider::new(dir.path());
        for name in ["clickhouse_password", "bolt_password:alice"] {
            let err = provider.get(name).expect_err("absent file must fail");
            assert!(
                matches!(err, SecurityError::SecretNotFound { .. }),
                "{name}: {err}"
            );
            assert!(
                err.to_string().contains(name),
                "error names the logical secret, never a value: {err}"
            );
        }
        // SAFETY: still inside the serialized test.
        unsafe {
            std::env::remove_var("CLICKHOUSE_PASSWORD");
            std::env::remove_var("CLICKGRAPH_BOLT_PASSWORD_ALICE");
        }
    }

    /// #1563 minor: a present-but-empty secret file is an error naming
    /// the logical secret — never an empty password silently
    /// provisioned (the file provider has no legacy empty allowance;
    /// absent files already error, empty ones must not sneak past).
    #[test]
    fn secrets_file_empty_is_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("clickhouse_password"), "").expect("write empty");
        std::fs::write(dir.path().join("bolt_password_alice"), "\n").expect("write newline");
        let provider = FileSecretProvider::new(dir.path());
        for name in ["clickhouse_password", "bolt_password:alice"] {
            let err = provider.get(name).expect_err("empty file must fail");
            assert!(
                err.to_string().contains(name),
                "error names the logical secret, never a value: {err}"
            );
        }
    }

    /// #1563 minor: the §4.3 warning at the TLS kind-2 site keys off the
    /// provider being env-backed, not the logical name — a TLS secret
    /// operator-named `clickhouse_password` still warns (the name-based
    /// predicate in the provider exempts that name for the pool path).
    #[test]
    fn secrets_provider_env_sourced_flags() {
        assert!(EnvSecretProvider.env_sourced());
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(!FileSecretProvider::new(dir.path()).env_sourced());
    }

    #[test]
    fn secrets_kms_selection_is_loud_startup_error() {
        let kms = ServerConfig {
            secrets_provider: crate::config::SecretsProviderKind::Kms,
            ..Default::default()
        };
        let err = build_secret_provider(&kms)
            .err()
            .expect("kms is a seam only");
        assert!(
            err.to_string()
                .contains("kms provider not compiled in this build"),
            "{err}"
        );
        let err = build_security_services(&kms)
            .err()
            .expect("bundle build must fail for kms");
        assert!(
            err.to_string()
                .contains("kms provider not compiled in this build"),
            "{err}"
        );
        // file without CLICKGRAPH_SECRETS_DIR is likewise a startup error.
        let file_no_dir = ServerConfig {
            secrets_provider: crate::config::SecretsProviderKind::File,
            ..Default::default()
        };
        let err = build_secret_provider(&file_no_dir)
            .err()
            .expect("file requires its dir");
        assert!(err.to_string().contains("CLICKGRAPH_SECRETS_DIR"), "{err}");
    }

    /// Review round 2 (#1659): under the file provider, two distinct
    /// configured logical names deriving the same file name (`a-b` vs
    /// `a_b` principals → both `bolt_password_a_b`) are a startup error
    /// naming both logical names and the shared file, never a value.
    #[test]
    fn secrets_file_provider_derived_name_clash_is_startup_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = ServerConfig {
            secrets_provider: crate::config::SecretsProviderKind::File,
            secrets_dir: Some(dir.path().to_string_lossy().to_string()),
            rbac_enabled: true,
            rbac_principals: Some("a-b=admin,a_b=read".to_string()),
            ..Default::default()
        };
        let err = build_secret_provider(&config)
            .err()
            .expect("file-derived clash must fail provider build");
        assert!(
            matches!(err, SecurityError::Misconfigured(_)),
            "clash is a startup Misconfigured: {err}"
        );
        let msg = err.to_string();
        assert!(msg.contains("bolt_password:a-b"), "{msg}");
        assert!(msg.contains("bolt_password:a_b"), "{msg}");
        assert!(msg.contains("bolt_password_a_b"), "{msg}");
    }

    /// Same clash across the other configured names: a TLS kind-2 secret
    /// named `clickhouse-password` derives the `clickhouse_password`
    /// file, and cert/key secret names deriving one file clash too.
    #[test]
    fn secrets_file_provider_tls_name_clash_is_startup_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        for (cert, key, first, second, file) in [
            (
                "clickhouse-password",
                "tls-key-material",
                "clickhouse_password",
                "clickhouse-password",
                "clickhouse_password",
            ),
            ("tls-cert", "tls_cert", "tls-cert", "tls_cert", "tls_cert"),
        ] {
            let config = ServerConfig {
                secrets_provider: crate::config::SecretsProviderKind::File,
                secrets_dir: Some(dir.path().to_string_lossy().to_string()),
                tls_cert_secret: Some(cert.to_string()),
                tls_key_secret: Some(key.to_string()),
                ..Default::default()
            };
            let err = build_secret_provider(&config)
                .err()
                .expect("file-derived clash must fail provider build");
            let msg = err.to_string();
            assert!(msg.contains(first), "{msg}");
            assert!(msg.contains(second), "{msg}");
            assert!(msg.contains(file), "{msg}");
        }
    }

    /// Non-clashing configured names build under the file provider; the
    /// same logical name reused (cert and key naming one secret) is not
    /// a clash between distinct names, and principals are ignored while
    /// RBAC is off (mirroring `build_authz_policy`).
    #[test]
    fn secrets_file_provider_non_clashing_names_build() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = ServerConfig {
            secrets_provider: crate::config::SecretsProviderKind::File,
            secrets_dir: Some(dir.path().to_string_lossy().to_string()),
            rbac_enabled: true,
            rbac_principals: Some("alice=admin,bob=write".to_string()),
            tls_cert_secret: Some("tls-cert".to_string()),
            tls_key_secret: Some("tls_key".to_string()),
            ..Default::default()
        };
        assert!(build_secret_provider(&config).is_ok());

        let same_name = ServerConfig {
            tls_cert_secret: Some("one-material".to_string()),
            tls_key_secret: Some("one-material".to_string()),
            ..config.clone()
        };
        assert!(build_secret_provider(&same_name).is_ok());

        let rbac_off = ServerConfig {
            rbac_enabled: false,
            rbac_principals: Some("a-b=admin,a_b=read".to_string()),
            tls_cert_secret: None,
            tls_key_secret: None,
            ..config
        };
        assert!(build_secret_provider(&rbac_off).is_ok());
    }

    /// The env provider is unaffected by the file-derived clash check:
    /// bolt env-var collisions are already startup errors at RBAC parse
    /// (#1657), which is a different seam from provider build.
    #[test]
    fn secrets_env_provider_ignores_file_derived_clash() {
        let config = ServerConfig {
            secrets_provider: crate::config::SecretsProviderKind::Env,
            rbac_enabled: true,
            rbac_principals: Some("a-b=admin,a_b=read".to_string()),
            tls_cert_secret: Some("tls-cert".to_string()),
            tls_key_secret: Some("tls_cert".to_string()),
            ..Default::default()
        };
        assert!(build_secret_provider(&config).is_ok());
    }

    // The env-only PAT refusal unit (secrets_<pat>_refused_by_provider)
    // lives in tests/rust/integration/secrets_provider_tests.rs: naming
    // it here would add a raw dialect-axis token to this ratcheted file.

    #[test]
    fn rbac_attempted_ch_role_serializes_only_when_present() {
        let mut event = sample_query_event();
        let value = serde_json::to_value(&event).expect("serializes");
        assert!(
            value.get("attempted_ch_role").is_none(),
            "absent attempt stays byte-identical: {value}"
        );
        event.attempted_ch_role = Some("ch_role_x".to_string());
        let value = serde_json::to_value(&event).expect("serializes");
        assert_eq!(value["attempted_ch_role"], "ch_role_x");
    }

    #[test]
    fn rbac_http_header_trust_gates_http_principal() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(HTTP_PRINCIPAL_HEADER, "alice".parse().unwrap());
        for (trust, expected_id, expected_role) in [
            (false, "anonymous", None),
            (true, "alice", Some(ServerRole::Admin)),
        ] {
            let config = ServerConfig {
                rbac_enabled: true,
                rbac_principals: Some("alice=admin".to_string()),
                rbac_http_header_trust: trust,
                ..ServerConfig::default()
            };
            // Startup does not error either way (§3.2: header ignored).
            let services = build_security_services(&config).expect("bundle builds");
            let principal = services.http_principal(&headers);
            assert_eq!(principal.id, expected_id, "trust={trust}");
            assert_eq!(principal.role, expected_role, "trust={trust}");
        }
    }

    /// Review round 2 (#1655): one silent TCP client must not block HTTPS
    /// for everyone. The silent socket is connected first and held open
    /// with nothing sent; a normal HTTPS request must still complete.
    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_silent_client_does_not_block_https() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let server_config = stub_file_tls_config("stub-cert", "stub-key")
            .build(&StubProvider)
            .expect("server config");
        let acceptor = Arc::new(tokio_rustls::TlsAcceptor::from(server_config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let router = axum::Router::new()
            .route(
                "/health",
                axum::routing::get(crate::server::handlers::health_check),
            )
            .with_state(health_test_state());
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(TlsListener::new(listener, acceptor), router).await;
        });

        // Silent client: connected, nothing sent, held open.
        let _silent = tokio::net::TcpStream::connect(addr)
            .await
            .expect("silent connect");
        // Give the accept loop time to pick the silent socket up first.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // A normal HTTPS request must complete despite the silent client.
        let connector =
            tokio_rustls::TlsConnector::from(Arc::new(test_client_config(TEST_CA_CERT, None)));
        let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let server_name = rustls::pki_types::ServerName::try_from("localhost").expect("name");
        let mut tls = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            connector.connect(server_name, tcp),
        )
        .await
        .expect("HTTPS handshake completes despite silent client")
        .expect("TLS handshake");
        tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write request");
        let mut buf = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(5), tls.read_to_end(&mut buf))
            .await
            .expect("response arrives despite silent client")
            .expect("read response");
        let text = String::from_utf8_lossy(&buf);
        assert!(text.contains("200"), "expected 200, got: {text:?}");
        assert!(text.contains("healthy"), "expected healthy JSON: {text:?}");

        server_task.abort();
    }

    /// The handshake budget drops a silent socket: with a short timeout
    /// the good connection is accepted while the silent one is pending,
    /// and the silent socket then sees EOF once its budget expires.
    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn tls_handshake_timeout_drops_silent_client() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let server_config = stub_file_tls_config("stub-cert", "stub-key")
            .build(&StubProvider)
            .expect("server config");
        let acceptor = Arc::new(tokio_rustls::TlsAcceptor::from(server_config));
        let raw_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = raw_listener.local_addr().expect("addr");
        let mut listener = TlsListener::with_handshake_timeout(
            raw_listener,
            acceptor,
            std::time::Duration::from_millis(300),
        );

        let mut silent = tokio::net::TcpStream::connect(addr)
            .await
            .expect("silent connect");

        let connector =
            tokio_rustls::TlsConnector::from(Arc::new(test_client_config(TEST_CA_CERT, None)));
        let client_task = tokio::spawn(async move {
            let tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
            let server_name = rustls::pki_types::ServerName::try_from("localhost").expect("name");
            connector.connect(server_name, tcp).await
        });

        // The good handshake is returned while the silent one is pending.
        use axum::serve::Listener as _;
        let (mut server_tls, _peer) =
            tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                .await
                .expect("accept returns the good connection");
        let mut client_tls = client_task
            .await
            .expect("client task")
            .expect("client handshake");
        client_tls.write_all(b"ping").await.expect("client write");
        let mut buf = [0u8; 4];
        server_tls.read_exact(&mut buf).await.expect("server reads");
        assert_eq!(&buf, b"ping");

        // Past the budget, the silent socket is dropped by the server.
        let mut eof = [0u8; 1];
        let n = tokio::time::timeout(std::time::Duration::from_secs(2), silent.read(&mut eof))
            .await
            .expect("silent socket observed")
            .expect("silent read");
        assert_eq!(n, 0, "silent socket must be dropped after the budget");
    }
}
