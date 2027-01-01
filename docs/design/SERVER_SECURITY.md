# Spec: Server Security (TLS, Audit Logging, RBAC, Secrets)

Status: implemented (2026-12-31): TLS #1655, audit #1656, RBAC #1657, secrets #1659 (issues #1560–#1563 closed). #1098 (§6) is closed by #1672 (2026-12-31): `chdb-rust` comes from a fork pinned to one commit until chdb-io/chdb-rust#81 is released.
Grounding: codebase at `1d1c4557` (branch `docs/wave7-server-security-spec`). Every `file:line`
citation below was grep/read-verified at that HEAD. Planned home for all new code:
`src/server/security.rs`, declared beside the other server modules (`src/server/mod.rs:30-43`)
and carried on `AppState` (`src/server/mod.rs:46`, a `Clone` struct, so the bundle is `Arc`-wrapped).

**Sequencing (binding): TLS (#1560) → audit (#1561) → RBAC (#1562) → secrets (#1563).**
Audit lands before RBAC so RBAC denials are observable from day one. Each feature is
independently shippable behind its own env config; each implementation PR cites its section here.

---

## 0. Common decisions

### 0.1 Threat model

| Asset | Adversary | What this spec does about it |
|---|---|---|
| ClickHouse credentials (`CLICKHOUSE_PASSWORD`, pool user) | Network MITM; rogue tenant/user reading server config or env | TLS on both listeners (§1); secrets via provider resolution order, never logged (§4); audit records *that* a secret was resolved never its value |
| JWT/Bolt auth material (Bolt passwords, future JWT signing key) | Rogue user guessing/replaying credentials; credential stuffing on Bolt | Bolt auth failure + success audited (§2); passwords only via `SecretProvider`, SHA-256 `Authenticator` storage unchanged in v1 (`src/server/bolt_protocol/auth.rs:296-302`) |
| Query / schema-change audit trail | Log tampering by a rogue operator or via the API itself | Append-only JSON-lines file sink with per-process sequence numbers (§2); caller-controlled identifiers already refused control characters before they can forge log lines (`src/server/schema_registry.rs:164-172`, applied at `src/server/handlers.rs:2344-2351` and `:2572-2577`) |
| Graph data (query results, COPY/export output) | Rogue tenant/user over-reading; read-only user exporting | RBAC decision table (§3); COPY/`apoc.export` classified at Write tier (§3.3) |
| Server process env / `.env` | Anyone who can read the deployment directory | File secret provider with operator-set `0600` files; env provider documented as dev-grade (§4) |

Out of scope for Wave 7: mTLS client-certificate *identity* mapping (a client CA may be
required, §1.3, but identity still comes from §3 principals), remote/centralised policy
distribution, and ClickHouse-side user provisioning. The existing ClickHouse `role`
machinery is a *backend* concern and is explicitly not this spec's RBAC (§0.4).

### 0.2 Defaults-off invariant (all four features)

- **Unconfigured = byte-identical behaviour.** With none of the `CLICKGRAPH_TLS_*` /
  `CLICKGRAPH_AUDIT_*` / `CLICKGRAPH_RBAC_*` / `CLICKGRAPH_SECRETS_*` variables set, the
  server binds the same plain listeners (`src/server/mod.rs:540`, `:565`, `:589`), takes
  the same handler paths, and emits no new output. The precedent is the existing
  observability/opt-in pattern: unset knobs default off (`src/config.rs:184-203`,
  `src/server/otel.rs:4-8`).
- **Enabled-but-misconfigured = loud startup error, never silent fallback.** If TLS is
  configured but cert/key material is missing or unparseable, if RBAC names an unknown
  role, if the secrets provider is `file` and a required file is absent, or if TLS is
  requested from a binary built without the `tls` feature, startup fails with a
  `SecurityError` before any listener binds. There is **no plain-HTTP/plain-Bolt fallback**
  when TLS or secrets are explicitly configured (mirrors the strict-enum precedent,
  `src/config.rs:466-499`: a typo'd durability setting must fail rather than lie).
- Handlers check `Option<Arc<dyn …>>` fields: `None` means the feature does not exist
  for that request (no audit call, no policy call, payload `role` honoured as today).

### 0.3 Trait shapes (ISP: four small traits, no fat config trait)

All four traits live in `src/server/security.rs`. Posture is **synchronous** throughout:
the call sites are startup builders that are sync (`ServerConfig::from_env`
`src/config.rs:245`, `ConnectionConfig::from_env` `src/server/connection_pool.rs:221-230`,
`try_get_client` `src/server/clickhouse_client.rs:9-12`, `Authenticator::authenticate`
`src/server/bolt_protocol/auth.rs:228`) or async handlers where a sync lookup/write is
correct and ordering-critical (deny-audit-before-response, §2.4). The repo's one async
trait precedent is `QueryExecutor` (`src/executor/mod.rs:34-35`, via the already-present
`async-trait` dep, `Cargo.toml:53`); none of these four needs it, because no in-scope
implementation does network I/O (a future KMS provider prefetches at startup, §4.2).

```rust
// src/server/security.rs (sketch — spec accuracy, not final code)

use std::sync::Arc;
use thiserror::Error; // repo convention: src/config.rs:7-21

#[derive(Debug, Error)]
pub enum SecurityError {
    #[error("security misconfiguration: {0}")]
    Misconfigured(String),
    #[error("secret not found: {name}")]
    SecretNotFound { name: String },
    #[error("secret provider error for {name}: {source}")]
    Provider { name: String, source: Box<dyn std::error::Error + Send + Sync> },
    #[error("tls error: {0}")]
    Tls(String),
    #[error("audit sink error: {0}")]
    Audit(String),
}

/// A secret value. Debug-redacts; never Serialize. v1 limit: no zeroize
/// (that would be a new dependency — see §0.5).
pub struct SecretString(String);

/// Logical-name → value resolution. In-scope impls: EnvSecretProvider (slice 1),
/// FileSecretProvider (slice 4). KmsSecretProvider is a named seam (§4), not built in v1.
pub trait SecretProvider: Send + Sync {
    fn get(&self, name: &str) -> Result<SecretString, SecurityError>;
}

/// One audit event (§2.2). `record` is infallible by signature: a sink that
/// cannot write logs its own failure and drops the event (§2.3) — audit must
/// never fail the audited operation, and must never be called with secrets.
pub trait AuditSink: Send + Sync {
    fn record(&self, event: &AuditEvent);
}

pub enum Authorization { Allow, Deny { reason: String } }

/// The RBAC decision (§3). In-scope impl: StaticRolePolicy from env config.
/// `role_for` is the name→role lookup (§0.3 resolution rule); `authorize`
/// compares the *resolved* `Principal.role` against the action's tier.
pub trait AuthzPolicy: Send + Sync {
    fn role_for(&self, principal_id: &str) -> Option<ServerRole> { None }
    fn authorize(&self, principal: &Principal, action: &Action) -> Authorization;
}

/// Builds the rustls server config from provider-resolved material.
/// Compiled only under the `tls` Cargo feature; the env config is parsed
/// regardless so a misbuilt binary fails loudly (§0.2).
#[cfg(feature = "tls")]
pub trait TlsConfig: Send + Sync {
    fn build(&self, secrets: &dyn SecretProvider)
        -> Result<Arc<rustls::ServerConfig>, SecurityError>;
}
```

Shared types (also in `security.rs`):

```rust
pub enum PrincipalSource { Bolt, HttpGatewayHeader, System }

pub struct Principal {
    pub id: String,                       // "anonymous" when unauthenticated
    pub source: PrincipalSource,
    pub role: Option<ServerRole>,         // resolved at auth time (rule below); None = unmapped
}

/// This spec's RBAC roles. Hierarchy: Admin ⊇ Write ⊇ Read.
pub enum ServerRole { Read, Write, Admin }

pub enum Action {
    Health, QueryRead, QueryWrite, Export, SqlGeneration,
    SchemaRead, SchemaLoad, SchemaDelete, MetricsRead, StatsRead,
}
```

**Principal role resolution (no circularity):** a `Principal` is constructed with only
`id` + `source` (from Bolt auth or the HTTP header, §3.2). Resolution is a separate step
performed once at auth time by a `security.rs` helper: when an `AuthzPolicy` is present it
calls `policy.role_for(&principal.id)` — for `StaticRolePolicy`, the
`CLICKGRAPH_RBAC_PRINCIPALS` map lookup — and stores the result in `Principal.role`
(`None` = unmapped). `authorize` then only compares that already-resolved role to the
action tier; it never re-derives identity. With RBAC off no policy exists and `role`
stays `None` (the field is simply unused).

`security.rs` exposes one plain bundle struct (not a trait) stored on `AppState`:

```rust
pub struct SecurityServices {
    pub audit: Option<Arc<dyn AuditSink>>,      // None unless CLICKGRAPH_AUDIT_ENABLED
    pub authz: Option<Arc<dyn AuthzPolicy>>,    // None unless CLICKGRAPH_RBAC_ENABLED
    pub secrets: Arc<dyn SecretProvider>,       // EnvSecretProvider by default (= today)
    #[cfg(feature = "tls")]
    pub tls: Option<Arc<dyn TlsConfig>>,        // TLS acceptor built once at startup
}
```

HTTP reaches the bundle via `AppState`. Bolt has no `AppState`, so the same
`Arc<SecurityServices>` is threaded explicitly: `BoltServer::new`
(`src/server/bolt_protocol/mod.rs:201-206`) stores it, `BoltServer::handle_connection`
passes it into `BoltConnection::new` (`src/server/bolt_protocol/connection.rs:46-57`),
which forwards it to `BoltHandler::new` (`src/server/bolt_protocol/handler.rs:749-763`).

### 0.4 Three different things called "role" — not conflated

1. **`ServerRole` (this spec, §3):** `read`/`write`/`admin`, resolved server-side from a
   configured principal map. The authorization decision.
2. **ClickHouse role strings (existing):** the `role` request fields —
   `QueryRequest.role` (`src/server/models.rs:20-21`, "ClickHouse role name for RBAC via
   SET ROLE"), `SqlGenerationRequest.role` (`src/server/models.rs:155-156`),
   `LoadSchemaRequest.role` (`src/server/handlers.rs:2234-2240`),
   `DeleteSchemaParams.role` (`src/server/handlers.rs:2243-2249`) — which select a
   per-role ClickHouse connection pool (`RoleConnectionPool`,
   `src/server/connection_pool.rs:20`, `get_client` at `:116`, `SET ROLE` option at
   `:344-345`) for the registry's durability writes and queries. Safety-checked at
   `src/server/schema_registry.rs:164`. These remain backend plumbing; §3.5 states how
   RBAC-on changes their handling.
3. **`AuthenticatedUser.roles: Vec<String>` (existing Bolt):** free-form strings on the
   Bolt-authenticated user, defaulting to `vec!["user"]`
   (`src/server/bolt_protocol/auth.rs:157-176`). Unused for authorization today and
   **ignored** by this spec: RBAC resolves the role from the principal *name* via §3's map.

Similarly, `tenant_id` (`src/server/models.rs:16-17`) is a ClickHouse view-parameter
scoping input, not an identity, and is not a principal source.

### 0.5 Supply-chain decision

- **The only new dependencies permitted in Wave 7 are the TLS stack (§1.2), and only
  behind a new default-off Cargo feature `tls`.** Audit reuses `log`/`serde_json`/`chrono`
  (already deps, `Cargo.toml:26-27`, `:40-42`); RBAC is std-only; secrets v1 (env/file)
  is std-only. No AWS/Azure SDK, no zeroize, no axum-server.
- Every new crate/version goes through the existing gates: `deny.toml` sources are
  crates.io-only with unknown git/registry denied (`deny.toml:79-83`), advisories and
  licences checked (`deny.toml:4-48`, `:50-71`), CI runs `cargo audit` and
  `cargo deny check --all-features` (`.github/workflows/security.yml:26-45`). The TLS
  implementation PR must show a clean (or explicitly-justified, see §1.2) deny/audit run.

---

## 1. #1560 — TLS for HTTP (7475) and Bolt (7687)

**Problem.** Both listeners are plaintext today: HTTP binds a `TcpListener` and serves
with `axum::serve` (`src/server/mod.rs:540-565`); Bolt binds a second `TcpListener`
(`src/server/mod.rs:589`) and peeks the first 4 bytes to split raw Bolt from
HTTP/WebSocket probes (`src/server/mod.rs:616-672`). Nothing terminates TLS; credentials
and query data cross the wire in clear. (Issue says "currently unclear if TLS is wired" —
verified: it is not; there is no TLS code in `src/server/`.)

**Resolution.**

### 1.1 Config surface (`CLICKGRAPH_TLS_*`, parsed like the existing `CLICKGRAPH_*` knobs, `src/config.rs:247-282`)

| Env var | Default | Meaning |
|---|---|---|
| `CLICKGRAPH_TLS_ENABLED` | `false` (lenient flag parse, `src/config.rs:432-447` style) | Terminate TLS on both listeners |
| `CLICKGRAPH_TLS_CERT_FILE` | unset | Source kind 1 for the cert chain: path to a PEM cert chain file, read directly |
| `CLICKGRAPH_TLS_KEY_FILE` | unset | Source kind 1 for the private key: path to a PEM private key file, read directly |
| `CLICKGRAPH_TLS_CERT_SECRET` | unset | Source kind 2 for the cert chain: operator-chosen logical secret name, resolved via `SecretProvider` (§4) |
| `CLICKGRAPH_TLS_KEY_SECRET` | unset | Source kind 2 for the private key: operator-chosen logical secret name |
| `CLICKGRAPH_TLS_CLIENT_CA_FILE` | unset | Path to PEM client-CA bundle (path is its *only* source in v1); when set, client certs are *required* (mTLS posture, §1.3) |

Material-source rule (the single precedence, per item — cert and key independently):
exactly one source must be set, counted over **both** kinds — (1) the `*_FILE` path, or
(2) the `*_SECRET` logical name. Both set = startup error; neither set = startup error.
There is **no** `*_PEM` inline-env source and **no hardcoded logical name** in code:
`tls_cert_chain` / `tls_private_key` (§4.1) are *recommended conventional names* an
operator may choose for kind 2, never literals `FileTlsConfig` requires. All rules are
startup errors (§0.2): the key material must parse as a private key matching the chain;
`CLIENT_CA_FILE` without `TLS_ENABLED` is an error.

Slice-1 availability (TLS ships before §4's file provider): kind 1 (`*_FILE`) works in
the TLS slice with no provider dependency (direct `std::fs` read at startup). Kind 2
works in slice 1 through `EnvSecretProvider` only (derived env name, §4.1). Selecting
`CLICKGRAPH_SECRETS_PROVIDER=file|kms` in a slice-1 binary is a loud startup error until
the §4 slice makes the file provider real (§4.2) — never a silent env fallback.
All six are added to `ServerConfig` (`src/config.rs:25-204` fields, `:206-241` defaults,
both `from_env` `:245` and `from_cli` `:290` paths — operational/env-only with no CLI
flags, following the metrics/stats/OTLP precedent at `src/config.rs:306-334`), and to
`merge()` (`src/config.rs:360-388`).

### 1.2 Stack decision (the §0.5 exception)

Direct dependencies, **only** under a new Cargo feature `tls` (default off; `[features]`
at `Cargo.toml:78-86` gains one line):

- `rustls` **0.23** with the **ring** provider (`default-features = false`, features
  `ring`/`std`/`tls12`) — no OpenSSL, no native-tls, consistent with the standing repo
  decision recorded at `Cargo.toml:56-63` ("`rustls-tls` chosen over native-tls to avoid
  OpenSSL version coupling").
- `tokio-rustls` **0.26** — wraps accepted `TcpStream`s into the `AsyncRead + AsyncWrite`
  streams both serving paths already consume (axum's serve and
  `BoltServer::handle_connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>`
  at `src/server/bolt_protocol/mod.rs:209-211`).
- `rustls-pemfile` **2.x** — PEM decoding of cert chain / key / client CA at startup only.

Evidence this is promotion, not greenfield: the current lockfile already contains
`rustls 0.23.46` + `tokio-rustls 0.26.4`, pulled by the direct `reqwest 0.12`
`rustls-tls` dep (`Cargo.toml:63`; `cargo tree -i rustls --all-features` at HEAD shows
`hyper-rustls → reqwest 0.12.24` and `tokio-rustls` beneath it). The implementation PR
pins the same majors already in the tree. `rustls-pemfile` is the one genuinely new
crate version (today only `1.0.4` exists, via the chdb/reqwest-0.11 chain): if
`RUSTSEC-2025-0134` (unmaintained) attaches to it, the existing suppression at
`deny.toml:8-10`,41-48 is extended with an explicit justification for the *server TLS
startup parser* role — parser-only, startup-only, no network-facing parsing — in the
same PR, rather than by blanket addition.

Rejected: `axum-server` (drags rcgen and a second serve stack; the wrap-the-stream
approach above keeps today's `axum::serve` call as the plain branch, byte-identical).

### 1.3 Termination design

- **One TLS config for both listeners** (same host ⇒ same cert). When
  `CLICKGRAPH_TLS_ENABLED=true`, **both ports serve TLS only — there is no plaintext
  coexistence mode and no per-listener toggle in v1** (decision: fail-closed; a
  half-plaintext server is the misconfiguration this feature exists to prevent).
  Ports are unchanged (7475 HTTP / 7687 Bolt, `src/config.rs:210-212`); only the scheme
  changes. The startup banner lines (`src/server/mod.rs:724-731`) print `https://` /
  `bolt+tls://` accordingly.
- **HTTP:** in `run_server` (`src/server/mod.rs:502`), after `build_router`
  (`src/server/mod.rs:469-499`, unchanged), the TLS branch serves the same `Router` via
  axum's `serve::Listener` seam (chosen over hand-rolled hyper connection serving):
  a small `TlsListener` type wraps the bound `TcpListener` (`src/server/mod.rs:540`) and
  implements `axum::serve::Listener` with `Io = tokio_rustls::server::TlsStream<TcpStream>`
  — handshakes run in their own tasks with a 10 s timeout
  (`TlsAcceptor::accept` per accepted socket, spawned; `accept()` returns the
  handshakes that finish and drops timed-out/failed ones log-and-loop — a failed
  handshake never yields a plaintext stream, never reaches the router, and one
  silent client can no longer block acceptance for everyone else). The Bolt
  handshake gets the same timeout inside its per-connection task.
  `axum::serve(tls_listener, app)` then has the same shape as today's plain-branch call
  `axum::serve(http_listener, app)` (`src/server/mod.rs:565`), which stays byte-identical.
- **Bolt:** the acceptor wraps each accepted stream **before** the 4-byte peek
  (`src/server/mod.rs:617-618`) — a TLS ClientHello is neither `GET ` nor raw Bolt and
  must never reach the peek logic. Handshake failure drops the connection and logs a
  bounded error (no secret material, no fallback to plaintext handling of that socket).
  Inside the TLS stream the existing split is unchanged, including Bolt-over-WebSocket
  (`WebSocketBoltAdapter`, `src/server/mod.rs:639-646`) — that is the "WSS" the issue
  asks for; there is no separate WebSocket listener.
- **Health/metrics under TLS:** identical handlers, now only reachable over TLS —
  `GET /health` (`src/server/handlers.rs:223-229`), `GET /metrics`
  (`src/server/handlers.rs:272-315`, still 404 when metrics are disabled, `:277-279`),
  `/stats*` (`:318`, `:338`). Probes/scrapers must use the TLS scheme; there is no
  unencrypted probe backdoor. RBAC (§3) still applies to metrics/stats, not to health.
- **Client CA (mTLS):** when `CLICKGRAPH_TLS_CLIENT_CA_FILE` is set, `FileTlsConfig`
  parses its PEM certs into a `rustls::RootCertStore` (`add_parsable_certificates`) and
  builds `rustls::server::WebPkiClientVerifier::builder(roots.into()).build()` —
  **without** `allow_unauthenticated()`, so a valid client cert is required — attached to
  the `ServerConfig` builder via `with_client_cert_verifier(...)`. Verified against
  rustls 0.23.46 (the lockfile version, §1.2): the verifier builder examples are gated
  `cfg(any(feature = "ring", feature = "aws_lc_rs"))`, so the ring-only feature list in
  §1.2 suffices — no `aws-lc-rs` feature is needed. An empty/unparseable CA bundle is a
  `SecurityError::Tls` at startup (the builder's `NoRootAnchors` case, mapped).
- **Material loading:** `FileTlsConfig` (the §0.3 `TlsConfig` impl) resolves each item
  by the §1.1 rule and nothing else: kind 1 reads the `*_FILE` path directly; kind 2
  calls `secrets.get(<operator-chosen name from *_SECRET>)` on the active
  `SecretProvider`. No other name is ever consulted. Key material is never logged;
  load failures surface as `SecurityError::Tls` at startup only.

**Acceptance.**
- Config-parse unit tests (named): `tls_defaults_off`, `tls_enabled_without_material_fails`,
  `tls_file_and_secret_both_set_fails` (the §1.1 XOR over both kinds, per item),
  `tls_client_ca_without_enabled_fails`,
  `tls_env_parses_in_from_cli_and_from_env`,
  `tls_secret_ref_resolves_through_env_provider` (kind 2 via the §4.1 derived env name;
  a `file`/`kms` provider selected in the slice-1 binary errors loudly),
  `tls_client_ca_builds_required_cert_verifier` (ring-only build; no-CA and empty-CA
  bundles error at startup).
- Unit: `tls_config_builds_rustls_server_config_from_provider_bytes` (in-memory
  PEM fixtures via a stub provider; wrong-key and empty-chain fixtures error).
- Rustls acceptor seam test: a TLS-wrapped in-memory duplex pair carries Bolt HELLO
  bytes through `handle_connection`'s bounds (`src/server/bolt_protocol/mod.rs:209-211`).
- Live rows (implementation PR, `cargo test` + manual curl/driver):
  `curl -k https://…:7475/health` → 200 healthy JSON; `curl http://…:7475/health` →
  connection/TLS failure (no plaintext answer); Bolt driver connects with
  `bolt+tls://…:7687` and completes HELLO/RUN; plaintext Bolt driver to the TLS port
  fails handshake and the server keeps serving TLS clients.
- `cargo deny check --all-features` and `cargo audit` clean (or §1.2's extended
  justification present) in the implementation PR; default-feature build unchanged
  (no tls crates compiled).

---

## 2. #1561 — Audit logging for queries and schema changes

**Problem.** Today there are metrics and opt-in OTLP traces, not an audit trail: one
record choke point exists for metrics (`ServerMetrics::record_query`, reached from the
HTTP wrapper at `src/server/handlers.rs:380-429` and Bolt), OTLP spans carry
literals-stripped query text only when explicitly enabled (`src/server/otel.rs:1-8`,
`:270`), and auth outcomes are plain `log::warn!`/`log::info!` lines
(`src/server/bolt_protocol/handler.rs:950`, `:954`). Nothing ties *who did what* to a
tamper-evident, queryable record.

**Resolution.**

### 2.1 Config surface

| Env var | Default | Meaning |
|---|---|---|
| `CLICKGRAPH_AUDIT_ENABLED` | `false` | Build an `AuditSink`; unset = no sink, zero behaviour change |
| `CLICKGRAPH_AUDIT_FILE` | unset | Append JSON-lines here; unset + enabled = structured log sink |
| `CLICKGRAPH_AUDIT_INCLUDE_QUERY` | `false` | Include the *sanitized* query text (§2.3); default omits it entirely, mirroring `otlp_include_query` (`src/config.rs:192-196`) and `metrics_query_preview` (`:118-121`) |

Startup-opening the file sink is fatal-if-configured (§0.2): the path is created/opened
append-mode before listeners bind (in `run_server`, before/at `build_router`
time, `src/server/mod.rs:526`).

### 2.2 Event schema (one JSON object per line / one structured log record)

```jsonc
{
  "ts": "2026-12-28T12:00:00.000Z",          // chrono Utc, RFC3339 (dep already present)
  "seq": 1042,                                // per-sink monotonic counter (§2.3)
  "kind": "query",                            // query|export|sql_generation|schema_load|
                                              // schema_delete|schema_read|auth|authz_deny
  "principal": "alice",                       // id; "anonymous" Bolt/HTTP (§3.2), "system" at boot replay
  "principal_source": "bolt",                 // bolt|http_gateway|system
  "server_role": "write",                     // resolved §3 role, or null (unmapped / RBAC off)
  "action": "query_write",                    // §0.3 Action spelling; null for auth events
  "schema": "default",                        // graph/schema name where applicable
  "query_type": "read",                       // HTTP QueryType spelling (§3.4) where applicable
  "query_sanitized": "MATCH (u) WHERE u.name = ?",  // only if INCLUDE_QUERY (§2.3)
  "param_keys": ["minAge"],                   // parameter NAMES only, sorted; never values
  "decision": "allow",                        // allow|deny (RBAC); null when RBAC off
  "outcome": "ok",                            // ok|err
  "error_class": null,                        // e.g. HTTP status class / bolt error code (§2.4)
  "duration_ms": 12.4,
  "peer": "203.0.113.7:51234"                 // Bolt: accept addr (mod.rs:611 today);
                                              // HTTP: null in v1 (no ConnectInfo today)
}
```

Auth events (`kind:"auth"`) carry `principal` attempted, `principal_source`, and
`outcome` ∈ `ok|err` — recorded at both Bolt authenticate sites (HELLO
`src/server/bolt_protocol/handler.rs:906-909`, LOGON `:1015-1018`) and never carry
credentials (the handler already redacts sensitive values in its debug logging,
`:77-102`; audit follows the same never-log-secrets rule). Schema-change events carry
`schema` name and the registry's existing content hash (`GLOBAL_SCHEMA_CONTENT_HASHES`,
`src/server/mod.rs:100-106`) in place of `query_sanitized` — never the YAML content.

### 2.3 Sinks in scope (picked: structured log + file; no ClickHouse audit table in v1)

- `LogAuditSink` (default when enabled, no file): one `log::info!` per event with
  target `clickgraph::audit` and the JSON as payload — operators ship `log` output to
  their SIEM. No new dependency.
- `FileAuditSink`: appends the same JSON line to `CLICKGRAPH_AUDIT_FILE`, created
  `0600` on Unix (`OpenOptionsExt::mode`), flushed per record, guarded by a mutex;
  a per-sink `AtomicU64` assigns `seq` so missing numbers reveal dropped/tampered
  ranges. JSON-lines (not a database) is the v1 decision: forwarding/tamper-evidence
  is the collector's job; a ClickHouse audit table needs a write-capable client in
  server modes that may not have one (embedded/Databricks) and is explicitly deferred.
- **Failure posture:** `record` never returns an error to the caller (§0.3). A failed
  write logs `log::error!("audit sink write failed…")` and drops the event; the audited
  operation proceeds. (Opening the file at startup, §2.1, *is* fatal — a sink that
  could never open must not pretend to audit.)
- **Redaction rule (stated once, applied everywhere):** query text, when included at
  all, passes through the existing `otel::sanitize_query`
  (`src/server/otel.rs:47-55`): comments stripped via `strip_comments`, quoted and
  numeric literals masked to `?`, truncated at 512 chars (`:23-26`). Parameter
  *values* are never recorded — only sorted parameter *names* as `param_keys`.
  `sanitize_query` is moved/reused, not reinvented; its contract "fails closed"
  (`src/server/otel.rs:43-46`) is the audit rule.

### 2.4 Integration points and ordering

- HTTP `/query`: the existing one-record wrapper (`src/server/handlers.rs:366-429`)
  emits the terminal audit event from the same record that feeds metrics, so COPY TO,
  exports, procedures, sql_only and errors are all covered exactly once. The schema
  handlers (`load_schema_handler :2323`, `delete_schema_handler :2556`, plus
  list/get/introspect `:2258`, `:2465`, `:2863` at `schema_read` tier) emit theirs at
  their return points. `sql_generation_handler` (`src/server/sql_generation_handler.rs:25`)
  emits `sql_generation`.
- Bolt: HELLO/LOGON sites above for `auth`; RUN path (`handle_run`,
  `src/server/bolt_protocol/handler.rs:1281`, `execute_cypher_query :2312`) emits the
  terminal event including its COPY branch (`:2385`) and its `apoc.export.*` procedure
  branch (`:2657-2658`, §3.3) as `kind:"export"`.
- **Audit before RBAC (programme order):** §3 is implemented *after* this slice, and its
  deny path is: classify → `authorize` → on `Deny`, `audit.record(allow/deny=deny)` then
  return 403 — the denial is in the trail before the response exists. Allows record
  once, terminally, with the real outcome. Boot replay (`src/server/mod.rs:507`,
  before listeners) records `principal:"system"` schema events if a sink is configured.

**Acceptance.**
- Named unit tests: `audit_event_serializes_redacted_shape`,
  `audit_query_text_uses_sanitize_query` (literal + comment + param-value fixtures,
  reusing `otel.rs` cases), `audit_param_values_never_emitted`,
  `audit_file_sink_assigns_monotonic_seq_and_creates_0600`,
  `audit_sink_failure_drops_event_without_failing_caller` (failing stub sink),
  `audit_disabled_is_noop` (no sink built from default config).
- Live rows: enabled file sink → one JSON line per `/query`, `/schemas/load`,
  `/schemas/{name}` DELETE and Bolt auth attempt, each parseable, `seq` gapless;
  disabled → no file created, responses byte-identical to HEAD.

---

## 3. #1562 — RBAC beyond single-user auth

**Problem.** Authorization does not exist: HTTP handlers take no identity at all
(`query_handler(State, Json<QueryRequest>)`, `src/server/handlers.rs:366-369` — no
header extractor anywhere in `src/server/handlers.rs`); Bolt auth is a single static
user map whose live wiring is `enable_auth: false` with default user `neo4j`
(`src/server/mod.rs:572-576`, `BoltConfig` at `src/server/bolt_protocol/mod.rs:165-185`),
dev users `brahmand`/`neo4j` with literal password `"password"` seeded only in the
disabled branch (`src/server/bolt_protocol/auth.rs:212-216`), `add_user` with no
production caller (`:222`), and `AuthenticatedUser.roles` defaulting to `["user"]`
(`:170-176`) but never consulted. (Verified drift: the issue's "HTTP token header" and
any JWT do not exist today — zero `jwt`/`Authorization` handling in `src/server/`;
§3.2 defines the HTTP principal source rather than assuming one.)

**Resolution.**

### 3.1 Role model and config

Roles are §0.3's `ServerRole` (`read` < `write` < `admin`, hierarchy: each tier includes
the permissions below it).

| Env var | Default | Meaning |
|---|---|---|
| `CLICKGRAPH_RBAC_ENABLED` | `false` | Build `StaticRolePolicy`; unset = no policy calls anywhere |
| `CLICKGRAPH_RBAC_HTTP_HEADER_TRUST` | `false` | Honour `X-ClickGraph-Principal` on HTTP (§3.2). Without it (the default) the header is ignored: every HTTP caller is `anonymous`, so only `GET /health` is reachable over HTTP. Set it only behind a gateway that strips and sets the header |
| `CLICKGRAPH_RBAC_PRINCIPALS` | unset | `alice=admin,bob=write,carol=read` — strict parse: unknown role, duplicate principal, or empty name is a startup error |

There is deliberately **no anonymous-role knob**: when RBAC is on, an unmapped or absent
principal is denied everything except `Health`. `StaticRolePolicy` is the only v1
`AuthzPolicy` impl (in-process map; no file watching, no remote policy store).

### 3.2 Principal sources (what exists, what is added)

- **Bolt (exists):** the authenticated username from the HELLO/LOGON token —
  `AuthToken.principal` (`src/server/bolt_protocol/auth.rs:60`), parsed at
  `src/server/bolt_protocol/handler.rs:906` / `:1015`, authenticated at `:909` / `:1018`,
  stored as `authenticated_user` (`:911`, `:1020`). RBAC takes that username as the
  principal id. When Bolt auth is disabled (today's live default), `authenticate`
  yields the token principal, else `default_user`, else `"anonymous"`
  (`src/server/bolt_protocol/auth.rs:229-237`) — under RBAC that name still must be in
  the map or every action denies. **Wiring change in this slice (§3.5):** RBAC-on forces
  `enable_auth: true` and `default_user: None` at the `BoltConfig` construction
  (`src/server/mod.rs:572-576`), so the `None`-scheme → `default_user` path
  (`src/server/bolt_protocol/auth.rs:242-246`) cannot mint an identity when RBAC is on,
  and passwords are provisioned from `SecretProvider` (§4) into `add_user`
  (`src/server/bolt_protocol/auth.rs:222`) to replace the dev-seeded users.
  **Provisioning home (picked by construction evidence): a single shared
  `Arc<Authenticator>` owned by `BoltServer`, not BoltConfig-carried users.**
  Today `BoltHandler::new` constructs a fresh `Authenticator::new(config.enable_auth,
  config.default_user.clone())` per connection (`src/server/bolt_protocol/handler.rs:757`,
  reached per connection via `BoltConnection::new` at
  `src/server/bolt_protocol/connection.rs:46-57` ← `BoltServer::handle_connection` at
  `src/server/bolt_protocol/mod.rs:215-220`), so there is nowhere to provision users
  once. This slice changes exactly that seam: `BoltServer::new`
  (`src/server/bolt_protocol/mod.rs:201-206`) builds the authenticator once
  (`Authenticator::new(enable_auth, default_user)`, then `add_user` per provisioned
  principal) and stores `Arc<Authenticator>`; `BoltConnection::new` →
  `BoltHandler::new` receive that `Arc` (replacing the owned field at
  `handler.rs:735` and the `:757` construction) alongside the explicit
  `Arc<SecurityServices>` (§0.3). `BoltConfig` carries **no** user/password material
  (it derives `Debug`, `src/server/bolt_protocol/mod.rs:158-159` — secrets must never
  be one `{:?}` away from a log line). RBAC-off is unchanged: the same construction
  path with `enable_auth: false` still seeds the same dev users
  (`src/server/bolt_protocol/auth.rs:212-216`) and the disabled `authenticate` branch
  (`:229-237`) behaves identically.
- **HTTP (added by this spec):** the gateway-asserted header **`X-ClickGraph-Principal`**,
  read by a new extractor used only when RBAC is on. The *role* is never taken from the
  client: it is resolved server-side from `CLICKGRAPH_RBAC_PRINCIPALS` by principal name
  (an unmapped name = denied). Trust boundary, stated plainly: this header is honest
  only behind a gateway/proxy that strips and sets it, or on a trusted network — v1
  ships no HTTP credential verification (no JWT exists to verify against, §3 Problem),
  and the deployment guide must say so. It is therefore **off unless
  `CLICKGRAPH_RBAC_HTTP_HEADER_TRUST=true`**: RBAC on without that setting ignores
  the header entirely (every HTTP caller is `anonymous`; only `GET /health`
  passes), because anyone who can reach the port could otherwise name any
  principal, admin included. Absent/untrusted header = `"anonymous"` principal.
- **System:** boot replay and internal store writes act as `principal:"system"`
  (`src/server/mod.rs:507` replay) and bypass the policy (they are not client actions);
  they are still audited if §2 is on.

### 3.3 Decision table (role × operation) — acceptance contract

| Operation (enforcement point) | anonymous/unmapped | read | write | admin |
|---|---|---|---|---|
| `GET /health` — `health_check` `handlers.rs:223` | ✅ | ✅ | ✅ | ✅ |
| Read-classified query: HTTP `POST /query` (`handlers.rs:366`) executing a read; Bolt RUN (`handler.rs:1281`) executing a read | ❌ | ✅ | ✅ | ✅ |
| Write-classified query (§3.4): HTTP `POST /query`, Bolt RUN | ❌ | ❌ | ✅ | ✅ |
| `COPY (<cypher>) TO …` HTTP (`handlers.rs:598-623`) + Bolt (`handler.rs:2385-2434`); `apoc.export.{csv|json|parquet}.query()` HTTP (`handlers.rs:814-817`) + Bolt (`bolt_protocol/handler.rs:2657-2658`, inside `execute_cypher_query`'s procedure routing at `:2649-2658`) | ❌ | ❌ | ✅ | ✅ |
| `POST /query/sql` — `sql_generation_handler.rs:25` (no execution, but reveals generated SQL) | ❌ | ✅ | ✅ | ✅ |
| `GET /schemas`, `GET /schemas/{name}`, `POST /schemas/draft` (`handlers.rs:2258`, `:2465`, `:2931-2950`) | ❌ | ✅ | ✅ | ✅ |
| `POST /schemas/introspect`, `POST /schemas/discover-prompt` (`handlers.rs:2863-2929`) — enumerate tables/columns and sample rows of **any** database the service user can see, not only graph databases | ❌ | ❌ | ❌ | ✅ |
| `POST /schemas/load` (`handlers.rs:2323`), `DELETE /schemas/{name}` (`handlers.rs:2556`) | ❌ | ❌ | ❌ | ✅ |
| `GET /metrics` (`handlers.rs:273`), `GET /stats`, `GET /stats/queries` (`:318`, `:338`) — leak pool CH-role names (`:262-263`) and slow-query previews | ❌ | ❌ | ❌ | ✅ |

Export is classified Write-tier by decision (data egress), *not* by its inner query,
on **both transports regardless of `StatementTargets`**: `StatementTargets::of`
deliberately reports COPY TO as the inner query's targets with `is_write: false`
(`src/translate/prepared.rs:314-317`) and a standalone procedure call as
`StatementTargets::default()` — also `is_write: false` (`:318`). Deriving the RBAC tier
from that flag alone would let a read-tier Bolt principal run
`CALL apoc.export.csv.query(...)` over RUN unchecked. RBAC therefore intercepts, in
this order and *before* generic write/read classification: (1) COPY TO, exactly where
the transports already intercept it (`src/server/handlers.rs:598-601` HTTP;
`src/server/bolt_protocol/handler.rs:2385-2434` Bolt); (2) export procedures via
`apoc_export::is_export_procedure` (`src/server/handlers.rs:814-817` HTTP;
`src/server/bolt_protocol/handler.rs:2657-2658` Bolt). Both intercepts classify as
`Action::Export` (Write tier) by procedure/statement *name*, never by inner-query
classification.

Denials: HTTP → `403` JSON `{"error":"forbidden","reason":"principal '<id>' may not <action>"}`;
Bolt → the existing `BoltError::AuthorizationFailed { user, action }`
(`src/server/bolt_protocol/errors.rs:79`, code `Neo.ClientError.Security.Forbidden` at
`:206`). Deny is returned *before* execution and, per §2.4, audited first.

### 3.4 Write classification (verified seam, with drift note)

The programme brief says "bound_plan write classifier"; at HEAD the single classifier
both surfaces share is **`StatementTargets::of(text)?.is_write()`**
(`src/translate/prepared.rs:249`, `:370-372`): built from the bound-plan clause AST
(`Clause::Create|Set|Remove|Delete`, `:280-285`) with a legacy-parser fallback
(`:292-297`, `:312`) covering `UNION` arms. HTTP additionally derives `QueryType`
(`src/server/query_planner::get_statement_query_type`, `src/server/handlers.rs:1492-1506`)
and today *rejects* DDL with 400 in the query path (`:1759-1763`, "ClickGraph is a
read-only query engine" — the `ddl_handler` at `:2146` is an internal helper on that
path, not a routed endpoint; `build_router` has no DDL route, `src/server/mod.rs:470-484`).
RBAC classifies with `StatementTargets::of` at handler entry (after the same prelude
handling the handlers already do) and decides *before* the DDL 400: an unauthorized
write gets 403, an authorized write gets today's 400 — no behaviour leak either way.
The §3.3 intercepts run **before** this generic classification: COPY TO and
`is_export_procedure` names are `Action::Export` on both transports even though
`StatementTargets` reports COPY TO by its inner query (`src/translate/prepared.rs:314-317`)
and a standalone procedure call as `StatementTargets::default()` with `is_write: false`
(`:318`) — that default is *not* a read-tier allowance for export procedures.
Text neither parser reads defaults `is_write: false` in `StatementTargets`
(`src/translate/prepared.rs:322-325`); under RBAC that case is treated as **Write-tier
(fail-closed: requires `write`)**, since an unparseable statement must not inherit
read permissions. Classification failure (`PrepareError`) likewise denies at Write tier
rather than erroring into an allow. Full RBAC classification order: (1) COPY intercept,
(2) export-procedure intercept, (3) `StatementTargets::of` write/read, (4) unparseable
or unclassifiable → Write tier.

### 3.5 Coexistence rules

- **RBAC off (default):** existing single-user/no-auth deployments are unchanged —
  no policy object exists, payload `role` fields are honoured exactly as today, Bolt
  `enable_auth` wiring untouched, `AuthenticatedUser.roles` still cosmetic.
- **RBAC on:** (a) the payload/Bolt `role` fields (§0.4.2) are **ignored for
  authorization and not passed to the executor/pool** (handlers pass `None` where they
  pass `payload.role` today, e.g. `src/server/handlers.rs:684-687`, `:908-911`,
  `:2328-2331`); a present-but-ignored CH role is recorded in the audit event as
  `attempted_ch_role`. The wire fields stay accepted (no client breakage). (b) Bolt
  wiring per §3.2 (`enable_auth`/`default_user`/password provisioning) applies only
  when RBAC on **and** Bolt on (`CLICKGRAPH_BOLT_ENABLED`, `src/config.rs:251`);
  passwords are provisioned into the shared `Arc<Authenticator>` owned by `BoltServer`
  (§3.2 — never into `BoltConfig`, never per-connection); a mapped principal without a
  resolvable `bolt_password:<name>` secret (§4) is a startup error naming the principal
  (never the value). HTTP-only deployments disable Bolt and owe no Bolt passwords.

**Acceptance.**
- Named unit tests: `rbac_decision_matrix` (every cell of §3.3 against `StaticRolePolicy`),
  `rbac_principals_parse_rejects_unknown_role_and_duplicates`,
  `rbac_unmapped_and_anonymous_deny_except_health`,
  `rbac_unclassifiable_statement_requires_write`,
  `rbac_copy_and_export_require_write_regardless_of_inner_query`,
  `rbac_bolt_export_procedure_requires_write_despite_statement_default`
  (`apoc.export.*` over Bolt RUN classifies `Export` although `StatementTargets`
  reports the procedure call `is_write: false`, `src/translate/prepared.rs:318`),
  `rbac_on_ignores_payload_ch_role_and_audits_attempt`.
- HTTP integration rows (router-level, `ServiceExt::oneshot` precedent at
  `src/server/mod.rs:467-469`): read principal POSTs a read query → not 403; read
  principal POSTs `CREATE` → 403 before the DDL 400; read principal
  `DELETE /schemas/{name}` → 403; admin principal load+delete → not 403; no header →
  403 on `/query`, 200 on `/health`.
- Bolt live row: `bolt_password`-provisioned user authenticates (HELLO), read user RUNs
  a read query OK and a `CREATE` → `Neo.ClientError.Security.Forbidden`; unknown user →
  auth failure, audited (§2).
- COPY/export rows, **both transports** (the §3.3 intercepts): HTTP — read principal
  `COPY (<cypher>) TO …` → 403 and `CALL apoc.export.csv.query(…)` → 403, write/admin
  principals → not 403. Bolt — read principal RUNs `COPY … TO` → `Forbidden` and
  `CALL apoc.export.csv.query(…)` → `Forbidden` (despite `StatementTargets` default,
  `src/translate/prepared.rs:318`), write/admin principals → not forbidden. Every
  denied attempt above produces an audit event (`kind:"export"`, `decision:"deny"`)
  recorded before the 403/FORBIDDEN response (§2.4).

---

## 4. #1563 — Secrets management integration

**Problem.** Credentials exist only as process environment: ClickHouse user/password
read straight from env in two places (`src/server/connection_pool.rs:222-230`,
`src/server/clickhouse_client.rs:9-14`), loaded from `.env` in dev
(`dotenvy::dotenv()` at `src/main.rs:143`, `src/server/mod.rs:125`), and the Databricks
PAT is env-only by design (`src/server/mod.rs:815-817`). Verified drift vs the issue
text: there are **no credential fields in the YAML config struct** — `ServerConfig`
fields (`src/config.rs:25-204`) and `from_yaml_file` (`:342-357`) carry no password/JWT/
TLS-key field, and there is no JWT anywhere in `src/` (zero matches). The plain-text
surface to fix is therefore env/`.env`, not a YAML field to remove.

**Resolution.**

### 4.1 Which secrets (closed list of logical names)

| Logical name | Consumer | Env-provider source (default, = today) |
|---|---|---|
| `clickhouse_password` | pool `ConnectionConfig` (`connection_pool.rs:228-230`), `try_get_client` (`clickhouse_client.rs:12`) | `CLICKHOUSE_PASSWORD` (existing var, unchanged) |
| `bolt_password:<principal>` | Bolt `Authenticator.add_user` provisioning (§3.5) | `CLICKGRAPH_BOLT_PASSWORD_<PRINCIPAL>` (uppercased, non-alnum → `_`) |
| `tls_cert_chain` / `tls_private_key` *(recommended conventional names — not hardcoded, §1.1)* | `TlsConfig::build` (§1.3), named by the operator in `CLICKGRAPH_TLS_CERT_SECRET` / `CLICKGRAPH_TLS_KEY_SECRET` | Resolved generically by logical name (rule below); the `*_FILE` paths bypass the provider entirely (§1.1 kind 1) |
| `jwt_signing_key` | *reserved name only* — no JWT exists today; provider may resolve it if a future feature adds JWT, nothing consumes it in Wave 7 | `CLICKGRAPH_JWT_SIGNING_KEY` |

**Generic env-provider mapping for operator-chosen TLS names (kind 2, §1.1):** logical
name `<name>` → env var `CLICKGRAPH_SECRET_<NAME>` (`<NAME>` = `<name>` uppercased,
non-alphanumeric → `_`). With the recommended conventional names that is
`CLICKGRAPH_SECRET_TLS_CERT_CHAIN` / `CLICKGRAPH_SECRET_TLS_PRIVATE_KEY`; an operator
who sets `CLICKGRAPH_TLS_KEY_SECRET=prod-tls-key` owes `CLICKGRAPH_SECRET_PROD_TLS_KEY`.
This derived-name rule is the *only* env source for kind-2 TLS material — there is no
inline-PEM env variable anywhere in this spec. The two legacy mappings above
(`CLICKHOUSE_PASSWORD`, `CLICKGRAPH_BOLT_PASSWORD_*`) are preserved special cases of
the env provider, unchanged from today.

Explicitly **excluded**: `DATABRICKS_TOKEN`. The env-only PAT rule is preserved and
strengthened — `SecretProvider` must refuse the name `databricks_token`
(`SecurityError::Misconfigured`), and `build_databricks_config` keeps reading the env
var directly with its existing "env-only; never accepted as a CLI flag" error
(`src/server/mod.rs:815-817`). Putting the PAT behind a file/KMS provider would widen
its exposure, not narrow it; this spec does not weaken the repo's stated posture.

### 4.2 Provider resolution order and config

| Env var | Default | Meaning |
|---|---|---|
| `CLICKGRAPH_SECRETS_PROVIDER` | `env` | Strict enum `env|file|kms` (parsed like `SchemaPersistenceMode`, `src/config.rs:486-499`; a typo fails startup) |
| `CLICKGRAPH_SECRETS_DIR` | unset | Directory for `FileSecretProvider` (required when provider=`file`) |

Resolution per logical name, **no silent cross-provider fallback**:
1. `env` (default): the mapped env var (§4.1). Missing required var = the same startup
   failure today's call sites produce (`CLICKHOUSE_USER not set` style,
   `src/server/connection_pool.rs:222-228`) — behaviour today, preserved.
2. `file`: `<CLICKGRAPH_SECRETS_DIR>/<logical-name with non-alnum→_>` (e.g.
   `bolt_password:alice` → `bolt_password_alice`), trailing newline trimmed. Absent
   file = startup error (`SecretNotFound`), *even if* the env var is set — guessing
   which credential source won is how wrong-credential incidents happen. The TLS
   `*_FILE` paths (§1.1 kind 1) are **not** provider-resolved under any setting:
   `FileTlsConfig` reads them directly, so `provider=file` never changes `*_FILE`
   behaviour; only `*_SECRET` names (§1.1 kind 2) go through the provider. Until the
   §4 slice lands, selecting `file` here is the loud slice-1 error of §1.1.
3. `kms`: **seam only in v1.** Selecting it is a loud startup error
   ("kms provider not compiled in this build") until a future slice ships a
   `KmsSecretProvider` behind its own feature + deny review (an AWS/Azure SDK is a new
   dependency class and is *not* covered by §0.5's TLS-only exception). The seam is real:
   logical names (§4.1), the sync `SecretProvider` trait (a KMS impl prefetches the full
   name set at startup in a blocking init and serves sync reads thereafter — secrets
   are boot-time material in v1; **rotation = restart**, stated limit), and the call
   sites below already go through the trait.

Wiring points (this slice, in order): pool password (`src/server/connection_pool.rs:221-234`
`from_env` gains the provider; `new_with_params` `:58-80` unchanged), `try_get_client`
(`src/server/clickhouse_client.rs:9-12`), Bolt password provisioning (§3.5) and TLS
material (§1.3) — the latter two consume the trait from §1/§3 slices, this slice makes
`file` real for all of them. `ConnectionConfig.password`/endpoint structs keep holding
the resolved `String` (no signature churn beyond the load sites); `SecretString` is
used at provider boundaries and in logs (Debug = `[REDACTED]`).

### 4.3 Config-file plain-text credentials: deprecation path (stated)

1. **Today:** the only plain-text credential surfaces are env vars and `.env` files
   (gitignored, `.gitignore` has `.env`). YAML config carries no credentials (§4 Problem)
   and **must not gain any**: adding a password field to `ServerConfig` is rejected by
   this spec.
2. **Migration path:** deployments move values from env/`.env` into
   `CLICKGRAPH_SECRETS_DIR` files (`0600`, owned by the service user) and set
   `CLICKGRAPH_SECRETS_PROVIDER=file`; KMS-backed deployments wait for the §4.2(3) seam
   rather than inventing per-deployment glue.
3. **Warnings, not breakage:** when the env provider supplies any kind-2 TLS material
   (a `*_SECRET`-named cert/key, §4.1 generic mapping) or any
   `bolt_password:*`, startup logs one `WARN` ("env-sourced secret; prefer file/kms
   provider") naming the logical secret, never the value. `CLICKHOUSE_PASSWORD` via env
   remains fully supported without warning (existing deployments) — deprecation pressure
   lands on the *new* surfaces first. `.env` loading (`dotenvy`) is untouched.

**Acceptance.**
- Named unit tests: `secrets_env_provider_maps_logical_names` (incl. bolt-name munging),
  `secrets_file_provider_reads_and_trims`, `secrets_file_missing_is_error_no_env_fallback`,
  `secrets_provider_name_parses_strictly` (`env|file|kms`, typo errors),
  `secrets_kms_selection_is_loud_startup_error`,
  `secrets_databricks_token_refused_by_provider`,
  `secret_string_debug_redacts`.
- Live rows: `file` provider + `0600` password file → server boots and queries as today,
  `CLICKHOUSE_PASSWORD` unset in env; missing file → startup fails naming the logical
  secret; `DATABRICKS_TOKEN` still works env-only in a databricks build and is
  unresolvable via the provider.

---

## 5. Config surface summary (one table for implementers)

| Var | § | Default |
|---|---|---|
| `CLICKGRAPH_TLS_ENABLED` | 1.1 | `false` |
| `CLICKGRAPH_TLS_CERT_FILE` / `CLICKGRAPH_TLS_KEY_FILE` | 1.1 | unset (source kind 1: direct path read; XOR with kind 2 per item) |
| `CLICKGRAPH_TLS_CERT_SECRET` / `CLICKGRAPH_TLS_KEY_SECRET` | 1.1 | unset (source kind 2: operator-chosen logical name via provider, §4.1) |
| `CLICKGRAPH_TLS_CLIENT_CA_FILE` | 1.1 | unset (path-only source, mTLS, §1.3) |
| `CLICKGRAPH_AUDIT_ENABLED` | 2.1 | `false` |
| `CLICKGRAPH_AUDIT_FILE` | 2.1 | unset (= log sink) |
| `CLICKGRAPH_AUDIT_INCLUDE_QUERY` | 2.1 | `false` |
| `CLICKGRAPH_RBAC_ENABLED` | 3.1 | `false` |
| `CLICKGRAPH_RBAC_PRINCIPALS` | 3.1 | unset |
| `CLICKGRAPH_SECRETS_PROVIDER` | 4.2 | `env` |
| `CLICKGRAPH_SECRETS_DIR` | 4.2 | unset (required iff `file`) |

Plus one header: `X-ClickGraph-Principal` (HTTP, §3.2, honoured only when RBAC is on).
All new server knobs are env-only (no CLI flags), following `src/config.rs:306-334`;
all are read in both `ServerConfig::from_env` and `from_cli` so the live startup path
honours them.

## 6. #1098 recheck — 2026-12-28 (dated subsection; docs-only, no dep bumps here)

**Since then:** fixed by #1672 (2026-12-31); what follows is the state before it.

**Question:** can the `RUSTSEC-2026-0258` (h2 0.3.27) suppression be dropped today —
i.e. does a `chdb-rust` on `reqwest 0.12`/`h2 0.4` exist in the tree now?

**Evidence (verbatim, HEAD `1d1c4557`, `cargo tree -i h2 --all-features`):**

```
error: There are multiple `h2` packages in your project, and the specification `h2` is ambiguous.
Please re-run this command with one of the following specifications:
  h2@0.3.27
  h2@0.4.16
```

```
$ cargo tree -i h2@0.3.27 --all-features
h2 v0.3.27
├── hyper v0.14.32
│   ├── hyper-tls v0.5.0
│   │   └── reqwest v0.11.27
│   │       [build-dependencies]
│   │       └── chdb-rust v1.3.1
│   │           └── clickgraph v0.6.8-dev (/Users/haris/cg/.worktrees/wave7)
│   └── reqwest v0.11.27 (*)
└── reqwest v0.11.27 (*)
```

```
$ cargo tree -i h2@0.4.16 --all-features
h2 v0.4.16
└── hyper v1.8.1
    ├── axum v0.8.7
    │   └── clickgraph v0.6.8-dev (/Users/haris/cg/.worktrees/wave7)
    ├── clickhouse v0.13.3
    │   └── clickgraph v0.6.8-dev (/Users/haris/cg/.worktrees/wave7)
    ├── hyper-rustls v0.27.7
    │   └── reqwest v0.12.24
    │       └── clickgraph v0.6.8-dev (/Users/haris/cg/.worktrees/wave7)
    ├── hyper-util v0.1.19
    │   ├── axum v0.8.7 (*)
    │   ├── clickhouse v0.13.3 (*)
    │   ├── hyper-rustls v0.27.7 (*)
    │   ├── reqwest v0.12.24 (*)
    │   └── wiremock v0.6.5
    │       [dev-dependencies]
    │       └── clickgraph v0.6.8-dev (/Users/haris/cg/.worktrees/wave7)
    ├── reqwest v0.12.24 (*)
    └── wiremock v0.6.5 (*)
```

(The same verbatim tree output is preserved in
`task-37-report.md` §“#1098 recheck evidence”, `/Users/haris/cg/.superpowers/sdd/2026-12-24-clickgraph-open-issues-37/`.)

Pins at HEAD: `Cargo.toml:55` `chdb-rust = { version = "1.3.1", optional = true }`
(Cargo.lock: `chdb-rust 1.3.1`); direct `reqwest 0.12` (`Cargo.toml:63`) resolves to
`reqwest 0.12.24` (Cargo.lock). The `reqwest 0.12 → h2 0.4.16` chain **is** available —
the server path already uses it — but the `embedded` feature's chain is unchanged:
`chdb-rust 1.3.1 → reqwest 0.11.27 → h2 0.3.27` (no 0.3.x patch exists for the advisory).

**Verdict: NO — the suppression cannot be dropped today.** It stays exactly where it is:
`deny.toml:18-25` (justification) + `:45` (`"RUSTSEC-2026-0258"` in the ignore list) and
`.github/workflows/security.yml:29-32` (`cargo audit --ignore RUSTSEC-2026-0258`).
**Trigger to revisit:** a `chdb-rust` release depending on `reqwest 0.12*`. When that
exists, the issue's checklist (in order): (1) bump `chdb-rust` in `Cargo.toml` and run
`cargo update`; (2) confirm no `h2 0.3.x` remains via `cargo tree -i h2 --all-features`
(disambiguated per-version if cargo demands it); (3) remove `RUSTSEC-2026-0258` and its
comment from `deny.toml`; (4) remove `--ignore RUSTSEC-2026-0258` from
`.github/workflows/security.yml`; (5) verify `cargo deny check advisories --all-features`
and `cargo audit` pass. (The companion `RUSTSEC-2025-0134` rustls-pemfile suppression
travels the same chain, `deny.toml:8-10` — recheck it on the same trigger.)

## 7. Implementation slices

1. **TLS (#1560, §1):** `security.rs` skeleton (`SecurityError`, `SecretString`,
   `SecretProvider` + `EnvSecretProvider` only — kind-1 `*_FILE` paths are read
   directly, kind-2 `*_SECRET` names resolve via env; `provider=file|kms` selected in
   this slice is a loud startup error until slice 4, §1.1 — `TlsConfig` +
   `FileTlsConfig`, `tls` feature, `CLICKGRAPH_TLS_*` in `ServerConfig`), acceptor
   wiring in both accept paths of `run_server`. Acceptance: §1 rows. Gate: §0.5 deny/audit.
2. **Audit (#1561, §2):** `AuditSink` + `LogAuditSink`/`FileAuditSink`, `AuditEvent`,
   wiring at §2.4 points. Acceptance: §2 rows.
3. **RBAC (#1562, §3):** `Principal`/`ServerRole`/`Action`/`AuthzPolicy` +
   `StaticRolePolicy`, HTTP header extractor, Bolt wiring changes (§3.2/§3.5),
   classification at §3.3 points. Denials audited via §2. Acceptance: §3 rows.
4. **Secrets (#1563, §4):** provider `file` made real at all §4.1 load sites, `kms`
   loud-error stub, env-secret startup warnings, deployment docs. Acceptance: §4 rows.

Each slice: defaults-off (§0.2) demonstrated by the existing test suite passing
unchanged, plus its named tests; each PR cites this spec's section numbers.
