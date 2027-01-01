use serde::{Deserialize, Serialize};
use std::env;
use thiserror::Error;
use validator::Validate;

/// Configuration errors
#[derive(Error, Debug)]
pub enum ConfigError {
    #[error("Environment variable error: {0}")]
    EnvVar(#[from] std::env::VarError),

    #[error("Parse error for {field}: {value} - {source}")]
    Parse {
        field: String,
        value: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("Validation error: {0}")]
    Validation(#[from] validator::ValidationErrors),
}

/// Server configuration with validation
#[derive(Clone, Debug, Validate, Serialize, Deserialize)]
pub struct ServerConfig {
    /// HTTP server host address
    #[validate(length(min = 1, message = "HTTP host cannot be empty"))]
    pub http_host: String,

    /// HTTP server port (1-65535)
    #[validate(range(
        min = 1,
        max = 65535,
        message = "HTTP port must be between 1 and 65535"
    ))]
    pub http_port: u16,

    /// Bolt server host address
    #[validate(length(min = 1, message = "Bolt host cannot be empty"))]
    pub bolt_host: String,

    /// Bolt server port (1-65535)
    #[validate(range(
        min = 1,
        max = 65535,
        message = "Bolt port must be between 1 and 65535"
    ))]
    pub bolt_port: u16,

    /// Whether Bolt protocol server is enabled
    pub bolt_enabled: bool,

    /// Maximum recursive CTE evaluation depth for variable-length paths
    #[validate(range(
        min = 1,
        max = 1000,
        message = "Max CTE depth must be between 1 and 1000"
    ))]
    pub max_cte_depth: u32,

    /// Whether to validate YAML schema against ClickHouse tables on startup
    pub validate_schema: bool,

    /// Whether to run server in daemon mode
    pub daemon: bool,

    /// Neo4j compatibility mode - masquerade as Neo4j server for tool compatibility
    /// Useful for graph-notebook, Neodash, and other Neo4j ecosystem tools
    pub neo4j_compat_mode: bool,

    /// Run in embedded mode using in-process chdb instead of a remote ClickHouse server.
    /// When true, `CLICKHOUSE_URL`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` are not required.
    /// Requires the `embedded` feature.
    pub embedded: bool,

    /// Execute against a Databricks SQL Warehouse instead of ClickHouse.
    /// When true, the server reads `DATABRICKS_HOST`, `DATABRICKS_WAREHOUSE_ID`,
    /// `DATABRICKS_TOKEN` env vars and routes queries through `DatabricksSqlExecutor`
    /// with Spark SQL emission. Requires the `databricks` feature.
    /// Mutually exclusive with `embedded`.
    pub databricks: bool,

    /// Per-query timeout in seconds for HTTP requests (covers parsing + planning + execution).
    /// 0 = no timeout. Default: 300 (5 minutes).
    pub query_timeout_secs: u64,

    /// Maximum HTTP request body size in bytes. Default: 1 MB.
    pub max_request_body_bytes: usize,

    /// Maximum concurrent queries. 0 = unlimited. Default: 64.
    pub max_concurrent_queries: usize,

    /// Maximum Bolt connections held at once (idle or busy). Separate
    /// from `max_concurrent_queries`: a Neo4j driver pools up to ~100
    /// connections, most of them idle, and idle connections must not
    /// consume the query budget. 0 = unlimited. Default: 256.
    #[serde(default = "default_max_bolt_connections")]
    pub max_bolt_connections: usize,

    /// Whether the observability registry and `/metrics` /`/stats` endpoints
    /// are enabled. When false the endpoints return 404 and recording is a
    /// cheap no-op. Default: true.
    pub metrics_enabled: bool,

    /// Capacity of the in-memory slow-query ring buffer surfaced by
    /// `/stats/queries`. Default: 128.
    #[validate(range(
        min = 1,
        max = 10000,
        message = "Slow-query capacity must be between 1 and 10000"
    ))]
    pub slow_query_capacity: usize,

    /// Only queries whose total time is at least this many milliseconds are
    /// pushed into the slow-query ring. 0 = record every query (the ring then
    /// retains the most recent N). Default: 0.
    pub slow_query_threshold_ms: u64,

    /// Capture true ClickHouse-side execution stats (read_rows/read_bytes/
    /// elapsed) by reading the `X-ClickHouse-Summary` response header via a
    /// direct request path. Off by default — the default path uses the
    /// `clickhouse` crate, which does not expose that header. Remote mode only.
    pub metrics_ch_summary: bool,

    /// Include a truncated preview of the Cypher text in the slow-query ring
    /// (JSON only, never a Prometheus label). Off by default for environments
    /// where query text may carry sensitive values.
    pub metrics_query_preview: bool,

    /// S1 stats-informed planning (`docs/design/STATS_PLANNING.md`): fetch
    /// per-table row counts from `system.tables` and let the planner rank
    /// semantically-equivalent anchor/FROM choices by table size. Ordering
    /// only — never row membership (PRIORITIES.md §1.7). Off by default so
    /// sql_only/test paths stay byte-deterministic. Remote ClickHouse mode
    /// only in this slice.
    #[serde(default)]
    pub stats_enabled: bool,

    /// TTL in seconds for the cached table row counts
    /// (`CLICKGRAPH_STATS_TTL_SECS`). Default: 300.
    #[serde(default = "default_stats_ttl_secs")]
    pub stats_ttl_secs: u64,

    /// Whether a query reading a property of a node embedded in edge tables
    /// checks that the rows of each node id hold one value of it, failing
    /// when they hold several (`CLICKGRAPH_CHECK_NODE_PROPERTIES`, #531).
    /// Off by default: any one of the values is read.
    #[serde(default)]
    pub check_node_properties: bool,

    /// Whether DateTime values come back as ISO-8601 (`2024-03-15T10:30:00Z`,
    /// the `T` between date and time) and `toString()` of a datetime spells
    /// the `T` (`CLICKGRAPH_DATETIME_ISO8601`, #1068). Off by default:
    /// datetimes are as the database prints them.
    #[serde(default)]
    pub datetime_iso8601: bool,

    /// Whether 128/256-bit integers and `Decimal` values come back as exact
    /// text (`CLICKGRAPH_WIDE_NUMBERS_AS_TEXT`, #1536). Off by default: a
    /// wide value is a JSON number, which the server reads as a double and
    /// loses digits from. On: a wide integer property and every `Decimal`
    /// are text, keeping every digit.
    #[serde(default)]
    pub wide_numbers_as_text: bool,

    /// Where runtime schema registrations survive restarts
    /// (`CLICKGRAPH_SCHEMA_PERSISTENCE`): `off` (default — this feature
    /// writes nothing anywhere, exactly the pre-feature behavior) or
    /// `clickhouse` (registrations are stored as source rows in a
    /// `clickgraph_schema_registry` table in the configured database and
    /// replayed at boot, config-defined names winning; the Kafka Connect
    /// config-topic pattern). Server modes that run without a ClickHouse
    /// client have none to store to, so `clickhouse` degrades to inert
    /// there.
    #[serde(default)]
    pub schema_persistence: SchemaPersistenceMode,

    /// Boot-replay row budget (`CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS`): the
    /// oldest-first rows restored at most, everything beyond it skipped with
    /// an exact WARN. Bounds how much durable, API-written state one boot
    /// re-plays. Default: 500. 0 restores nothing (the store is still read;
    /// the WARN accounts every row).
    pub schema_replay_max_rows: usize,

    /// Boot-replay payload budget in bytes
    /// (`CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES`): restored rows' cumulative
    /// payload stops before exceeding it (deterministic oldest-first
    /// cutoff, exact WARN about the remainder). Default: 64 MiB.
    pub schema_replay_max_bytes: u64,

    /// Background boot replay (`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND`):
    /// bind the listeners first and restore persisted schemas from one
    /// background task, reporting progress on `/health` (`schema_restore`)
    /// and `/ready`. Default off: replay runs inline before the listener
    /// binds, exactly as before.
    #[serde(default)]
    pub schema_replay_background: bool,

    /// Multi-instance schema refresh interval in seconds
    /// (`CLICKGRAPH_SCHEMA_REFRESH_SECS`): when > 0 (and persistence is
    /// `clickhouse` with a client), a background loop periodically re-reads
    /// the shared registry store and converges this replica's in-memory
    /// schemas with registrations/deletions made on other replicas —
    /// last-writer-wins by the rows' `registered_at_ms` stamp. Default 0 =
    /// off: behavior is byte-identical to the single-instance boot-replay
    /// server, like every other opt-in persistence knob. Behind a load
    /// balancer with N stateless replicas sharing one store, set this on
    /// every replica (e.g. 60); single-instance deployments leave it off.
    #[serde(default)]
    pub schema_refresh_secs: u64,

    /// OTLP/HTTP base URL for opt-in per-query tracing
    /// (`CLICKGRAPH_OTLP_ENDPOINT`, traces go to `{endpoint}/v1/traces`).
    /// Unset = tracing off (default): no traffic, no per-query cost.
    /// Tracing rides on the observability registry, so it is also off when
    /// `CLICKGRAPH_METRICS_ENABLED=false`.
    #[serde(default)]
    pub otlp_endpoint: Option<String>,

    /// Include the literals-stripped Cypher text in OTLP spans
    /// (`CLICKGRAPH_OTLP_INCLUDE_QUERY=1`). Off by default: spans carry
    /// shape/timings only, never query text.
    #[serde(default)]
    pub otlp_include_query: bool,

    /// Static auth/tenant headers for OTLP exports, comma-separated
    /// `key=value` (OTEL's `OTEL_EXPORTER_OTLP_HEADERS` form), e.g.
    /// `CLICKGRAPH_OTLP_HEADERS=Authorization=Basic <base64(pk:sk)>`.
    /// Unset = no extra headers (open collectors).
    #[serde(default)]
    pub otlp_headers: String,

    /// Terminate TLS on both listeners (`CLICKGRAPH_TLS_ENABLED`, #1560).
    /// Default off: plaintext listeners, byte-identical to before. When on,
    /// both ports are TLS-only (no plaintext coexistence).
    #[serde(default)]
    pub tls_enabled: bool,

    /// Kind-1 cert source: direct PEM chain file path
    /// (`CLICKGRAPH_TLS_CERT_FILE`). XOR with `tls_cert_secret` per item.
    #[serde(default)]
    pub tls_cert_file: Option<String>,

    /// Kind-1 key source: direct PEM private-key file path
    /// (`CLICKGRAPH_TLS_KEY_FILE`). XOR with `tls_key_secret` per item.
    #[serde(default)]
    pub tls_key_file: Option<String>,

    /// Kind-2 cert source: operator-chosen logical secret name
    /// (`CLICKGRAPH_TLS_CERT_SECRET`), resolved via the secret provider.
    #[serde(default)]
    pub tls_cert_secret: Option<String>,

    /// Kind-2 key source: operator-chosen logical secret name
    /// (`CLICKGRAPH_TLS_KEY_SECRET`), resolved via the secret provider.
    #[serde(default)]
    pub tls_key_secret: Option<String>,

    /// PEM client-CA bundle (`CLICKGRAPH_TLS_CLIENT_CA_FILE`, path-only in
    /// v1). When set, a valid client cert is required (mTLS). Requires
    /// `tls_enabled`.
    #[serde(default)]
    pub tls_client_ca_file: Option<String>,

    /// Secret provider selection (`CLICKGRAPH_SECRETS_PROVIDER`, §4):
    /// strict enum `env|file|kms` (a typo fails startup). `env` is the
    /// default (today's behaviour); `file` resolves from `secrets_dir`;
    /// `kms` is a seam only and fails startup loudly. Kind-1 `*_FILE`
    /// paths bypass the provider under every setting. This is a path
    /// selector, never a credential store: no secret values in config.
    #[serde(default)]
    pub secrets_provider: SecretsProviderKind,

    /// Directory of `<logical-name>` secret files for the file provider
    /// (`CLICKGRAPH_SECRETS_DIR`, §4.2). Required when
    /// `secrets_provider` is `file` (missing = startup error); ignored
    /// otherwise. Files are operator-owned `0600` files (§4.3).
    #[serde(default)]
    pub secrets_dir: Option<String>,

    /// Audit logging of queries, schema changes and auth events
    /// (`CLICKGRAPH_AUDIT_ENABLED`, #1561, SERVER_SECURITY §2.1). Default
    /// off: no sink is built and behaviour is byte-identical.
    #[serde(default)]
    pub audit_enabled: bool,

    /// Append audit events as JSON-lines here (`CLICKGRAPH_AUDIT_FILE`).
    /// Unset while audit is enabled = structured log sink. Ignored while
    /// audit is disabled (no file is created).
    #[serde(default)]
    pub audit_file: Option<String>,

    /// Include the sanitized query text in audit events
    /// (`CLICKGRAPH_AUDIT_INCLUDE_QUERY`). Default off: events carry no
    /// query text at all. Parameter values are never recorded either way.
    #[serde(default)]
    pub audit_include_query: bool,

    /// Role-based access control (`CLICKGRAPH_RBAC_ENABLED`, #1562,
    /// SERVER_SECURITY §3.1). Default off: no policy is built, payload
    /// `role` fields are honoured exactly as before, and behaviour is
    /// byte-identical. When on, unmapped/absent principals are denied
    /// everything except health (there is no anonymous-role knob).
    #[serde(default)]
    pub rbac_enabled: bool,

    /// Honour `X-ClickGraph-Principal` on HTTP
    /// (`CLICKGRAPH_RBAC_HTTP_HEADER_TRUST`, #1562, SERVER_SECURITY
    /// §3.2). Default false: with RBAC on, the header is ignored
    /// entirely and every HTTP caller is `anonymous` (only `/health`
    /// passes). Never a startup error either way.
    #[serde(default)]
    pub rbac_http_header_trust: bool,

    /// Principal→role map (`CLICKGRAPH_RBAC_PRINCIPALS`):
    /// `alice=admin,bob=write,carol=read`. Strictly parsed when RBAC is
    /// enabled (unknown role/duplicate/empty name = startup error).
    /// Ignored while RBAC is disabled.
    #[serde(default)]
    pub rbac_principals: Option<String>,

    /// Scratch database for `gds.wcc.stream` (`CLICKGRAPH_SCRATCH_DATABASE`,
    /// #1688): empty (default) = off and the procedure refuses loudly.
    /// When set, it names the one ClickHouse database the procedure may
    /// write (statement-scoped label tables, dropped after); it never
    /// writes to the user's own tables. The named user needs CREATE,
    /// INSERT and DROP rights in that database only.
    #[serde(default)]
    pub scratch_database: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_host: "0.0.0.0".to_string(),
            http_port: 7475,
            bolt_host: "0.0.0.0".to_string(),
            bolt_port: 7687,
            bolt_enabled: true,
            max_cte_depth: 100,
            validate_schema: false,
            daemon: false,
            neo4j_compat_mode: false,
            embedded: false,
            databricks: false,
            query_timeout_secs: 300,
            max_request_body_bytes: 1_048_576, // 1 MB
            max_concurrent_queries: 64,
            max_bolt_connections: 256,
            metrics_enabled: true,
            slow_query_capacity: 128,
            slow_query_threshold_ms: 0,
            metrics_ch_summary: false,
            metrics_query_preview: false,
            stats_enabled: false,
            stats_ttl_secs: 300,
            check_node_properties: false,
            datetime_iso8601: false,
            wide_numbers_as_text: false,
            schema_persistence: SchemaPersistenceMode::Off,
            schema_replay_max_rows: 500,
            schema_replay_max_bytes: 67_108_864, // 64 MiB
            schema_replay_background: false,
            schema_refresh_secs: 0,
            otlp_endpoint: None,
            otlp_include_query: false,
            otlp_headers: String::new(),
            tls_enabled: false,
            tls_cert_file: None,
            tls_key_file: None,
            tls_cert_secret: None,
            tls_key_secret: None,
            tls_client_ca_file: None,
            secrets_provider: SecretsProviderKind::Env,
            secrets_dir: None,
            audit_enabled: false,
            audit_file: None,
            audit_include_query: false,
            rbac_enabled: false,
            rbac_http_header_trust: false,
            rbac_principals: None,
            scratch_database: String::new(),
        }
    }
}

impl ServerConfig {
    /// Create configuration from environment variables with validation
    pub fn from_env() -> Result<Self, ConfigError> {
        let config = Self {
            http_host: env::var("CLICKGRAPH_HOST").unwrap_or_else(|_| "0.0.0.0".to_string()),
            http_port: parse_env_var("CLICKGRAPH_PORT", "7475")?,
            bolt_host: env::var("CLICKGRAPH_BOLT_HOST").unwrap_or_else(|_| "0.0.0.0".to_string()),
            bolt_port: parse_env_var("CLICKGRAPH_BOLT_PORT", "7687")?,
            bolt_enabled: parse_env_var("CLICKGRAPH_BOLT_ENABLED", "true")?,
            max_cte_depth: parse_env_var("CLICKGRAPH_MAX_CTE_DEPTH", "100")?,
            validate_schema: parse_env_var("CLICKGRAPH_VALIDATE_SCHEMA", "false")?,
            daemon: false, // Environment-based config always runs in foreground
            neo4j_compat_mode: parse_env_var("CLICKGRAPH_NEO4J_COMPAT_MODE", "false")?,
            embedded: parse_env_var("CLICKGRAPH_EMBEDDED", "false")?,
            databricks: parse_env_var("CLICKGRAPH_DATABRICKS", "false")?,
            query_timeout_secs: parse_env_var("CLICKGRAPH_QUERY_TIMEOUT_SECS", "300")?,
            max_request_body_bytes: parse_env_var("CLICKGRAPH_MAX_REQUEST_BODY_BYTES", "1048576")?,
            max_concurrent_queries: parse_env_var("CLICKGRAPH_MAX_CONCURRENT_QUERIES", "64")?,
            max_bolt_connections: parse_env_var("CLICKGRAPH_MAX_BOLT_CONNECTIONS", "256")?,
            metrics_enabled: parse_env_var("CLICKGRAPH_METRICS_ENABLED", "true")?,
            slow_query_capacity: parse_env_var("CLICKGRAPH_SLOW_QUERY_CAPACITY", "128")?,
            slow_query_threshold_ms: parse_env_var("CLICKGRAPH_SLOW_QUERY_THRESHOLD_MS", "0")?,
            metrics_ch_summary: parse_env_flag("CLICKGRAPH_METRICS_CH_SUMMARY", false)?,
            metrics_query_preview: parse_env_var("CLICKGRAPH_METRICS_QUERY_PREVIEW", "false")?,
            stats_enabled: parse_env_var("CLICKGRAPH_STATS_ENABLED", "false")?,
            stats_ttl_secs: parse_env_var("CLICKGRAPH_STATS_TTL_SECS", "300")?,
            check_node_properties: parse_env_var("CLICKGRAPH_CHECK_NODE_PROPERTIES", "false")?,
            datetime_iso8601: parse_env_flag("CLICKGRAPH_DATETIME_ISO8601", false)?,
            wide_numbers_as_text: parse_env_flag("CLICKGRAPH_WIDE_NUMBERS_AS_TEXT", false)?,
            schema_persistence: parse_env_var("CLICKGRAPH_SCHEMA_PERSISTENCE", "off")?,
            schema_replay_max_rows: parse_env_var("CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS", "500")?,
            schema_replay_max_bytes: parse_env_var(
                "CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES",
                "67108864",
            )?,
            schema_replay_background: parse_env_flag("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND", false)?,
            // Refresh interval is operational and env-only, like the replay
            // budgets (default 0 = off in both parse paths).
            schema_refresh_secs: parse_env_var("CLICKGRAPH_SCHEMA_REFRESH_SECS", "0")?,
            otlp_endpoint: env::var("CLICKGRAPH_OTLP_ENDPOINT")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            otlp_include_query: parse_env_flag("CLICKGRAPH_OTLP_INCLUDE_QUERY", false)?,
            otlp_headers: env::var("CLICKGRAPH_OTLP_HEADERS").unwrap_or_default(),
            // TLS knobs are operational and env-only (no CLI flag), like the
            // metrics knobs above (#1560, SERVER_SECURITY §1.1).
            tls_enabled: parse_env_flag("CLICKGRAPH_TLS_ENABLED", false)?,
            tls_cert_file: parse_env_opt("CLICKGRAPH_TLS_CERT_FILE"),
            tls_key_file: parse_env_opt("CLICKGRAPH_TLS_KEY_FILE"),
            tls_cert_secret: parse_env_opt("CLICKGRAPH_TLS_CERT_SECRET"),
            tls_key_secret: parse_env_opt("CLICKGRAPH_TLS_KEY_SECRET"),
            tls_client_ca_file: parse_env_opt("CLICKGRAPH_TLS_CLIENT_CA_FILE"),
            secrets_provider: parse_env_var("CLICKGRAPH_SECRETS_PROVIDER", "env")?,
            // Secrets knobs are operational and env-only (no CLI flag).
            secrets_dir: parse_env_opt("CLICKGRAPH_SECRETS_DIR"),
            // Audit knobs are operational and env-only, like the metrics knobs.
            audit_enabled: parse_env_flag("CLICKGRAPH_AUDIT_ENABLED", false)?,
            audit_file: parse_env_opt("CLICKGRAPH_AUDIT_FILE"),
            audit_include_query: parse_env_flag("CLICKGRAPH_AUDIT_INCLUDE_QUERY", false)?,
            // RBAC knobs are operational and env-only, like the audit knobs.
            rbac_enabled: parse_env_flag("CLICKGRAPH_RBAC_ENABLED", false)?,
            rbac_http_header_trust: parse_env_flag("CLICKGRAPH_RBAC_HTTP_HEADER_TRUST", false)?,
            rbac_principals: parse_env_opt("CLICKGRAPH_RBAC_PRINCIPALS"),
            // Scratch database is operational and env-only, like the RBAC knobs.
            scratch_database: env::var("CLICKGRAPH_SCRATCH_DATABASE")
                .map(|s| s.trim().to_string())
                .unwrap_or_default(),
        };

        config.validate()?;
        config.validate_tls()?;
        config.validate_secrets()?;
        Ok(config)
    }

    /// Create configuration from CLI arguments with validation
    pub fn from_cli(cli: CliConfig) -> Result<Self, ConfigError> {
        let config = Self {
            http_host: cli.http_host,
            http_port: cli.http_port,
            bolt_host: cli.bolt_host,
            bolt_port: cli.bolt_port,
            bolt_enabled: cli.bolt_enabled,
            max_cte_depth: cli.max_cte_depth,
            validate_schema: cli.validate_schema,
            neo4j_compat_mode: cli.neo4j_compat_mode,
            daemon: cli.daemon,
            embedded: cli.embedded,
            databricks: cli.databricks,
            query_timeout_secs: cli.query_timeout_secs,
            max_request_body_bytes: cli.max_request_body_bytes,
            max_concurrent_queries: cli.max_concurrent_queries,
            max_bolt_connections: cli.max_bolt_connections,
            // Metrics knobs are operational and env-only (no CLI flag); read
            // them from the environment so `from_cli` (the live startup path)
            // still honors CLICKGRAPH_METRICS_* / CLICKGRAPH_SLOW_QUERY_*.
            metrics_enabled: parse_env_var("CLICKGRAPH_METRICS_ENABLED", "true")?,
            slow_query_capacity: parse_env_var("CLICKGRAPH_SLOW_QUERY_CAPACITY", "128")?,
            slow_query_threshold_ms: parse_env_var("CLICKGRAPH_SLOW_QUERY_THRESHOLD_MS", "0")?,
            metrics_ch_summary: parse_env_flag("CLICKGRAPH_METRICS_CH_SUMMARY", false)?,
            metrics_query_preview: parse_env_var("CLICKGRAPH_METRICS_QUERY_PREVIEW", "false")?,
            // Stats knobs are operational and env-only, like the metrics knobs.
            stats_enabled: parse_env_var("CLICKGRAPH_STATS_ENABLED", "false")?,
            stats_ttl_secs: parse_env_var("CLICKGRAPH_STATS_TTL_SECS", "300")?,
            check_node_properties: parse_env_var("CLICKGRAPH_CHECK_NODE_PROPERTIES", "false")?,
            datetime_iso8601: parse_env_flag("CLICKGRAPH_DATETIME_ISO8601", false)?,
            wide_numbers_as_text: parse_env_flag("CLICKGRAPH_WIDE_NUMBERS_AS_TEXT", false)?,
            schema_persistence: parse_env_var("CLICKGRAPH_SCHEMA_PERSISTENCE", "off")?,
            // Replay budgets are operational and env-only, like the metrics
            // and stats knobs.
            schema_replay_max_rows: parse_env_var("CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS", "500")?,
            schema_replay_max_bytes: parse_env_var(
                "CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES",
                "67108864",
            )?,
            schema_replay_background: parse_env_flag("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND", false)?,
            // Refresh interval is operational and env-only, like the replay
            // budgets (default 0 = off in both parse paths).
            schema_refresh_secs: parse_env_var("CLICKGRAPH_SCHEMA_REFRESH_SECS", "0")?,
            // Tracing knobs are operational and env-only, like the metrics knobs.
            otlp_endpoint: env::var("CLICKGRAPH_OTLP_ENDPOINT")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            otlp_include_query: parse_env_flag("CLICKGRAPH_OTLP_INCLUDE_QUERY", false)?,
            otlp_headers: env::var("CLICKGRAPH_OTLP_HEADERS").unwrap_or_default(),
            // TLS knobs are operational and env-only, like the metrics knobs.
            tls_enabled: parse_env_flag("CLICKGRAPH_TLS_ENABLED", false)?,
            tls_cert_file: parse_env_opt("CLICKGRAPH_TLS_CERT_FILE"),
            tls_key_file: parse_env_opt("CLICKGRAPH_TLS_KEY_FILE"),
            tls_cert_secret: parse_env_opt("CLICKGRAPH_TLS_CERT_SECRET"),
            tls_key_secret: parse_env_opt("CLICKGRAPH_TLS_KEY_SECRET"),
            tls_client_ca_file: parse_env_opt("CLICKGRAPH_TLS_CLIENT_CA_FILE"),
            secrets_provider: parse_env_var("CLICKGRAPH_SECRETS_PROVIDER", "env")?,
            // Secrets knobs are operational and env-only (no CLI flag).
            secrets_dir: parse_env_opt("CLICKGRAPH_SECRETS_DIR"),
            // Audit knobs are operational and env-only, like the metrics knobs.
            audit_enabled: parse_env_flag("CLICKGRAPH_AUDIT_ENABLED", false)?,
            audit_file: parse_env_opt("CLICKGRAPH_AUDIT_FILE"),
            audit_include_query: parse_env_flag("CLICKGRAPH_AUDIT_INCLUDE_QUERY", false)?,
            // RBAC knobs are operational and env-only, like the audit knobs.
            rbac_enabled: parse_env_flag("CLICKGRAPH_RBAC_ENABLED", false)?,
            rbac_http_header_trust: parse_env_flag("CLICKGRAPH_RBAC_HTTP_HEADER_TRUST", false)?,
            rbac_principals: parse_env_opt("CLICKGRAPH_RBAC_PRINCIPALS"),
            // Scratch database is operational and env-only, like the RBAC knobs.
            scratch_database: env::var("CLICKGRAPH_SCRATCH_DATABASE")
                .map(|s| s.trim().to_string())
                .unwrap_or_default(),
        };

        config.validate()?;
        config.validate_tls()?;
        config.validate_secrets()?;
        Ok(config)
    }

    /// Create configuration from YAML file
    pub fn from_yaml_file<P: AsRef<std::path::Path>>(path: P) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path).map_err(|e| ConfigError::Parse {
            field: "yaml_file".to_string(),
            value: "file read failed".to_string(),
            source: Box::new(e),
        })?;

        let config: Self = serde_yaml::from_str(&content).map_err(|e| ConfigError::Parse {
            field: "yaml_content".to_string(),
            value: content,
            source: Box::new(e),
        })?;

        config.validate()?;
        config.validate_tls()?;
        config.validate_secrets()?;
        Ok(config)
    }

    /// Merge with another configuration (CLI overrides environment)
    pub fn merge(&mut self, other: Self) {
        self.http_host = other.http_host;
        self.http_port = other.http_port;
        self.bolt_host = other.bolt_host;
        self.bolt_port = other.bolt_port;
        self.bolt_enabled = other.bolt_enabled;
        self.max_cte_depth = other.max_cte_depth;
        self.validate_schema = other.validate_schema;
        self.neo4j_compat_mode = other.neo4j_compat_mode;
        self.daemon = other.daemon;
        self.embedded = other.embedded;
        self.databricks = other.databricks;
        self.query_timeout_secs = other.query_timeout_secs;
        self.max_request_body_bytes = other.max_request_body_bytes;
        self.max_concurrent_queries = other.max_concurrent_queries;
        self.max_bolt_connections = other.max_bolt_connections;
        self.metrics_enabled = other.metrics_enabled;
        self.slow_query_capacity = other.slow_query_capacity;
        self.slow_query_threshold_ms = other.slow_query_threshold_ms;
        self.metrics_ch_summary = other.metrics_ch_summary;
        self.metrics_query_preview = other.metrics_query_preview;
        self.stats_enabled = other.stats_enabled;
        self.stats_ttl_secs = other.stats_ttl_secs;
        self.check_node_properties = other.check_node_properties;
        self.datetime_iso8601 = other.datetime_iso8601;
        self.wide_numbers_as_text = other.wide_numbers_as_text;
        self.schema_persistence = other.schema_persistence;
        self.schema_replay_max_rows = other.schema_replay_max_rows;
        self.schema_replay_max_bytes = other.schema_replay_max_bytes;
        self.schema_replay_background = other.schema_replay_background;
        self.schema_refresh_secs = other.schema_refresh_secs;
        self.tls_enabled = other.tls_enabled;
        self.tls_cert_file = other.tls_cert_file;
        self.tls_key_file = other.tls_key_file;
        self.tls_cert_secret = other.tls_cert_secret;
        self.tls_key_secret = other.tls_key_secret;
        self.tls_client_ca_file = other.tls_client_ca_file;
        self.secrets_provider = other.secrets_provider;
        self.secrets_dir = other.secrets_dir;
        self.audit_enabled = other.audit_enabled;
        self.audit_file = other.audit_file;
        self.audit_include_query = other.audit_include_query;
        self.rbac_enabled = other.rbac_enabled;
        self.rbac_http_header_trust = other.rbac_http_header_trust;
        self.rbac_principals = other.rbac_principals;
        self.scratch_database = other.scratch_database;
    }

    /// TLS material-source rules (SERVER_SECURITY §1.1): a client CA
    /// requires TLS enabled; when enabled, cert and key each have exactly
    /// one source (its `*_FILE` path XOR its `*_SECRET` name). Startup
    /// errors only — never a silent plaintext fallback.
    fn validate_tls(&self) -> Result<(), ConfigError> {
        let tls_error = |field: &str, value: &str, message: &str| ConfigError::Parse {
            field: field.to_string(),
            value: value.to_string(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                message.to_string(),
            )),
        };
        if !self.tls_enabled {
            if let Some(ca) = &self.tls_client_ca_file {
                return Err(tls_error(
                    "CLICKGRAPH_TLS_CLIENT_CA_FILE",
                    ca,
                    "requires CLICKGRAPH_TLS_ENABLED=true",
                ));
            }
            return Ok(());
        }
        let cert_sources =
            self.tls_cert_file.is_some() as u8 + self.tls_cert_secret.is_some() as u8;
        if cert_sources != 1 {
            return Err(tls_error(
                "CLICKGRAPH_TLS_CERT_FILE/CLICKGRAPH_TLS_CERT_SECRET",
                "",
                "exactly one cert source must be set (file XOR secret)",
            ));
        }
        let key_sources = self.tls_key_file.is_some() as u8 + self.tls_key_secret.is_some() as u8;
        if key_sources != 1 {
            return Err(tls_error(
                "CLICKGRAPH_TLS_KEY_FILE/CLICKGRAPH_TLS_KEY_SECRET",
                "",
                "exactly one key source must be set (file XOR secret)",
            ));
        }
        Ok(())
    }

    /// Secrets-provider rules (SERVER_SECURITY §4.2): the file provider
    /// requires `CLICKGRAPH_SECRETS_DIR`. `kms` parses here and fails
    /// loudly at provider build (`build_secret_provider`) so the error
    /// names the seam, not this parser. Startup errors only.
    fn validate_secrets(&self) -> Result<(), ConfigError> {
        if self.secrets_provider == SecretsProviderKind::File
            && self
                .secrets_dir
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
        {
            return Err(ConfigError::Parse {
                field: "CLICKGRAPH_SECRETS_DIR".to_string(),
                value: String::new(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "required when CLICKGRAPH_SECRETS_PROVIDER=file",
                )),
            });
        }
        Ok(())
    }
}

/// Optional env var: trimmed, empty/unset = `None`.
fn parse_env_opt(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// CLI configuration (parsed from command line arguments)
#[derive(Clone, Debug)]
pub struct CliConfig {
    pub http_host: String,
    pub http_port: u16,
    pub bolt_host: String,
    pub bolt_port: u16,
    pub bolt_enabled: bool,
    pub max_cte_depth: u32,
    pub validate_schema: bool,
    pub neo4j_compat_mode: bool,
    pub daemon: bool,
    pub embedded: bool,
    pub databricks: bool,
    pub query_timeout_secs: u64,
    pub max_request_body_bytes: usize,
    pub max_concurrent_queries: usize,
    pub max_bolt_connections: usize,
}

/// serde default for `ServerConfig::stats_ttl_secs` (YAML-file config path).
fn default_stats_ttl_secs() -> u64 {
    300
}

/// serde default for `ServerConfig::max_bolt_connections` (YAML-file
/// config path): YAML configs written before the setting existed
/// keep the shipped default rather than failing to deserialize.
fn default_max_bolt_connections() -> usize {
    256
}

/// Parse an environment variable with a default value
fn parse_env_var<T: std::str::FromStr>(key: &str, default: &str) -> Result<T, ConfigError>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    let value = env::var(key).unwrap_or_else(|_| default.to_string());
    value.parse().map_err(|e| ConfigError::Parse {
        field: key.to_string(),
        value,
        source: Box::new(e),
    })
}

/// Parse a boolean flag leniently: `true`/`false` plus `1`/`0`, `yes`/`no`,
/// `on`/`off`, case-insensitively. Used for opt-in observability knobs, where
/// `str::parse::<bool>` would reject `1` and — because these are read during
/// startup — take the whole server down over a tracing flag.
fn parse_env_flag(key: &str, default: bool) -> Result<bool, ConfigError> {
    let raw = env::var(key).unwrap_or_else(|_| default.to_string());
    match raw.trim().to_ascii_lowercase().as_str() {
        "" => Ok(default),
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => Err(ConfigError::Parse {
            field: key.to_string(),
            value: other.to_string(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected one of: true/false, 1/0, yes/no, on/off",
            )),
        }),
    }
}

/// Whether `CLICKGRAPH_NEO4J_COMPAT_MODE` is on, spelled the way the
/// `--neo4j-compat-mode` flag's variable is (`true`/`1`/`yes`/`on`, also `t`/`y`,
/// case-insensitively). `dbms.components()` and `dbms.info()` read it here, so
/// they agree with the server's Neo4j masquerade (`ServerConfig::neo4j_compat_mode`)
/// for every spelling the flag accepts: with `=on` the one said "Neo4j" and the
/// other "ClickGraph", which is the "Invalid version" failure Neo4j Browser shows.
pub fn neo4j_compat_mode_env() -> bool {
    env::var("CLICKGRAPH_NEO4J_COMPAT_MODE")
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "t" | "yes" | "y" | "on"
            )
        })
        .unwrap_or(false)
}

/// How runtime schema registrations survive restarts
/// (`CLICKGRAPH_SCHEMA_PERSISTENCE`, spec: `docs/design/SCHEMA_PERSISTENCE.md`).
///
/// A word enum parsed *strictly* (via `FromStr`, so a typo fails startup
/// rather than silently leaving persistence off): a durability setting that
/// lies to its operator is worse than a startup error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SchemaPersistenceMode {
    /// Nothing is ever written; HTTP registrations behave exactly as before
    /// the feature existed (lost on restart).
    #[default]
    Off,
    /// Registrations ride in a `clickgraph_schema_registry` table in the
    /// configured ClickHouse database and are replayed at boot, with
    /// config-defined names winning (Kafka Connect's `config.storage.topic`
    /// pattern).
    Clickhouse,
}

/// Which secret provider resolves kind-2 (`*_SECRET`) TLS names
/// (`CLICKGRAPH_SECRETS_PROVIDER`, SERVER_SECURITY §4.2). Parsed strictly
/// like `SchemaPersistenceMode`: a typo fails startup rather than silently
/// resolving secrets from the wrong source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SecretsProviderKind {
    /// Mapped environment variables (the default, today's behaviour).
    #[default]
    Env,
    /// `<CLICKGRAPH_SECRETS_DIR>/<logical-name>` files (§4.2).
    File,
    /// Seam only in v1: selecting it is a loud startup error (§4.2).
    Kms,
}

impl std::str::FromStr for SecretsProviderKind {
    type Err = std::io::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "env" => Ok(Self::Env),
            "file" => Ok(Self::File),
            "kms" => Ok(Self::Kms),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected one of: env, file, kms",
            )),
        }
    }
}

impl std::str::FromStr for SchemaPersistenceMode {
    type Err = std::io::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "clickhouse" => Ok(Self::Clickhouse),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected one of: off, clickhouse",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    #[test]
    fn test_default_config() {
        let config = ServerConfig::default();
        assert!(config.validate().is_ok());
        assert_eq!(config.http_port, 7475);
        assert_eq!(config.bolt_port, 7687);
        assert!(config.bolt_enabled);
        assert_eq!(config.max_bolt_connections, 256);
        assert!(!config.audit_enabled);
        assert_eq!(config.audit_file, None);
        assert!(!config.audit_include_query);
    }

    #[test]
    fn max_bolt_connections_is_separate_from_query_cap_and_merges() {
        // The Bolt cap defaults independently of the query cap, and
        // `merge` carries it like every other operational knob.
        let mut base = ServerConfig::default();
        assert_eq!(base.max_bolt_connections, 256);
        base.merge(ServerConfig {
            max_concurrent_queries: 4,
            max_bolt_connections: 7,
            ..ServerConfig::default()
        });
        assert_eq!(base.max_concurrent_queries, 4);
        assert_eq!(base.max_bolt_connections, 7);
        // YAML configs predating the setting deserialize with the
        // default: serialize a default config, drop the new key (the
        // legacy shape), and read it back.
        let mut v = serde_yaml::to_value(ServerConfig::default()).expect("serializes");
        v.as_mapping_mut()
            .expect("mapping")
            .remove(serde_yaml::Value::String(
                "max_bolt_connections".to_string(),
            ));
        let legacy: ServerConfig =
            serde_yaml::from_value(v).expect("legacy YAML without the setting parses");
        assert_eq!(legacy.max_bolt_connections, 256);
    }

    #[test]
    #[serial]
    fn otlp_include_query_accepts_numeric_and_wordy_flags() {
        // Read at startup, so an unparseable value must not be a reason to
        // refuse to boot.
        for truthy in ["1", "true", "TRUE", "yes", "on"] {
            // SAFETY: `#[serial]` keeps this test from overlapping another
            // test that mutates the process environment.
            unsafe { env::set_var("CLICKGRAPH_OTLP_INCLUDE_QUERY", truthy) };
            assert!(
                ServerConfig::from_env().expect("starts").otlp_include_query,
                "{truthy} should enable"
            );
        }
        for falsy in ["0", "false", "no", "off", ""] {
            // SAFETY: still inside the serialized test.
            unsafe { env::set_var("CLICKGRAPH_OTLP_INCLUDE_QUERY", falsy) };
            assert!(
                !ServerConfig::from_env().expect("starts").otlp_include_query,
                "{falsy:?} should disable"
            );
        }
        // SAFETY: still inside the serialized test.
        unsafe { env::set_var("CLICKGRAPH_OTLP_INCLUDE_QUERY", "maybe") };
        assert!(
            ServerConfig::from_env().is_err(),
            "nonsense is reported rather than silently ignored"
        );
        // SAFETY: still serialized; the test restores the variable.
        unsafe { env::remove_var("CLICKGRAPH_OTLP_INCLUDE_QUERY") };
    }

    #[test]
    #[serial]
    fn metrics_ch_summary_accepts_numeric_and_wordy_flags() {
        // The doc comment in `executor/remote.rs` and the observability docs
        // say `=1`; `str::parse::<bool>` refused it and took the server down.
        for truthy in ["1", "true", "TRUE", "yes", "on"] {
            // SAFETY: `#[serial]` keeps this test from overlapping another
            // test that mutates the process environment.
            unsafe { env::set_var("CLICKGRAPH_METRICS_CH_SUMMARY", truthy) };
            assert!(
                ServerConfig::from_env().expect("starts").metrics_ch_summary,
                "{truthy} should enable"
            );
        }
        for falsy in ["0", "false", "no", "off", ""] {
            // SAFETY: still inside the serialized test.
            unsafe { env::set_var("CLICKGRAPH_METRICS_CH_SUMMARY", falsy) };
            assert!(
                !ServerConfig::from_env().expect("starts").metrics_ch_summary,
                "{falsy:?} should disable"
            );
        }
        // SAFETY: still inside the serialized test.
        unsafe { env::set_var("CLICKGRAPH_METRICS_CH_SUMMARY", "maybe") };
        assert!(
            ServerConfig::from_env().is_err(),
            "nonsense is reported rather than silently ignored"
        );
        // SAFETY: still serialized; the test restores the variable.
        unsafe { env::remove_var("CLICKGRAPH_METRICS_CH_SUMMARY") };
    }

    #[test]
    fn schema_persistence_parses_strictly() {
        // Durability has no lenient aliases ("on"/"true" must not quietly
        // mean a different backend — a persistence setting that means
        // something other than it says is a silent data-loss knob), and
        // unset means Off. Tested on FromStr directly rather than through
        // from_env: env-touching tests race each other on the process-global
        // environment (see otlp_include_query_...), and this parse is the
        // exact one parse_env_var delegates to. `str::parse` is inherent, so
        // no FromStr import is needed here.
        assert_eq!(
            "off".parse::<SchemaPersistenceMode>().expect("parses"),
            SchemaPersistenceMode::Off
        );
        assert_eq!(
            "clickhouse"
                .parse::<SchemaPersistenceMode>()
                .expect("parses"),
            SchemaPersistenceMode::Clickhouse
        );
        assert_eq!(
            "ClickHouse"
                .parse::<SchemaPersistenceMode>()
                .expect("case-insensitive enum value"),
            SchemaPersistenceMode::Clickhouse
        );
        assert_eq!(
            " off ".parse::<SchemaPersistenceMode>().expect("trims"),
            SchemaPersistenceMode::Off
        );
        assert!(
            "true".parse::<SchemaPersistenceMode>().is_err(),
            "a truthy flag is not a backend: refuse rather than guess"
        );
        assert!("yes".parse::<SchemaPersistenceMode>().is_err());
        assert!("ON".parse::<SchemaPersistenceMode>().is_err());
        assert!("".parse::<SchemaPersistenceMode>().is_err());
        assert_eq!(SchemaPersistenceMode::default(), SchemaPersistenceMode::Off);
    }

    #[test]
    #[serial]
    fn schema_replay_background_flag_defaults_off_parses_and_merges() {
        // Default off (byte-identical boot), env `true` on, `merge` carries
        // it — the `rbac_http_header_trust` pattern. (`from_cli` parses the
        // same env knob; asserted in the integration suite so this file's
        // dialect-token count stays put for the ratchet.)
        // SAFETY: `#[serial]` keeps this test from overlapping another
        // test that mutates the process environment.
        unsafe { env::remove_var("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND") };
        assert!(!ServerConfig::default().schema_replay_background);
        assert!(
            !ServerConfig::from_env()
                .expect("from_env parses")
                .schema_replay_background,
            "unset means off"
        );
        // SAFETY: still inside the serialized test.
        unsafe { env::set_var("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND", "true") };
        assert!(
            ServerConfig::from_env()
                .expect("from_env parses")
                .schema_replay_background
        );
        // SAFETY: still serialized; the test restores the variable.
        unsafe { env::remove_var("CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND") };

        let mut merged = ServerConfig::default();
        merged.merge(ServerConfig {
            schema_replay_background: true,
            ..ServerConfig::default()
        });
        assert!(merged.schema_replay_background, "merge carries the flag");

        // YAML configs predating the setting deserialize with the default.
        let mut v = serde_yaml::to_value(ServerConfig::default()).expect("serializes");
        v.as_mapping_mut()
            .expect("mapping")
            .remove(serde_yaml::Value::String(
                "schema_replay_background".to_string(),
            ));
        let legacy: ServerConfig =
            serde_yaml::from_value(v).expect("legacy YAML without the setting parses");
        assert!(!legacy.schema_replay_background);
    }

    #[test]
    fn schema_replay_budget_defaults_are_operator_dialable() {
        // The budgets bound how much durable, API-written state one boot
        // re-plays; their defaults are the shipped worst case. Pinned here
        // (not through from_env: env tests race the process-global
        // environment) so a silent change of the default boot cost fails.
        let config = ServerConfig::default();
        assert_eq!(config.schema_replay_max_rows, 500);
        assert_eq!(config.schema_replay_max_bytes, 67_108_864);
    }

    #[test]
    #[serial]
    fn schema_refresh_secs_defaults_off_parses_and_merges() {
        // Default 0 = off (byte-identical default behavior, like the other
        // opt-in persistence knobs); env value parses on both config paths
        // (from_env here; from_cli reads the same env var); merge carries
        // it; legacy YAML without the key parses as 0.
        // SAFETY: `#[serial]` keeps this test from overlapping another
        // test that mutates the process environment.
        unsafe { env::remove_var("CLICKGRAPH_SCHEMA_REFRESH_SECS") };
        assert_eq!(ServerConfig::default().schema_refresh_secs, 0);
        assert_eq!(
            ServerConfig::from_env()
                .expect("from_env parses")
                .schema_refresh_secs,
            0,
            "unset means off"
        );
        // SAFETY: still inside the serialized test.
        unsafe { env::set_var("CLICKGRAPH_SCHEMA_REFRESH_SECS", "2") };
        assert_eq!(
            ServerConfig::from_env()
                .expect("from_env parses")
                .schema_refresh_secs,
            2
        );
        // SAFETY: still inside the serialized test.
        unsafe { env::remove_var("CLICKGRAPH_SCHEMA_REFRESH_SECS") };

        let mut merged = ServerConfig::default();
        merged.merge(ServerConfig {
            schema_refresh_secs: 7,
            ..ServerConfig::default()
        });
        assert_eq!(merged.schema_refresh_secs, 7, "merge carries the knob");

        let mut v = serde_yaml::to_value(ServerConfig::default()).expect("serializes");
        v.as_mapping_mut()
            .expect("mapping")
            .remove(serde_yaml::Value::String("schema_refresh_secs".to_string()));
        let legacy: ServerConfig =
            serde_yaml::from_value(v).expect("legacy YAML without the setting parses");
        assert_eq!(legacy.schema_refresh_secs, 0);
    }

    #[test]
    #[serial]
    fn scratch_database_defaults_off_parses_and_merges() {
        // #1688: CLICKGRAPH_SCRATCH_DATABASE empty (default) = scratch
        // writes off; a set value parses on from_env, merge carries it,
        // and legacy YAML without the key reads as off.
        // SAFETY: `#[serial]` keeps this test from overlapping another
        // test that mutates the process environment.
        unsafe { env::remove_var("CLICKGRAPH_SCRATCH_DATABASE") };
        assert_eq!(ServerConfig::default().scratch_database, "");
        assert_eq!(
            ServerConfig::from_env()
                .expect("from_env parses")
                .scratch_database,
            "",
            "unset means off"
        );
        // SAFETY: still inside the serialized test.
        unsafe { env::set_var("CLICKGRAPH_SCRATCH_DATABASE", "cg_scratch") };
        assert_eq!(
            ServerConfig::from_env()
                .expect("from_env parses")
                .scratch_database,
            "cg_scratch"
        );
        // SAFETY: `#[serial]` keeps this test from overlapping another
        // test that mutates the process environment.
        unsafe { env::remove_var("CLICKGRAPH_SCRATCH_DATABASE") };

        let mut merged = ServerConfig::default();
        merged.merge(ServerConfig {
            scratch_database: "cg_scratch".to_string(),
            ..ServerConfig::default()
        });
        assert_eq!(merged.scratch_database, "cg_scratch", "merge carries it");

        let mut v = serde_yaml::to_value(ServerConfig::default()).expect("serializes");
        v.as_mapping_mut()
            .expect("mapping")
            .remove(serde_yaml::Value::String("scratch_database".to_string()));
        let legacy: ServerConfig =
            serde_yaml::from_value(v).expect("legacy YAML without the setting parses");
        assert_eq!(legacy.scratch_database, "");
    }

    #[test]
    fn test_invalid_port_range() {
        let config = ServerConfig {
            http_port: 0, // Invalid
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_invalid_cte_depth() {
        let config = ServerConfig {
            max_cte_depth: 1001, // Invalid (> 1000)
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_empty_host() {
        let config = ServerConfig {
            http_host: "".to_string(), // Invalid
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_metrics_defaults() {
        let config = ServerConfig::default();
        assert!(config.metrics_enabled);
        assert_eq!(config.slow_query_capacity, 128);
        assert_eq!(config.slow_query_threshold_ms, 0);
        assert!(!config.metrics_ch_summary);
        assert!(!config.metrics_query_preview);
    }

    #[test]
    fn test_invalid_slow_query_capacity() {
        let config = ServerConfig {
            slow_query_capacity: 10_001, // Invalid (> 10000)
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    const TLS_ENV_VARS: &[&str] = &[
        "CLICKGRAPH_TLS_ENABLED",
        "CLICKGRAPH_TLS_CERT_FILE",
        "CLICKGRAPH_TLS_KEY_FILE",
        "CLICKGRAPH_TLS_CERT_SECRET",
        "CLICKGRAPH_TLS_KEY_SECRET",
        "CLICKGRAPH_TLS_CLIENT_CA_FILE",
        "CLICKGRAPH_SECRETS_PROVIDER",
        "CLICKGRAPH_SECRETS_DIR",
    ];

    fn clear_tls_env() {
        // SAFETY: callers are `#[serial]` tests; see otlp_include_query_....
        unsafe {
            for var in TLS_ENV_VARS {
                env::remove_var(var);
            }
        }
    }

    fn set_tls_env(pairs: &[(&str, &str)]) {
        clear_tls_env();
        // SAFETY: still inside the serialized test.
        unsafe {
            for (k, v) in pairs {
                env::set_var(k, v);
            }
        }
    }

    #[test]
    #[serial]
    fn tls_defaults_off() {
        set_tls_env(&[]);
        let config = ServerConfig::from_env().expect("defaults parse");
        assert!(!config.tls_enabled);
        assert_eq!(config.tls_cert_file, None);
        assert_eq!(config.tls_key_file, None);
        assert_eq!(config.tls_cert_secret, None);
        assert_eq!(config.tls_key_secret, None);
        assert_eq!(config.tls_client_ca_file, None);
        assert_eq!(config.secrets_provider, SecretsProviderKind::Env);
        assert_eq!(config.secrets_dir, None);
        let default = ServerConfig::default();
        assert!(!default.tls_enabled);
        assert_eq!(default.tls_cert_file, None);
        clear_tls_env();
    }

    #[test]
    #[serial]
    fn tls_enabled_without_material_fails() {
        set_tls_env(&[("CLICKGRAPH_TLS_ENABLED", "true")]);
        assert!(
            ServerConfig::from_env().is_err(),
            "enabled with neither cert nor key source must fail"
        );
        set_tls_env(&[
            ("CLICKGRAPH_TLS_ENABLED", "1"),
            ("CLICKGRAPH_TLS_CERT_FILE", "/tmp/cert.pem"),
        ]);
        assert!(
            ServerConfig::from_env().is_err(),
            "cert without key must fail"
        );
        set_tls_env(&[
            ("CLICKGRAPH_TLS_ENABLED", "yes"),
            ("CLICKGRAPH_TLS_KEY_FILE", "/tmp/key.pem"),
        ]);
        assert!(
            ServerConfig::from_env().is_err(),
            "key without cert must fail"
        );
        clear_tls_env();
    }

    #[test]
    #[serial]
    fn tls_file_and_secret_both_set_fails() {
        set_tls_env(&[
            ("CLICKGRAPH_TLS_ENABLED", "true"),
            ("CLICKGRAPH_TLS_CERT_FILE", "/tmp/cert.pem"),
            ("CLICKGRAPH_TLS_CERT_SECRET", "tls_cert_chain"),
            ("CLICKGRAPH_TLS_KEY_FILE", "/tmp/key.pem"),
        ]);
        assert!(
            ServerConfig::from_env().is_err(),
            "cert: both kinds must fail"
        );
        set_tls_env(&[
            ("CLICKGRAPH_TLS_ENABLED", "true"),
            ("CLICKGRAPH_TLS_CERT_FILE", "/tmp/cert.pem"),
            ("CLICKGRAPH_TLS_KEY_FILE", "/tmp/key.pem"),
            ("CLICKGRAPH_TLS_KEY_SECRET", "tls_private_key"),
        ]);
        assert!(
            ServerConfig::from_env().is_err(),
            "key: both kinds must fail"
        );
        set_tls_env(&[
            ("CLICKGRAPH_TLS_ENABLED", "true"),
            ("CLICKGRAPH_TLS_CERT_SECRET", "tls_cert_chain"),
            ("CLICKGRAPH_TLS_KEY_SECRET", "tls_private_key"),
        ]);
        assert!(
            ServerConfig::from_env().is_ok(),
            "one secret source per item is valid"
        );
        clear_tls_env();
    }

    #[test]
    #[serial]
    fn tls_client_ca_without_enabled_fails() {
        set_tls_env(&[("CLICKGRAPH_TLS_CLIENT_CA_FILE", "/tmp/ca.pem")]);
        assert!(ServerConfig::from_env().is_err());
        clear_tls_env();
    }

    #[test]
    fn secrets_provider_name_parses_strictly() {
        // Exact parse `parse_env_var` delegates to (env-mutating tests race
        // each other; see schema_persistence_parses_strictly).
        for (raw, expected) in [
            ("env", SecretsProviderKind::Env),
            ("file", SecretsProviderKind::File),
            ("kms", SecretsProviderKind::Kms),
            ("FILE", SecretsProviderKind::File),
            (" Kms ", SecretsProviderKind::Kms),
        ] {
            assert_eq!(
                raw.parse::<SecretsProviderKind>().expect("parses"),
                expected,
                "{raw:?}"
            );
        }
        for bad in ["vault", "", "true", "environment", "files"] {
            assert!(
                bad.parse::<SecretsProviderKind>().is_err(),
                "{bad:?} must fail startup rather than guess a provider"
            );
        }
        assert_eq!(SecretsProviderKind::default(), SecretsProviderKind::Env);
    }

    #[test]
    #[serial]
    fn secrets_dir_required_for_file_provider() {
        set_tls_env(&[("CLICKGRAPH_SECRETS_PROVIDER", "file")]);
        assert!(
            ServerConfig::from_env().is_err(),
            "provider=file without CLICKGRAPH_SECRETS_DIR must fail startup"
        );
        set_tls_env(&[
            ("CLICKGRAPH_SECRETS_PROVIDER", "file"),
            ("CLICKGRAPH_SECRETS_DIR", "/tmp/cg-secrets"),
        ]);
        let config = ServerConfig::from_env().expect("file with dir parses");
        assert_eq!(config.secrets_provider, SecretsProviderKind::File);
        assert_eq!(config.secrets_dir.as_deref(), Some("/tmp/cg-secrets"));
        set_tls_env(&[]);
        let config = ServerConfig::from_env().expect("env default parses");
        assert_eq!(config.secrets_dir, None);
        clear_tls_env();
    }
}
