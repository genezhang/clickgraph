//! Neo4j Bolt Protocol v4.4 Implementation
//!
//! This module implements the Neo4j Bolt protocol for compatibility with
//! Neo4j drivers and tools. The Bolt protocol enables binary communication
//! between Neo4j clients and Brahmand, allowing seamless integration with
//! existing Neo4j ecosystem tools.
//!
//! Reference: Neo4j Bolt Protocol Specification v4.4
//! <https://7687.org/bolt/bolt-protocol-message-specification-4.html>

use crate::executor::QueryExecutor;
use crate::server::security::{SecurityError, SecurityServices};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};

pub mod auth;
pub mod connection;
pub mod errors;
pub mod graph_objects;
pub mod graph_values;
pub mod handler;
pub mod messages;
pub mod result_transformer;
pub mod websocket;

use errors::BoltError;

/// Bolt protocol version constants
/// Bolt 5.x versions (5.1 introduced LOGON/LOGOFF messages)
pub const BOLT_VERSION_5_8: u32 = 0x00000508;
pub const BOLT_VERSION_5_7: u32 = 0x00000507;
pub const BOLT_VERSION_5_6: u32 = 0x00000506;
pub const BOLT_VERSION_5_4: u32 = 0x00000504;
pub const BOLT_VERSION_5_3: u32 = 0x00000503;
pub const BOLT_VERSION_5_2: u32 = 0x00000502;
pub const BOLT_VERSION_5_1: u32 = 0x00000501;
pub const BOLT_VERSION_5_0: u32 = 0x00000500;

/// Bolt 4.x versions (4.0 introduced multi-database support)
pub const BOLT_VERSION_4_4: u32 = 0x00000404;
pub const BOLT_VERSION_4_3: u32 = 0x00000403;
pub const BOLT_VERSION_4_2: u32 = 0x00000402;
pub const BOLT_VERSION_4_1: u32 = 0x00000401;

/// Supported Bolt protocol versions in order of preference (5.x first, then 4.x)
pub const SUPPORTED_VERSIONS: &[u32] = &[
    BOLT_VERSION_5_8,
    BOLT_VERSION_5_7,
    BOLT_VERSION_5_6,
    BOLT_VERSION_5_4,
    BOLT_VERSION_5_3,
    BOLT_VERSION_5_2,
    BOLT_VERSION_5_1,
    BOLT_VERSION_5_0,
    BOLT_VERSION_4_4,
    BOLT_VERSION_4_3,
    BOLT_VERSION_4_2,
    BOLT_VERSION_4_1,
];

/// Bolt connection state
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    /// Connection established, waiting for version negotiation
    Connected,
    /// Version negotiated, waiting for HELLO message
    Negotiated(u32),
    /// HELLO received (Bolt 5.1+), waiting for LOGON message
    Authentication(u32),
    /// Authentication completed, ready for queries
    Ready,
    /// Connection is streaming results
    Streaming,
    /// Connection failed or closed
    Failed,
    /// Connection interrupted
    Interrupted,
}

pub mod id_mapper;
use id_mapper::IdMapper;

/// Bolt connection context
#[derive(Debug, Clone)]
pub struct BoltContext {
    /// Current connection state
    pub state: ConnectionState,
    /// Negotiated protocol version
    pub version: Option<u32>,
    /// Authenticated user information
    pub user: Option<String>,
    /// Connection metadata
    pub metadata: HashMap<String, String>,
    /// Current transaction ID (if in transaction)
    pub tx_id: Option<String>,
    /// Selected graph schema/database name (defaults to "default")
    pub schema_name: Option<String>,
    /// Session-scoped tenant ID for multi-tenancy within a schema
    pub tenant_id: Option<String>,
    /// Session-scoped ID mapper for Neo4j Browser compatibility
    /// Maps element_ids to monotonic integer IDs for id() function
    pub id_mapper: IdMapper,
}

impl Default for BoltContext {
    fn default() -> Self {
        BoltContext {
            state: ConnectionState::Connected,
            version: None,
            user: None,
            metadata: HashMap::new(),
            tx_id: None,
            schema_name: None,
            tenant_id: None,
            id_mapper: IdMapper::new(),
        }
    }
}

impl BoltContext {
    /// Create a new Bolt context
    pub fn new() -> Self {
        Self::default()
    }

    /// Update connection state
    pub fn set_state(&mut self, state: ConnectionState) {
        self.state = state;
    }

    /// Set negotiated protocol version
    pub fn set_version(&mut self, version: u32) {
        self.version = Some(version);
        self.state = ConnectionState::Negotiated(version);
    }

    /// Set authenticated user
    pub fn set_user(&mut self, user: String) {
        self.user = Some(user);
        self.state = ConnectionState::Ready;
    }

    /// Check if connection is ready for queries
    pub fn is_ready(&self) -> bool {
        matches!(
            self.state,
            ConnectionState::Ready | ConnectionState::Streaming
        )
    }

    /// Check if connection is in transaction
    pub fn is_in_transaction(&self) -> bool {
        self.tx_id.is_some()
    }
}

/// Bolt protocol configuration
#[derive(Debug, Clone)]
pub struct BoltConfig {
    /// Maximum message size (bytes)
    pub max_message_size: usize,
    /// Connection timeout (seconds)
    pub connection_timeout: u64,
    /// Enable authentication
    pub enable_auth: bool,
    /// Default user for unauthenticated connections
    pub default_user: Option<String>,
    /// Server user agent string
    pub server_agent: String,
    /// Bolt server host (for ROUTE response)
    pub host: String,
    /// Bolt server port (for ROUTE response)
    pub port: u16,
}

impl Default for BoltConfig {
    fn default() -> Self {
        BoltConfig {
            max_message_size: 65536, // 64KB
            connection_timeout: 30,
            enable_auth: false, // Start with auth disabled for development
            default_user: Some("brahmand".to_string()),
            server_agent: format!("ClickGraph/{}", env!("CARGO_PKG_VERSION")),
            host: "localhost".to_string(),
            port: 7687,
        }
    }
}

/// Build the ONE shared Bolt authenticator (§3.2/§3.5 provisioning home:
/// `BoltServer`, never `BoltConfig`, never per-connection).
///
/// RBAC on: auth forced on with no default user (the `None`-scheme path
/// cannot mint an identity), and every mapped principal's password is
/// resolved from the secret provider as `bolt_password:<name>` — a
/// missing/unresolvable secret is a startup error naming the principal,
/// never the value. RBAC off: exactly today's construction
/// (`Authenticator::new(enable_auth, default_user)`, dev users seeded
/// by the disabled branch inside `Authenticator::new`).
pub fn build_bolt_authenticator(
    config: &BoltConfig,
    security: &SecurityServices,
) -> Result<Arc<auth::Authenticator>, SecurityError> {
    if security.rbac_on() {
        let policy = security
            .authz
            .as_ref()
            .expect("rbac_on means a policy exists");
        let mut authenticator = auth::Authenticator::new(true, None);
        for name in policy.principal_names() {
            let secret_name = format!("bolt_password:{name}");
            let password = security.secrets.get(&secret_name).map_err(|e| {
                SecurityError::Misconfigured(format!(
                    "RBAC principal '{name}' has no resolvable Bolt password secret \
                         '{secret_name}': {e}"
                ))
            })?;
            authenticator.add_user(name, password.as_str().to_string());
        }
        Ok(Arc::new(authenticator))
    } else {
        Ok(Arc::new(auth::Authenticator::new(
            config.enable_auth,
            config.default_user.clone(),
        )))
    }
}

/// Main Bolt protocol server
#[derive(Clone)]
pub struct BoltServer {
    /// Server configuration
    pub config: Arc<BoltConfig>,
    /// SQL executor for query execution
    executor: Arc<dyn QueryExecutor>,
    /// Shared security bundle (§0.3): the same `Arc` HTTP carries on
    /// `AppState`, threaded to every connection's handler for audit.
    security: Arc<SecurityServices>,
    /// The one shared authenticator (§3.2), built once here and handed
    /// to every connection's handler.
    authenticator: Arc<auth::Authenticator>,
    /// Background boot-replay progress (the same `Arc` HTTP `AppState`
    /// carries), handed to every connection's handler (#1674 follow-up).
    schema_restore: Arc<crate::server::schema_registry::SchemaRestoreProgress>,
}

impl BoltServer {
    /// Create a new Bolt server. With RBAC on, Bolt passwords are
    /// provisioned from the secret provider here (§3.5); a principal
    /// without a resolvable `bolt_password:<name>` secret fails startup.
    pub fn new(
        config: BoltConfig,
        executor: Arc<dyn QueryExecutor>,
        security: Arc<SecurityServices>,
        schema_restore: Arc<crate::server::schema_registry::SchemaRestoreProgress>,
    ) -> Result<Self, SecurityError> {
        let authenticator = build_bolt_authenticator(&config, &security)?;
        Ok(BoltServer {
            config: Arc::new(config),
            executor,
            security,
            authenticator,
            schema_restore,
        })
    }

    /// Handle a new Bolt connection
    pub async fn handle_connection<S>(&self, stream: S, peer_addr: String) -> Result<(), BoltError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let context = Arc::new(std::sync::Mutex::new(BoltContext::new()));

        let connection = connection::BoltConnection::new(
            stream,
            context.clone(),
            self.config.clone(),
            self.executor.clone(),
            self.security.clone(),
            self.authenticator.clone(),
            self.schema_restore.clone(),
            peer_addr,
        );
        connection.handle().await?;

        Ok(())
    }

    /// Get server configuration
    pub fn config(&self) -> &BoltConfig {
        &self.config
    }
}

/// Utility functions for Bolt protocol
pub mod utils {
    use super::*;

    /// Check if a protocol version is supported
    pub fn is_version_supported(version: u32) -> bool {
        SUPPORTED_VERSIONS.contains(&version)
    }

    /// Get the best supported version from a list of client versions
    /// Supports both exact matching and Bolt 4.3+ range format
    pub fn negotiate_version(client_versions: &[u32]) -> Option<u32> {
        for &client_version in client_versions {
            // Bolt 5.x changed version encoding!
            // Bolt 4.x and earlier: [reserved][range][major][minor]
            // Bolt 5.x and later: [reserved][range][minor][major] (SWAPPED!)

            // Try decoding as Bolt 5.x first (swapped bytes)
            let bolt5_major = client_version & 0xFF;
            let bolt5_minor = (client_version >> 8) & 0xFF;
            let range = (client_version >> 16) & 0xFF;

            // Try decoding as Bolt 4.x (original format)
            let bolt4_minor = client_version & 0xFF;
            let bolt4_major = (client_version >> 8) & 0xFF;

            // Heuristic: If bolt5_major is 5-8 and bolt5_minor is reasonable (0-8),
            // interpret as Bolt 5.x. Otherwise, use Bolt 4.x format.
            let (client_major, client_minor) = if (5..=8).contains(&bolt5_major) && bolt5_minor <= 8
            {
                log::debug!(
                    "  Checking client version 0x{:08X}: Bolt 5.x format → major={}, minor={}, range={}",
                    client_version,
                    bolt5_major,
                    bolt5_minor,
                    range
                );
                (bolt5_major, bolt5_minor)
            } else {
                log::debug!(
                    "  Checking client version 0x{:08X}: Bolt 4.x format → major={}, minor={}, range={}",
                    client_version,
                    bolt4_major,
                    bolt4_minor,
                    range
                );
                (bolt4_major, bolt4_minor)
            };

            // Check if any of our supported versions match
            for &server_version in SUPPORTED_VERSIONS {
                // Our server versions use Bolt 4.x format: [00][00][major][minor]
                let server_minor = server_version & 0xFF;
                let server_major = (server_version >> 8) & 0xFF;

                // Same major version?
                if client_major == server_major {
                    // Check if server minor is within client's range
                    // Client wants: minor down to (minor - range)
                    // E.g., client 5.8 with range 8 = accepts 5.8 down to 5.0
                    if server_minor <= client_minor
                        && server_minor >= client_minor.saturating_sub(range)
                    {
                        log::info!(
                            "✅ Negotiation match: Client wants {}.{} (±{}), Server has {}.{} → Negotiated {}",
                            client_major,
                            client_minor,
                            range,
                            server_major,
                            server_minor,
                            version_to_string(server_version)
                        );
                        return Some(server_version);
                    }
                }

                // Also support exact match for backward compatibility
                if client_version == server_version {
                    log::info!(
                        "✅ Exact match: {} → {}",
                        version_to_string(client_version),
                        version_to_string(server_version)
                    );
                    return Some(server_version);
                }
            }
            log::debug!(
                "  ❌ No match found for client version {}.{}",
                client_major,
                client_minor
            );
        }
        log::warn!("❌ Negotiation failed: No compatible version found");
        None
    }

    /// Format version as string for logging
    pub fn version_to_string(version: u32) -> String {
        let major = (version >> 8) & 0xFF;
        let minor = version & 0xFF;
        format!("{}.{}", major, minor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bolt_context_creation() {
        let context = BoltContext::new();
        assert_eq!(context.state, ConnectionState::Connected);
        assert!(context.version.is_none());
        assert!(context.user.is_none());
    }

    #[test]
    fn test_version_negotiation() {
        let client_versions = vec![BOLT_VERSION_4_4, BOLT_VERSION_4_3];
        let negotiated = utils::negotiate_version(&client_versions);
        assert_eq!(negotiated, Some(BOLT_VERSION_4_4));
    }

    #[test]
    fn test_version_string_formatting() {
        assert_eq!(utils::version_to_string(BOLT_VERSION_4_4), "4.4");
        assert_eq!(utils::version_to_string(BOLT_VERSION_4_3), "4.3");
    }

    #[test]
    fn test_bolt_server_creation() {
        use crate::executor::{ExecutorError, QueryExecutor};
        use async_trait::async_trait;
        use serde_json::Value;
        struct StubExec;
        #[async_trait]
        impl QueryExecutor for StubExec {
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
                _fmt: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                Ok(String::new())
            }
        }
        let config = BoltConfig::default();
        let executor: Arc<dyn QueryExecutor> = Arc::new(StubExec);
        let _server = BoltServer::new(
            config,
            executor,
            Arc::new(SecurityServices::env_default()),
            Arc::new(crate::server::schema_registry::SchemaRestoreProgress::new()),
        )
        .expect("RBAC-off server builds");
    }

    /// §3.5 provisioning: with RBAC on, each mapped principal's
    /// `bolt_password:<name>` secret is provisioned into the shared
    /// authenticator; a missing secret fails naming the principal.
    #[test]
    fn rbac_provisions_bolt_passwords_from_secret_provider() {
        use crate::server::security::{SecretProvider, SecretString, StaticRolePolicy};
        use std::collections::HashMap as StdHashMap;

        struct StubSecrets(StdHashMap<String, String>);
        impl SecretProvider for StubSecrets {
            fn get(&self, name: &str) -> Result<SecretString, SecurityError> {
                self.0
                    .get(name)
                    .cloned()
                    .map(SecretString::new)
                    .ok_or_else(|| SecurityError::SecretNotFound {
                        name: name.to_string(),
                    })
            }
        }

        fn rbac_services(secrets: StdHashMap<String, String>) -> SecurityServices {
            let mut services = SecurityServices::env_default();
            services.authz = Some(Arc::new(
                StaticRolePolicy::parse("alice=admin,carol=read").unwrap(),
            ));
            services.secrets = Arc::new(StubSecrets(secrets));
            services
        }

        let config = BoltConfig {
            enable_auth: false,
            default_user: Some("neo4j".to_string()),
            ..BoltConfig::default()
        };
        // Missing carol secret: startup error naming carol, never a value.
        let partial = rbac_services(StdHashMap::from([(
            "bolt_password:alice".to_string(),
            "alice-pw-value".to_string(),
        )]));
        let err =
            build_bolt_authenticator(&config, &partial).expect_err("missing secret must fail");
        let text = err.to_string();
        assert!(text.contains("carol"), "{text}");
        assert!(!text.contains("alice-pw-value"), "{text}");

        // Complete: provisioned users authenticate; unknown/wrong do not.
        let full = rbac_services(StdHashMap::from([
            ("bolt_password:alice".to_string(), "alice-pw".to_string()),
            ("bolt_password:carol".to_string(), "carol-pw".to_string()),
        ]));
        let authenticator =
            build_bolt_authenticator(&config, &full).expect("provisioning succeeds");
        assert!(authenticator.enabled, "RBAC forces auth on");
        assert_eq!(
            authenticator.default_user, None,
            "RBAC forces no default user"
        );
        let ok = authenticator.authenticate(&auth::AuthToken::basic(
            "carol".to_string(),
            "carol-pw".to_string(),
        ));
        assert!(ok.is_ok(), "{ok:?}");
        assert!(authenticator
            .authenticate(&auth::AuthToken::basic(
                "carol".to_string(),
                "wrong".to_string()
            ))
            .is_err());
        assert!(authenticator
            .authenticate(&auth::AuthToken::basic(
                "mallory".to_string(),
                "carol-pw".to_string()
            ))
            .is_err());
        // The dev-seeded users do not exist under RBAC provisioning.
        assert!(authenticator
            .authenticate(&auth::AuthToken::basic(
                "neo4j".to_string(),
                "password".to_string()
            ))
            .is_err());
    }

    #[test]
    fn test_context_state_transitions() {
        let mut context = BoltContext::new();

        // Test version negotiation
        context.set_version(BOLT_VERSION_4_4);
        assert_eq!(context.state, ConnectionState::Negotiated(BOLT_VERSION_4_4));
        assert_eq!(context.version, Some(BOLT_VERSION_4_4));

        // Test authentication
        context.set_user("test_user".to_string());
        assert_eq!(context.state, ConnectionState::Ready);
        assert_eq!(context.user, Some("test_user".to_string()));
        assert!(context.is_ready());
    }
}
