//! TLS config surface (#1560, SERVER_SECURITY §1.1): the `from_cli` parse
//! row lives here rather than in `src/config.rs`'s unit tests because
//! constructing a `CliConfig` there would add a dialect-axis token to a
//! ratcheted file (tests/rust/ratchet). Same env-only knobs, same asserts.

use clickgraph::config::{CliConfig, SecretsProviderKind, ServerConfig};
use serial_test::serial;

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
    // SAFETY: the test below is `#[serial]`.
    unsafe {
        for var in TLS_ENV_VARS {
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
fn tls_env_parses_in_from_cli_and_from_env() {
    clear_tls_env();
    // SAFETY: still inside the serialized test; cleared at the end.
    unsafe {
        std::env::set_var("CLICKGRAPH_TLS_ENABLED", "true");
        std::env::set_var("CLICKGRAPH_TLS_CERT_FILE", "/tmp/cert.pem");
        std::env::set_var("CLICKGRAPH_TLS_KEY_SECRET", "prod-tls-key");
        std::env::set_var("CLICKGRAPH_TLS_CLIENT_CA_FILE", "/tmp/ca.pem");
        std::env::set_var("CLICKGRAPH_SECRETS_PROVIDER", "env");
        std::env::set_var("CLICKGRAPH_SECRETS_DIR", "/tmp/cg-secrets");
    }
    let from_env = ServerConfig::from_env().expect("from_env parses TLS");
    let from_cli = ServerConfig::from_cli(test_cli_config()).expect("from_cli parses TLS");
    for cfg in [&from_env, &from_cli] {
        assert!(cfg.tls_enabled);
        assert_eq!(cfg.tls_cert_file.as_deref(), Some("/tmp/cert.pem"));
        assert_eq!(cfg.tls_key_file, None);
        assert_eq!(cfg.tls_cert_secret, None);
        assert_eq!(cfg.tls_key_secret.as_deref(), Some("prod-tls-key"));
        assert_eq!(cfg.tls_client_ca_file.as_deref(), Some("/tmp/ca.pem"));
        assert_eq!(cfg.secrets_provider, SecretsProviderKind::Env);
        assert_eq!(cfg.secrets_dir.as_deref(), Some("/tmp/cg-secrets"));
    }
    // merge() carries the TLS surface.
    let mut merged = ServerConfig::default();
    merged.merge(from_env.clone());
    assert!(merged.tls_enabled);
    assert_eq!(merged.tls_cert_file.as_deref(), Some("/tmp/cert.pem"));
    assert_eq!(merged.tls_key_secret.as_deref(), Some("prod-tls-key"));
    assert_eq!(merged.tls_client_ca_file.as_deref(), Some("/tmp/ca.pem"));
    assert_eq!(merged.secrets_provider, SecretsProviderKind::Env);
    assert_eq!(merged.secrets_dir.as_deref(), Some("/tmp/cg-secrets"));
    // Strict provider parse: a typo fails rather than guessing.
    // SAFETY: still inside the serialized test.
    unsafe { std::env::set_var("CLICKGRAPH_SECRETS_PROVIDER", "vault") };
    assert!(ServerConfig::from_env().is_err());
    clear_tls_env();
}
