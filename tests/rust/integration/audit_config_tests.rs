//! Audit config surface (#1561, SERVER_SECURITY §2.1): same env-only
//! pattern as `tls_config_tests.rs`.

use clickgraph::config::{CliConfig, ServerConfig};
use serial_test::serial;

const AUDIT_ENV_VARS: &[&str] = &[
    "CLICKGRAPH_AUDIT_ENABLED",
    "CLICKGRAPH_AUDIT_FILE",
    "CLICKGRAPH_AUDIT_INCLUDE_QUERY",
];

fn clear_audit_env() {
    // SAFETY: the test below is `#[serial]`.
    unsafe {
        for var in AUDIT_ENV_VARS {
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
fn audit_env_parses_in_from_cli_and_from_env() {
    clear_audit_env();
    let from_env = ServerConfig::from_env().expect("defaults parse");
    for cfg in [&from_env, &ServerConfig::default()] {
        assert!(!cfg.audit_enabled);
        assert_eq!(cfg.audit_file, None);
        assert!(!cfg.audit_include_query);
    }
    // SAFETY: still inside the serialized test; cleared at the end.
    unsafe {
        std::env::set_var("CLICKGRAPH_AUDIT_ENABLED", "true");
        std::env::set_var("CLICKGRAPH_AUDIT_FILE", "/tmp/audit.jsonl");
        std::env::set_var("CLICKGRAPH_AUDIT_INCLUDE_QUERY", "1");
    }
    let from_env = ServerConfig::from_env().expect("from_env parses audit");
    let from_cli = ServerConfig::from_cli(test_cli_config()).expect("from_cli parses audit");
    for cfg in [&from_env, &from_cli] {
        assert!(cfg.audit_enabled);
        assert_eq!(cfg.audit_file.as_deref(), Some("/tmp/audit.jsonl"));
        assert!(cfg.audit_include_query);
    }
    let mut merged = ServerConfig::default();
    merged.merge(from_env.clone());
    assert!(merged.audit_enabled);
    assert_eq!(merged.audit_file.as_deref(), Some("/tmp/audit.jsonl"));
    assert!(merged.audit_include_query);
    clear_audit_env();
}
