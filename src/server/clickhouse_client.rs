use std::env;

use clickhouse::Client;

use crate::server::security::{EnvSecretProvider, SecretProvider};

fn read_env_var(key: &str) -> Option<String> {
    env::var(key).ok()
}

/// Today's env-only client probe: URL/user/database read directly, the
/// password resolves through the env secret provider (§4.1 legacy
/// mapping). An unset `CLICKHOUSE_PASSWORD` yields `None`, exactly as
/// before the provider existed.
pub fn try_get_client() -> Option<Client> {
    try_get_client_with_provider(&EnvSecretProvider)
}

/// Like [`try_get_client`] but the `clickhouse_password` secret resolves
/// through `secrets` (the provider selected in config, §4.2). Any
/// provider error yields `None` here — the pool build that follows is
/// the loud startup gate (a missing file-provider secret fails there
/// naming the logical secret, never silently falling back to env).
pub fn try_get_client_with_provider(secrets: &dyn SecretProvider) -> Option<Client> {
    let url = read_env_var("CLICKHOUSE_URL")?;
    let user = read_env_var("CLICKHOUSE_USER")?;
    let password = secrets
        .get("clickhouse_password")
        .ok()?
        .as_str()
        .to_string();
    // Database is optional - defaults to "default". All queries use fully-qualified table names anyway.
    let database = read_env_var("CLICKHOUSE_DATABASE").unwrap_or_else(|| "default".to_string());

    log::info!(
        "✓ Connecting to ClickHouse at {} as user {} with password {} (database: {})",
        url,
        user,
        if password.is_empty() {
            "[EMPTY]"
        } else {
            "[SET]"
        },
        database
    );
    let mut client = Client::default()
        .with_url(url)
        .with_user(user)
        .with_password(password)
        .with_database(database);
    // Result-correctness settings (join_use_nulls, ...): shared list.
    for (name, value) in crate::sql_generator::session_settings() {
        client = client.with_option(name, value);
    }
    Some(
        client
            .with_option("allow_experimental_json_type", "1")
            .with_option("input_format_binary_read_json_as_string", "1")
            .with_option("output_format_binary_write_json_as_string", "1")
            // Query safety limits to prevent hanging/OOM on large result sets
            .with_option("max_execution_time", "60") // 60 second query timeout
            .with_option("max_result_rows", "1000000") // Max 1M rows per query
            .with_option("max_result_bytes", "1073741824") // Max 1GB result size
            .with_option("result_overflow_mode", "throw") // Throw error instead of truncating
            // VLP queries with polymorphic schemas generate large SQL due to UNION ALL expansion.
            // The default 262144 bytes (256KB) is too small for multi-type VLP queries.
            .with_option("max_query_size", "10485760") // 10MB query size limit
            // Large VLP SQL also creates large ASTs; default 50000 is too small.
            .with_option("max_ast_elements", "1000000"), // 1M AST elements
    )
}

/// Get ClickHouse client with default configuration
/// Reserved for direct client access use cases
#[allow(dead_code)]
pub fn get_client() -> Client {
    try_get_client().expect("ClickHouse environment variables should be set")
}

/// Set ClickHouse role for RBAC enforcement via SET ROLE command
///
/// Requires:
/// - Database-managed user (not users.xml)
/// - Role must be granted to the user
///
/// Example usage:
/// ```sql
/// -- Setup (by admin):
/// CREATE ROLE admin_role;
/// CREATE ROLE viewer_role;
/// CREATE USER app_user IDENTIFIED WITH plaintext_password BY 'password';
/// GRANT admin_role TO app_user;
/// GRANT viewer_role TO app_user;
///
/// -- View definition:
/// CREATE VIEW secure_data AS
/// SELECT * FROM data
/// WHERE required_role IN (SELECT role_name FROM system.current_roles);
/// ```
#[allow(dead_code)]
pub async fn set_role(client: &Client, role: &str) -> Result<(), clickhouse::error::Error> {
    log::debug!("Setting ClickHouse role: {}", role);
    client.query(&format!("SET ROLE {}", role)).execute().await
}
