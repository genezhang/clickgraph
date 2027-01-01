//! Backend-agnostic SQL execution layer.
//!
//! The `QueryExecutor` trait abstracts over different SQL execution backends:
//! - [`remote::RemoteClickHouseExecutor`] — wraps the existing `RoleConnectionPool`
//!   for remote ClickHouse server connections.
//! - `chdb_embedded::ChdbExecutor` — in-process chdb for embedded deployments
//!   (requires the `embedded` feature).
//! - `databricks_sql::DatabricksSqlExecutor` — Databricks SQL Warehouse
//!   Statement Execution API client (requires the `databricks` feature).

use async_trait::async_trait;
use serde_json::Value;

pub mod errors;
pub mod host_segment;
pub mod remote;
pub use errors::ExecutorError;

#[cfg(feature = "embedded")]
pub mod chdb_embedded;
#[cfg(feature = "embedded")]
pub mod data_loader;
pub mod property_types;
pub mod source_resolver;

#[cfg(feature = "databricks")]
pub mod databricks_sql;
#[cfg(feature = "databricks")]
mod text_format;

/// Backend-agnostic SQL execution interface.
///
/// Implemented by different backends (remote ClickHouse, embedded chdb, etc.).
/// All query-processing code in `handlers.rs` and `bolt_protocol/` should use
/// this trait rather than calling `clickhouse::Client` directly.
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    /// Execute SQL and return parsed JSON rows (one `Value` per result row).
    ///
    /// Uses `JSONEachRow` output format internally.
    /// `role` is an optional RBAC role; ignored by backends that don't support it.
    async fn execute_json(
        &self,
        sql: &str,
        role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError>;

    /// [`Self::execute_json`] with per-statement settings applied to
    /// this one statement only (e.g. a raised `max_query_size` for a
    /// large spliced fan-in payload — a trailing SQL `SETTINGS` clause
    /// reaches it too late, as the parser enforces the limit while
    /// scanning). Backends that cannot apply settings per statement
    /// ignore them (the default).
    async fn execute_json_with_settings(
        &self,
        sql: &str,
        role: Option<&str>,
        settings: &[(String, String)],
    ) -> Result<Vec<Value>, ExecutorError> {
        let _ = settings;
        self.execute_json(sql, role).await
    }

    /// Execute SQL and return output as a plain-text string.
    ///
    /// `format` is the ClickHouse output format name, e.g. `"Pretty"`, `"CSV"`,
    /// `"CSVWithNames"`, `"PrettyCompact"`.
    async fn execute_text(
        &self,
        sql: &str,
        format: &str,
        role: Option<&str>,
    ) -> Result<String, ExecutorError>;

    /// Whether a readiness probe may send this backend a `SELECT 1` every few
    /// seconds. Backends where that costs money or waits behind a running
    /// query say no.
    fn can_ping(&self) -> bool {
        true
    }

    /// Downcast hook for callers that need a backend's concrete capabilities
    /// beyond this trait — currently only the Databricks executor, whose
    /// concrete type schema introspection (`DatabricksProbe`) drives directly.
    /// Returns `None` by default; backends opt in by overriding it.
    fn as_any(&self) -> Option<&(dyn std::any::Any + 'static)> {
        None
    }
}
