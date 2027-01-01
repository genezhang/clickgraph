//! Procedure execution module for Neo4j-compatible schema metadata procedures.
//!
//! This module provides execution infrastructure for standalone CALL procedures
//! that bypass the query planner and return metadata about the graph schema.
//!
//! Supported procedures:
//! - `db.labels()` - Returns all node labels in the current schema
//! - `db.relationshipTypes()` - Returns all relationship types in the current schema
//! - `dbms.components()` - Returns ClickGraph version and edition information
//! - `db.propertyKeys()` - Returns all unique property keys across nodes and relationships
//! - `db.schema.nodeTypeProperties()` - Returns property metadata for each node type
//! - `db.schema.relTypeProperties()` - Returns property metadata for each relationship type
//! - `apoc.meta.schema()` - Returns APOC-format schema metadata for MCP server compatibility
//!
//! # Architecture
//!
//! Procedures are executed directly without SQL generation:
//! 1. Parser recognizes CALL statement → StandaloneProcedureCall AST
//! 2. Handler routes to procedures::executor (BYPASSES query planner)
//! 3. Executor looks up procedure in registry
//! 4. Procedure executes against GraphSchema
//! 5. Results formatted as Bolt/JSON records
//!
//! # Schema Selection
//!
//! Procedures operate on a single logical schema.
//! The schema is selected by the HTTP request's `schema_name` parameter,
//! falling back to the `"default"` schema when the parameter is omitted.
//!
//! Note: Schema selection via `USE` clauses in CALL statements or via Bolt
//! connection database parameters is not currently supported; all procedure
//! calls are evaluated against the HTTP-selected (or default) schema.

use crate::graph_catalog::filter_parser::SchemaFilter;

pub mod apoc_export;
pub mod apoc_meta_schema;
pub mod browser_compat;
pub mod db_labels;
pub mod db_property_keys;
pub mod db_relationship_types;
pub mod db_schema_node_type_properties;
pub mod db_schema_rel_type_properties;
pub mod dbms_components;
pub mod dbms_stubs;
pub mod executor;
pub mod fulltext_search;
pub mod return_evaluator;
pub mod search_args;
pub mod show_databases;
pub mod vector_search;

// Re-export key functions for easier access
pub use executor::{
    execute_procedure_query, execute_procedure_union, execute_procedure_union_with_return,
    extract_procedure_names_from_union, is_procedure_only_query, is_procedure_only_statement,
    is_procedure_union_query,
};
pub use return_evaluator::apply_return_clause;

/// The alias of the searched table, where its rows are filtered.
const NODE: &str = "__cg_node";

/// What an index search reads: the `FROM` of its table, and the condition for
/// the rows that are nodes of the index's label, which goes before the
/// `LIMIT` so that no other row takes a place in the result.
fn searched_rows(
    table: &str,
    filter: Option<&SchemaFilter>,
) -> Result<(String, Option<String>), String> {
    Ok(match filter {
        None => (table.to_string(), None),
        Some(f) => (
            format!("{table} AS {NODE}"),
            Some(format!("({})", f.to_sql(NODE)?)),
        ),
    })
}

/// A procedure answered by its own SQL, built from the call's arguments
/// (vector / fulltext search, export), not by the registry.
pub fn is_sql_procedure(name: &str) -> bool {
    apoc_export::is_export_procedure(name) || is_search_procedure(name)
}

/// The index search procedures (#1678 rework): standalone they keep
/// their handler-built SQL; inside a query the binder desugars them
/// (`bound_plan::binder`), so handlers only intercept the standalone
/// shape.
pub fn is_search_procedure(name: &str) -> bool {
    vector_search::is_vector_search_procedure(name)
        || fulltext_search::is_fulltext_search_procedure(name)
}

use crate::graph_catalog::graph_schema::GraphSchema;
use std::collections::HashMap;
use std::sync::Arc;

/// Result type for procedure execution
pub type ProcedureResult = Result<Vec<HashMap<String, serde_json::Value>>, String>;

/// Function signature for procedure implementation
pub type ProcedureFn = Arc<dyn Fn(&GraphSchema) -> ProcedureResult + Send + Sync + 'static>;

/// Registry of available procedures
pub struct ProcedureRegistry {
    procedures: HashMap<String, ProcedureFn>,
}

impl ProcedureRegistry {
    /// Create a new procedure registry with all built-in procedures registered
    pub fn new() -> Self {
        let mut registry = Self {
            procedures: HashMap::new(),
        };

        // Register built-in procedures
        registry.register("db.labels", Arc::new(db_labels::execute));
        registry.register(
            "db.relationshipTypes",
            Arc::new(db_relationship_types::execute),
        );
        registry.register("dbms.components", Arc::new(dbms_components::execute));
        registry.register("db.propertyKeys", Arc::new(db_property_keys::execute));
        registry.register(
            "db.schema.nodeTypeProperties",
            Arc::new(db_schema_node_type_properties::execute),
        );
        registry.register(
            "db.schema.relTypeProperties",
            Arc::new(db_schema_rel_type_properties::execute),
        );

        // Register APOC procedures for MCP server compatibility
        registry.register("apoc.meta.schema", Arc::new(apoc_meta_schema::execute));
        registry.register("apoc.meta.stats", Arc::new(browser_compat::apoc_meta_stats));

        // Neo4j Browser sidebar/connect probes — return valid (possibly empty)
        // results instead of an Unknown-procedure FAILURE, which otherwise
        // cascades into a blank sidebar and uncaptioned graph rendering.
        registry.register(
            "db.schema.visualization",
            Arc::new(browser_compat::db_schema_visualization),
        );
        registry.register("db.indexes", Arc::new(browser_compat::db_indexes));
        registry.register(
            "dbms.licenseAgreementDetails",
            Arc::new(browser_compat::dbms_license_agreement_details),
        );

        // Register dbms.* stubs for Neo4j Browser compatibility
        registry.register("dbms.clientConfig", Arc::new(dbms_stubs::client_config));
        registry.register(
            "dbms.security.showCurrentUser",
            Arc::new(dbms_stubs::show_current_user),
        );
        // The classic ("old") Neo4j Browser polls the pre-namespace name on
        // connect; without it the classic Browser's sidebar never loads.
        registry.register(
            "dbms.showCurrentUser",
            Arc::new(dbms_stubs::show_current_user),
        );
        registry.register("dbms.procedures", Arc::new(dbms_stubs::list_procedures));
        // cypher-shell calls it on connect (#1476).
        registry.register("db.ping", Arc::new(dbms_stubs::ping));
        registry.register("dbms.functions", Arc::new(dbms_stubs::list_functions));
        registry.register("dbms.info", Arc::new(dbms_stubs::info));

        registry
    }

    /// Register a procedure with the given name
    pub fn register(&mut self, name: &str, func: ProcedureFn) {
        self.procedures.insert(name.to_string(), func);
    }

    /// Look up a procedure by name
    pub fn get(&self, name: &str) -> Option<&ProcedureFn> {
        self.procedures.get(name)
    }

    /// Check if a procedure exists
    pub fn contains(&self, name: &str) -> bool {
        self.procedures.contains_key(name)
    }

    /// Get all registered procedure names
    pub fn names(&self) -> Vec<&str> {
        self.procedures.keys().map(|s| s.as_str()).collect()
    }
}

impl Default for ProcedureRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_registry_creation() {
        let registry = ProcedureRegistry::new();
        // 18 procedures (6 core + 2 apoc + 6 dbms stubs + db.ping + 3 Browser-compat probes)
        assert_eq!(registry.names().len(), 18);

        // Verify all expected procedures are registered
        assert!(registry.contains("db.labels"));
        assert!(registry.contains("db.relationshipTypes"));
        assert!(registry.contains("dbms.components"));
        assert!(registry.contains("db.propertyKeys"));
        assert!(registry.contains("db.schema.nodeTypeProperties"));
        assert!(registry.contains("db.schema.relTypeProperties"));
        assert!(registry.contains("dbms.clientConfig"));
        assert!(registry.contains("dbms.security.showCurrentUser"));
        assert!(registry.contains("dbms.showCurrentUser"));
        assert!(registry.contains("dbms.procedures"));
        assert!(registry.contains("dbms.functions"));
        assert!(registry.contains("dbms.info"));
        assert!(registry.contains("apoc.meta.schema"));
        assert!(registry.contains("apoc.meta.stats"));
        assert!(registry.contains("db.schema.visualization"));
        assert!(registry.contains("db.indexes"));
        assert!(registry.contains("dbms.licenseAgreementDetails"));
        assert!(registry.contains("db.ping"));
    }

    /// #1476: as Neo4j's, one row `success: true` (cypher-shell's connect).
    #[test]
    fn db_ping_answers_success() {
        let registry = ProcedureRegistry::new();
        let Some(ping) = registry.get("db.ping") else {
            panic!("db.ping is registered");
        };
        let rows = ping(&GraphSchema::build(
            1,
            "db".to_string(),
            HashMap::new(),
            HashMap::new(),
        ))
        .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("success"), Some(&serde_json::json!(true)));
    }

    #[test]
    fn test_registry_register_and_lookup() {
        let mut registry = ProcedureRegistry::new();

        // Should already have 18 built-in procedures
        assert_eq!(registry.names().len(), 18);

        // Register a dummy procedure
        let dummy_proc: ProcedureFn = Arc::new(|_schema| {
            Ok(vec![HashMap::from([(
                "result".to_string(),
                serde_json::json!("test"),
            )])])
        });

        registry.register("test.procedure", dummy_proc);

        assert!(registry.contains("test.procedure"));
        assert!(registry.get("test.procedure").is_some());
        assert_eq!(registry.names().len(), 19); // 18 built-in + 1 test
    }

    #[test]
    fn test_registry_lookup_missing() {
        let registry = ProcedureRegistry::new();
        assert!(!registry.contains("missing.procedure"));
        assert!(registry.get("missing.procedure").is_none());
    }
}
