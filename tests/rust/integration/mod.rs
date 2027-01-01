//! Integration tests - Tests that require ClickHouse or other external dependencies
//!
//! These tests verify that components work together correctly with real dependencies.

mod aggregate_order_live_tests;
mod audit_config_tests;
/// Serializes the live tests that seed the shared `ldbc` database
/// (subgraphNodes, procedure CALL): cargo runs tests in parallel, and
/// two DROP/CREATE rounds on the same tables would race.
pub static LDBC_LIVE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Likewise for the live tests that seed the standard schema's tables in
/// `test_integration` (CALL subqueries, union shortest path).
pub static STANDARD_LIVE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

mod binder_corpus;
mod bolt_statement_front_end_tests;
mod bool_number_list_live_tests;
mod boot_replay_background_tests;
mod call_subquery_live_tests;
mod capabilities_endpoint_tests;
mod clause_list_parity;
mod collect_grouped_node_live_tests;
mod collect_per_row_live_tests;
mod corpus_sweep;
mod coupled_array_end_live_tests;
#[cfg(feature = "databricks")]
mod databricks_introspect_tests;
mod deseeded_walk_live_tests;
mod distinct_key_live_tests;
mod distinct_limit_by_live_tests;
mod duration_iso_live_tests;
mod edge_constraint_live_tests;
mod flat_walk_live_tests;
mod id_number_endpoint_tests;
mod index_search_live_tests;
mod list_null_equality_live_tests;
mod metrics_endpoint_tests;
mod negated_float_live_tests;
mod node_list_live_tests;
mod operand_class_live_tests;
mod order_key_live_tests;
mod plain_union_live_tests;
mod procedure_call_live_tests;
mod rbac_endpoint_tests;
mod reduce_accumulator_live_tests;
mod schema_bundle_access_tests;
mod schema_registry_tests;
mod search_in_query_live_tests;
mod secrets_provider_tests;
mod shortest_union_live_tests;
mod sql_generation_handler_comment_tests;
mod subgraph_nodes_live_tests;
mod subscript_map_key_live_tests;
mod temporal_constructors_live_tests;
#[cfg(feature = "tls")]
mod tls_config_tests;
mod translate_seam_endpoint_tests;
mod unwind_facets_live_tests;
mod variant_null_unwind_live_tests;
mod walk_key_fold_live_tests;
mod with_cte_column_refs;
