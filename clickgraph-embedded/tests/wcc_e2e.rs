//! End-to-end test for `gds.wcc.stream` (#1688) on native embedded chdb.
//!
//! The server-side live pins (`procedure_call_live_tests`) prove the
//! scratch-table WCC engine against a remote ClickHouse; this binary
//! proves the same host segment against chdb (DDL, `DESCRIBE`, typed
//! scratch tables, drop cleanup) — the #1708 PR's unproven embedded gap.
//!
//! **Execution seam (test-only adaptation).** Embedded `Connection::query`
//! has no host-segment route: its read path lowers straight to SQL, and
//! lowering refuses host segments (`Not supported: gds.wcc.stream (host
//! segment, #1688)`), while a standalone `gds.wcc.stream('<graph>')`
//! refuses as an unknown graph (projections are statement-scoped). The
//! servers route such statements through
//! `host_segment::execute_statement`; this test drives that same executor
//! over a `ChdbExecutor` — the executor `Database::new` wraps — with the
//! schema built through the same YAML config loader `Database::new`
//! uses. Routing GDS through `Connection::query` is a production feature
//! gap, pinned by the probe evidence in the task-53 report, not here.
//!
//! **UInt64 declaration choice.** The schema type system cannot declare
//! a `UInt64` node id for DDL (`integer` maps to `Int64`, and the
//! writable-table DDL ignores `column_types` for the id column), so the
//! tables are created by SQL with `UInt64` id columns and the schema
//! declares them via `column_types` (the discovered-type pattern the
//! live tests use) with no `property_types`.
//!
//! **Gating**: skipped unless `CLICKGRAPH_CHDB_TESTS=1`. Requires the
//! `embedded` feature. chdb allows one session per process, and this
//! test mutates the process environment (the scratch-database setting),
//! so it is a single sequential test in its own binary.

#![cfg(feature = "embedded")]

use std::collections::HashMap;
use std::sync::Arc;

use clickgraph::bound_plan::bind_statement;
use clickgraph::executor::chdb_embedded::ChdbExecutor;
use clickgraph::executor::host_segment::{execute_statement, segment_options};
use clickgraph::executor::QueryExecutor;
use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::open_cypher_parser::clause_list::parse_clause_statement;
use clickgraph::server::query_context::{set_current_schema, with_query_context, QueryContext};

const SCRATCH_DB: &str = "cg_scratch_e2e";
const BIG1: u64 = 18_446_744_073_709_551_001;
const BIG2: u64 = 18_446_744_073_709_551_002;

/// The dijkstra/live-pin registration shape: project in-statement, then
/// stream WCC by the literal graph name (the binder resolves it).
const WCC_CYPHER: &str = "CALL gds.graph.project.cypher('wccg', \
    'MATCH (p:Person) RETURN id(p) AS id', \
    'MATCH (x:Person)-[:KNOWS]->(y:Person) RETURN id(x) AS source, id(y) AS target') \
    YIELD graphName \
    CALL gds.wcc.stream('wccg') YIELD nodeId, componentId \
    RETURN nodeId AS nodeId, componentId AS componentId ORDER BY nodeId";

fn chdb_tests_enabled() -> bool {
    std::env::var("CLICKGRAPH_CHDB_TESTS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

#[test]
fn wcc_stream_on_chdb_exact_components_uint64_and_scratch_cleanup() {
    if !chdb_tests_enabled() {
        eprintln!("  [skipped] set CLICKGRAPH_CHDB_TESTS=1 to run wcc e2e test");
        return;
    }

    // One sequential test owns the environment (the scratch setting is
    // read from it per use when no server setting was installed).
    std::env::set_var("CLICKGRAPH_SCRATCH_DATABASE", SCRATCH_DB);

    let dir = tempfile::tempdir().expect("temp dir");
    let schema_yaml = r#"name: wcc_e2e
graph_schema:
  nodes:
    - label: Person
      database: default
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
      column_types: {person_id: UInt64}
  edges:
    - type: KNOWS
      database: default
      table: knows
      from_node: Person
      to_node: Person
      from_id: from_person_id
      to_id: to_person_id
      property_mappings: {}
      column_types: {from_person_id: UInt64, to_person_id: UInt64}
"#;
    let schema_path = dir.path().join("schema.yaml");
    std::fs::write(&schema_path, schema_yaml).expect("write schema.yaml");
    let schema = GraphSchemaConfig::from_yaml_str(schema_yaml)
        .expect("parse schema yaml")
        .to_graph_schema()
        .expect("build graph schema");

    let executor = ChdbExecutor::new(dir.path().join("session"), true).expect("open chdb session");
    executor
        .execute_blocking_ddl(
            "CREATE TABLE default.persons (person_id UInt64) \
             ENGINE = MergeTree ORDER BY person_id",
        )
        .expect("create persons");
    executor
        .execute_blocking_ddl(
            "CREATE TABLE default.knows (from_person_id UInt64, to_person_id UInt64) \
             ENGINE = MergeTree ORDER BY (from_person_id, to_person_id)",
        )
        .expect("create knows");

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    let (rows, scratch_leftovers, refused_without_setting) = runtime.block_on(async {
        // Seed by SQL: triangles 9001-9003 / 9004-9006 bridged by
        // 9003-9004, isolated 9007, and the >2^63 UInt64 pair.
        executor
            .execute_text(
                "INSERT INTO default.persons VALUES \
                 (9001),(9002),(9003),(9004),(9005),(9006),(9007),\
                 (18446744073709551001),(18446744073709551002)",
                "TabSeparated",
                None,
            )
            .await
            .expect("seed persons");
        executor
            .execute_text(
                "INSERT INTO default.knows VALUES \
                 (9001,9002),(9002,9003),(9001,9003),\
                 (9004,9005),(9005,9006),(9004,9006),(9003,9004),\
                 (18446744073709551001,18446744073709551002)",
                "TabSeparated",
                None,
            )
            .await
            .expect("seed knows");

        async fn run_wcc(
            schema: &clickgraph::graph_catalog::graph_schema::GraphSchema,
            executor: &ChdbExecutor,
        ) -> Result<Vec<serde_json::Value>, String> {
            let (_, stmt) =
                parse_clause_statement(WCC_CYPHER).map_err(|e| format!("parse: {e:?}"))?;
            let bound = bind_statement(&stmt, schema).map_err(|e| format!("bind: {e}"))?;
            let params: HashMap<String, serde_json::Value> = HashMap::new();
            // `segment_options` reads the scratch setting from the
            // environment at call time (no server setting installed).
            let options = segment_options(None, None, None);
            let result = with_query_context(QueryContext::new(None), async {
                set_current_schema(Arc::new(schema.clone()));
                execute_statement(&bound, schema, executor, &params, &options, None).await
            })
            .await?;
            Ok(result.rows)
        }

        let rows = run_wcc(&schema, &executor)
            .await
            .expect("gds.wcc.stream on chdb");

        // Scratch cleanup: the engine drops its labels_ tables before
        // returning; nothing may remain in the scratch database.
        let scratch_leftovers = executor
            .execute_json(
                "SELECT name FROM system.tables \
                 WHERE database = 'cg_scratch_e2e' AND name LIKE 'labels_%'",
                None,
            )
            .await
            .expect("list scratch tables");

        // Setting-off refusal: without CLICKGRAPH_SCRATCH_DATABASE the
        // statement refuses by name before any scratch DDL.
        std::env::remove_var("CLICKGRAPH_SCRATCH_DATABASE");
        let refused = run_wcc(&schema, &executor)
            .await
            .expect_err("wcc without the scratch setting must refuse");
        std::env::set_var("CLICKGRAPH_SCRATCH_DATABASE", SCRATCH_DB);

        (rows, scratch_leftovers, refused)
    });
    std::env::remove_var("CLICKGRAPH_SCRATCH_DATABASE");

    // Exact components: 9001..9006 -> 9001 (bridge joins the triangles),
    // 9007 -> 9007, big pair -> BIG1.
    let pairs: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| {
            (
                r["nodeId"].as_u64().expect("nodeId is an exact integer"),
                r["componentId"]
                    .as_u64()
                    .expect("componentId is an exact integer"),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        [
            (9001, 9001),
            (9002, 9001),
            (9003, 9001),
            (9004, 9001),
            (9005, 9001),
            (9006, 9001),
            (9007, 9007),
            (BIG1, BIG1),
            (BIG2, BIG1),
        ],
        "wcc rows: {rows:?}"
    );
    // The >2^63 ids are exact UInt64 end to end — never float, never a
    // wrapped negative.
    for (node, component) in [(BIG1, BIG1), (BIG2, BIG1)] {
        let row = rows
            .iter()
            .find(|r| r["nodeId"].as_u64() == Some(node))
            .unwrap_or_else(|| panic!("row for {node}"));
        assert!(
            row["nodeId"].is_u64(),
            "nodeId {node} not u64: {}",
            row["nodeId"]
        );
        assert_eq!(row["nodeId"].to_string(), node.to_string());
        assert!(
            row["componentId"].is_u64(),
            "componentId not u64: {}",
            row["componentId"]
        );
        assert_eq!(row["componentId"].as_u64(), Some(component));
        assert_eq!(
            row["componentId"].to_string(),
            component.to_string(),
            "componentId must spell the exact integer"
        );
    }

    assert!(
        scratch_leftovers.is_empty(),
        "scratch labels_ tables left behind: {scratch_leftovers:?}"
    );
    assert!(
        refused_without_setting.contains("CLICKGRAPH_SCRATCH_DATABASE"),
        "setting-off refusal must name the setting: {refused_without_setting}"
    );
}
