//! End-to-end test for GDS host segments (`gds.wcc.stream`,
//! `gds.shortestPath.dijkstra.stream`) through the public embedded API:
//! `Database::new` + `Connection::query` (#1688).
//!
//! The server-side live pins (`procedure_call_live_tests`) prove the
//! scratch-table WCC engine and dijkstra against a remote ClickHouse;
//! this binary proves the same host segments against chdb (DDL,
//! `DESCRIBE`, typed scratch tables, drop cleanup) *and* that embedded
//! `Connection::query` routes them (bind → `contains_host_segment` →
//! `host_segment::execute_statement` over the database's own executor),
//! instead of refusing at lowering as it did before that routing.
//!
//! Registration is statement-scoped, the dijkstra/live-pin way:
//! in-statement `CALL gds.graph.project.cypher('wccg', …) YIELD graphName
//! CALL gds.wcc.stream('wccg') …` — no cross-statement graph registry.
//!
//! **UInt64 declaration choice.** The schema type system cannot declare
//! a `UInt64` node id for DDL (`integer` maps to `Int64`, and the
//! writable-table DDL ignores `column_types` for the id column), so
//! `Database::new`'s loader creates `persons`/`knows` with `String` id
//! key columns and this test drops and recreates the still-empty
//! tables with `UInt64` id columns before seeding by SQL
//! (`ALTER … MODIFY` of an ORDER BY key column is forbidden). The
//! schema declares the ids via
//! `column_types` (the discovered-type pattern the live tests use)
//! with no `property_types`.
//!
//! **Gating**: skipped unless `CLICKGRAPH_CHDB_TESTS=1`. Requires the
//! `embedded` feature. chdb allows one session per process, and this
//! test mutates the process environment (the scratch-database setting),
//! so it is a single sequential test in its own binary.

#![cfg(feature = "embedded")]

use clickgraph_embedded::{Connection, Database, SystemConfig, Value};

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

/// Same registration shape for dijkstra (proves the routing is general,
/// not WCC-special-cased): one source/target pair, unit weights.
/// Shortest 9001 → 9006 is 9001-9003-9004-9006, cost 3.
const DIJKSTRA_CYPHER: &str = "CALL gds.graph.project.cypher('dijg', \
    'MATCH (p:Person) RETURN id(p) AS id', \
    'MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN id(a) AS source, id(b) AS target, 1.0 AS weight') \
    YIELD graphName \
    MATCH (s:Person {person_id: 9001}), (t:Person {person_id: 9006}) \
    CALL gds.shortestPath.dijkstra.stream('dijg', \
        {sourceNode: s, targetNode: t, relationshipWeightProperty: 'weight'}) \
    YIELD index, sourceNode, targetNode, totalCost, nodeIds, costs, path \
    RETURN nodeIds AS nodeIds, totalCost AS totalCost";

fn chdb_tests_enabled() -> bool {
    std::env::var("CLICKGRAPH_CHDB_TESTS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// The exact non-negative integer a cell holds, whatever signedness the
/// conversion gave it: small ids read back `Int64`, ids above `i64::MAX`
/// must read back `UInt64` (asserted separately where it matters).
fn exact_u64(v: &Value) -> u64 {
    match v {
        Value::Int64(i) => u64::try_from(*i).expect("id is a non-negative integer"),
        Value::UInt64(u) => *u,
        other => panic!("expected an exact integer id, got {other:?}"),
    }
}

#[test]
fn gds_host_segments_through_connection_query_exact_rows_and_scratch_cleanup() {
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

    let db = Database::new(&schema_path, SystemConfig::default()).expect("open chdb database");
    let conn = Connection::new(&db).expect("connection");

    // The loader creates the tables with String id key columns (schema
    // DDL ignores `column_types` for ids, and ClickHouse forbids
    // `ALTER … MODIFY` of an ORDER BY key column), so recreate the
    // still-empty tables with UInt64 ids — the task-53 fixture shape —
    // so the > 2^63 fixture ids are stored exactly. These tables hold
    // only the id columns the schema declares.
    conn.execute_sql("DROP TABLE default.persons")
        .expect("drop persons");
    conn.execute_sql("DROP TABLE default.knows")
        .expect("drop knows");
    conn.execute_sql(
        "CREATE TABLE default.persons (person_id UInt64) \
         ENGINE = MergeTree ORDER BY person_id",
    )
    .expect("recreate persons UInt64");
    conn.execute_sql(
        "CREATE TABLE default.knows (from_person_id UInt64, to_person_id UInt64) \
         ENGINE = MergeTree ORDER BY (from_person_id, to_person_id)",
    )
    .expect("recreate knows UInt64");

    // Seed by SQL: triangles 9001-9003 / 9004-9006 bridged by 9003-9004,
    // isolated 9007, and the >2^63 UInt64 pair.
    conn.execute_sql(
        "INSERT INTO default.persons VALUES \
         (9001),(9002),(9003),(9004),(9005),(9006),(9007),\
         (18446744073709551001),(18446744073709551002)",
    )
    .expect("seed persons");
    conn.execute_sql(
        "INSERT INTO default.knows VALUES \
         (9001,9002),(9002,9003),(9001,9003),\
         (9004,9005),(9005,9006),(9004,9006),(9003,9004),\
         (18446744073709551001,18446744073709551002)",
    )
    .expect("seed knows");

    // --- WCC through the public API -----------------------------------
    let wcc_result = conn
        .query(WCC_CYPHER)
        .expect("gds.wcc.stream via Connection::query");
    assert_eq!(
        wcc_result.get_column_names(),
        &["nodeId".to_string(), "componentId".to_string()],
        "wcc column names"
    );
    let wcc_rows: Vec<_> = wcc_result.collect();

    // Exact components: 9001..9006 -> 9001 (bridge joins the triangles),
    // 9007 -> 9007, big pair -> BIG1.
    let pairs: Vec<(u64, u64)> = wcc_rows
        .iter()
        .map(|r| {
            (
                exact_u64(r.get("nodeId").expect("nodeId column")),
                exact_u64(r.get("componentId").expect("componentId column")),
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
        "wcc rows: {wcc_rows:?}"
    );
    // The >2^63 ids are exact UInt64 end to end — never float, never a
    // wrapped negative, and they spell their exact digits.
    for (node, component) in [(BIG1, BIG1), (BIG2, BIG1)] {
        let row = wcc_rows
            .iter()
            .find(|r| r.get("nodeId").map(exact_u64) == Some(node))
            .unwrap_or_else(|| panic!("row for {node}"));
        let node_id = row.get("nodeId").expect("nodeId column");
        assert_eq!(
            node_id,
            &Value::UInt64(node),
            "nodeId {node} must be the exact UInt64, got {node_id:?}"
        );
        assert_eq!(node_id.to_string(), node.to_string());
        let component_id = row.get("componentId").expect("componentId column");
        assert_eq!(component_id, &Value::UInt64(component));
        assert_eq!(component_id.to_string(), component.to_string());
    }

    // --- Dijkstra through the public API (routing is general)---------
    let dijkstra_result = conn
        .query(DIJKSTRA_CYPHER)
        .expect("gds.shortestPath.dijkstra.stream via Connection::query");
    assert_eq!(
        dijkstra_result.get_column_names(),
        &["nodeIds".to_string(), "totalCost".to_string()],
        "dijkstra column names"
    );
    let dijkstra_rows: Vec<_> = dijkstra_result.collect();
    assert_eq!(dijkstra_rows.len(), 1, "dijkstra rows: {dijkstra_rows:?}");
    let dijkstra_row = &dijkstra_rows[0];
    // Unit weights over 3 edges: cost exactly 3 (the number crosses the
    // final SQL stage, so its cell may be integer or float spelled).
    assert!(
        matches!(
            dijkstra_row.get("totalCost"),
            Some(Value::Int64(3) | Value::UInt64(3) | Value::Float64(3.0))
        ),
        "dijkstra totalCost must be exactly 3: {dijkstra_rows:?}"
    );
    match dijkstra_row.get("nodeIds") {
        Some(Value::List(ids)) => {
            let path: Vec<u64> = ids.iter().map(exact_u64).collect();
            assert_eq!(path, [9001, 9003, 9004, 9006], "dijkstra nodeIds");
        }
        other => panic!("nodeIds must be a list of exact ids, got {other:?}"),
    }

    // --- Graph shape refuses host segments by name --------------------
    // `query_graph` converts rows to a node/edge graph; a GDS stream's
    // rows are not that shape, so it refuses and points at `query()`.
    let graph_err = conn
        .query_graph(WCC_CYPHER)
        .expect_err("query_graph must refuse a host-segment statement");
    assert!(
        graph_err.to_string().contains("use query()"),
        "query_graph refusal must point at query(): {graph_err}"
    );

    // --- Scratch cleanup, on the database's own session ----------------
    // (A second chdb session in-process is not possible; `Database::
    // executor()` is the same session `Connection` runs on.)
    let executor = db.executor();
    let scratch_leftovers = tokio::runtime::Runtime::new()
        .expect("tokio runtime")
        .block_on(executor.execute_json(
            "SELECT name FROM system.tables \
             WHERE database = 'cg_scratch_e2e' AND name LIKE 'labels_%'",
            None,
        ))
        .expect("list scratch tables");
    assert!(
        scratch_leftovers.is_empty(),
        "scratch labels_ tables left behind: {scratch_leftovers:?}"
    );

    // --- Setting-off refusal through the public API --------------------
    std::env::remove_var("CLICKGRAPH_SCRATCH_DATABASE");
    let refused = conn
        .query(WCC_CYPHER)
        .expect_err("wcc without the scratch setting must refuse");
    std::env::set_var("CLICKGRAPH_SCRATCH_DATABASE", SCRATCH_DB);
    assert!(
        refused.to_string().contains("CLICKGRAPH_SCRATCH_DATABASE"),
        "setting-off refusal must name the setting: {refused}"
    );

    std::env::remove_var("CLICKGRAPH_SCRATCH_DATABASE");
}
