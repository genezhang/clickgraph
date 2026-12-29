//! #1360 / S15i: mixed-type walk keys fold on a live ClickHouse.
//!
//! The unit tests only see the CASTs in the lowered SQL; only a real
//! ClickHouse shows whether the folded texts actually join. Before the
//! fold, equal values of different column types (`Date` vs `DateTime`,
//! `Bool` vs `UInt8`, `FixedString` vs `String`) compared as texts
//! (`2020-01-01` vs `2020-01-01 00:00:00`, `true` vs `1`, `ab\0` vs `ab`)
//! and the walks/searches below returned no rows.
//!
//! Each facet is compared against a single-definition typed walk over a
//! merged edge table holding the same edges in one type (where the join
//! is the columns' own `=`), and against the known rows.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use serde_json::{json, Value};

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

const DB: &str = "live_walk_keys";

async fn post(sql: &str) -> String {
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let mut query: Vec<(&str, String)> = vec![
        ("user", std::env::var("CLICKHOUSE_USER").unwrap_or_default()),
        (
            "password",
            std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default(),
        ),
    ];
    // The session every executor runs the SQL in (`join_use_nulls`,
    // `use_variant_as_common_type`).
    query.extend(
        clickgraph::sql_generator::session_settings()
            .iter()
            .map(|(k, v)| (*k, v.to_string())),
    );
    let response = reqwest::Client::new()
        .post(format!("{url}/?default_format=JSON"))
        .query(&query)
        .body(sql.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{sql}: {text}");
    text
}

async fn rows(cypher: &str, schema: &GraphSchema) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}\n{sql}"));
    json["data"].as_array().unwrap().clone()
}

/// `(key, count)` pairs of a `RETURN x AS k, count(*) AS c` result.
fn pairs(got: &[Value], key: &str) -> Value {
    json!(got
        .iter()
        .map(|r| json!([r[key].clone(), r["c"]]))
        .collect::<Vec<_>>())
}

/// `(length, count)` pairs of a `RETURN length(p) AS len, count(*) AS c`.
fn lens(got: &[Value]) -> Value {
    json!(got
        .iter()
        .map(|r| json!([r["len"], r["c"]]))
        .collect::<Vec<_>>())
}

fn live() -> bool {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        false
    } else {
        true
    }
}

async fn setup(sqls: &[String]) {
    post(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).await;
    for sql in sqls {
        post(sql).await;
    }
}

// ---------------------------------------------------------------- Day facets

fn day_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Day\n      database: live_walk_keys\n      \
         table: days\n      node_id: [k, d]\n      column_types: {k: String, d: Date, nm: String}\n      \
         property_mappings: {k: k, d: d, nm: nm}\n  edges:\n    - type: E1\n      database: live_walk_keys\n      \
         table: e1\n      from_id: [kk, vv]\n      to_id: [kk2, vv2]\n      from_node: Day\n      to_node: Day\n      \
         column_types: {kk: String, vv: DateTime, kk2: String, vv2: DateTime}\n      property_mappings: {}\n    \
         - type: E2\n      database: live_walk_keys\n      table: e2\n      from_id: [kk, vv]\n      to_id: [kk2, vv2]\n      \
         from_node: Day\n      to_node: Day\n      column_types: {kk: String, vv: Date, kk2: String, vv2: Date}\n      \
         property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// The same graph over one edge table whose ends are all `DateTime`:
/// the single-definition typed walk.
fn day_oracle_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Day\n      database: live_walk_keys\n      \
         table: days\n      node_id: [k, d]\n      column_types: {k: String, d: Date, nm: String}\n      \
         property_mappings: {k: k, d: d, nm: nm}\n  edges:\n    - type: E1\n      database: live_walk_keys\n      \
         table: e_all\n      from_id: [kk, vv]\n      to_id: [kk2, vv2]\n      from_node: Day\n      to_node: Day\n      \
         column_types: {kk: String, vv: DateTime, kk2: String, vv2: DateTime}\n      property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn setup_days() {
    setup(&[
        format!("DROP TABLE IF EXISTS {DB}.days"),
        format!("DROP TABLE IF EXISTS {DB}.e1"),
        format!("DROP TABLE IF EXISTS {DB}.e2"),
        format!("DROP TABLE IF EXISTS {DB}.e_all"),
        format!(
            "CREATE TABLE {DB}.days (k String, d Date, nm String) ENGINE = MergeTree ORDER BY (k, d)"
        ),
        format!(
            "INSERT INTO {DB}.days VALUES ('A', '2020-01-01', 'A1'), ('A', '2020-01-02', 'A2'), \
             ('A', '2020-01-03', 'A3'), ('A', '2020-01-04', 'A4')"
        ),
        format!(
            "CREATE TABLE {DB}.e1 (kk String, vv DateTime, kk2 String, vv2 DateTime) \
             ENGINE = MergeTree ORDER BY (kk, vv)"
        ),
        // A1 -> A2 and A3 -> A4, with DateTime ends against Date ids.
        format!(
            "INSERT INTO {DB}.e1 VALUES ('A', '2020-01-01 00:00:00', 'A', '2020-01-02 00:00:00'), \
             ('A', '2020-01-03 00:00:00', 'A', '2020-01-04 00:00:00')"
        ),
        format!(
            "CREATE TABLE {DB}.e2 (kk String, vv Date, kk2 String, vv2 Date) \
             ENGINE = MergeTree ORDER BY (kk, vv)"
        ),
        // A2 -> A3, with Date ends.
        format!("INSERT INTO {DB}.e2 VALUES ('A', '2020-01-02', 'A', '2020-01-03')"),
        format!(
            "CREATE TABLE {DB}.e_all (kk String, vv DateTime, kk2 String, vv2 DateTime) \
             ENGINE = MergeTree ORDER BY (kk, vv)"
        ),
        format!(
            "INSERT INTO {DB}.e_all VALUES ('A', '2020-01-01 00:00:00', 'A', '2020-01-02 00:00:00'), \
             ('A', '2020-01-02 00:00:00', 'A', '2020-01-03 00:00:00'), \
             ('A', '2020-01-03 00:00:00', 'A', '2020-01-04 00:00:00')"
        ),
    ])
    .await;
}

/// The issue's Day walk (S8d2b, by keys): `Date` ids, `DateTime` ends on
/// one definition, `Date` ends on the other. Was 0 rows.
#[tokio::test]
async fn a_day_walk_folds_date_and_datetime_keys_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup_days().await;
    let multi = rows(
        "MATCH (a:Day {nm: 'A1'})-[:E1|E2*1..3]->(b:Day) RETURN b.nm AS nm, count(*) AS c ORDER BY b.nm",
        &day_schema(),
    )
    .await;
    let oracle = rows(
        "MATCH (a:Day {nm: 'A1'})-[:E1*1..3]->(b:Day) RETURN b.nm AS nm, count(*) AS c ORDER BY b.nm",
        &day_oracle_schema(),
    )
    .await;
    let expected = json!(["A2", 1]);
    assert_eq!(pairs(&multi, "nm")[0], expected, "{multi:?}");
    assert_eq!(
        pairs(&multi, "nm"),
        pairs(&oracle, "nm"),
        "multi-def rows equal the single-def typed walk's:\n{multi:?}\n{oracle:?}"
    );
    assert_eq!(
        pairs(&multi, "nm").as_array().unwrap().len(),
        3,
        "{multi:?}"
    );

    // S7b3b: a multi-definition shortest path over the same two edge
    // tables (its search reads the walk CTEs' pre-cast keys).
    let multi = rows(
        "MATCH p = shortestPath((a:Day {nm: 'A1'})-[:E1|E2*1..]->(b:Day {nm: 'A4'})) \
         RETURN length(p) AS len, count(*) AS c",
        &day_schema(),
    )
    .await;
    let oracle = rows(
        "MATCH p = shortestPath((a:Day {nm: 'A1'})-[:E1*1..]->(b:Day {nm: 'A4'})) \
         RETURN length(p) AS len, count(*) AS c",
        &day_oracle_schema(),
    )
    .await;
    assert_eq!(lens(&multi), json!([[3, 1]]), "{multi:?}");
    assert_eq!(lens(&multi), lens(&oracle), "{multi:?} vs {oracle:?}");
}

// ------------------------------------------------------------------ Bool facet

fn flag_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Flag\n      database: live_walk_keys\n      \
         table: flags\n      node_id: b\n      column_types: {b: Bool, nm: String}\n      \
         property_mappings: {b: b, nm: nm}\n  edges:\n    - type: BE1\n      database: live_walk_keys\n      \
         table: be1\n      from_id: u1\n      to_id: u2\n      from_node: Flag\n      to_node: Flag\n      \
         column_types: {u1: UInt8, u2: UInt8}\n      property_mappings: {}\n    - type: BE2\n      \
         database: live_walk_keys\n      table: be2\n      from_id: u1\n      to_id: u2\n      from_node: Flag\n      \
         to_node: Flag\n      column_types: {u1: UInt8, u2: UInt8}\n      property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn flag_oracle_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Flag\n      database: live_walk_keys\n      \
         table: flags\n      node_id: b\n      column_types: {b: Bool, nm: String}\n      \
         property_mappings: {b: b, nm: nm}\n  edges:\n    - type: BE1\n      database: live_walk_keys\n      \
         table: ball\n      from_id: u1\n      to_id: u2\n      from_node: Flag\n      to_node: Flag\n      \
         column_types: {u1: UInt8, u2: UInt8}\n      property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// `Bool` ids against `UInt8` ends: `toString(true)` is `true`,
/// `toString(1)` is `1`, so the raw texts never met.
#[tokio::test]
async fn a_bool_shortest_path_folds_uint8_end_keys_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup(&[
        format!("DROP TABLE IF EXISTS {DB}.flags"),
        format!("DROP TABLE IF EXISTS {DB}.be1"),
        format!("DROP TABLE IF EXISTS {DB}.be2"),
        format!("DROP TABLE IF EXISTS {DB}.ball"),
        format!("CREATE TABLE {DB}.flags (b Bool, nm String) ENGINE = MergeTree ORDER BY b"),
        format!("INSERT INTO {DB}.flags VALUES (true, 'T'), (false, 'F')"),
        format!("CREATE TABLE {DB}.be1 (u1 UInt8, u2 UInt8) ENGINE = MergeTree ORDER BY u1"),
        format!("INSERT INTO {DB}.be1 VALUES (1, 0)"),
        format!("CREATE TABLE {DB}.be2 (u1 UInt8, u2 UInt8) ENGINE = MergeTree ORDER BY u1"),
        format!("INSERT INTO {DB}.be2 VALUES (0, 1)"),
        format!("CREATE TABLE {DB}.ball (u1 UInt8, u2 UInt8) ENGINE = MergeTree ORDER BY u1"),
        format!("INSERT INTO {DB}.ball VALUES (1, 0), (0, 1)"),
    ])
    .await;
    // Single-definition typed walk (column `=`): T -> F.
    let typed = rows(
        "MATCH (a:Flag {nm: 'T'})-[:BE1*1..2]->(b:Flag) RETURN b.nm AS nm, count(*) AS c",
        &flag_schema(),
    )
    .await;
    assert_eq!(pairs(&typed, "nm"), json!([["F", 1]]), "{typed:?}");
    // The multi-definition walk over both UInt8-ended definitions:
    // T -> F (BE1) -> T (BE2).
    let walk = rows(
        "MATCH (a:Flag {nm: 'T'})-[:BE1|BE2*1..2]->(b:Flag) RETURN b.nm AS nm, count(*) AS c ORDER BY b.nm",
        &flag_schema(),
    )
    .await;
    assert_eq!(pairs(&walk, "nm"), json!([["F", 1], ["T", 1]]), "{walk:?}");
    // The multi-definition shortest path T -> F joins BE1's UInt8 ends to
    // the Bool ids through the folded keys; without the fold its texts
    // (`Flag:1` against `Flag:true`) never met and it found nothing.
    let multi = rows(
        "MATCH p = shortestPath((a:Flag {nm: 'T'})-[:BE1|BE2*1..]->(b:Flag {nm: 'F'})) \
         RETURN length(p) AS len, count(*) AS c",
        &flag_schema(),
    )
    .await;
    let oracle = rows(
        "MATCH p = shortestPath((a:Flag {nm: 'T'})-[:BE1*1..]->(b:Flag {nm: 'F'})) \
         RETURN length(p) AS len, count(*) AS c",
        &flag_oracle_schema(),
    )
    .await;
    assert_eq!(lens(&multi), json!([[1, 1]]), "{multi:?}");
    assert_eq!(lens(&multi), lens(&oracle), "{multi:?} vs {oracle:?}");
}

// ---------------------------------------------------------- FixedString facet

fn tag_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Tag\n      database: live_walk_keys\n      \
         table: tags\n      node_id: [k, n]\n      column_types: {k: FixedString(3), n: UInt64, nm: String}\n      \
         property_mappings: {k: k, n: n, nm: nm}\n  edges:\n    - type: TE1\n      database: live_walk_keys\n      \
         table: te1\n      from_id: [k1, n1]\n      to_id: [k2, n2]\n      from_node: Tag\n      to_node: Tag\n      \
         column_types: {k1: String, n1: UInt64, k2: String, n2: UInt64}\n      property_mappings: {}\n    \
         - type: TE2\n      database: live_walk_keys\n      table: te2\n      from_id: [k1, n1]\n      to_id: [k2, n2]\n      \
         from_node: Tag\n      to_node: Tag\n      column_types: {k1: FixedString(3), n1: UInt64, k2: FixedString(3), n2: UInt64}\n      \
         property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn tag_oracle_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Tag\n      database: live_walk_keys\n      \
         table: tags\n      node_id: [k, n]\n      column_types: {k: FixedString(3), n: UInt64, nm: String}\n      \
         property_mappings: {k: k, n: n, nm: nm}\n  edges:\n    - type: TE1\n      database: live_walk_keys\n      \
         table: tall\n      from_id: [k1, n1]\n      to_id: [k2, n2]\n      from_node: Tag\n      to_node: Tag\n      \
         column_types: {k1: String, n1: UInt64, k2: String, n2: UInt64}\n      property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// `FixedString(3)` ids against `String` ends (and the reverse on the
/// other definition): `'ab\0'` against `'ab'`.
#[tokio::test]
async fn a_fixedstring_walk_folds_string_end_keys_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup(&[
        format!("DROP TABLE IF EXISTS {DB}.tags"),
        format!("DROP TABLE IF EXISTS {DB}.te1"),
        format!("DROP TABLE IF EXISTS {DB}.te2"),
        format!("DROP TABLE IF EXISTS {DB}.tall"),
        format!(
            "CREATE TABLE {DB}.tags (k FixedString(3), n UInt64, nm String) \
             ENGINE = MergeTree ORDER BY (k, n)"
        ),
        format!("INSERT INTO {DB}.tags VALUES ('ab', 7, 'AB'), ('cd', 7, 'CD'), ('ef', 7, 'EF')"),
        format!(
            "CREATE TABLE {DB}.te1 (k1 String, n1 UInt64, k2 String, n2 UInt64) \
             ENGINE = MergeTree ORDER BY (k1, n1)"
        ),
        format!("INSERT INTO {DB}.te1 VALUES ('ab', 7, 'cd', 7)"),
        format!(
            "CREATE TABLE {DB}.te2 (k1 FixedString(3), n1 UInt64, k2 FixedString(3), n2 UInt64) \
             ENGINE = MergeTree ORDER BY (k1, n1)"
        ),
        format!("INSERT INTO {DB}.te2 VALUES ('cd', 7, 'ef', 7)"),
        format!(
            "CREATE TABLE {DB}.tall (k1 String, n1 UInt64, k2 String, n2 UInt64) \
             ENGINE = MergeTree ORDER BY (k1, n1)"
        ),
        format!("INSERT INTO {DB}.tall VALUES ('ab', 7, 'cd', 7), ('cd', 7, 'ef', 7)"),
    ])
    .await;
    let multi = rows(
        "MATCH (a:Tag {nm: 'AB'})-[:TE1|TE2*1..3]->(b:Tag) RETURN b.nm AS nm, count(*) AS c ORDER BY b.nm",
        &tag_schema(),
    )
    .await;
    let oracle = rows(
        "MATCH (a:Tag {nm: 'AB'})-[:TE1*1..3]->(b:Tag) RETURN b.nm AS nm, count(*) AS c ORDER BY b.nm",
        &tag_oracle_schema(),
    )
    .await;
    assert_eq!(
        pairs(&multi, "nm"),
        json!([["CD", 1], ["EF", 1]]),
        "{multi:?}"
    );
    assert_eq!(
        pairs(&multi, "nm"),
        pairs(&oracle, "nm"),
        "multi-def rows equal the single-def typed walk's:\n{multi:?}\n{oracle:?}"
    );
}

// ---------------------------------------------- composite shortest path (S8d2a)

#[tokio::test]
async fn a_composite_shortest_path_folds_mixed_type_keys_on_live_clickhouse() {
    if !live() {
        return;
    }
    setup(&[
        format!("DROP TABLE IF EXISTS {DB}.pairs"),
        format!("DROP TABLE IF EXISTS {DB}.ce"),
        format!(
            "CREATE TABLE {DB}.pairs (k String, v Date, nm String) \
             ENGINE = MergeTree ORDER BY (k, v)"
        ),
        format!(
            "INSERT INTO {DB}.pairs VALUES ('A', '2020-01-01', 'A1'), ('A', '2020-01-02', 'A2'), \
             ('A', '2020-01-03', 'A3')"
        ),
        format!(
            "CREATE TABLE {DB}.ce (kk String, vv DateTime, kk2 String, vv2 Date) \
             ENGINE = MergeTree ORDER BY (kk, vv)"
        ),
        format!(
            "INSERT INTO {DB}.ce VALUES ('A', '2020-01-01 00:00:00', 'A', '2020-01-02'), \
             ('A', '2020-01-02 00:00:00', 'A', '2020-01-03')"
        ),
    ])
    .await;
    let schema = GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Pair\n      database: live_walk_keys\n      \
         table: pairs\n      node_id: [k, v]\n      column_types: {k: String, v: Date, nm: String}\n      \
         property_mappings: {k: k, v: v, nm: nm}\n  edges:\n    - type: CE\n      database: live_walk_keys\n      \
         table: ce\n      from_id: [kk, vv]\n      to_id: [kk2, vv2]\n      from_node: Pair\n      to_node: Pair\n      \
         column_types: {kk: String, vv: DateTime, kk2: String, vv2: Date}\n      property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    // The single-definition typed walk (column `=` over the same table):
    // A1 -> A2 -> A3, so the shortest path A1..A3 has length 2.
    let typed = rows(
        "MATCH (a:Pair {nm: 'A1'})-[:CE*1..3]->(b:Pair) RETURN b.nm AS nm, count(*) AS c ORDER BY b.nm",
        &schema,
    )
    .await;
    assert_eq!(
        pairs(&typed, "nm"),
        json!([["A2", 1], ["A3", 1]]),
        "{typed:?}"
    );
    let found = rows(
        "MATCH p = shortestPath((a:Pair {nm: 'A1'})-[:CE*1..]->(b:Pair {nm: 'A3'})) \
         RETURN length(p) AS len, count(*) AS c",
        &schema,
    )
    .await;
    assert_eq!(lens(&found), json!([[2, 1]]), "{found:?}");
}
