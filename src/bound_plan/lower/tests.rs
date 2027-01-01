//! Lowering tests: the SQL each lowered construct produces, and
//! `Unsupported` for what is not lowered yet. Row-level correctness is
//! checked against Neo4j by the oracle (`scripts/oracle/run_corpus.py`).

use std::collections::HashMap;

use crate::bound_plan::lower::{
    lower_statement, param_kind, param_kinds_of, GraphType, IdLookup, LowerOptions, ParamKind,
    ResultColumn, ResultKind,
};
use crate::graph_catalog::config::GraphSchemaConfig;
use crate::graph_catalog::graph_schema::GraphSchema;
use crate::translate::{translate_bound_plan, ReadOptions};

fn social() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(include_str!(
        "../../../schemas/test/social_integration.yaml"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// Table options: a schema filter, view parameters, FINAL.
fn options_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_options
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      filter: "kind = 'x'"
      view_parameters: [tenant]
      property_mappings: { id: id, name: a_name }
    - label: B
      database: db
      table: b
      node_id: id
      use_final: true
      property_mappings: { id: id }
  edges:
    - type: R
      database: db
      table: r
      from_id: a_id
      to_id: b_id
      from_node: A
      to_node: B
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn sql(q: &str) -> String {
    translate_bound_plan(q, &social(), &ReadOptions::default())
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .sql
}

/// A relationship's `edge_id` part `col` (SQL) as its element id spells it
/// on ClickHouse (#1334).
fn edge_text(col: &str) -> String {
    format!(
        r"CASE WHEN {col} IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString({col}), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END"
    )
}

fn squash(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn has(q: &str, parts: &[&str]) {
    let got = squash(&sql(q));
    for p in parts {
        assert!(got.contains(p), "{q}\nmissing `{p}` in\n{got}");
    }
}

/// As `has`, in Neo4j-compat mode, where an undeclared property is NULL.
fn has_compat(q: &str, parts: &[&str]) {
    let compat = LowerOptions {
        neo4j_compat: true,
        ..LowerOptions::default()
    };
    let got = lowered(q, &social(), &compat);
    for p in parts {
        assert!(got.contains(p), "{q}\nmissing `{p}` in\n{got}");
    }
}

fn not_lowered(q: &str, why: &str) {
    match translate_bound_plan(q, &social(), &ReadOptions::default()) {
        Err(e) if e.contains(why) => {}
        other => panic!(
            "{q}: expected not lowered ({why}), got {:?}",
            other.map(|t| t.sql)
        ),
    }
}

#[test]
fn a_hop_joins_node_edge_node_in_path_order() {
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE a.age > 30 RETURN a.name, b.name",
        &[
            r#"SELECT v0.full_name AS "a.name", v2.full_name AS "b.name""#,
            "FROM test_integration.users_test AS v0 \
             JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id \
             JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id",
            "WHERE v0.age > 30",
        ],
    );
    // A left-pointing hop is tied in the stored orientation.
    has(
        "MATCH (b:User)<-[:FOLLOWS]-(a:User) RETURN count(*)",
        &[
            "JOIN test_integration.user_follows_test AS v1 ON v1.followed_id = v0.user_id",
            "JOIN test_integration.users_test AS v2 ON v1.follower_id = v2.user_id",
        ],
    );
}

/// S8a: FK edges, whose table is one of their ends' node tables, of one
/// relationship per row: a self-referencing one, and one whose columns name
/// its end's id columns in another order.
fn fk_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_fk
graph_schema:
  nodes:
    - label: Obj
      database: db
      table: objs
      node_id: object_id
      property_mappings: { object_id: object_id, name: name }
    - label: Comment
      database: db
      table: comments
      node_id: comment_id
      property_mappings: { comment_id: comment_id }
    - label: Doc
      database: db
      table: docs
      node_id: doc_id
      view_parameters: [tenant]
      property_mappings: { doc_id: doc_id }
    - label: Ver
      database: db
      table: vers
      node_id: ver_id
      use_final: true
      property_mappings: { ver_id: ver_id }
    - label: Forum
      database: db
      table: forums
      node_id: [region, forum_id]
      property_mappings: { region: region, forum_id: forum_id }
  edges:
    - type: PARENT
      database: db
      table: objs
      from_id: parent_id
      to_id: object_id
      from_node: Obj
      to_node: Obj
      property_mappings: {}
    - type: REVISES
      database: db
      table: docs
      from_id: doc_id
      to_id: prev_id
      from_node: Doc
      to_node: Doc
      property_mappings: {}
    - type: ABOUT
      database: db
      table: vers
      from_id: ver_id
      to_id: comment_ref
      from_node: Ver
      to_node: Comment
      property_mappings: {}
    - type: IN_FORUM
      database: db
      table: comments
      from_id: comment_id
      to_id: [forum_id, region]
      from_node: Comment
      to_node: Forum
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

#[test]
fn an_fk_edge_is_read_as_a_table_of_relationships() {
    // Its rows are relationships: the table is read for the relationship and
    // again for the end it holds, as an edge table and its end would be (a
    // row whose reference is NULL or names no node joins no node).
    has(
        "MATCH (u:User)-[:AUTHORED]->(p:Post) RETURN u.name, p.title",
        &["FROM test_integration.users_test AS v0 \
           JOIN test_integration.posts_test AS v1 ON v1.author_id = v0.user_id \
           JOIN test_integration.posts_test AS v2 ON v1.post_id = v2.post_id"],
    );
    // A self-referencing one relates each row's node to the node its
    // reference names (#632; `from_id: parent_id` is the child's reference):
    // `(c)-[:PARENT]->(p)` is a child and its parent.
    let schema = fk_schema();
    let hop = lowered(
        "MATCH (c:Obj)-[:PARENT]->(p:Obj) RETURN c.name, p.name",
        &schema,
        &LowerOptions::default(),
    );
    let part = "FROM db.objs AS v0 JOIN db.objs AS v1 ON v1.object_id = v0.object_id \
                JOIN db.objs AS v2 ON v1.parent_id = v2.object_id";
    assert!(hop.contains(part), "missing `{part}` in\n{hop}");
    // A walk over one is flat chains over its rows (#1099), joining each
    // relationship's row and the node it enters, deduplicated on
    // relationships from a zero lower bound (not its FK-edge walk, #902).
    let walk = lowered(
        "MATCH (a:Obj)-[:PARENT*0..2]->(b:Obj) RETURN a.name, b.name",
        &schema,
        &LowerOptions::default(),
    );
    for part in [
        "FROM db.objs AS start_node JOIN db.objs AS rel ON start_node.object_id = rel.object_id \
         JOIN db.objs AS node_1 ON rel.parent_id = node_1.object_id",
        "NOT (tuple(rel.object_id, rel.parent_id) = tuple(rel_2.object_id, rel_2.parent_id))",
    ] {
        assert!(walk.contains(part), "missing `{part}` in\n{walk}");
    }
    // So is a walk of several types through one.
    has(
        "MATCH (a:User)-[*1..2]->(b:Post) RETURN count(*)",
        &["test_integration.posts_test"],
    );
}

#[test]
fn an_fk_edge_is_read_as_its_node_table_is() {
    // Its rows are its node's: an edge that declares no view parameters is
    // read with its node's (legacy reads it so).
    let options = LowerOptions {
        view_parameter_values: Some(HashMap::from([("tenant".to_string(), "7".to_string())])),
        ..LowerOptions::default()
    };
    let got = lowered(
        "MATCH (a:Doc)-[:REVISES]->(b:Doc) RETURN count(*)",
        &fk_schema(),
        &options,
    );
    assert_eq!(got.matches("db.docs(tenant = '7')").count(), 3, "{got}");
    // And with its node's FINAL: a joined read is of the merged rows
    // (S11k), never without FINAL (stale row versions).
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Ver)-[:ABOUT]->(b:Comment) RETURN count(*)",
            &fk_schema(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert_eq!(got.matches("FINAL").count(), 2, "{got}");
}

#[test]
fn an_end_paired_with_its_id_columns_in_another_order_is_refused() {
    // `to_id: [forum_id, region]` against the id `[region, forum_id]` would
    // tie `forum_id = region` (#672/#1010; legacy refuses it too).
    let schema = fk_schema();
    for q in [
        "MATCH (c:Comment)-[:IN_FORUM]->(f:Forum) RETURN count(*)",
        "MATCH (f:Forum)<-[:IN_FORUM]-(c) RETURN count(*)",
        "MATCH (c:Comment)-[r]->(f) RETURN count(r)",
    ] {
        let err = translate_bound_plan(q, &schema, &ReadOptions::default()).unwrap_err();
        assert!(err.contains("another order (#672/#1010)"), "{q}: {err}");
    }
}

/// #1490: an embedded node's property read from an `Array` / `Map` / `Tuple` /
/// `Dynamic` column is `anyIf` (ClickHouse 25.8 cannot put one inside
/// `Nullable`, which `anyIfOrNull` returns); a scalar column stays
/// `anyIfOrNull` (NULL for a group of NULLs only). The column types come from
/// the node's `column_types` (T1), of every table that holds the property.
#[test]
fn an_embedded_nodes_complex_property_is_read_with_any_if_1490() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: Airport
      database: db
      table: fl
      node_id: code
      property_mappings: {}
      from_node_properties: { code: org, city: org_city, tags: org_tags }
      to_node_properties: { code: dst, city: dst_city, tags: dst_tags }
      column_types: { org: String, dst: String, org_city: String, dst_city: String, org_tags: "Array(String)", dst_tags: "Array(String)" }
  edges:
    - type: FLIGHT
      database: db
      table: fl
      from_id: org
      to_id: dst
      from_node: Airport
      to_node: Airport
      edge_id: fid
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Airport) RETURN a.code, a.city, a.tags",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("anyIf(CAST(coalesce(e.tags__cg0, e.tags__cg1), "),
        "{got}"
    );
    assert!(
        !got.contains("anyIfOrNull(CAST(coalesce(e.tags__cg0"),
        "{got}"
    );
    // A scalar column is as before.
    assert!(
        got.contains("anyIfOrNull(CAST(coalesce(e.city__cg0, e.city__cg1), "),
        "{got}"
    );
}

/// S8b: labels embedded in edge tables (one, and one over two tables), an
/// own-table label at an embedding edge's end, and a "foreign" denormalized
/// label (its own table; edges carry its id).
fn embedded_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_embedded
graph_schema:
  nodes:
    - label: Airport
      database: db
      table: fl
      node_id: code
      property_mappings: {}
      from_node_properties: { code: org, city: org_city }
      to_node_properties: { code: dst, city: dst_city }
    - label: Airline
      database: db
      table: airlines
      node_id: code
      property_mappings: { code: code, name: name }
    - label: IP
      database: db
      table: dns
      node_id: ip
      property_mappings: {}
      from_node_properties: { ip: src }
    - label: IP
      database: db
      table: conn
      node_id: ip
      property_mappings: {}
      from_node_properties: { ip: src }
      to_node_properties: { ip: dst }
    - label: Domain
      database: db
      table: dns
      node_id: name
      property_mappings: {}
      to_node_properties: { name: q }
    - label: Person
      database: db
      table: people
      node_id: pid
      property_mappings: { pid: pid, name: name }
      from_node_properties: { pid: mgr_id }
  edges:
    - type: FLIGHT
      database: db
      table: fl
      from_id: org
      to_id: dst
      from_node: Airport
      to_node: Airport
      edge_id: fid
      property_mappings: { num: num }
    - type: DIVERTS
      database: db
      table: fl
      from_id: org
      to_id: alt
      from_node: Airport
      to_node: Airport
      edge_id: fid
      property_mappings: {}
    - type: SERVES
      database: db
      table: fl
      from_id: carrier
      to_id: dst
      from_node: Airline
      to_node: Airport
      edge_id: fid
      property_mappings: {}
    - type: REQ
      database: db
      table: dns
      from_id: src
      to_id: q
      from_node: IP
      to_node: Domain
      edge_id: uid
      property_mappings: {}
    - type: CONN
      database: db
      table: conn
      from_id: src
      to_id: dst
      from_node: IP
      to_node: IP
      edge_id: uid
      property_mappings: {}
    - type: REPORTS_TO
      database: db
      table: reports
      from_id: mgr_id
      to_id: emp_id
      from_node: Person
      to_node: Person
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn embedded(q: &str) -> String {
    lowered(q, &embedded_schema(), &LowerOptions::default())
}

/// Sets `CLICKHOUSE_DATABASE` and puts it back when dropped, so a failed
/// assert cannot leak it into another test.
struct DatabaseVariable(Option<std::ffi::OsString>);

impl DatabaseVariable {
    fn set(value: &str) -> Self {
        let previous = std::env::var_os("CLICKHOUSE_DATABASE");
        // SAFETY: the tests that use this are `#[serial]`, so no other test
        // that mutates the environment runs at the same time.
        unsafe { std::env::set_var("CLICKHOUSE_DATABASE", value) };
        Self(previous)
    }
}

impl Drop for DatabaseVariable {
    fn drop(&mut self) {
        // SAFETY: as in `set`.
        unsafe {
            match &self.0 {
                Some(value) => std::env::set_var("CLICKHOUSE_DATABASE", value),
                None => std::env::remove_var("CLICKHOUSE_DATABASE"),
            }
        }
    }
}

#[test]
#[serial_test::serial]
fn a_walk_over_an_embedded_label_reads_its_relation_bare_whatever_the_database_variable() {
    // #1598: the walk generator once put `CLICKHOUSE_DATABASE` in front of
    // every table name without a dot. The embedded label's relation is a CTE
    // of the query, with no database: `somedb.__cg_nodes_Airport` is a table
    // ClickHouse does not have (Code 60). The schema's own tables carry their
    // database and are printed as they are.
    let _database = DatabaseVariable::set("somedb");
    for q in [
        "MATCH (a:Airport)-[:FLIGHT*2]->(b:Airport) RETURN a.code, b.code",
        "MATCH (a:Airport)-[:FLIGHT*1..2]->(b:Airport) RETURN count(*)",
        "MATCH (a:Airport)-[:FLIGHT*0..2]->(b:Airport) RETURN count(*)",
        "MATCH p = (a:Airport)-[:FLIGHT*1..2]->(b:Airport) RETURN length(p)",
    ] {
        let got = embedded(q);
        assert!(!got.contains("somedb"), "{q}\n{got}");
        assert!(
            got.contains("FROM __cg_nodes_Airport AS start_node"),
            "{q}\n{got}"
        );
        assert!(
            got.contains("JOIN __cg_nodes_Airport AS node_1"),
            "{q}\n{got}"
        );
        assert!(got.contains("db.fl AS rel"), "{q}\n{got}");
    }
}

#[test]
fn an_embedded_label_is_a_relation_of_its_roles() {
    // Its nodes: the distinct ids its roles hold, each property the value
    // its sources hold (each source's column of it kept apart, its type
    // checked), no node for a NULL id.
    let got = embedded("MATCH (a:Airport) RETURN a.city");
    for part in [
        "WITH __cg_nodes_Airport__cg_rows AS ( SELECT e.org AS \"code\", \
         e.org_city AS \"city__cg0\", NULL AS \"city__cg1\" FROM db.fl AS e UNION ALL \
         SELECT e.dst AS \"code\", NULL AS \"city__cg0\", e.dst_city AS \"city__cg1\" \
         FROM db.fl AS e )",
        "FROM __cg_nodes_Airport__cg_rows AS e WHERE NOT isNull(e.code) GROUP BY e.code",
        "FROM __cg_nodes_Airport AS v0",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // A label embedded in two tables: every role of each.
    let got = embedded("MATCH (i:IP) RETURN count(i)");
    for part in [
        "FROM db.dns AS e",
        "e.src AS \"ip\" FROM db.conn AS e",
        "e.dst AS \"ip\" FROM db.conn",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // An undeclared property has no column to read.
    let err = translate_bound_plan(
        "MATCH (a:Airport) RETURN a.terminal",
        &embedded_schema(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("undeclared property of a node embedded"),
        "{err}"
    );
}

#[test]
fn an_embedded_end_is_read_from_its_relationships_row() {
    // The end's id and properties are the row's: no relation, a NULL end no
    // relationship.
    let got = embedded("MATCH (a:Airport)-[f:FLIGHT]->(b:Airport) RETURN a.city, b.code, f.num");
    assert!(!got.contains("__cg_nodes_Airport"), "{got}");
    for part in [
        "SELECT v1.org_city AS \"a.city\", v1.dst AS \"b.code\", v1.num AS \"f.num\" FROM db.fl AS v1",
        "v1.org IS NOT NULL AND v1.dst IS NOT NULL",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // A node two relationships share is read from the first, the second
    // tied to it.
    let got = embedded("MATCH (a:Airport)-[:FLIGHT]->(b)-[:FLIGHT]->(c) RETURN count(*)");
    assert!(got.contains("JOIN db.fl AS v3 ON v3.org = v1.dst"), "{got}");
    // Not when read as a whole node, when no role of the row holds it, nor
    // at a walk's end: the relation is joined.
    for q in [
        "MATCH (a:Airport)-[f:FLIGHT]->(b) RETURN a",
        "MATCH (a:Airport)-[:DIVERTS]->(b) RETURN b.city",
        "MATCH (a:Airport)-[:FLIGHT*1..2]->(b) RETURN b.city",
    ] {
        assert!(embedded(q).contains("__cg_nodes_Airport AS"), "{q}");
    }
    // An own-table end of an embedding edge is joined as usual.
    let got = embedded("MATCH (n:Airline)-[:SERVES]->(a) RETURN n.name, a.city");
    assert!(
        got.contains("JOIN db.airlines AS v0") || got.contains("FROM db.airlines AS v0"),
        "{got}"
    );
}

#[test]
fn a_foreign_denormalized_label_is_its_own_table() {
    // Edges carry its id; its nodes are its table's rows.
    let got = embedded("MATCH (p:Person)-[:REPORTS_TO]->(m) RETURN p.name, m.name");
    for part in [
        "FROM db.people AS v0",
        "JOIN db.reports AS v1 ON v1.mgr_id = v0.pid",
        "JOIN db.people AS v2 ON v1.emp_id = v2.pid",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

#[test]
fn relationships_of_different_types_on_one_row_are_not_compared() {
    // A row is a FLIGHT and a DIVERTS: the two are different relationships
    // whatever their ids (uniqueness compares one definition's).
    let got = embedded("MATCH (a:Airport)-[f:FLIGHT]->(b), (a)-[d:DIVERTS]->(c) RETURN count(*)");
    assert!(!got.contains("<>"), "{got}");
    let got = embedded("MATCH (a:Airport)-[f:FLIGHT]->(b), (a)-[g:FLIGHT]->(c) RETURN count(*)");
    assert!(got.contains("v1.fid <> v3.fid"), "{got}");
}

/// #504: a zeek-shaped coupled schema (`dns_log` with `REQUESTED` +
/// `RESOLVED_TO` over the `answers` array) whose ResolvedIP node declares
/// `resolved_types` as its `column_types` line(s).
fn coupled_schema(resolved_types: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        r#"
name: coupled504
graph_schema:
  nodes:
    - label: IP
      database: zeek
      table: dns_log
      node_id: id.orig_h
      property_mappings: {{}}
      from_node_properties: {{ ip: id.orig_h }}
    - label: Domain
      database: zeek
      table: dns_log
      node_id: name
      property_mappings: {{}}
      from_node_properties: {{ name: query }}
      to_node_properties: {{ name: query }}
    - label: ResolvedIP
      database: zeek
      table: dns_log
      node_id: answers
      property_mappings: {{}}
      to_node_properties: {{ ip: answers }}
{resolved_types}  edges:
    - type: REQUESTED
      database: zeek
      table: dns_log
      from_id: id.orig_h
      to_id: query
      from_node: IP
      to_node: Domain
      edge_id: uid
      property_mappings: {{ uid: uid }}
    - type: RESOLVED_TO
      database: zeek
      table: dns_log
      from_id: query
      to_id: answers
      from_node: Domain
      to_node: ResolvedIP
      edge_id: [uid, answers]
      property_mappings: {{ uid: uid }}
"#
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

const COUPLED_OPTIONAL: &str = "MATCH (a:IP)-[:REQUESTED]->(d:Domain) \
    OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip:ResolvedIP) \
    RETURN a.ip, d.name, count(rip)";
const COUPLED_PLAIN: &str =
    "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
    RETURN a.ip, d.name, count(rip)";

/// #504: with `answers` declared `Array(String)`, the OPTIONAL shape's
/// subquery ARRAY JOINs the column and counts the element: inside
/// `optional_inner`, under the `LEFT JOIN optional_o1`.
#[test]
fn coupled_optional_count_counts_array_elements() {
    let schema = coupled_schema("      column_types: {answers: \"Array(String)\"}\n");
    let got = lowered(COUPLED_OPTIONAL, &schema, &LowerOptions::default());
    for part in [
        "ARRAY JOIN v3.answers AS __cg_v3_answers",
        "__cg_v3_answers AS \"v4__ip\"",
        "LEFT JOIN optional_o1 AS o1",
        "count(o1.v4__ip)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("count(v3.answers)"), "{got}");
}

/// #504: the plain MATCH shape expands at the same `embed_end` seam, and
/// `collect(rip.ip)` flattens by construction.
#[test]
fn coupled_match_count_counts_array_elements() {
    let schema = coupled_schema("      column_types: {answers: \"Array(String)\"}\n");
    let got = lowered(COUPLED_PLAIN, &schema, &LowerOptions::default());
    for part in [
        "ARRAY JOIN v3.answers AS __cg_v3_answers",
        "count(__cg_v3_answers)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("count(v3.answers)"), "{got}");
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN d.name, collect(rip.ip)",
        &schema,
        &LowerOptions::default(),
    );
    assert!(got.contains("groupArray(__cg_v3_answers)"), "{got}");
    assert!(!got.contains("groupArray(v3.answers)"), "{got}");
}

/// #504: `column_types` populated but the identity column absent from it: an
/// unknown type keeps its SQL (`VALUE_TYPES.md` §1), so a scalar identity
/// whose type is not written down is never refused for its neighbours'.
#[test]
fn coupled_count_unchanged_when_identity_type_undeclared() {
    let untyped = coupled_schema("");
    let partial = coupled_schema("      column_types: {query: String}\n");
    for q in [COUPLED_OPTIONAL, COUPLED_PLAIN] {
        let got = lowered(q, &partial, &LowerOptions::default());
        assert!(!got.contains("ARRAY JOIN"), "{got}");
        assert_eq!(got, lowered(q, &untyped, &LowerOptions::default()), "{q}");
    }
}

/// #504: no `column_types` at all (every YAML-only schema, the
/// `corpus_sweep` load shape): today's scalar SQL, byte for byte in the
/// parts that matter, no ARRAY JOIN and no refusal.
#[test]
fn coupled_count_scalar_when_column_types_empty() {
    let schema = coupled_schema("");
    let got = lowered(COUPLED_OPTIONAL, &schema, &LowerOptions::default());
    for part in [
        "v3.answers AS \"v4__ip\"",
        "v3.answers IS NOT NULL",
        "LEFT JOIN optional_o1 AS o1",
        "count(o1.v4__ip)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("ARRAY JOIN"), "{got}");
    let got = lowered(COUPLED_PLAIN, &schema, &LowerOptions::default());
    for part in ["count(v3.answers)", "v3.answers IS NOT NULL"] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("ARRAY JOIN"), "{got}");
    // Whole-node reads are as before too: the node relation, grouped by
    // the (unknown-typed) identity column.
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) RETURN rip",
        &schema,
        &LowerOptions::default(),
    );
    assert!(got.contains("__cg_nodes_ResolvedIP AS"), "{got}");
    assert!(!got.contains("ARRAY JOIN"), "{got}");
}

/// #504 (fix round 1): `RETURN rip` is one node per answer: the exploded
/// element is the node's identity in both shapes, and no node-relation
/// CTE grouped by the whole array stands between them.
#[test]
fn coupled_return_rip_reads_array_elements() {
    let schema = coupled_schema("      column_types: {answers: \"Array(String)\"}\n");
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) RETURN rip",
        &schema,
        &LowerOptions::default(),
    );
    for part in [
        "ARRAY JOIN v3.answers AS __cg_v3_answers",
        "__cg_v3_answers AS \"v4__ip\"",
        "o1.p2_v4_ip",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("__cg_nodes_ResolvedIP"), "{got}");
    assert!(!got.contains("v3.answers AS \"v4__ip\""), "{got}");
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) RETURN rip",
        &schema,
        &LowerOptions::default(),
    );
    for part in [
        "ARRAY JOIN v3.answers AS __cg_v3_answers",
        "__cg_v3_answers AS \"rip.ip\"",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("__cg_nodes_ResolvedIP"), "{got}");
}

/// #504 (fix round 1): `collect(rip)` collects one node per answer, and a
/// mixed `RETURN rip, count(rip)` counts per element (the whole node is
/// the group key), in the OPTIONAL shape.
#[test]
fn coupled_collect_and_mixed_rip_count_array_elements() {
    let schema = coupled_schema("      column_types: {answers: \"Array(String)\"}\n");
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN d.name, collect(rip)",
        &schema,
        &LowerOptions::default(),
    );
    for part in ["ARRAY JOIN v3.answers AS __cg_v3_answers", "o1.v4__ip"] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("__cg_nodes_ResolvedIP"), "{got}");
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN rip, count(rip)",
        &schema,
        &LowerOptions::default(),
    );
    for part in [
        "ARRAY JOIN v3.answers AS __cg_v3_answers",
        "count(o1.v4__ip)",
        "GROUP BY o1.p2_v4_ip, o1.v4__ip",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("__cg_nodes_ResolvedIP"), "{got}");
}

/// #504 (fix round 1): a standalone `MATCH (rip)` reads the node relation
/// expanded: one row per element, grouped by the element.
#[test]
fn coupled_standalone_rip_reads_array_elements() {
    let schema = coupled_schema("      column_types: {answers: \"Array(String)\"}\n");
    let got = lowered(
        "MATCH (rip:ResolvedIP) RETURN rip",
        &schema,
        &LowerOptions::default(),
    );
    for part in ["ARRAY JOIN e.answers AS __cg_id_ip", "__cg_id_ip AS \"ip\""] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("e.answers AS \"ip\""), "{got}");
}

/// #504 (fix round 1): the same for whole-node reads, in both MATCH shapes
/// and standalone: types populated but the identity absent change nothing.
#[test]
fn coupled_whole_node_unchanged_when_identity_type_undeclared() {
    let untyped = coupled_schema("");
    let partial = coupled_schema("      column_types: {query: String}\n");
    for q in [
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) RETURN rip",
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) RETURN rip",
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN d.name, collect(rip)",
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN rip, count(rip)",
        "MATCH (rip:ResolvedIP) RETURN rip",
    ] {
        let got = lowered(q, &partial, &LowerOptions::default());
        assert!(!got.contains("ARRAY JOIN"), "{got}");
        assert_eq!(got, lowered(q, &untyped, &LowerOptions::default()), "{q}");
    }
}

/// #504: an OPTIONAL MATCH that needs a drive (`WHERE` reads an input
/// variable the pattern does not share) snapshots the rows so far: the
/// snapshot keeps the outer expansion and so does the outer SELECT.
#[test]
fn coupled_expansion_survives_an_optional_drive() {
    let schema = coupled_schema("      column_types: {answers: \"Array(String)\"}\n");
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         OPTIONAL MATCH (d)-[:RESOLVED_TO]->(r2:ResolvedIP) WHERE r2.ip = a.ip \
         RETURN a.ip, d.name, count(rip), count(r2)",
        &schema,
        &LowerOptions::default(),
    );
    // The outer rows are closed into `with_w1` for the drive, with their
    // expansion in that CTE; the OPTIONAL subquery expands its own scan.
    assert_eq!(got.matches("ARRAY JOIN").count(), 2, "{got}");
    assert!(got.contains("__cg_v3_answers AS \"v4__ip\""), "{got}");
    assert!(got.contains("count(w1.v4__ip)"), "{got}");
    assert!(
        got.contains("ARRAY JOIN v5.answers AS __cg_v5_answers"),
        "{got}"
    );
    assert!(got.contains("count(o3.v6__ip)"), "{got}");
    assert!(got.contains("LEFT JOIN optional_"), "{got}");
    // A subquery drive snapshots the expanded rows (`snapshot`): the
    // drive, the subquery and the final SELECT each carry an expansion.
    let got = lowered(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN a.ip, rip.ip, \
         EXISTS { MATCH (d)-[:RESOLVED_TO]->(z:ResolvedIP) WHERE z.ip = a.ip }",
        &schema,
        &LowerOptions::default(),
    );
    assert_eq!(
        got.matches("ARRAY JOIN v3.answers AS __cg_v3_answers")
            .count(),
        2,
        "{got}"
    );
    assert!(got.contains("__cg_v3_answers AS \"rip.ip\""), "{got}");
}

#[test]
fn a_closed_pattern_ties_one_scan_twice() {
    has(
        "MATCH (a)-[r]->(a) RETURN count(*)",
        &["ON v1.follower_id = v0.user_id AND v1.followed_id = v0.user_id"],
    );
}

#[test]
fn comma_parts_without_a_tie_are_a_cross_join() {
    has(
        "MATCH (a:User), (p:Post) RETURN count(*)",
        &["CROSS JOIN test_integration.posts_test AS v1"],
    );
}

#[test]
fn relationships_of_one_match_are_distinct() {
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(c:User) RETURN count(*)",
        &["WHERE v1.follow_id <> v3.follow_id"],
    );
    // Across MATCH clauses there is no uniqueness.
    let two = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) MATCH (b)-[:FOLLOWS]->(c:User) RETURN count(*)",
    ));
    assert!(!two.contains("<>"), "{two}");
}

#[test]
fn a_variable_from_an_earlier_clause_is_the_same_scan() {
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b) MATCH (c)-[r]->(d) RETURN count(*)",
        &[
            "JOIN test_integration.users_test AS v3 ON v1.follower_id = v3.user_id",
            "JOIN test_integration.users_test AS v4 ON v1.followed_id = v4.user_id",
        ],
    );
    let got = sql("MATCH (a:User)-[r:FOLLOWS]->(b) MATCH (c)-[r]->(d) RETURN count(*)");
    assert_eq!(got.matches("user_follows_test").count(), 1, "{got}");
}

#[test]
fn what_cannot_match_returns_no_rows() {
    // Impossible pattern, unknown label, a bound node written with another label.
    for q in [
        "MATCH (p:Post)-[:FOLLOWS]->(x) RETURN count(*)",
        "MATCH (n:NoSuchLabel) RETURN count(*)",
        "MATCH (a:User) MATCH (a:Post) RETURN count(*)",
        "MATCH (a:User)-[r:FOLLOWS]->(b) MATCH ()-[r:LIKED]->() RETURN count(*)",
    ] {
        let got = squash(&sql(q));
        assert!(got.ends_with("WHERE false"), "{q}\n{got}");
    }
    // Scans that do match stay in FROM (the SELECT may read them); with no
    // scan at all there is no FROM.
    has(
        "MATCH (a:User), (b:Nope) RETURN a.name AS n",
        &["FROM test_integration.users_test AS v0", "WHERE false"],
    );
    let none = squash(&sql(
        "MATCH (b:Nope) RETURN count(*) AS c, collect(b.name) AS l",
    ));
    assert!(!none.contains("FROM"), "{none}");
    assert!(none.contains(r#"THEN [] ELSE [] END AS "l""#), "{none}");
}

#[test]
fn aggregates_of_no_values() {
    // Neo4j: [], 0, 0, NULL. ClickHouse gives NULL for groupArray/sum of a
    // NULL literal (`Nullable(Nothing)`), so these are folded.
    // Still an aggregate, so the query returns one row. (An undeclared
    // property is NULL in Neo4j-compat mode.)
    has_compat(
        "MATCH (a:User) RETURN collect(a.nickname) AS l, sum(a.nickname) AS s, count(a.nickname) AS c, max(a.nickname) AS m",
        &[
            r#"CASE WHEN count(*) >= 0 THEN [] ELSE [] END AS "l""#,
            r#"CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END AS "s""#,
            r#"CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END AS "c""#,
            r#"CASE WHEN count(*) >= 0 THEN NULL ELSE NULL END AS "m""#,
        ],
    );
    has_compat(
        "MATCH (a:User) RETURN collect(DISTINCT a.nickname) AS l",
        &[r#"CASE WHEN count(*) >= 0 THEN [] ELSE [] END AS "l""#],
    );
}

#[test]
fn constant_sort_and_grouping_keys() {
    // `ORDER BY 1` would be a column position in ClickHouse.
    let got = squash(&sql(
        "MATCH (a:User) RETURN a.name AS n, 1 AS one ORDER BY one, n",
    ));
    assert!(got.ends_with("ORDER BY v0.full_name ASC"), "{got}");
    // `GROUP BY 1` likewise; one constant group keeps "no row on no input".
    let got = squash(&sql("MATCH (a:User) RETURN count(*) AS c, 1 AS k"));
    assert!(!got.contains("GROUP BY"), "{got}");
    assert!(got.contains("HAVING count(*) > 0"), "{got}");
    let got = squash(&sql("RETURN 42 AS x ORDER BY x"));
    assert!(!got.contains("ORDER BY"), "{got}");
}

#[test]
fn identity_comparisons_respect_labels_and_types() {
    has(
        "MATCH (a:User), (p:Post) WHERE a = p RETURN count(*)",
        &["WHERE false"],
    );
    has(
        "MATCH (a:User), (p:Post) WHERE a <> p RETURN count(*)",
        &["WHERE true"],
    );
    has(
        "MATCH (a:User), (b:User) WHERE a <> b RETURN count(*)",
        &["WHERE v0.user_id <> v1.user_id"],
    );
    has(
        "MATCH ()-[r1:FOLLOWS]->(), ()-[r2:LIKED]->() WHERE r1 = r2 RETURN count(*)",
        &["false"],
    );
    has(
        "MATCH (a:User) RETURN count(a) AS c, count(DISTINCT a) AS d",
        &[
            r#"count(v0.user_id) AS "c""#,
            r#"count(DISTINCT v0.user_id) AS "d""#,
        ],
    );
}

#[test]
fn a_node_used_as_a_value_is_not_lowered() {
    // In a list (`[a]`, `collect(a)`) it is a tuple (S7e2a); as a direct
    // map value since #1378c (`a_map_holding_a_node_directly_1378c`);
    // elsewhere not.
    for q in [
        "MATCH (a:User) RETURN collect(CASE WHEN a.age > 30 THEN a END) AS l",
        "MATCH (a:User), (p:Post) RETURN count(DISTINCT CASE WHEN a.age > 30 THEN a ELSE p END) AS c",
        "MATCH (a:User), (b:User) RETURN coalesce(a, b) AS n",
    ] {
        not_lowered(q, "node");
    }
}

#[test]
fn the_tenant_selects_the_parameterized_view() {
    let schema =
        GraphSchemaConfig::from_yaml_str(include_str!("../../../schemas/test/multi_tenant.yaml"))
            .unwrap()
            .to_graph_schema()
            .unwrap();
    let tenant = |tenant_id: Option<&str>, explicit: Option<&str>| {
        let opts = ReadOptions {
            tenant_id: tenant_id.map(str::to_string),
            view_parameter_values: explicit
                .map(|v| HashMap::from([("tenant_id".to_string(), v.to_string())])),
            ..Default::default()
        };
        squash(
            &translate_bound_plan("MATCH (u:User) RETURN u.name", &schema, &opts)
                .unwrap()
                .sql,
        )
    };
    assert!(tenant(Some("acme"), None).contains("users_by_tenant(tenant_id = 'acme')"));
    // As in the legacy planner, an explicit view parameter wins.
    assert!(tenant(Some("acme"), Some("globex")).contains("(tenant_id = 'globex')"));
}

#[test]
fn inline_properties_and_unmapped_properties() {
    has(
        "MATCH (a:User {name: 'Alice Johnson'})-[:FOLLOWS {follow_date: '2024-01-01'}]->(b) RETURN b.city",
        &["v0.full_name = 'Alice Johnson'", "v1.follow_date = '2024-01-01'"],
    );
    // An undeclared property reads the same-named column, as on the legacy
    // path (a wide table needs no mapping per column; a missing column is a
    // ClickHouse error).
    has(
        "MATCH (a:User) RETURN a.nickname",
        &[r#"v0.nickname AS "a.nickname""#],
    );
}

/// Lower `q` over `schema` with `options` (no query context needed).
fn lowered(q: &str, schema: &GraphSchema, options: &LowerOptions) -> String {
    let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(q).unwrap();
    let bound = crate::bound_plan::bind_statement(&stmt, schema).unwrap();
    let plan = lower_statement(&bound, schema, options).unwrap();
    crate::server::query_context::with_query_context_sync(
        crate::server::query_context::QueryContext::new(None),
        || {
            crate::server::query_context::set_current_schema(std::sync::Arc::new(schema.clone()));
            squash(
                &crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(
                    plan.plan,
                ),
            )
        },
    )
}

#[test]
fn undeclared_properties_are_null_when_known_absent() {
    // Discovered columns are every property: anything else is NULL.
    let config = GraphSchemaConfig::from_yaml_str(
        r#"
graph_schema:
  nodes:
    - label: U
      database: db
      table: u
      node_id: id
      auto_discover_columns: true
      exclude_columns: [secret]
      property_mappings: {}
  edges: []
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "u",
        ["id", "name", "secret"]
            .iter()
            .map(|c| {
                crate::graph_catalog::column_info::ColumnInfo::new(
                    c.to_string(),
                    "String".to_string(),
                )
            })
            .collect(),
    );
    let discovered = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH (u:U) RETURN u.name, u.secret, u.nickname",
        &discovered,
        &LowerOptions::default(),
    );
    for part in [
        r#"v0.name AS "u.name""#,
        r#"NULL AS "u.secret""#,
        r#"NULL AS "u.nickname""#,
    ] {
        assert!(got.contains(part), "missing `{part}` in {got}");
    }

    // Neo4j-compat mode: NULL on every element.
    let got = lowered(
        "MATCH (a:User) RETURN a.nickname",
        &social(),
        &LowerOptions {
            neo4j_compat: true,
            ..LowerOptions::default()
        },
    );
    assert!(got.contains(r#"NULL AS "a.nickname""#), "{got}");
}

#[test]
fn projection_aggregation_order_and_paging() {
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN a.city AS c, count(b) AS n ORDER BY n DESC, c SKIP 1 LIMIT 2",
        &[
            r#"SELECT v0.city AS "c", count(v2.user_id) AS "n""#,
            "GROUP BY v0.city",
            // Neo4j's null order (the printer's, as for the legacy path).
            "ORDER BY count(v2.user_id) DESC NULLS FIRST, v0.city ASC",
            "LIMIT 1, 2",
        ],
    );
    has(
        "MATCH (a:User) RETURN DISTINCT a.city",
        &[r#"SELECT DISTINCT v0.city AS "a.city""#],
    );
    has("RETURN 1 + 1 AS two", &[r#"SELECT 1 + 1 AS "two""#]);
}

#[test]
fn labels_and_types_are_static() {
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b) RETURN type(r) AS t, labels(a) AS l, a:User AS u",
        &[
            r#"'FOLLOWS' AS "t""#,
            r#"['User'] AS "l""#,
            r#"CAST(true AS Nullable(Bool)) AS "u""#,
        ],
    );
}

#[test]
fn table_options_come_from_the_schema() {
    let opts = ReadOptions {
        view_parameter_values: Some(HashMap::from([("tenant".to_string(), "t'1".to_string())])),
        ..Default::default()
    };
    let got = squash(
        &translate_bound_plan("MATCH (a:A) RETURN a.name", &options_schema(), &opts)
            .unwrap()
            .sql,
    );
    assert!(got.contains("FROM db.a(tenant = 't''1') AS v0"), "{got}");
    assert!(got.contains("WHERE ((v0.kind = 'x'))"), "{got}");
    // FINAL on the FROM table prints; a joined table is read as the
    // relation of its merged rows (S11k).
    let got = squash(
        &translate_bound_plan("MATCH (b:B) RETURN count(*)", &options_schema(), &opts)
            .unwrap()
            .sql,
    );
    assert!(got.contains("FROM db.b AS v0 FINAL"), "{got}");
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:A)-[:R]->(b:B) RETURN count(*)",
            &options_schema(),
            &opts,
        )
        .unwrap()
        .sql,
    );
    assert!(got.contains("JOIN db.b AS v2 FINAL ON"), "{got}");
}

#[test]
fn what_is_not_lowered_yet() {
    not_lowered(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN labels(b) AS l",
        "labels() of a node an OPTIONAL MATCH may leave NULL",
    );
    // A walk of several types carries no element tuples (S7e2b).
    not_lowered(
        "MATCH p = (a:User)-[:FOLLOWS|LIKED*1..2]->(b) RETURN [x IN nodes(p) | x.name] AS n",
        "nodes() of a path other than",
    );
    // (`head`/`last`/`tail` of a walk's nodes lower since #1378 residual,
    // `head_last_and_tail_of_lists_of_nodes_1378`; `reverse`, `min`/`max`
    // of a node list lower since the #1378b residual, below.)
    not_lowered(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE id(r) > 1 RETURN b.name",
        "id() of a relationship other than",
    );
    not_lowered("MATCH (n) RETURN n.*", "`v.*` of an element of several");
    not_lowered(
        "MATCH (:User)-[r:FOLLOWS|LIKED]->() RETURN r.*",
        "`v.*` of an element of several",
    );
    // `id(n)` of a node of several labels as a value other than a RETURN
    // item (I5b): carried by a WITH, collected, aggregated.
    for q in [
        "MATCH (n) WITH id(n) AS i RETURN i",
        "MATCH (n) RETURN collect(id(n)) AS i",
        "MATCH (n) RETURN count(DISTINCT id(n)) AS i",
    ] {
        not_lowered(
            q,
            "id() of a node of several labels other than as a RETURN item",
        );
    }
}

/// §4.1: the bound-plan path depends on neither the analyzer nor the render
/// composition code, so it cannot inherit their name-keyed repairs.
#[test]
fn the_bound_plan_does_not_use_the_legacy_composition() {
    const FORBIDDEN: &[&str] = &[
        "query_planner::analyzer",
        "plan_ctx",
        "render_plan::plan_builder",
        "with_to_cte",
        "join_builder",
        "from_builder",
        "filter_builder",
        "filter_pipeline",
        "plan_optimizer",
        "cte_extraction",
        "variable_scope",
        "query_context",
    ];
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/bound_plan");
    let mut stack = vec![dir];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            if path.file_name().is_some_and(|n| n == "tests.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            for line in text.lines().filter(|l| !l.trim_start().starts_with("//")) {
                for f in FORBIDDEN {
                    assert!(!line.contains(f), "{}: uses `{f}`: {line}", path.display());
                }
            }
        }
    }
}

#[test]
fn sum_and_collect_of_always_null_expressions() {
    // ClickHouse: NULL for an argument typed Nullable(Nothing); Neo4j: 0, [].
    // (An undeclared property is NULL in Neo4j-compat mode.)
    has_compat(
        "MATCH (a:User) RETURN sum(a.nope + 1) AS s, collect(toUpper(a.nope)) AS l, sum(a.age) AS t",
        &[
            r#"coalesce(sum(NULL + 1), 0) AS "s""#,
            r#"coalesce(groupArray(upperUTF8(NULL)), []) AS "l""#,
            r#"coalesce(sum(v0.age), 0) AS "t""#,
        ],
    );
    // count of an element that matches nothing is still one row: 0.
    has(
        "MATCH (x:Nope) RETURN count(x) AS c, count(DISTINCT x) AS d",
        &[
            r#"CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END AS "c""#,
            r#"CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END AS "d""#,
        ],
    );
}

#[test]
fn relationships_of_one_type_in_different_tables_are_never_equal() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_two_tables
graph_schema:
  nodes:
    - { label: U, database: db, table: u, node_id: id, property_mappings: { id: id } }
    - { label: P, database: db, table: p, node_id: id, property_mappings: { id: id } }
  edges:
    - { type: K, database: db, table: ku, from_id: a, to_id: b, edge_id: id, from_node: U, to_node: U, property_mappings: {} }
    - { type: K, database: db, table: kp, from_id: a, to_id: b, edge_id: id, from_node: U, to_node: P, property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let q = |w: &str| {
        squash(
            &translate_bound_plan(
                &format!(
                    "MATCH (a:U)-[r1:K]->(b:U), (c:U)-[r2:K]->(p:P) WHERE {w} RETURN count(*)"
                ),
                &schema,
                &ReadOptions::default(),
            )
            .unwrap()
            .sql,
        )
    };
    assert!(q("r1 = r2").contains("WHERE false"), "{}", q("r1 = r2"));
    assert!(q("r1 <> r2").contains("WHERE true"), "{}", q("r1 <> r2"));
}

// ------------------------------------------------------------------ S4b WITH

#[test]
fn a_with_is_a_cte_of_its_output_scope() {
    // A carried node exports its identity and the properties read later.
    has(
        "MATCH (a:User) WITH a RETURN a.name",
        &[
            "WITH with_w1 AS ( SELECT v0.user_id AS \"v1__user_id\", v0.full_name AS \"p2_v1_name\" \
             FROM test_integration.users_test AS v0 )",
            "SELECT w1.p2_v1_name AS \"a.name\" FROM with_w1 AS w1",
        ],
    );
    // A value exports its value under its binding's name.
    has(
        "MATCH (a:User) WITH a.name AS n RETURN n",
        &[
            "v0.full_name AS \"v1\"",
            "SELECT w1.v1 AS \"n\" FROM with_w1 AS w1",
        ],
    );
    // A property read only after a second pass-through is exported by both.
    has(
        "MATCH (a:User) WITH a AS b WITH b AS c RETURN c.name",
        &[
            "v0.full_name AS \"p2_v1_name\"",
            "w1.p2_v1_name AS \"p2_v2_name\"",
            "SELECT w2.p2_v2_name AS \"c.name\" FROM with_w2 AS w2",
        ],
    );
}

#[test]
fn a_carried_element_is_tied_by_its_exported_columns() {
    has(
        "MATCH (a:User) WITH a MATCH (a)-[:FOLLOWS]->(b:User) RETURN b.name",
        &[
            "FROM with_w1 AS w1 JOIN test_integration.user_follows_test AS v2 \
             ON v2.follower_id = w1.v1__user_id",
        ],
    );
    // A relationship also exports its endpoints, so it can be matched again.
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH r MATCH (x)<-[r]-(y) RETURN x.name",
        &[
            "v1.follow_id AS \"v3__follow_id\", v1.follower_id AS \"v3__follower_id\", \
             v1.followed_id AS \"v3__followed_id\"",
            "JOIN test_integration.users_test AS v4 ON w1.v3__followed_id = v4.user_id",
            "JOIN test_integration.users_test AS v5 ON w1.v3__follower_id = v5.user_id",
        ],
    );
    // ... and takes part in the uniqueness of the MATCH that uses it.
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH r MATCH (x)-[r]->(y)-[s:FOLLOWS]->(z) \
         RETURN count(*)",
        &["WHERE w1.v3__follow_id <> v6.follow_id"],
    );
    // Two elements of one CTE tie in WHERE.
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH a, r MATCH (a)-[r]->(c) RETURN count(*)",
        &["FROM with_w1 AS w1 JOIN test_integration.users_test AS v5 ON w1.v4__followed_id = v5.user_id \
           WHERE w1.v4__follower_id = w1.v3__user_id"],
    );
    // A CTE with no tie to the next pattern is a cross join: its rows count.
    has(
        "MATCH (a:User) WITH count(*) AS c MATCH (b:User) RETURN c, b.name",
        &["FROM with_w1 AS w1 CROSS JOIN test_integration.users_test AS v2"],
    );
}

#[test]
fn with_aggregation_groups_by_identity() {
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, count(b) AS c WHERE c > 1 RETURN a.name, c",
        &[
            "count(v2.user_id) AS \"v4\"",
            "GROUP BY v0.user_id, v0.full_name HAVING count(v2.user_id) > 1",
        ],
    );
}

/// A WITH's modifiers run in the fixed order ORDER BY, SKIP, LIMIT, WHERE:
/// the WHERE filters the rows the LIMIT kept (#1311; Neo4j: 0 here).
#[test]
fn with_where_filters_the_rows_its_limit_kept() {
    has(
        "MATCH (u:User) WITH u ORDER BY u.age LIMIT 5 WHERE u.age > 30 RETURN count(*)",
        &[
            "AS \"__keep\"",
            "ORDER BY v0.age ASC LIMIT 5)",
            "FROM with_w1 AS w1 WHERE w1.__keep",
        ],
    );
    // Without a SKIP / LIMIT it is an ordinary WHERE (HAVING if aggregating).
    has(
        "MATCH (a:User) WITH a WHERE a.age > 25 RETURN count(*)",
        &["FROM test_integration.users_test AS v0 WHERE v0.age > 25 )"],
    );
}

#[test]
fn rows_keep_their_order_until_a_match_or_an_aggregation() {
    // The order travels as exported key columns: the second WITH's LIMIT and
    // the RETURN read the rows in it.
    has(
        "MATCH (a:User) WITH a.name AS n ORDER BY n WITH n LIMIT 2 RETURN n",
        &[
            "v0.full_name AS \"__o0\"",
            "FROM with_w1 AS w1 ORDER BY w1.__o0 ASC LIMIT 2)",
            "FROM with_w2 AS w2 ORDER BY w2.__o0 ASC",
        ],
    );
    // A MATCH leaves the rows in no order.
    let joined = squash(&sql(
        "MATCH (a:User) WITH a ORDER BY a.name MATCH (a)-[:FOLLOWS]->(b:User) RETURN b.name",
    ));
    assert!(!joined.contains("ORDER BY"), "{joined}");
    // `collect` lists ordered rows in their order (S7e1): numbered first.
    has(
        "MATCH (a:User) WITH a ORDER BY a.name RETURN collect(a.name) AS names",
        &[
            r#"row_number() OVER (ORDER BY w1.__o0 ASC) AS "__cg_row" FROM with_w1 AS w1 )"#,
            "SELECT arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w2.__cg_row, \
             w2.p2_v1_name), NOT isNull(w2.p2_v1_name)))) AS \"names\" FROM with_w2 AS w2",
        ],
    );
    // DISTINCT keeps the order as first seen, numbered for its LIMIT.
    has(
        "MATCH (a:User) WITH a ORDER BY a.name WITH DISTINCT a.country AS c LIMIT 2 RETURN c",
        &[
            r#"row_number() OVER (ORDER BY w1.__o0 ASC) AS "__cg_row""#,
            r#"minOrNull(w2.__cg_row) AS "__o0""#,
            "GROUP BY w2.p2_v1_country",
            "ORDER BY minOrNull(w2.__cg_row) ASC LIMIT 2)",
        ],
    );
}

#[test]
fn free_standing_order_skip_limit() {
    // `MATCH … ORDER BY … LIMIT …` (GQL style): the scope is exported as is.
    has(
        "MATCH (a:User) ORDER BY a.name DESC SKIP 1 LIMIT 2 RETURN a.name",
        &[
            "WITH with_w1 AS ( SELECT v0.user_id AS \"v0__user_id\", v0.full_name AS \"p2_v0_name\", \
             v0.full_name AS \"__o0\" FROM test_integration.users_test AS v0 \
             ORDER BY v0.full_name DESC NULLS FIRST LIMIT 1, 18446744073709551615)",
            "FROM with_w1 AS w1 ORDER BY w1.__o0 DESC NULLS FIRST LIMIT 2)",
            "SELECT w2.p2_v0_name AS \"a.name\" FROM with_w2 AS w2 ORDER BY w2.__o0 DESC NULLS FIRST",
        ],
    );
}

#[test]
fn an_uncorrelated_call_joins_its_body() {
    // Its body is one query of its own, read as a CTE and cross joined.
    has(
        "CALL { RETURN 1 AS x } RETURN x",
        &[
            "WITH with_call_1 AS ( SELECT 1 AS \"x\" )",
            "SELECT call_1.x AS \"x\" FROM with_call_1 AS call_1",
        ],
    );
    has(
        "MATCH (u:User) CALL { RETURN 1 AS one } RETURN u.name AS name, one",
        &[
            "SELECT v0.full_name AS \"name\", call_1.one AS \"one\"",
            "FROM test_integration.users_test AS v0 CROSS JOIN with_call_1 AS call_1",
        ],
    );
    // The outputs are values of the outer rows.
    has(
        "CALL { RETURN 1 AS x } RETURN x + 1 AS y",
        &["call_1.x + 1 AS \"y\""],
    );
}

#[test]
fn a_non_deterministic_call_body_is_refused_unless_it_opens_the_query() {
    // The body is evaluated once for every input row, where Cypher draws
    // `rand()` once per row: `UNWIND [1,2,3] AS x CALL { RETURN rand() AS r }
    // RETURN count(DISTINCT r)` is 3 in Neo4j and would be 1 here.
    for q in [
        "UNWIND [1, 2, 3] AS x CALL { RETURN rand() AS r } RETURN x, r",
        "MATCH (u:User) CALL { RETURN randomUUID() AS r } RETURN u.name AS name, r",
        "UNWIND [1, 2] AS x CALL { RETURN rand() + 1 AS r } RETURN x, r",
        "UNWIND [1, 2] AS x CALL { CALL { RETURN rand() AS r } RETURN r } RETURN x, r",
        "UNWIND [1, 2] AS x CALL { WITH 1 AS one RETURN CASE WHEN one = 1 THEN rand() END AS r } \
         RETURN x, r",
    ] {
        let err = translate_bound_plan(q, &social(), &ReadOptions::default()).unwrap_err();
        assert!(err.contains("non-deterministic function"), "{q}: {err}");
    }
    // A CALL that opens the query runs for one row: exact.
    has(
        "CALL { RETURN rand() AS r } RETURN r",
        &["WITH with_call_1 AS ( SELECT randCanonical() AS \"r\" )"],
    );
    // A deterministic body is unaffected.
    has(
        "UNWIND [1, 2] AS x CALL { RETURN abs(-1) AS one } RETURN x, one",
        &["abs(0 - 1) AS \"one\""],
    );
}

#[test]
fn a_call_body_returns_plain_values_only() {
    // `id()` is a value to the binder, but its column is a node id, which
    // Bolt encodes; carrying it through as a plain value would lose that.
    let err = translate_bound_plan(
        "CALL { MATCH (u:User) RETURN id(u) AS i } RETURN i",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(err.contains("only plain values"), "{err}");
}

#[test]
fn a_call_body_is_a_full_query() {
    has(
        "CALL { MATCH (u:User) RETURN count(u) AS c } RETURN c",
        &[
            "WITH with_call_1 AS ( SELECT count(v0.user_id) AS \"c\" \
             FROM test_integration.users_test AS v0 )",
            "SELECT call_1.c AS \"c\" FROM with_call_1 AS call_1",
        ],
    );
    // Its own WITH keeps the names of its CTEs before the CALL's.
    has(
        "CALL { MATCH (u:User) WITH u RETURN u.user_id AS id } RETURN id",
        &[
            "WITH with_w1 AS",
            "with_call_2 AS (",
            "FROM with_call_2 AS call_2",
        ],
    );
    // Two CALLs are two relations.
    has(
        "CALL { RETURN 1 AS x } CALL { RETURN 2 AS y } RETURN x, y",
        &[
            "WITH with_call_1 AS ( SELECT 1 AS \"x\" ), with_call_2 AS ( SELECT 2 AS \"y\" )",
            "FROM with_call_1 AS call_1 CROSS JOIN with_call_2 AS call_2",
        ],
    );
}

#[test]
fn constants_need_no_column() {
    has(
        "WITH 1 AS x RETURN x",
        &[
            "WITH with_w1 AS ( SELECT 1 AS \"__row\" )",
            "SELECT 1 AS \"x\" FROM with_w1 AS w1",
        ],
    );
    // An aggregate of a NULL carried by a WITH still folds to Cypher's value.
    has(
        "MATCH (a:User) WITH a, NULL AS x RETURN collect(x) AS l",
        &["CASE WHEN count(*) >= 0 THEN [] ELSE [] END AS \"l\""],
    );
}

/// Review of S4b, each checked on ClickHouse and Neo4j 5.26.
#[test]
fn a_group_key_that_matches_nothing_still_groups() {
    // Neo4j: no row (no group). The key exports no column, so the WITH must
    // not become a global aggregate (one row, c = 0).
    has(
        "MATCH (a:Nope) WITH a, count(*) AS c RETURN c",
        &["WHERE false HAVING count(*) > 0 )"],
    );
}

#[test]
fn a_collect_read_in_first_seen_order_over_renumbered_rows() {
    // The rows are numbered by two lowering-made numbers (two UNWINDs), the
    // projection collects and its own first-seen order is read: the rows are
    // renumbered for the first-seen order, and the `collect` is ordered by
    // the new number, not by the old columns of the CTE before it (which the
    // projection's CTE cannot read: ClickHouse Code 47).
    let s = squash(&sql(
        "UNWIND [3, 1, 2, 3] AS x UNWIND [1, 2] AS y WITH x, collect(y) AS ys LIMIT 10 \
         RETURN x, ys",
    ));
    assert!(
        s.contains("groupArrayIf((w4.__cg_row, w4.v1), NOT isNull(w4.v1))"),
        "{s}"
    );
    assert!(!s.contains("tuple(w3."), "{s}");
    assert!(
        s.contains("ORDER BY minOrNull(w4.__cg_row) ASC LIMIT 10"),
        "{s}"
    );
    // An ORDER BY, then an UNWIND, then the same.
    let s = squash(&sql(
        "MATCH (a:User) WITH a ORDER BY a.name UNWIND [1, 2] AS y \
         WITH a.country AS g, collect(y) AS ys LIMIT 3 RETURN g, ys",
    ));
    assert!(!s.contains("tuple(w3."), "{s}");
    assert!(s.contains("minOrNull("), "{s}");
}

#[test]
fn an_order_the_sql_cannot_keep_is_not_relied_on() {
    // `collect` reads its input in order, whatever the projection's own
    // ORDER BY does to the groups: by the rows' number, numbered before the
    // WITH's own CTE (S7e1).
    has(
        "MATCH (a:User) WITH a ORDER BY a.name WITH a.country AS c, collect(a.name) AS names \
         ORDER BY c RETURN c, names",
        &[
            r#"row_number() OVER (ORDER BY w1.__o0 ASC) AS "__cg_row" FROM with_w1 AS w1 )"#,
            "with_w3 AS ( SELECT w2.p2_v1_country AS \"v2\", arrayMap(t -> t.2, arraySort(t -> \
             t.1, groupArrayIf((w2.__cg_row, w2.p2_v1_name), NOT isNull(w2.p2_v1_name)))) AS \
             \"v3\", w2.p2_v1_country AS \"__o0\" FROM with_w2 AS w2 GROUP BY w2.p2_v1_country )",
            "FROM with_w3 AS w3 ORDER BY w3.__o0 ASC",
        ],
    );
    // DISTINCT and aggregation keep their input's first-seen order in Neo4j.
    // Where a later clause reads it, the input rows are numbered and each
    // group ordered by its first row's number.
    has(
        "MATCH (a:User) WITH a ORDER BY a.name DESC WITH DISTINCT a.country AS c \
         WITH c LIMIT 3 RETURN c",
        &[
            r#"row_number() OVER (ORDER BY w1.__o0 DESC NULLS FIRST) AS "__cg_row""#,
            r#"minOrNull(w2.__cg_row) AS "__o0""#,
            "GROUP BY w2.p2_v1_country",
            "ORDER BY w3.__o0 ASC LIMIT 3)",
        ],
    );
    has(
        "MATCH (a:User) WITH a ORDER BY a.name DESC WITH DISTINCT a \
         WITH collect(a.name) AS l RETURN l",
        &[
            r#"minOrNull(w2.__cg_row) AS "__o0""#,
            "GROUP BY w2.v1__user_id, w2.p2_v1_name",
            r#"row_number() OVER (ORDER BY w3.__o0 ASC) AS "__cg_row""#,
            "arraySort(t -> t.1, groupArrayIf((w4.__cg_row, w4.p2_v2_name)",
        ],
    );
    has(
        "MATCH (a:User) ORDER BY a.name WITH DISTINCT a.country AS c LIMIT 2 RETURN c",
        &[
            r#"row_number() OVER (ORDER BY v0.full_name ASC) AS "__cg_row""#,
            "GROUP BY w1.p2_v0_country",
            "ORDER BY minOrNull(w1.__cg_row) ASC LIMIT 2)",
        ],
    );
    // A final RETURN's DISTINCT and an aggregation with a LIMIT read it too.
    has(
        "MATCH (a:User) WITH a ORDER BY a.name RETURN DISTINCT a.country AS c LIMIT 2",
        &[
            r#"row_number() OVER (ORDER BY w1.__o0 ASC) AS "__cg_row""#,
            "GROUP BY w2.p2_v1_country",
            "ORDER BY minOrNull(w2.__cg_row) ASC LIMIT 2",
        ],
    );
    has(
        "MATCH (a:User) WITH a ORDER BY a.name WITH a.country AS c, count(*) AS k \
         LIMIT 2 RETURN c, k",
        &[
            r#"minOrNull(w2.__cg_row) AS "__o0""#,
            "GROUP BY w2.p2_v1_country",
            "ORDER BY minOrNull(w2.__cg_row) ASC LIMIT 2)",
        ],
    );
    // Nothing reads the order: no numbering.
    let unordered = squash(&sql(
        "MATCH (a:User) WITH a ORDER BY a.name WITH DISTINCT a.country AS c RETURN c",
    ));
    assert!(!unordered.contains("__cg_row"), "{unordered}");
    let aggregated = squash(&sql(
        "MATCH (a:User) WITH a ORDER BY a.name WITH a.country AS c, count(*) AS k RETURN c, k",
    ));
    assert!(!aggregated.contains("__cg_row"), "{aggregated}");
    // A MATCH ends the order, so nothing is lost.
    sql(
        "MATCH (a:User) WITH a ORDER BY a.name MATCH (a)-[:FOLLOWS]->(b:User) \
         RETURN collect(b.name) AS l",
    );
}

/// Spark's `length` is string-only: `size()` of a list carried by a WITH
/// must print Spark `size`. The lowered plan has no variable registry, so
/// the printer reads the list columns off the plan.
#[test]
fn databricks_size_of_a_carried_list() {
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let ctx = QueryContext {
        dialect: crate::sql_generator::SqlDialect::Databricks,
        ..QueryContext::default()
    };
    let got = with_query_context_sync(ctx, || {
        set_current_schema(std::sync::Arc::new(social()));
        translate_bound_plan(
            "MATCH (a:User) WITH a.country AS c, collect(a.name) AS l WITH c, l AS m \
             RETURN c, size(m) AS k, size(c) AS n",
            &social(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql
    });
    let got = squash(&got);
    assert!(got.contains("size(w2.v4) AS `k`"), "{got}");
    assert!(got.contains("length(w2.v3) AS `n`"), "{got}");
}

/// #1395: ClickHouse evaluates a CTE once per read. A CTE whose rows or
/// values depend on the order an evaluation produces rows in, read twice
/// (an OPTIONAL MATCH's drive and the rows it joins back), is lowered stable:
/// a `collect()` lists its values sorted, a SKIP / LIMIT breaks its ties by
/// every column (a node by its identity).
#[test]
fn an_order_dependent_cte_read_twice_is_lowered_stable() {
    // The drive joins back on the collected list.
    has(
        "MATCH (a:User) WITH a.country AS g, collect(a.user_id) AS c \
         OPTIONAL MATCH (b:User) WHERE b.user_id = 5 AND size(c) > 0 RETURN g, count(b) AS m",
        &[r#"arraySort(coalesce(groupArray(v0.user_id), [])) AS "v2""#],
    );
    // The rows a LIMIT takes, read by the drive and joined back; the
    // final SELECT's list, read once, keeps its order.
    has(
        "MATCH (a:User) WITH a LIMIT 3 \
         OPTIONAL MATCH (a)-[:FOLLOWS]->(x:User)-[:FOLLOWS]->(b:User) \
         RETURN a.name AS n, collect(b.name) AS bs",
        &[
            r#"ORDER BY "v1__user_id" ASC LIMIT 3"#,
            r#"coalesce(groupArray(o3.p2_v5_name), []) AS "bs""#,
        ],
    );
    // Ties of the sort keys broken.
    has(
        "MATCH (a:User) WITH a ORDER BY a.country LIMIT 3 \
         OPTIONAL MATCH (a)-[:FOLLOWS]->(x:User)-[:FOLLOWS]->(b:User) RETURN a.name, count(b)",
        &[r#"ORDER BY v0.country ASC, "v1__user_id" ASC LIMIT 3"#],
    );
    // A value by its DISTINCT key.
    has(
        "MATCH (a:User) WITH a.country AS g, count(*) AS k ORDER BY k LIMIT 2 \
         OPTIONAL MATCH (b:User) WHERE b.country = g AND b.user_id > k RETURN g, count(b)",
        &[
            r#"ORDER BY count(*) ASC, multiIf(((startsWith(replaceRegexpOne(dynamicType(CAST("v1", 'Dynamic'))"#,
        ],
    );
    // Read once: as listed, no ties broken.
    let once = sql("MATCH (a:User) WITH a.country AS g, collect(a.user_id) AS c RETURN g, c");
    assert!(!once.contains("arraySort"), "{once}");
    let once =
        sql("MATCH (a:User) WITH a LIMIT 3 MATCH (a)-[:FOLLOWS]->(b:User) RETURN a.name, b.name");
    assert!(!once.contains("ORDER BY"), "{once}");
}

/// #1395: a drive right after an aggregating WITH whose aggregated value it
/// reads joins back on the WITH's grouping keys (carried when it does not
/// read them), not on the value: a float sum added in another order on the
/// second read would join no match, a list of maps none at all.
#[test]
fn a_drive_after_an_aggregation_joins_on_its_keys() {
    has(
        "MATCH (a:User) WITH a.country AS g, sum(a.age * 1.5) AS s \
         OPTIONAL MATCH (b:User) WHERE b.user_id = 5 AND s > 0 RETURN g, count(b) AS m",
        &[
            r#"SELECT DISTINCT w1.v1 AS "v1", w1.v2 AS "v2" FROM with_w1 AS w1"#,
            "ON w1.v1 = o3.v1 OR (w1.v1 IS NULL AND o3.v1 IS NULL)",
        ],
    );
    has(
        "MATCH (a:User) WITH a.country AS g, avg(a.age) AS s \
         WHERE EXISTS { MATCH (b:User) WHERE b.user_id = 5 AND s > 0 } RETURN g",
        &["ON isNotDistinctFrom(w1.v1, s3.v1) AND true"],
    );
    let got = sql(
        "MATCH (a:User) WITH a.country AS g, collect({n: a.name}) AS ms \
         OPTIONAL MATCH (b:User) WHERE b.user_id = 5 AND size(ms) > 0 RETURN g, count(b) AS m",
    );
    assert!(!got.contains("w1.v2 = o3.v2"), "{got}");
    // A map key is no join key: joined on the aggregated value, as before.
    has(
        "MATCH (a:User) WITH {c: a.country} AS k, count(*) AS c \
         OPTIONAL MATCH (x:User) WHERE x.user_id = c RETURN k, c, count(x) AS m",
        &["ON w1.v2 = o3.v2"],
    );
}

/// #1395 on Databricks: a list of values of any type (a map is not
/// orderable, a node's STRUCT casts to no VARIANT) sorted by their type and
/// JSON text.
#[test]
fn databricks_sorts_a_list_read_twice_by_its_keys() {
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let ctx = QueryContext {
        dialect: crate::sql_generator::SqlDialect::Databricks,
        ..QueryContext::default()
    };
    let got = with_query_context_sync(ctx, || {
        set_current_schema(std::sync::Arc::new(social()));
        translate_bound_plan(
            "MATCH (a:User) WITH a.country AS g, collect(a.user_id) AS c \
             OPTIONAL MATCH (b:User) WHERE b.user_id = 5 AND size(c) > 0 RETURN g, count(b) AS m",
            &social(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql
    });
    let got = squash(&got);
    assert!(
        got.contains(
            "array_sort(coalesce(collect_list(v0.user_id), array()), (__cg_sl, __cg_sr) -> \
             CASE WHEN concat(typeof(__cg_sl), ':', to_json(named_struct('v', __cg_sl), \
             map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX'"
        ),
        "{got}"
    );
}

// ------------------------------------------------------------------ S4c

/// The SQL and the result shape of `q` over `schema`.
fn shaped(q: &str, schema: &GraphSchema) -> (String, Vec<ResultColumn>) {
    let t = translate_bound_plan(q, schema, &ReadOptions::default())
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    (squash(&t.sql), t.shape)
}

fn column(name: &str, kind: ResultKind) -> (String, ResultKind) {
    (name.to_string(), kind)
}

/// Each item's name and kind.
fn kinds(shape: &[ResultColumn]) -> Vec<(String, ResultKind)> {
    shape
        .iter()
        .map(|c| (c.name.clone(), c.kind.clone()))
        .collect()
}

fn user() -> ResultKind {
    ResultKind::Node {
        label: "User".to_string(),
    }
}

/// Composite ids, and a relationship identified by an `edge_id` that is not
/// one of its properties.
fn shapes_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_shapes
graph_schema:
  nodes:
    - { label: T, database: db, table: t, node_id: [tenant, id], property_mappings: { tenant: tenant, id: id, name: t_name } }
    - { label: U, database: db, table: u, node_id: id, property_mappings: { id: id } }
  edges:
    - { type: C, database: db, table: c, from_id: [ft, fa], to_id: [tt, ta], from_node: T, to_node: T, property_mappings: {} }
    - { type: K, database: db, table: k, from_id: a, to_id: b, edge_id: kid, from_node: U, to_node: U, property_mappings: { w: weight } }
    - { type: P, database: db, table: p, from_id: a, to_id: b, from_node: U, to_node: U, property_mappings: { from_id: pf, to_id: pt } }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// #1521: a relationship property named `from_id` / `to_id` does not collide
/// with the structural end columns. The ends keep their documented columns
/// (`r.from_id`, `r.to_id`) and are told apart by internal keys no property
/// has (`#fromId`, `#toId`); the properties keep their own keys, their
/// columns renamed where they would share a name.
#[test]
fn a_property_named_like_an_end_column_is_not_the_end_column() {
    let (sql, shape) = shaped("MATCH (:U)-[r:P]->(:U) RETURN r", &shapes_schema());
    assert!(
        sql.starts_with(
            r#"SELECT v1.a AS "r.from_id", v1.b AS "r.to_id", v1.pf AS "r.from_id_2", v1.pt AS "r.to_id_2" FROM"#
        ),
        "{sql}"
    );
    assert_eq!(
        shape[0].columns,
        vec![
            ("#fromId".to_string(), "r.from_id".to_string()),
            ("#toId".to_string(), "r.to_id".to_string()),
            ("from_id".to_string(), "r.from_id_2".to_string()),
            ("to_id".to_string(), "r.to_id_2".to_string()),
        ]
    );
}

/// Names holding a backslash: the labels `P\nQ` and `Plain`, and the types
/// `K\nL` (a backslash and an `n`, as the YAML's single quotes keep them) and
/// `E`.
fn backslash_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_backslash
graph_schema:
  nodes:
    - { label: 'P\nQ', database: db, table: p, node_id: id, property_mappings: { id: id } }
    - { label: Plain, database: db, table: q, node_id: id, property_mappings: { id: id } }
  edges:
    - { type: 'K\nL', database: db, table: k, from_id: a, to_id: b, from_node: 'P\nQ', to_node: Plain, property_mappings: {} }
    - { type: E, database: db, table: e, from_id: a, to_id: b, from_node: Plain, to_node: Plain, property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// #1513: a label or type holding a backslash is put into SQL as the text it
/// is (`'P\\nQ'` is a backslash and an `n`), by the column that holds it and
/// by every comparison with that column alike. A site that spelled it as
/// Cypher text (`'P\nQ'`: a newline) or twice over (`'P\\\\nQ'`) made the
/// producer and its consumers disagree: the join of a relationship union to
/// its end nodes found nothing.
#[test]
fn a_name_with_a_backslash_is_spelled_alike_by_its_columns_and_comparisons() {
    let schema = backslash_schema();
    for q in [
        "MATCH (a)-[r]->(b) RETURN a, r, b",
        "MATCH (a)-[r]->(b) RETURN type(r), labels(a), label(b)",
        r#"MATCH (a)-[r]->(b) WHERE type(r) = 'K\\nL' AND a:`P\\nQ` RETURN count(*)"#,
        "MATCH (a)-[r]->(b:Plain) RETURN r",
        "MATCH p = (a)-[*1..2]->(b) RETURN p",
    ] {
        let sql = translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .sql;
        // Only the doubled backslash is left once the escaped ones are gone:
        // no `\n` (a newline) and no four-backslash spelling.
        assert!(!sql.replace(r"\\", "").contains(r"\n"), "{q}: {sql}");
        assert!(!sql.contains(r"\\\\"), "{q}: {sql}");
    }
    let sql = sql_of("MATCH (a)-[r]->(b) RETURN a, r, b", &schema);
    for spelled in [
        r#"'P\\nQ' AS "__cg_label""#,
        r#"'K\\nL' AS "__cg_type""#,
        r#"'P\\nQ' AS "__cg_from_label""#,
        r#"'P\\nQ' AS "__cg_start_label""#,
    ] {
        assert!(sql.contains(spelled), "{spelled} is missing: {sql}");
    }
    // The comparisons name the same text the column holds.
    let sql = sql_of(
        r#"MATCH (a)-[r]->(b) WHERE type(r) = 'K\\nL' AND a:`P\\nQ` RETURN count(*)"#,
        &schema,
    );
    assert!(sql.contains(r"'K\\nL'"), "{sql}");
    assert!(sql.contains(r"'P\\nQ'"), "{sql}");
}

fn sql_of(q: &str, schema: &GraphSchema) -> String {
    translate_bound_plan(q, schema, &ReadOptions::default())
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .sql
}

/// A returned node or relationship is its columns, named `<item>.<…>` as on
/// the legacy pipeline: a relationship's stored endpoint columns (whatever
/// the pattern's direction), then every property by name.
#[test]
fn a_returned_element_is_its_columns_under_its_name() {
    let (sql, shape) = shaped(
        "MATCH (a:User)<-[r:FOLLOWS]-(b:User) RETURN r, a AS x, a.name",
        &social(),
    );
    // A relationship with an `edge_id` returns its element id after its
    // properties (#1334).
    assert!(
        sql.starts_with(
            &r#"SELECT v1.follower_id AS "r.from_id", v1.followed_id AS "r.to_id", v1.follow_date AS "r.follow_date", concat('FOLLOWS:', concat(EDGE), ':', toString(v1.follower_id), '->', toString(v1.followed_id), '-') AS "r.elementId", v0.age AS "x.age", v0.city AS "x.city", v0.country AS "x.country", v0.email_address AS "x.email", v0.is_active AS "x.is_active", v0.full_name AS "x.name", v0.registration_date AS "x.registration_date", v0.user_id AS "x.user_id", v0.full_name AS "a.name" FROM"#
                .replace("EDGE", &edge_text("v1.follow_id"))
        ),
        "{sql}"
    );
    assert_eq!(
        kinds(&shape),
        vec![
            column(
                "r",
                ResultKind::Rel {
                    rel_type: "FOLLOWS".to_string(),
                    from_label: "User".to_string(),
                    to_label: "User".to_string(),
                }
            ),
            column("x", user()),
            column("a.name", ResultKind::Value),
        ]
    );
    // `v.*` is the node's columns too.
    let (star, shape) = shaped("MATCH (a:User) RETURN a.*", &social());
    let (whole, _) = shaped("MATCH (a:User) RETURN a", &social());
    assert_eq!(star, whole);
    assert_eq!(kinds(&shape), vec![column("a", user())]);
    // Composite endpoint columns are numbered.
    let (sql, _) = shaped("MATCH (:T)-[c:C]->(:T) RETURN c", &shapes_schema());
    assert!(
        sql.contains(
            r#"v1.ft AS "c.from_id_1", v1.fa AS "c.from_id_2", v1.tt AS "c.to_id_1", v1.ta AS "c.to_id_2" FROM"#
        ),
        "{sql}"
    );
}

/// A node returned after a WITH: the CTE exports every property, not just
/// those read by name.
#[test]
fn a_carried_element_returned_whole_exports_every_property() {
    let (sql, shape) = shaped(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH a AS u, r WHERE u.age > 30 RETURN u, r",
        &social(),
    );
    for col in [
        r#"v0.registration_date AS "p2_v3_registration_date""#,
        r#"v1.follow_date AS "p2_v4_follow_date""#,
        r#"w1.p2_v3_registration_date AS "u.registration_date""#,
        r#"w1.v4__follower_id AS "r.from_id""#,
        r#"w1.p2_v4_follow_date AS "r.follow_date""#,
    ] {
        assert!(sql.contains(col), "missing {col} in {sql}");
    }
    assert_eq!(kinds(&shape)[0], column("u", user()));
}

/// Grouping by a returned element groups by its identity, and DISTINCT is
/// by its identity too, also when the identity is not one of its returned
/// columns: rows equal in every returned column can be different
/// relationships.
#[test]
fn grouping_and_distinct_over_a_returned_element() {
    let (sql, _) = shaped(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN b, count(*) AS c",
        &social(),
    );
    assert!(
        sql.contains(
            "GROUP BY v2.age, v2.city, v2.country, v2.email_address, v2.is_active, \
             v2.full_name, v2.registration_date, v2.user_id"
        ) && !sql.contains("v2.user_id, v2.user_id"),
        "{sql}"
    );
    let (sql, _) = shaped(
        "MATCH (:U)-[k:K]->(:U) RETURN k, count(*) AS c",
        &shapes_schema(),
    );
    // Grouped by its columns (its element id among them) and its identity.
    assert!(
        sql.contains("GROUP BY v1.a, v1.b, v1.weight, concat('K:'")
            && sql.ends_with("'-'), v1.kid"),
        "{sql}"
    );
    let (sql, _) = shaped(
        "MATCH (:U)-[k:K]->(:U) RETURN DISTINCT k, k.w AS w",
        &shapes_schema(),
    );
    // Its element id is returned, one to one with its `edge_id` (#1334): a
    // plain DISTINCT.
    assert!(
        sql.starts_with(
            r#"SELECT DISTINCT v1.a AS "k.from_id", v1.b AS "k.to_id", v1.weight AS "k.w", concat('K:'"#
        ) && sql.contains(r#"AS "k.elementId", v1.weight AS "w" FROM"#),
        "{sql}"
    );
    let (sql, _) = shaped(
        "MATCH (:U)-[k:K]->(:U) RETURN DISTINCT k, count(*) AS c",
        &shapes_schema(),
    );
    // Cypher: DISTINCT over an aggregating RETURN is a no-op (the grouping
    // already makes the rows distinct); ClickHouse rejects the aggregate in
    // the DISTINCT key set (ILLEGAL_AGGREGATION). (#1435)
    assert!(
        sql.starts_with(r#"SELECT v1.a AS "k.from_id""#) && sql.ends_with("'-'), v1.kid"),
        "{sql}"
    );
    // A node's identity is among its properties (`node_id` names
    // properties): a plain DISTINCT.
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN DISTINCT b",
        &[r#"SELECT DISTINCT v2.age AS "b.age""#],
    );
}

/// `id(n)` as a RETURN item is the node's key; Bolt encodes it from the
/// shape. It sorts by the key (S11e). Anywhere else (but compared with
/// integers) the key is not the id.
#[test]
fn id_of_a_returned_node_is_its_key() {
    let (sql, shape) = shaped(
        "MATCH (a:User) WITH a RETURN id(a), id(a) AS i, a.name",
        &social(),
    );
    assert!(
        sql.contains(r#"SELECT w1.v1__user_id AS "id(a)", w1.v1__user_id AS "i""#),
        "{sql}"
    );
    let id = ResultKind::NodeId {
        label: "User".to_string(),
    };
    assert_eq!(
        kinds(&shape),
        vec![
            column("id(a)", id.clone()),
            column("i", id),
            column("a.name", ResultKind::Value)
        ]
    );
    has(
        "MATCH (a:User) RETURN id(a) AS i ORDER BY i",
        &["ORDER BY v0.user_id ASC"],
    );
    // As a value it is the key (S11l).
    has(
        "MATCH (a:User) RETURN id(a) + 1 AS i",
        &[r#"v0.user_id + 1 AS "i""#],
    );
    not_lowered("MATCH (a:User) RETURN size(a.*) AS n", "`v.*`");
    // A composite id is one text, as its element id spells it (I5a).
    let t = translate_bound_plan(
        "MATCH (t:T) RETURN id(t)",
        &shapes_schema(),
        &ReadOptions::default(),
    )
    .unwrap();
    assert!(
        t.sql.contains("concat(CASE WHEN v0.tenant IS NULL THEN"),
        "{}",
        t.sql
    );
    assert_eq!(
        t.shape[0].kind,
        ResultKind::NodeId {
            label: "T".to_string()
        }
    );
}

/// A returned element that matches nothing: no rows, one NULL column.
#[test]
fn a_returned_element_that_matches_nothing() {
    let (sql, shape) = shaped("MATCH (x:Nope) RETURN x, count(*) AS c", &social());
    assert!(
        sql.contains(r#"SELECT NULL AS "x", count(*) AS "c""#)
            && sql.contains("HAVING count(*) > 0"),
        "{sql}"
    );
    assert_eq!(kinds(&shape)[0], column("x", ResultKind::Value));
}

/// Result columns are named uniquely when lowering (the legacy names, `_2`
/// on a clash), and the shape lists each item's own columns, so a reader
/// never takes another item's column (`n.name_2`, `n.age + 1`) for a
/// property.
#[test]
fn each_item_knows_its_own_columns() {
    let (sql, shape) = shaped("MATCH (n:User) RETURN n.name, n, n.age + 1", &social());
    assert!(
        sql.contains(r#"v0.full_name AS "n.name", v0.age AS "n.age""#)
            && sql.contains(r#"v0.full_name AS "n.name_2""#)
            && sql.contains(r#"v0.age + 1 AS "n.age + 1""#),
        "{sql}"
    );
    let cols = |i: usize| -> Vec<(String, String)> { shape[i].columns.clone() };
    assert_eq!(cols(0), [("n.name".to_string(), "n.name".to_string())]);
    let node = cols(1);
    assert_eq!(node.len(), 8, "{node:?}");
    assert!(node.contains(&("name".to_string(), "n.name_2".to_string())));
    assert!(node.contains(&("age".to_string(), "n.age".to_string())));
    assert_eq!(
        cols(2),
        [("n.age + 1".to_string(), "n.age + 1".to_string())]
    );
}

/// §4.9: an OPTIONAL MATCH is the input LEFT JOIN its matches, with the
/// clause's WHERE inside the matches, so it decides which matches there are
/// and never removes an input row.
#[test]
fn an_optional_match_is_the_input_left_join_its_matches() {
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) WHERE b.age > 30 \
         RETURN a.name, b.name",
        &[
            // The shared node is read from the relationship's endpoint column.
            r#"WITH optional_o1 AS ( SELECT v1.follower_id AS "v0__user_id", v2.user_id AS "v2__user_id","#,
            "FROM test_integration.user_follows_test AS v1 \
             JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id \
             WHERE v2.age > 30 )",
            r#"SELECT v0.full_name AS "a.name", o1.p2_v2_name AS "b.name" FROM test_integration.users_test AS v0 LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id"#,
        ],
    );
    let multi_hop = squash(&sql(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(c:User) \
         RETURN a.name, c.name",
    ));
    // One unit: the second hop is an inner join inside the matches (#1235),
    // never a second LEFT JOIN of the input.
    assert_eq!(multi_hop.matches("LEFT JOIN").count(), 1, "{multi_hop}");
    assert!(
        multi_hop.contains(
            "JOIN test_integration.user_follows_test AS v3 ON v3.follower_id = v2.user_id"
        ),
        "{multi_hop}"
    );
}

/// A conjunct of the input's WHERE that reads only a shared node's columns
/// (an operator tree, no function call) also restricts the matches, which
/// then read the node's table; any other conjunct does not.
#[test]
fn the_input_where_restricts_an_anchored_optional() {
    let q = squash(&sql("MATCH (a:User) WHERE a.age > 30 AND rand() < 2 \
         OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN a.name, b.name"));
    let (matches, outer) = q.split_once(") SELECT").expect("a CTE");
    assert!(
        matches.contains("FROM test_integration.users_test AS v0 JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id")
            && matches.contains("WHERE v0.age > 30"),
        "{q}"
    );
    assert!(!matches.contains("randCanonical"), "{q}");
    assert!(
        outer.contains("WHERE (v0.age > 30 AND randCanonical() < 2)"),
        "{q}"
    );
    // Read in the clause: the shared node's table.
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) WHERE b.age > a.age \
         RETURN b.name",
        &["FROM test_integration.users_test AS v0 JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id"],
    );
}

/// A shared relationship, or a variable only the WHERE reads, is read from
/// the drive `D`: the input's distinct columns. A value only the WHERE reads
/// joins NULL-safely (NULL decides the WHERE too).
#[test]
fn a_relationship_or_a_where_only_variable_drives_the_optional() {
    has(
        "MATCH (a:User), (x:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) \
         WHERE b.age > x.age RETURN b.name",
        &[
            "optional_d2 AS ( SELECT DISTINCT w1.p2_v1_age AS \"p2_v1_age\", \
             w1.v0__user_id AS \"v0__user_id\", w1.v1__user_id AS \"v1__user_id\" FROM with_w1 AS w1 )",
            "FROM optional_d2 AS d2 JOIN test_integration.user_follows_test AS v2 ON v2.follower_id = d2.v0__user_id",
            "WHERE v3.age > d2.p2_v1_age )",
            // `x` is a node of a MATCH: never NULL, a plain key.
            "LEFT JOIN optional_o3 AS o3 ON w1.v0__user_id = o3.v0__user_id AND w1.v1__user_id = o3.v1__user_id",
        ],
    );
    has(
        "MATCH (a:User) WITH a, a.age AS k OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) \
         WHERE k IS NULL RETURN b.name",
        &[
            // The WITH's CTE is the input as it is.
            "optional_d2 AS ( SELECT DISTINCT w1.v1__user_id AS \"v1__user_id\", w1.v2 AS \"v2\" FROM with_w1 AS w1 )",
            "WHERE d2.v2 IS NULL )",
            "ON w1.v1__user_id = o3.v1__user_id AND (w1.v2 = o3.v2 OR (w1.v2 IS NULL AND o3.v2 IS NULL))",
        ],
    );
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) OPTIONAL MATCH (a)-[r]->(c:User) RETURN c.name",
        &[
            "FROM optional_d2 AS d2 JOIN test_integration.users_test AS v3 ON d2.v1__followed_id = v3.user_id \
             WHERE d2.v1__follower_id = d2.v0__user_id )",
            "ON w1.v0__user_id = o3.v0__user_id AND w1.v1__follow_id = o3.v1__follow_id",
        ],
    );
}

/// No input relation: one empty record, LEFT JOIN every match.
#[test]
fn a_leading_optional_match_reads_one_empty_record() {
    has(
        "OPTIONAL MATCH (a:User) RETURN count(a)",
        &[
            r#"with_w2 AS ( SELECT 1 AS "__row" )"#,
            r#"SELECT count(o1.v0__user_id) AS "count(a)" FROM with_w2 AS w2 LEFT JOIN optional_o1 AS o1 ON 1 = 1"#,
        ],
    );
}

/// A pattern that cannot match leaves every input row with NULLs: no join.
#[test]
fn an_optional_that_cannot_match_is_null() {
    let q = squash(&sql(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) RETURN a.name, b.name, count(b), b:User",
    ));
    assert!(!q.contains("JOIN") && !q.contains("WHERE"), "{q}");
    assert!(
        q.contains(r#"NULL AS "b.name", CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END AS "count(b)", NULL AS "b:User""#),
        "{q}"
    );
    // A later OPTIONAL MATCH from that NULL node matches nothing either.
    let q = squash(&sql(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) \
         OPTIONAL MATCH (b)-[:FOLLOWS]->(c:User) RETURN a.name, c.name",
    ));
    assert!(!q.contains("JOIN"), "{q}");
}

/// What is constant for a matched element is NULL for an unmatched one.
#[test]
fn an_unmatched_element_is_null_in_constant_folds() {
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[r:LIKED]->(p) RETURN p:Post, type(r), a = p",
        &[
            r#"CASE WHEN o1.v2__post_id IS NULL THEN NULL ELSE true END AS "p:Post""#,
            r#"CASE WHEN o1.v1__like_id IS NULL THEN NULL ELSE 'LIKED' END AS "type(r)""#,
            r#"CASE WHEN o1.v2__post_id IS NULL THEN NULL ELSE false END AS "a = p""#,
        ],
    );
}

/// A later MATCH of a variable an OPTIONAL MATCH left NULL matches nothing:
/// a node on its own is `IS NOT NULL`, and a tie to the optional matches is
/// a WHERE (in the LEFT JOIN's ON it would keep the row).
#[test]
fn a_null_optional_variable_matches_nothing_later() {
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) MATCH (b) RETURN b.name",
        &["LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id WHERE o1.v2__user_id IS NOT NULL"],
    );
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[r:FOLLOWS]->(b:User) MATCH (a)-[r]->(b) RETURN count(*)",
        &["LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id \
           WHERE (o1.v1__follower_id = v0.user_id AND o1.v1__followed_id = o1.v2__user_id"],
    );
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) WITH b MATCH (b) RETURN count(*)",
        &["FROM with_w2 AS w2 WHERE w2.v3__user_id IS NOT NULL"],
    );
}

/// Review of S5: a variable only the WHERE reads that matches nothing is
/// NULL in the matches, not a reason the clause has none (`b IS NULL`
/// holds).
#[test]
fn a_null_variable_only_the_where_reads_is_null_in_the_matches() {
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) \
         OPTIONAL MATCH (a)-[:FOLLOWS]->(c:User) WHERE b IS NULL RETURN c.name",
        &[
            "WHERE NULL IS NULL )",
            "LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id",
        ],
    );
}

/// Review of S5: with more than one relationship, matches in the whole
/// graph can be far more than the result (every two-hop path), so unless
/// the input's WHERE restricts a shared node, the drive restricts them.
#[test]
fn an_unrestricted_multi_hop_optional_is_driven_by_the_input() {
    has(
        "MATCH (x:User) WITH x OPTIONAL MATCH (x)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(c:User) \
         RETURN count(c)",
        &["FROM optional_d2 AS d2 JOIN test_integration.user_follows_test AS v2 ON v2.follower_id = d2.v1__user_id"],
    );
    for anchored in [
        "MATCH (x:User) WHERE x.age > 3 \
         OPTIONAL MATCH (x)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(c:User) RETURN count(c)",
        "MATCH (x:User) WITH x OPTIONAL MATCH (x)-[:FOLLOWS]->(b:User) RETURN count(b)",
    ] {
        let q = sql(anchored);
        assert!(!q.contains("optional_d"), "{q}");
    }
}

/// Review of S5: a relationship identified by its endpoints (no `edge_id`)
/// can have parallel edges with different properties, so the drive joins on
/// the properties it holds too.
#[test]
fn a_driven_relationship_without_edge_id_joins_on_its_properties() {
    let schema = GraphSchemaConfig::from_yaml_str(include_str!(
        "../../../benchmarks/social_network/schemas/social_benchmark.yaml"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = lowered(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) OPTIONAL MATCH (b)-[r2:FOLLOWS]->(c:User) \
         WHERE r2.follow_date > r.follow_date RETURN count(c)",
        &schema,
        &LowerOptions::default(),
    );
    assert!(
        got.contains(
            "ON w1.v2__user_id = o3.v2__user_id AND (w1.p2_v1_follow_date = o3.p2_v1_follow_date \
             OR (w1.p2_v1_follow_date IS NULL AND o3.p2_v1_follow_date IS NULL)) \
             AND w1.v1__follower_id = o3.v1__follower_id AND w1.v1__followed_id = o3.v1__followed_id"
        ),
        "{got}"
    );
}

fn benchmark() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(include_str!(
        "../../../benchmarks/social_network/schemas/social_benchmark.yaml"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

#[test]
fn a_variable_length_relationship_is_a_relation_of_paths() {
    // The path relation comes first (the probe side of ClickHouse's hash
    // joins), tied to its endpoints; the start node's own conjuncts are also
    // evaluated inside the walk.
    has(
        "MATCH (a:User {user_id: 1})-[:FOLLOWS*1..2]->(b:User) RETURN b.name",
        &[
            "WITH vlp_v1_path AS (",
            "FROM test_integration.users_test AS start_node \
             JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id \
             JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id \
             WHERE (start_node.user_id = 1)",
            "1 as hop_count",
            "UNION ALL",
            "2 as hop_count",
            "JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.follower_id",
            "NOT (rel.follow_id = rel_2.follow_id)",
            "FROM vlp_v1_path AS v1 \
             JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id \
             JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id \
             WHERE v0.user_id = 1",
        ],
    );
    let got = sql("MATCH (a:User {user_id: 1})-[:FOLLOWS*1..2]->(b:User) RETURN b.name");
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    assert!(!got.contains("vp.hop_count"), "{got}");
    // A missing maximum is no bound of our own: the walk ends when no trail
    // extends (or at ClickHouse's recursion limit, loudly).
    has(
        "MATCH (a:User)-[:FOLLOWS*2..]->(b:User) RETURN count(*)",
        &["vp.hop_count < 2147483647", "WHERE hop_count >= 2"],
    );
}

/// #1099 (Wave 6 §3): a finite range expands to flat join chains, one arm
/// per hop count, no recursion.
#[test]
fn a_finite_range_expands_to_flat_chains() {
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN count(*)",
    ));
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    assert!(!got.contains("vlp_v1_path_inner"), "{got}");
    assert!(!got.contains("vp.hop_count"), "{got}");
    for part in [
        "1 as hop_count",
        "2 as hop_count",
        "NOT (rel.follow_id = rel_2.follow_id)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert_eq!(got.matches("UNION ALL").count(), 1, "{got}");
}

#[test]
fn an_exact_length_is_one_flat_chain() {
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*2]->(b:User) RETURN count(*)",
    ));
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    assert!(!got.contains("UNION ALL"), "{got}");
    assert!(got.contains("2 as hop_count"), "{got}");
    assert!(
        got.contains("NOT (rel.follow_id = rel_2.follow_id)"),
        "{got}"
    );
}

#[test]
fn a_range_beyond_the_flat_bound_stays_recursive() {
    // The pairwise-distinctness text is O(max³) (at `*1..1000`, 18 GB for
    // one corpus row): beyond the bound the walk stays recursive.
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*1..3]->(b:User) RETURN count(*)",
    ));
    assert!(got.contains("WITH RECURSIVE"), "{got}");
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN count(*)",
    ));
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    assert!(got.contains("2 as hop_count"), "{got}");
}

#[test]
fn an_unbounded_range_stays_recursive() {
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*2..]->(b:User) RETURN count(*)",
    ));
    assert!(got.contains("WITH RECURSIVE vlp_v1_path"), "{got}");
    assert!(got.contains("vp.hop_count < 2147483647"), "{got}");
}

#[test]
fn a_finite_range_carries_path_values() {
    for (q, part) in [
        (
            "MATCH p=(a:User)-[:FOLLOWS*1..2]->(b:User) RETURN p",
            "as path_node_values",
        ),
        (
            "MATCH p=(a:User)-[:FOLLOWS*1..2]->(b:User) RETURN p",
            "as path_rel_values",
        ),
        (
            "MATCH p=(a:User)-[:FOLLOWS*1..2]->(b:User) RETURN [n IN nodes(p) | n.name] AS ns",
            "as path_node_tuples",
        ),
        (
            "MATCH p=(a:User)-[:FOLLOWS*0..2]->(b:User) RETURN [r IN relationships(p) | r.follow_date] AS d",
            "as path_rel_tuples",
        ),
    ] {
        let got = squash(&sql(q));
        assert!(!got.contains("WITH RECURSIVE"), "{q}\n{got}");
        assert!(got.contains(part), "{q}: missing `{part}` in\n{got}");
    }
}

#[test]
fn a_zero_based_finite_range_includes_the_zero_arm() {
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*0..2]->(b:User) RETURN count(*)",
    ));
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    for part in [
        "0 as hop_count",
        "1 as hop_count",
        "2 as hop_count",
        "__seed_edge",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

#[test]
fn an_undirected_finite_range_expands_flat() {
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*1..2]-(b:User) RETURN count(*)",
    ));
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    for part in [
        "2 as hop_count",
        "AS rel ON start_node.user_id = rel.__cg_start_0",
        "NOT (rel.follow_id = rel_2.follow_id)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

#[test]
fn a_backward_finite_range_expands_flat() {
    let got = squash(&sql(
        "MATCH (a:User {user_id: 1})<-[:FOLLOWS*1..2]-(b:User) RETURN count(*)",
    ));
    assert!(!got.contains("WITH RECURSIVE"), "{got}");
    for part in [
        "ON start_node.user_id = rel.followed_id",
        "2 as hop_count",
        "WHERE (start_node.user_id = 1)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

/// #1099 carve-outs: every shape below keeps today's recursive walk.
#[test]
fn finite_range_carve_outs_stay_recursive() {
    for q in [
        // #603: OPTIONAL MATCH, any direction.
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS*1..2]->(b:User) RETURN count(*)",
        "MATCH (a:User) OPTIONAL MATCH (a)<-[:FOLLOWS*1..2]-(b:User) RETURN count(*)",
        // #623: adjacent to another relationship of the same part.
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User)-[:FOLLOWS]->(c:User) RETURN count(*)",
        "MATCH (a:User)-[:FOLLOWS]->(b:User)-[:FOLLOWS*1..2]->(c:User) RETURN count(*)",
        // #605: closed, both ends one variable.
        "MATCH (a:User)-[:FOLLOWS*1..2]->(a) RETURN count(*)",
        // Multi-type: the union walk.
        "MATCH (a:User)-[:FOLLOWS|AUTHORED*1..2]->(b) RETURN count(*)",
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("WITH RECURSIVE"), "{q}\n{got}");
    }
    // shortestPath is the search, unchanged.
    let got = squash(&sql(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*1..3]->(b:User)) RETURN length(p)",
    ));
    assert!(got.contains("WITH RECURSIVE"), "{got}");
    assert!(got.contains("vlp_v1_bfs"), "{got}");
    assert!(!got.contains("1 as hop_count"), "{got}");
}

#[test]
fn a_constrained_finite_range_stays_recursive() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_constraints_flat
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, age: age }
  edges:
    - type: FOLLOWS
      database: db
      table: follows
      from_id: src
      to_id: dst
      from_node: User
      to_node: User
      property_mappings: {}
      constraints: "from.age > to.age"
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = lowered(
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN count(*)",
        &schema,
        &LowerOptions::default(),
    );
    let got = squash(&got);
    assert!(got.contains("WITH RECURSIVE"), "{got}");
    assert!(got.contains("vp.hop_count < 2"), "{got}");
}

#[test]
fn the_walk_starts_at_the_restricted_end() {
    // Only `b` is restricted: the walk starts there and follows the
    // relationships backward, so `start_id` is `b`.
    has(
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User {user_id: 5}) RETURN a.name",
        &[
            "JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.followed_id",
            "WHERE (start_node.user_id = 5)",
            "JOIN test_integration.users_test AS v0 ON v1.end_id = v0.user_id",
            "JOIN test_integration.users_test AS v2 ON v1.start_id = v2.user_id",
        ],
    );
    // Both ends restricted: from the left one.
    has(
        "MATCH (a:User {user_id: 1})-[:FOLLOWS*1..2]->(b:User {user_id: 5}) RETURN count(*)",
        &[
            "ON start_node.user_id = rel.follower_id",
            "WHERE (start_node.user_id = 1)",
        ],
    );
    // `<-[*]-` from a restricted left end: backward too.
    has(
        "MATCH (a:User {user_id: 1})<-[:FOLLOWS*1..2]-(b:User) RETURN count(*)",
        &[
            "ON start_node.user_id = rel.followed_id",
            "WHERE (start_node.user_id = 1)",
            "JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id",
        ],
    );
}

#[test]
fn a_path_starts_at_the_rows_so_far() {
    // After a hop: the walk starts at the values of its first node there.
    has(
        "MATCH (a:User {user_id: 1})-[r:FOLLOWS]->(x:User)-[:FOLLOWS*1..]->(b:User) RETURN count(*)",
        &[
            "WHERE (start_node.user_id IN (SELECT DISTINCT v2.user_id AS \"id\" \
             FROM test_integration.users_test AS v0 \
             JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id \
             JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id \
             WHERE v0.user_id = 1))",
            // the hop and the path are distinct relationships
            "NOT has(v3.path_edges, v1.follow_id)",
        ],
    );
    // A node carried by a WITH: the values of its CTE column.
    has(
        "MATCH (a:User {user_id: 1}) WITH a MATCH (a)<-[:FOLLOWS*0..2]-(b:User) RETURN count(*)",
        &[
            "WHERE (start_node.user_id IN (SELECT DISTINCT w1.v1__user_id AS \"id\" FROM with_w1 AS w1))",
            "FROM vlp_v2_path AS v2 JOIN with_w1 AS w1 ON v2.start_id = w1.v1__user_id",
        ],
    );
}

#[test]
fn relationships_of_one_match_are_unique_with_paths() {
    // Two paths of one table share no relationship; the property map holds
    // of every relationship of its path, inside the walk.
    has(
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User), \
         (a)-[:FOLLOWS*1..2 {follow_date: '2023-01-01'}]->(c:User) RETURN count(*)",
        &[
            "AND (rel.follow_date = '2023-01-01') UNION ALL",
            "AND (rel.follow_date = '2023-01-01') AND (rel_2.follow_date = '2023-01-01') \
             AND NOT (rel.follow_id = rel_2.follow_id)",
            "WHERE NOT hasAny(v1.path_edges, v3.path_edges)",
        ],
    );
    // Uniqueness is per MATCH clause.
    let got = sql("MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) MATCH (b)-[:FOLLOWS*1..2]->(c:User) RETURN count(*)");
    assert!(!got.contains("hasAny"), "{got}");
    // Without an `edge_id` a relationship is its stored endpoint pair,
    // whichever way a walk follows it: a backward walk, a hop and a forward
    // walk spell it alike.
    let got = lowered(
        "MATCH (a:User {user_id: 1})<-[:FOLLOWS*1..2]-(b:User)<-[r:FOLLOWS]-(c:User) RETURN count(*)",
        &benchmark(),
        &LowerOptions::default(),
    );
    for part in [
        "ON start_node.user_id = rel.followed_id",
        "NOT has(vp.path_edges, tuple(rel.follower_id, rel.followed_id))",
        "NOT has(v1.path_edges, tuple(v3.follower_id, v3.followed_id))",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    let got = lowered(
        "MATCH (a:User {user_id: 1})<-[:FOLLOWS*1..2]-(b:User)-[:FOLLOWS*1..2]->(c:User) RETURN count(*)",
        &benchmark(),
        &LowerOptions::default(),
    );
    for part in [
        "ON start_node.user_id = rel.followed_id",
        "WHERE (start_node.user_id = 1)",
        "NOT hasAny(v1.path_edges, v3.path_edges)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

#[test]
fn a_path_from_a_label_the_edge_does_not_join_has_no_relationship() {
    // Posts follow no one: `*0..2` from a post is the post itself only.
    has(
        "MATCH (a:Post)-[:FOLLOWS*0..2]->(b) RETURN count(*)",
        &[
            "0 as hop_count",
            "FROM test_integration.posts_test AS start_node",
        ],
    );
    let got = sql("MATCH (a:Post)-[:FOLLOWS*0..2]->(b) RETURN count(*)");
    assert!(!got.contains("user_follows_test"), "{got}");
    // A relationship is needed: nothing matches.
    has(
        "MATCH (a:Post)-[:FOLLOWS*1..2]->(b:Post) RETURN count(*)",
        &["WHERE false"],
    );
}

#[test]
fn the_walk_starts_where_the_rows_so_far_are_tied_to_it() {
    // `b` is only cross-joined to `a`: the walk starts at `a`, which has
    // conjuncts of its own.
    has(
        "MATCH (a:User {user_id: 1}) MATCH (b:User)-[:FOLLOWS*1..2]->(a) RETURN count(*)",
        &[
            "ON start_node.user_id = rel.followed_id",
            "WHERE (start_node.user_id = 1)",
        ],
    );
    // `a` carried by a WITH restricts; `b`, cross-joined, does not. The
    // semi-join reads only the relations tied to `a`.
    has(
        "MATCH (a:User) WHERE a.user_id = 1 WITH a MATCH (b:User)-[:FOLLOWS*1..2]->(a) RETURN count(*)",
        &[
            "ON start_node.user_id = rel.followed_id",
            "WHERE (start_node.user_id IN (SELECT DISTINCT w1.v1__user_id AS \"id\" FROM with_w1 AS w1))",
        ],
    );
    // Relations tied to each other but not to `a` are not in its semi-join.
    has(
        "MATCH (a:User) WHERE a.user_id = 1 WITH a \
         MATCH (x:User)-[:FOLLOWS]->(y:User), (b:User)-[:FOLLOWS*1..2]->(a) RETURN count(*)",
        &["WHERE (start_node.user_id IN (SELECT DISTINCT w1.v1__user_id AS \"id\" FROM with_w1 AS w1))"],
    );
    // An end carried from a CTE (here the OPTIONAL's drive) wins over one
    // with conjuncts of its own.
    has(
        "MATCH (a:User) WHERE a.user_id < 5 \
         OPTIONAL MATCH (a)-[:FOLLOWS*1..2]->(b:User) WHERE b.user_id < 50000 RETURN count(*)",
        &[
            "ON start_node.user_id = rel.follower_id",
            "start_node.user_id IN (SELECT DISTINCT d2.v0__user_id",
        ],
    );
    // An end with its own conjuncts wins over one the rows so far hold.
    has(
        "MATCH (x:User)-[:FOLLOWS]->(y:User)-[:FOLLOWS*1..2]->(b:User) WHERE b.user_id = 1 RETURN count(*)",
        &["ON start_node.user_id = rel.followed_id", "WHERE (start_node.user_id = 1)"],
    );
}

#[test]
fn an_optional_path_walks_from_the_drive() {
    // The input restricts `a`, not `x`, where the path starts: the drive
    // holds `x`, and the walk starts at its values.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(x:User) WHERE a.user_id = 1 \
         OPTIONAL MATCH (x)-[:FOLLOWS*1..2]->(b:User)-[:FOLLOWS]->(a) RETURN count(b) AS n",
        &["optional_d", "start_node.user_id IN (SELECT DISTINCT d"],
    );
}

#[test]
fn length_of_a_path() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User)-[:FOLLOWS*0..2]->(c:User) RETURN length(p) AS l",
        &[r#"v3.hop_count + 1 AS "l""#],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN length(p) AS l",
        &[r#"1 AS "l""#],
    );
    // NULL when the OPTIONAL MATCH has no match; its anonymous elements are
    // carried for it.
    has(
        "MATCH (a:User) OPTIONAL MATCH p = (a)-[:FOLLOWS*1..2]->(c:User) RETURN length(p) AS l",
        &[
            r#"CASE WHEN (o3.v2__user_id IS NULL OR o3.v1__start_id IS NULL) THEN NULL ELSE o3.v1__hop_count END AS "l""#,
        ],
    );
}

#[test]
fn optional_match_has_path_variables() {
    let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(
        "MATCH (a:User) OPTIONAL MATCH p = (a)-->(b) RETURN length(p)",
    )
    .unwrap();
    assert!(format!("{stmt:?}").contains(r#"Some("p")"#));
}

#[test]
fn an_optional_path_that_cannot_match_leaves_no_relation() {
    // `c` matches nothing, so the OPTIONAL MATCH has no match; the path's
    // relation (and the drive it reads) are dropped with it.
    let got = sql("MATCH (a:User)-[:FOLLOWS]->(x:User) \
         OPTIONAL MATCH (x)-[:FOLLOWS*1..2]->(b:User), (c:Nope) RETURN count(b) AS n");
    assert!(!got.contains("vlp_") && !got.contains("optional_"), "{got}");
}

// ------------------------------------------------------------------ S6b

#[test]
fn a_shortest_path_is_a_breadth_first_search() {
    // From each first node, each node once at its distance; a node already
    // reached is not reached again, and the reached ones are carried along.
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*]->(b:User)) \
         RETURN b.name AS n, length(p) AS l",
        &[
            "WITH RECURSIVE vlp_v1_bfs AS ( SELECT DISTINCT vlp_v1_start.user_id AS start_id, \
             vlp_v1_start.user_id AS node, CAST(0 AS UInt32) AS depth, CAST(1 AS UInt8) AS new \
             FROM test_integration.users_test AS vlp_v1_start \
             WHERE vlp_v1_start.user_id IS NOT NULL AND (vlp_v1_start.user_id = 1) \
             UNION ALL",
            "FROM vlp_v1_bfs AS vlp_v1_frontier \
             JOIN test_integration.user_follows_test AS vlp_v1_rel ON vlp_v1_rel.follower_id = vlp_v1_frontier.node \
             JOIN test_integration.users_test AS vlp_v1_end ON vlp_v1_end.user_id = vlp_v1_rel.followed_id \
             WHERE vlp_v1_frontier.new = 1 \
             AND (vlp_v1_frontier.start_id, vlp_v1_end.user_id) NOT IN (SELECT start_id, node FROM vlp_v1_bfs) \
             UNION ALL SELECT start_id, node, depth, CAST(0 AS UInt8) AS new FROM vlp_v1_bfs \
             WHERE start_id IN (SELECT start_id FROM vlp_v1_bfs WHERE new = 1) )",
            "vlp_v1_path AS ( SELECT start_id, node AS end_id, depth AS hop_count \
             FROM vlp_v1_bfs WHERE new = 1 AND depth >= 1 )",
            r#"v1.hop_count AS "l" FROM vlp_v1_path AS v1"#,
        ],
    );
    // A maximum stops the search; the path of none is a pair of one node.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*0..3]->(b:User)) RETURN count(*) AS c",
        &[
            "WHERE vlp_v1_frontier.new = 1 AND vlp_v1_frontier.depth < 3 AND",
            "WHERE new = 1 AND depth >= 0",
        ],
    );
    // Walked from the restricted end, against the relationships.
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})<-[:FOLLOWS*]-(b:User)) RETURN b.name AS n",
        &[
            "WHERE vlp_v1_start.user_id IS NOT NULL AND (vlp_v1_start.user_id = 1)",
            "ON vlp_v1_rel.followed_id = vlp_v1_frontier.node",
            "ON vlp_v1_end.user_id = vlp_v1_rel.follower_id",
            "JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id",
            "JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id",
        ],
    );
}

#[test]
fn all_shortest_paths_are_counted_by_the_search() {
    // Each node's number of shortest paths is the sum over the relationships
    // reaching it from one level nearer; a pair's row is repeated that many
    // times, for the ends the last node allows.
    has(
        "MATCH p = allShortestPaths((a:User {user_id: 1})-[:FOLLOWS*]->(b:User {user_id: 2})) \
         RETURN count(*) AS c",
        &[
            "CAST(0 AS UInt32) AS depth, CAST(1 AS UInt256) AS paths, CAST(1 AS UInt8) AS new",
            "SELECT vlp_v1_frontier.start_id AS start_id, vlp_v1_end.user_id AS node, \
             CAST(vlp_v1_frontier.depth + 1 AS UInt32) AS depth, CAST(sum(vlp_v1_frontier.paths) AS UInt256) AS paths, \
             CAST(1 AS UInt8) AS new",
            "GROUP BY vlp_v1_frontier.start_id, vlp_v1_end.user_id, vlp_v1_frontier.depth UNION ALL \
             SELECT start_id, node, depth, paths, CAST(0 AS UInt8) AS new",
            "vlp_v1_path AS ( SELECT start_id, node AS end_id, depth AS hop_count FROM vlp_v1_bfs \
             ARRAY JOIN range(accurateCast(paths, 'UInt64')) AS copy \
             WHERE new = 1 AND depth >= 1 AND node IN (SELECT vlp_v1_end.user_id \
             FROM test_integration.users_test AS vlp_v1_end WHERE (vlp_v1_end.user_id = 2)) )",
        ],
    );
}

#[test]
fn a_shortest_path_condition_holds_before_the_pick() {
    // #1312: the shortest path that satisfies the WHERE, not the shortest
    // path if it does. The conjunct reading the path goes into the search;
    // the one reading only the ends stays outside. A pair whose distance
    // satisfies it has its shortest path; the trails are searched only from
    // the first nodes of the others, and only for those pairs.
    let got = squash(&sql(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) \
         WHERE a <> b AND length(p) > 1 RETURN length(p) AS l, count(*) AS c",
    ));
    let failing = "SELECT v1.start_id AS start_id, v1.end_id AS end_id FROM vlp_v1_near AS v1 \
                   WHERE NOT coalesce((v1.hop_count > 1), false)";
    for part in [
        "WITH RECURSIVE vlp_v1_bfs AS (".to_string(),
        "vlp_v1_near AS ( SELECT start_id, node AS end_id, depth AS hop_count FROM vlp_v1_bfs \
         WHERE new = 1 AND depth >= 1 )"
            .to_string(),
        format!("WHERE (start_node.user_id IN (SELECT start_id FROM ({failing})))"),
        format!(
            "vlp_v1_shortest AS ( SELECT start_id, end_id, hop_count FROM ( \
             SELECT v1.start_id AS start_id, v1.end_id AS end_id, v1.hop_count AS hop_count \
             FROM vlp_v1_near AS v1 WHERE (v1.hop_count > 1) ) UNION ALL \
             SELECT start_id, end_id, hop_count FROM ( \
             SELECT v1.start_id AS start_id, v1.end_id AS end_id, v1.hop_count AS hop_count, \
             ROW_NUMBER() OVER (PARTITION BY v1.start_id, v1.end_id ORDER BY v1.hop_count) AS shortest \
             FROM vlp_v1_path AS v1 WHERE (v1.hop_count > 1) \
             AND (v1.start_id, v1.end_id) IN ({failing}) AND v1.start_id <> v1.end_id \
             ) WHERE shortest = 1 )"
        ),
        "FROM vlp_v1_shortest AS v1".to_string(),
    ] {
        assert!(got.contains(&part), "missing `{part}` in\n{got}");
    }
    // Every shortest one, counted; a condition reading an end joins it.
    has(
        "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) \
         WHERE a <> b AND (length(p) > 2 OR a.user_id = 1) RETURN count(*) AS c",
        &[
            "vlp_v1_near AS ( SELECT start_id, node AS end_id, depth AS hop_count, paths",
            "SELECT v1.start_id AS start_id, v1.end_id AS end_id, v1.hop_count AS hop_count, \
             v1.paths AS paths FROM vlp_v1_near AS v1 \
             JOIN test_integration.users_test AS v0 ON v0.user_id = v1.start_id \
             WHERE ((v1.hop_count > 2 OR v0.user_id = 1)) \
             ) ARRAY JOIN range(accurateCast(paths, 'UInt64')) AS copy UNION ALL",
            "MIN(v1.hop_count) OVER (PARTITION BY v1.start_id, v1.end_id) AS shortest \
             FROM vlp_v1_path AS v1 \
             JOIN test_integration.users_test AS v0 ON v0.user_id = v1.start_id",
            ") WHERE hop_count = shortest )",
        ],
    );
    // From 0, a pair of one node has the path of none, or a closed trail.
    let got = squash(&sql(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*0..]->(b:User)) \
         WHERE length(p) > 0 RETURN count(*) AS c",
    ));
    assert!(got.contains("WHERE new = 1 AND depth >= 0 )"), "{got}");
    assert!(
        got.contains("NOT coalesce((v1.hop_count > 0), false)) ) WHERE shortest = 1"),
        "{got}"
    );
    // A lower bound above 1 is a condition on the length.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*2..]->(b:User)) RETURN count(*) AS c",
        &[
            "FROM vlp_v1_near AS v1 WHERE (v1.hop_count >= 2) )",
            "WHERE new = 1 AND depth >= 1 )",
        ],
    );
}

#[test]
fn a_bound_on_the_length_from_above_bounds_the_search() {
    // No trail is longer than the bound, and no pair needs one.
    let got = squash(&sql(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*]->(b:User {user_id: 2})) \
         WHERE length(p) < 10 RETURN length(p) AS l",
    ));
    assert!(got.contains("AND vlp_v1_frontier.depth < 9 AND"), "{got}");
    assert!(
        !got.contains("vlp_v1_near") && !got.contains("ROW_NUMBER"),
        "{got}"
    );
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*..5]->(b:User)) WHERE 3 >= length(p) \
         RETURN count(*) AS c",
        &["AND vlp_v1_frontier.depth < 3 AND"],
    );
    // `=` bounds it and stays a condition.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) WHERE length(p) = 3 \
         RETURN count(*) AS c",
        &[
            "AND vlp_v1_frontier.depth < 3 AND",
            "WHERE (v1.hop_count = 3)",
        ],
    );
    // Below the range: nothing.
    let got = sql(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) WHERE length(p) < 1 \
         RETURN count(*) AS c",
    );
    assert!(!got.contains("vlp_"), "{got}");
}

#[test]
fn a_shortest_path_search_stops_at_its_ends() {
    // Once a first node has reached every value the last node can have, it
    // goes no further (a near end of a deep graph).
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*]->(b:User {user_id: 3})) \
         RETURN length(p) AS l",
        &[
            "AND vlp_v1_frontier.start_id NOT IN (SELECT start_id FROM vlp_v1_bfs GROUP BY start_id \
             HAVING countIf(node IN (SELECT vlp_v1_end.user_id FROM test_integration.users_test \
             AS vlp_v1_end WHERE (vlp_v1_end.user_id = 3))) >= (SELECT count(DISTINCT vlp_v1_end.user_id) \
             FROM (SELECT vlp_v1_end.user_id FROM test_integration.users_test AS vlp_v1_end \
             WHERE (vlp_v1_end.user_id = 3)) AS vlp_v1_end))",
            "WHERE new = 1 AND depth >= 1 AND node IN (SELECT vlp_v1_end.user_id",
        ],
    );
    // `*0..0`: the first nodes only.
    let got =
        sql("MATCH p = shortestPath((a:User)-[:FOLLOWS*0..0]->(b:User)) RETURN count(*) AS c");
    assert!(!got.contains("UNION ALL"), "{got}");
}

#[test]
fn a_shortest_path_starts_at_an_end_pinned_by_its_identity() {
    // `b` is one node; `a`'s conjunct holds of many.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User {user_id: 5})) \
         WHERE a.city = 'Paris' RETURN count(*) AS c",
        &[
            "WHERE vlp_v1_start.user_id IS NOT NULL AND (vlp_v1_start.user_id = 5)",
            "ON vlp_v1_rel.followed_id = vlp_v1_frontier.node",
            "JOIN test_integration.users_test AS v2 ON v1.start_id = v2.user_id",
        ],
    );
}

#[test]
fn a_shortest_path_is_not_unique_against_the_other_relationships() {
    // Neo4j searches a shortest path on its own: the clause's other
    // relationships may be on it.
    let got = sql(
        "MATCH (a:User)-[:FOLLOWS]->(x:User), p = shortestPath((a)-[:FOLLOWS*]->(b:User)) \
         RETURN count(*) AS c",
    );
    assert!(
        !got.contains("path_edges") && got.contains("vlp_v3_bfs"),
        "{got}"
    );
    let got = sql(
        "MATCH (a:User)-[:FOLLOWS*1..2]->(x:User), p = shortestPath((a)-[:FOLLOWS*]->(b:User)) \
         RETURN count(*) AS c",
    );
    assert!(!got.contains("hasAny"), "{got}");
}

#[test]
fn an_optional_shortest_path() {
    has(
        "MATCH (a:User) WHERE a.user_id < 5 \
         OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS*]->(b:User {user_id: 3})) \
         WHERE length(p) > 1 RETURN a.name AS n, length(p) AS l",
        // Inside the OPTIONAL MATCH `length(p)` is NULL when `b` is: `b` is
        // joined to the paths.
        &["FROM vlp_v1_path AS v1 \
             JOIN test_integration.users_test AS v2 ON v2.user_id = v1.start_id \
             WHERE (CASE WHEN (v2.user_id IS NULL OR v1.start_id IS NULL) THEN NULL \
             ELSE v1.hop_count END > 1) AND (v1.start_id, v1.end_id) IN"],
    );
}

/// S11i: a shortest path over one anonymous relationship is the path of
/// exactly one, `*1..1`.
#[test]
fn a_shortest_path_over_one_relationship_is_one_of_one_hop() {
    for mode in ["shortestPath", "allShortestPaths"] {
        let one = |spec: &str| {
            sql(&format!(
                "MATCH p = {mode}((a:User)-[:FOLLOWS{spec}]->(b:User)) WHERE a.user_id = 1 \
                 RETURN b.user_id AS b, length(p) AS l"
            ))
        };
        assert_eq!(one(""), one("*1..1"), "{mode}");
        // Named, it is that list too, as Neo4j binds it (`size(r)` is 1).
        let named = |spec: &str| {
            sql(&format!(
                "MATCH p = {mode}((a:User)-[r:FOLLOWS{spec}]->(b:User)) WHERE a.user_id = 1 \
                 RETURN size(r) AS n"
            ))
        };
        assert_eq!(named(""), named("*1..1"), "{mode}");
    }
}

#[test]
fn what_shortest_paths_are_not_lowered() {
    not_lowered(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(a)) RETURN count(*)",
        "shortestPath from a node to itself",
    );
    // The pick would be per row of `x`, not per pair of ends.
    not_lowered(
        "MATCH (x:User), p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) \
         WHERE length(p) > x.user_id RETURN count(*)",
        "reads a variable other than the path and its ends",
    );
    not_lowered(
        "MATCH (a:User) WITH a \
         MATCH p = shortestPath((a)-[:FOLLOWS*]->(b:User)) WHERE length(p) > a.user_id \
         RETURN count(*)",
        "reads a variable other than the path and its ends",
    );
    not_lowered(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)), \
         q = shortestPath((b)-[:FOLLOWS*]->(c:User)) WHERE length(p) < length(q) \
         RETURN count(*)",
        "reads a variable other than the path and its ends",
    );
    // A value carried by a WITH is a column of its CTE, not of the paths.
    not_lowered(
        "MATCH (c:User {user_id: 3}) WITH c.age AS k \
         MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) WHERE length(p) * 10 > k \
         RETURN count(*)",
        "reads a variable other than the path and its ends",
    );
}

#[test]
fn a_shortest_path_follows_relationships_its_property_map_allows() {
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*1.. {follow_date: '2024-01-01'}]->(b:User)) \
         RETURN count(*) AS c",
        &["WHERE vlp_v1_frontier.new = 1 AND (vlp_v1_rel.follow_date = '2024-01-01') AND (vlp_v1_frontier.start_id, vlp_v1_end.user_id)"],
    );
    // Walked back by the relationships it allows.
    for f in ["shortestPath", "allShortestPaths"] {
        has(
            &format!(
                "MATCH p = {f}((a:User {{user_id: 1}})-[:FOLLOWS*1.. {{follow_date: '2024-01-01'}}]->(b:User)) \
                 RETURN p"
            ),
            &["WHERE w.frontier = 1 AND w.depth > 0 AND (vlp_v1_rel.follow_date = '2024-01-01') )"],
        );
    }
}

#[test]
fn a_shortest_path_condition_may_bind_its_own_names() {
    // `s` and `x` are the reduce's own, not variables the pick would need.
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*]->(b:User)) \
         WHERE reduce(s = 0, x IN range(1, length(p)) | s + x) > 5 RETURN count(*) AS c",
        &["vlp_v1_shortest AS"],
    );
}

/// A path is the list of its nodes and relationships in turn, each in
/// Neo4j's JSON form with ClickGraph's element ids (`value.rs`).
#[test]
fn a_path_is_the_list_of_its_elements() {
    let (sql, shape) = shaped(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN p, nodes(p) AS ns, relationships(p) AS rs",
        &social(),
    );
    let node = "map('elementId', CAST(concat('User:', toString(v0.user_id), '-'), 'Dynamic'), \
                'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> \
                __v IS NOT NULL, map('age', CAST(v0.age, 'Dynamic'), ";
    // Its `edge_id`'s text, escaped (#1334).
    let rel = "map('elementId', CAST(concat('FOLLOWS:', concat(EDGE), ':', toString(v1.follower_id), '->', \
               toString(v1.followed_id), '-'), 'Dynamic'), 'startNodeElementId', \
               CAST(concat('User:', toString(v1.follower_id), '-'), 'Dynamic'), \
               'endNodeElementId', CAST(concat('User:', toString(v1.followed_id), '-'), \
               'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', \
               CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', \
               CAST(v1.follow_date, 'Dynamic'))), 'Dynamic'))";
    let rel = rel.replace("EDGE", &edge_text("v1.follow_id"));
    for part in [squash(node), squash(&rel)] {
        assert!(sql.contains(&part), "missing `{part}` in\n{sql}");
    }
    assert!(sql.starts_with("SELECT [map('elementId'"), "{sql}");
    assert_eq!(
        kinds(&shape),
        vec![
            column("p", ResultKind::Graph(GraphType::Path)),
            column(
                "ns",
                ResultKind::Graph(GraphType::List(Box::new(GraphType::Node)))
            ),
            column(
                "rs",
                ResultKind::Graph(GraphType::List(Box::new(GraphType::Relationship)))
            ),
        ]
    );
    // `nodes(p)`: every node, in order.
    let ns = sql.split(" AS \"p\", ").nth(1).unwrap_or_default();
    let (first, second) = (
        ns.find("toString(v0.user_id)").unwrap_or(usize::MAX),
        ns.find("toString(v2.user_id)").unwrap_or(usize::MAX),
    );
    assert!(
        first < second && second < ns.find(" AS \"ns\"").unwrap_or(0),
        "{ns}"
    );
    // A node of another label, and a path of one node.
    has(
        "MATCH p = (u:User)-[:LIKED]->(x:Post) RETURN p",
        &[
            "concat('Post:', toString(v2.post_id), '-')",
            "CAST(['Post'], 'Dynamic')",
        ],
    );
    has(
        "MATCH p = (a:User) RETURN relationships(p) AS rs",
        &["CAST([], 'Array(Map(String, Dynamic))') AS \"rs\""],
    );
}

/// A variable-length relationship's nodes and relationships are carried
/// through its search, only when a value reads them; `size()` and
/// `length()` count without them.
#[test]
fn a_variable_length_path_carries_its_values() {
    has(
        "MATCH p = (a:User {user_id: 1})-[:FOLLOWS*1..2]->(b:User) RETURN p",
        &[
            "[map('elementId', CAST(concat('User:', toString(start_node.user_id), '-')",
            "as path_node_values",
            "map('elementId', CAST(concat('User:', toString(node_2.user_id), '-'), 'Dynamic')",
            "map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel_2.follow_id IS NULL",
            "arrayFlatten(arrayMap((__r, __n) -> [__r, __n], v1.path_rel_values, arraySlice(v1.path_node_values, 2))))",
        ],
    );
    // Only what is read is carried.
    let nodes = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN nodes(p) AS ns",
    ));
    assert!(
        nodes.contains("path_node_values") && !nodes.contains("path_rel_values"),
        "{nodes}"
    );
    let rels = squash(&sql("MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) RETURN r"));
    assert!(
        rels.contains("v1.path_rel_values AS \"r\"") && !rels.contains("path_node_values"),
        "{rels}"
    );
    let counted = squash(&sql("MATCH p = (a:User)-[r:FOLLOWS*1..2]->(b:User) \
         WHERE size(nodes(p)) > 2 RETURN length(p), size(relationships(p)), size(r)"));
    assert!(!counted.contains("_values"), "{counted}");
    assert!(
        counted.contains("v1.hop_count + 1 > 2")
            && counted.contains("v1.hop_count AS \"size(relationships(p))\"")
            && counted.contains("v1.hop_count AS \"size(r)\""),
        "{counted}"
    );
    // A path of none: its start node, and no relationship.
    has(
        "MATCH p = (a:User)-[:FOLLOWS*0..2]->(b:User) RETURN p",
        &[
            "[map('elementId', CAST(concat('User:', toString(start_node.user_id), '-')",
            "CAST([], 'Array(Map(String, Dynamic))') as path_rel_values",
        ],
    );
}

/// The walk's order is the path's, reversed when the walk starts at the
/// pattern's right end or goes against the pattern's direction (a closed
/// path written `<-`).
#[test]
fn a_path_walked_against_its_order_is_reversed() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User {user_id: 3}) RETURN nodes(p) AS ns",
        &["arraySlice(arrayReverse(v1.path_node_values), 2)"],
    );
    has(
        "MATCH p = (a:User)<-[:FOLLOWS*1..2]-(a) RETURN nodes(p) AS ns",
        &["arraySlice(arrayReverse(v1.path_node_values), 2)"],
    );
    let forward = squash(&sql(
        "MATCH p = (a:User {user_id: 1})<-[:FOLLOWS*1..2]-(b:User) RETURN nodes(p) AS ns",
    ));
    assert!(!forward.contains("arrayReverse"), "{forward}");
    let closed = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(a) RETURN nodes(p) AS ns",
    ));
    assert!(!closed.contains("arrayReverse"), "{closed}");
}

/// DISTINCT of a path value is a `LIMIT 1 BY` of its key (#1335): the
/// first row of each key is kept whole, so the determined value column
/// is read off it un-`any()`ed (no `GROUP BY` aggregation state).
#[test]
fn distinct_path_value_limits_by_its_key() {
    has(
        "MATCH (a:User)-[r:FOLLOWS*0..2]->(b:User) RETURN DISTINCT r",
        &["LIMIT 1 BY v1.path_edges", "v1.path_rel_values AS \"r\""],
    );
    let got = squash(&sql(
        "MATCH (a:User)-[r:FOLLOWS*0..2]->(b:User) RETURN DISTINCT r",
    ));
    assert!(!got.contains("GROUP BY"), "{got}");
    assert!(!got.contains("any(v1.path_rel_values)"), "{got}");
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN DISTINCT p",
        &["LIMIT 1 BY [concat('User', ':', toString(v0.user_id)), \
           concat('FOLLOWS:User:User:', toString(v1.follow_id))]"],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p",
        &[
            "LIMIT 1 BY arrayConcat([concat('User', ':', toString(v0.user_id))], \
           arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges))",
        ],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT nodes(p)",
        &[
            "LIMIT 1 BY arrayConcat([concat('User', ':', toString(v0.user_id))], \
           arrayMap(__x -> concat('User:', toString(__x)), arraySlice(v1.path_nodes, 2)))",
        ],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT relationships(p)",
        &[
            "LIMIT 1 BY arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), \
             v1.path_edges)",
            "v1.path_rel_values AS \"relationships(p)\"",
        ],
    );
    let got = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT nodes(p)",
    ));
    assert!(!got.contains("any(arrayConcat"), "{got}");
    assert!(!got.contains("GROUP BY arrayConcat"), "{got}");
}

/// A WITH-segment DISTINCT of a path value limits by its key too (#1335).
#[test]
fn with_distinct_path_limits_by_its_key() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH DISTINCT p RETURN p",
        &[
            "LIMIT 1 BY arrayConcat([concat('User', ':', toString(v0.user_id))], \
           arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges))",
        ],
    );
    let got = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH DISTINCT p RETURN p",
    ));
    assert!(!got.contains("GROUP BY arrayConcat"), "{got}");
}

/// The DISTINCT shapes `LIMIT 1 BY` does not take keep today's
/// `GROUP BY <key>` + `any(<value>)` (#1335 carve-outs): an `ORDER BY`,
/// a user `LIMIT`, a first-seen-read DISTINCT, and the dialect with no
/// `LIMIT BY` spelling.
#[test]
fn distinct_path_carve_outs_keep_group_by() {
    let key = "GROUP BY arrayConcat([concat('User', ':', toString(v0.user_id))], \
               arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges))";
    for q in [
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p ORDER BY length(p)",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p LIMIT 5",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH DISTINCT p LIMIT 1 RETURN p",
    ] {
        has(q, &[key]);
        let got = squash(&sql(q));
        assert!(!got.contains("LIMIT 1 BY"), "{q}\n{got}");
    }
    let db = squash(
        &databricks_sql(
            "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p",
            &social(),
        )
        .unwrap(),
    );
    assert!(db.contains("any_value("), "{db}");
    assert!(db.contains("GROUP BY concat(array("), "{db}");
    assert!(!db.contains("LIMIT 1 BY"), "{db}");
}

/// Grouping by a value (an aggregating projection) goes by its elements'
/// identities (a list of relationships by its relationships only: empty
/// lists are equal), the value is `any()` of the group.
#[test]
fn distinct_and_grouping_by_a_value_use_its_identities() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN nodes(p) AS ns, count(*) AS c",
        &[
            "any(arrayConcat([map(",
            "GROUP BY arrayConcat([concat('User', ':', toString(v0.user_id))], \
             arrayMap(__x -> concat('User:', toString(__x)), arraySlice(v1.path_nodes, 2)))",
        ],
    );
    // A WITH groups a carried list by its relationships; its other columns
    // are any() of the group.
    has(
        "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) WITH r, count(*) AS c RETURN r, c",
        &[
            "any(v1.start_id) AS \"v3__start_id\"",
            "v1.path_edges AS \"v3__path_edges\"",
            "any(v1.path_rel_values) AS \"v3__path_rel_values\"",
            "GROUP BY v1.path_edges",
        ],
    );
    // No relationship at all: one group.
    has(
        "MATCH (a:User)-[r:FOLLOWS*0..0]->(b:User) RETURN DISTINCT r",
        &["any(v1.path_rel_values) AS \"r\"", "HAVING count(*) > 0"],
    );
}

/// A WITH carries a path by its elements and rebuilds its value after; a
/// computed list is carried as its value and keys.
#[test]
fn a_with_carries_paths_and_lists() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH p RETURN p, length(p) AS l",
        &[
            "v1.path_node_values AS \"v1__path_node_values\"",
            "v1.path_rel_values AS \"v1__path_rel_values\"",
            "arraySlice(w2.v1__path_node_values, 2)",
            "w2.v1__hop_count AS \"l\"",
        ],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) \
         WITH nodes(p) AS ns RETURN ns, size(ns) AS n",
        &[
            // As a list's elements (S7e2b): the walk's node tuples.
            "arrayConcat([tuple(v0.user_id, ",
            "arraySlice(v1.path_node_tuples, 2)) AS \"v4\"",
            "length(w2.v4) AS \"n\"",
        ],
    );
    let (_, shape) = shaped(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH relationships(p) AS rs RETURN rs",
        &social(),
    );
    assert_eq!(
        kinds(&shape),
        vec![column(
            "rs",
            ResultKind::Graph(GraphType::List(Box::new(GraphType::Relationship)))
        )]
    );
}

/// An OPTIONAL MATCH's path is NULL where the clause did not match.
#[test]
fn an_optional_path_value_is_null_when_unmatched() {
    has(
        "MATCH (a:User) OPTIONAL MATCH p = (a)-[:FOLLOWS*1..2]->(b:User) RETURN p",
        &[
            ".v1__start_id IS NULL), NULL, CAST(arrayConcat([map(",
            "if((o",
        ],
    );
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[r:FOLLOWS*1..2]->(b:User) RETURN size(r) AS n",
        &["CASE WHEN o3.v1__start_id IS NULL THEN NULL ELSE o3.v1__hop_count END"],
    );
}

#[test]
fn what_path_values_are_not_lowered() {
    not_lowered(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN collect(p) AS ps",
        "a path other than",
    );
    not_lowered(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN p ORDER BY p",
        "a path other than",
    );
    not_lowered(
        // (A walk of one type carries its nodes as tuples, S7e2b, which the
        // OPTIONAL MATCH reads; one of several types carries values.)
        "MATCH p = (a:User)-[:FOLLOWS|LIKED*1..2]->(b) WITH nodes(p) AS ns MATCH (x:User) \
         OPTIONAL MATCH (x)-[:FOLLOWS]->(y:User) WHERE size(ns) > 1 RETURN y.name",
        "a path's list read by an OPTIONAL MATCH",
    );
}

/// A list passed through and not read as a value lowers on Databricks.
#[test]
fn databricks_list_passed_through_lowers() {
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let ctx = QueryContext {
        dialect: crate::sql_generator::SqlDialect::Databricks,
        ..QueryContext::default()
    };
    let got = with_query_context_sync(ctx, || {
        set_current_schema(std::sync::Arc::new(social()));
        translate_bound_plan(
            "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) WITH r, b RETURN b.name, size(r) AS n",
            &social(),
            &ReadOptions::default(),
        )
    });
    assert!(got.is_ok(), "{got:?}");
}

/// An OPTIONAL MATCH whose WHERE reads a `-[r*]->` list joins its matches
/// on the list's identity (its first node and relationships), and its drive
/// holds no value.
#[test]
fn a_list_read_by_an_optional_where_joins_on_its_identity() {
    let got = squash(&sql(
        "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) OPTIONAL MATCH (b)-[:FOLLOWS]->(c:User) \
         WHERE size(r) > 1 RETURN r, c.name",
    ));
    assert!(
        got.contains("w2.v1__start_id = o4.v1__start_id AND w2.v1__path_edges = o4.v1__path_edges"),
        "{got}"
    );
    let drive = got.split("optional_d3 AS (").nth(1).unwrap_or_default();
    let drive = drive.split("), ").next().unwrap_or_default();
    assert!(!drive.contains("_values"), "{drive}");
}

/// Review findings (#1333): a path's identity is one list of its elements
/// (two variable-length parts can split a path in several ways); an
/// unmatched OPTIONAL path is one NULL; a type without properties has an
/// empty property map; a passed-through path builds no values.
#[test]
fn a_path_is_grouped_by_one_list_of_its_elements() {
    let got = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*0..1]->(b:User)-[:FOLLOWS*0..1]->(c:User) RETURN DISTINCT p",
    ));
    let limit_by = got.split("LIMIT 1 BY ").nth(1).unwrap_or_default();
    assert!(
        limit_by.starts_with("arrayConcat([concat('User', ':'"),
        "{got}"
    );
    for part in [
        "arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges)",
        "arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v3.path_edges)",
    ] {
        assert!(limit_by.contains(part), "{part} in {limit_by}");
    }
    // One key: the LIMIT BY ends where its one expression does.
    let mut depth = 0;
    let end = limit_by
        .char_indices()
        .find(|(_, c)| {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                _ => {}
            }
            depth == 0 && *c == ')'
        })
        .map(|(i, _)| i + 1)
        .unwrap_or(0);
    assert!(end > 0 && limit_by[end..].trim().is_empty(), "{limit_by}");
    // A path's nodes follow from its first node and relationships, and how
    // its parts split them does not: not in the key.
    assert!(!limit_by.contains("path_nodes"), "{limit_by}");
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH p, count(*) AS c RETURN p, c",
        &[
            "GROUP BY arrayConcat([concat('User', ':', toString(v0.user_id))], \
           arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges))",
        ],
    );
    let with = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User)-[:FOLLOWS*1..2]->(c:User) \
         WITH DISTINCT p RETURN count(*) AS n",
    ));
    assert!(
        with.contains("__k0\"")
            && with.contains("LIMIT 1 BY arrayConcat(")
            && with.contains("v1.path_edges AS \"v1__path_edges\"")
            && !with.contains("any(v1.path_edges)"),
        "{with}"
    );
}

#[test]
fn an_unmatched_optional_path_is_one_null() {
    has(
        "MATCH (u:User) OPTIONAL MATCH p = (u)-[:FOLLOWS]->(v:User {user_id: 99}) RETURN DISTINCT p",
        &[
            "LIMIT 1 BY (o1.v2__user_id IS NULL OR o1.v1__follow_id IS NULL), \
             if((o1.v2__user_id IS NULL OR o1.v1__follow_id IS NULL), [], [concat('User', ':'",
        ],
    );
    has(
        "MATCH (u:User) OPTIONAL MATCH (u)-[r:FOLLOWS*1..2]->(v:User {user_id: 99}) \
         WITH DISTINCT r RETURN r",
        &[
            "AS \"v3__unmatched\"",
            "LIMIT 1 BY o3.v1__path_edges, o3.v1__start_id IS NULL",
        ],
    );
}

#[test]
fn an_element_without_properties_has_an_empty_property_map() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: no_props
graph_schema:
  nodes:
    - { label: N, database: db, table: n, node_id: id, property_mappings: {} }
  edges:
    - { type: E, database: db, table: e, from_id: a, to_id: b, from_node: N, to_node: N, property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = translate_bound_plan(
        "MATCH p = (x:N)-[:E*1..2]->(y:N) RETURN p",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    assert!(
        got.contains(
            "mapFilter((__k, __v) -> __v IS NOT NULL, \
             CAST(CAST(map(), 'Map(String, String)'), 'Map(String, Dynamic)'))"
        ),
        "{got}"
    );
}

#[test]
fn a_passed_through_path_builds_no_values() {
    for q in [
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH p RETURN length(p) AS l",
        "MATCH p = (a:User)-[r:FOLLOWS*1..2]->(b:User) WITH r, p RETURN size(r) AS n, count(*) AS c",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH DISTINCT p RETURN count(*) AS n",
    ] {
        let got = sql(q);
        assert!(!got.contains("_values"), "{q}\n{got}");
    }
    // Read after the WITH: carried.
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH p AS q RETURN nodes(q) AS ns",
        &["as path_node_values"],
    );
}

// ------------------------------------------------------------------ S6d

#[test]
fn a_shortest_path_is_walked_back_through_its_parents() {
    // The search keeps a parent of each node: the least node one level
    // nearer with a relationship to it.
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*]->(b:User {user_id: 2})) \
         RETURN p",
        &[
            "CAST(0 AS UInt32) AS depth, vlp_v1_start.user_id AS parent, CAST(1 AS UInt8) AS new",
            "SELECT vlp_v1_frontier.start_id AS start_id, vlp_v1_end.user_id AS node, \
             CAST(vlp_v1_frontier.depth + 1 AS UInt32) AS depth, min(vlp_v1_frontier.node) AS parent, CAST(1 AS UInt8) AS new",
            "GROUP BY vlp_v1_frontier.start_id, vlp_v1_end.user_id, vlp_v1_frontier.depth UNION ALL \
             SELECT start_id, node, depth, parent, CAST(0 AS UInt8) AS new",
            // The search's rows are the walk's levels; it starts at the
            // paths' last nodes.
            "vlp_v1_walk AS ( SELECT start_id, node, depth, node AS end_id, depth AS hop_count, \
             arraySlice([node], 1, 0) AS path_nodes, CAST([], 'Array(String)') AS path_edges, \
             CAST([], 'Array(Map(String, Dynamic))') AS path_node_values, \
             CAST([], 'Array(Map(String, Dynamic))') AS path_rel_values, parent, \
             CAST(1 AS UInt8) AS level, CAST(depth >= 1 AND node IN (SELECT vlp_v1_end.user_id \
             FROM test_integration.users_test AS vlp_v1_end WHERE (vlp_v1_end.user_id = 2)) AS UInt8) \
             AS frontier FROM vlp_v1_bfs WHERE new = 1 UNION ALL",
            // Each step goes back to the node's parent by one relationship.
            "SELECT w.start_id AS start_id, lv.parent AS node, CAST(w.depth - 1 AS UInt32) AS depth, \
             w.end_id AS end_id, w.hop_count AS hop_count, \
             arrayConcat([vlp_v1_end.user_id], w.path_nodes) AS path_nodes, \
             arrayConcat([toString(vlp_v1_rel.follow_id)], w.path_edges) AS path_edges, \
             arrayConcat([map('elementId', CAST(concat('User:', toString(vlp_v1_end.user_id), '-')",
            "w.parent AS parent, CAST(0 AS UInt8) AS level, CAST(1 AS UInt8) AS frontier, \
             ROW_NUMBER() OVER (PARTITION BY w.start_id, w.end_id ORDER BY toString(vlp_v1_rel.follow_id)) \
             AS pick FROM vlp_v1_walk AS w \
             JOIN (SELECT start_id, node, parent FROM vlp_v1_walk WHERE level = 1) AS lv \
             ON lv.start_id = w.start_id AND lv.node = w.node \
             JOIN (SELECT * FROM test_integration.user_follows_test WHERE followed_id IN \
             (SELECT node FROM vlp_v1_walk WHERE frontier = 1 AND depth > 0)) AS vlp_v1_rel \
             ON vlp_v1_rel.follower_id = lv.parent AND vlp_v1_rel.followed_id = w.node \
             JOIN test_integration.users_test AS vlp_v1_end ON vlp_v1_end.user_id = w.node \
             WHERE w.frontier = 1 AND w.depth > 0 ) WHERE pick = 1 UNION ALL",
            // The levels are carried while a path has steps left.
            "level, CAST(0 AS UInt8) AS frontier FROM vlp_v1_walk WHERE level = 1 AND start_id IN \
             (SELECT start_id FROM vlp_v1_walk WHERE frontier = 1 AND depth > 1) )",
            // The paths, with their first node.
            "vlp_v1_path AS ( SELECT w.start_id AS start_id, w.end_id AS end_id, \
             w.hop_count AS hop_count, arrayConcat([w.start_id], w.path_nodes) AS path_nodes, \
             w.path_edges AS path_edges, arrayConcat([map('elementId', \
             CAST(concat('User:', toString(vlp_v1_start.user_id), '-')",
            "w.path_rel_values AS path_rel_values FROM vlp_v1_walk AS w \
             JOIN test_integration.users_test AS vlp_v1_start ON vlp_v1_start.user_id = w.start_id \
             WHERE w.frontier = 1 AND w.depth = 0 )",
            "FROM vlp_v1_path AS v1",
        ],
    );
}

#[test]
fn all_shortest_paths_are_walked_through_every_parent() {
    // Every parent, by every relationship from it: a row per path, so the
    // search counts nothing and repeats no row.
    let q = "MATCH p = allShortestPaths((a:User {user_id: 1})-[:FOLLOWS*]->(b:User {user_id: 2})) \
             RETURN nodes(p) AS ns";
    has(
        q,
        &[
            "CAST(0 AS UInt32) AS depth, [vlp_v1_start.user_id] AS parents, CAST(1 AS UInt8) AS new",
            "CAST(vlp_v1_frontier.depth + 1 AS UInt32) AS depth, groupUniqArray(vlp_v1_frontier.node) AS parents, \
             CAST(1 AS UInt8) AS new",
            "SELECT w.start_id AS start_id, lv.parent AS node, CAST(w.depth - 1 AS UInt32) AS depth",
            "w.parents AS parents, CAST(0 AS UInt8) AS level, CAST(1 AS UInt8) AS frontier \
             FROM vlp_v1_walk AS w \
             JOIN (SELECT start_id, node, parent FROM vlp_v1_walk ARRAY JOIN parents AS parent \
             WHERE level = 1) AS lv ON lv.start_id = w.start_id AND lv.node = w.node \
             JOIN (SELECT * FROM test_integration.user_follows_test WHERE followed_id IN \
             (SELECT node FROM vlp_v1_walk WHERE frontier = 1 AND depth > 0)) AS vlp_v1_rel \
             ON vlp_v1_rel.follower_id = lv.parent AND vlp_v1_rel.followed_id = w.node \
             JOIN test_integration.users_test AS vlp_v1_end ON vlp_v1_end.user_id = w.node \
             WHERE w.frontier = 1 AND w.depth > 0 ) UNION ALL",
        ],
    );
    let got = sql(q);
    for absent in [
        "UInt256",
        "copy",
        "min(vlp_v1_frontier.node)",
        "pick",
        "path_rel_values",
    ] {
        assert!(!got.contains(absent), "`{absent}` in\n{got}");
    }
}

#[test]
fn a_shortest_path_is_recovered_only_when_read() {
    // Its identity is read: grouping or DISTINCT by the path, or by its
    // relationships.
    for q in [
        "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) WITH DISTINCT p \
         RETURN count(*) AS c",
        "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) WITH p, count(*) AS c \
         RETURN c",
        "MATCH p = allShortestPaths((a:User)-[r:FOLLOWS*]->(b:User)) WITH DISTINCT r \
         RETURN count(*) AS c",
        "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) WITH p WITH DISTINCT p \
         RETURN count(*) AS c",
    ] {
        let got = sql(q);
        assert!(got.contains("vlp_v1_walk"), "{q}\n{got}");
        assert!(!got.contains("_values"), "{q}\n{got}");
    }
    // Its value is read after a WITH.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) WITH p RETURN p",
        &[
            "vlp_v1_walk",
            "AS path_rel_values",
            "v1.path_node_values AS \"v1__path_node_values\"",
        ],
    );
    // Passed through, its length read, or grouped by its length: the search
    // alone, and no `path_nodes` exported (it has none).
    for q in [
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) WITH p RETURN length(p) AS l",
        "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) WITH a, p \
         RETURN a.name AS n, length(p) AS l",
        "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) \
         RETURN DISTINCT length(p) AS l",
    ] {
        let got = sql(q);
        assert!(!got.contains("vlp_v1_walk"), "{q}\n{got}");
        assert!(!got.contains("path_nodes"), "{q}\n{got}");
    }
}

#[test]
fn a_shortest_path_condition_walks_the_pairs_it_holds_of() {
    // The pairs whose distance satisfies the conditions are walked; the
    // trails of the others carry their values, their relationships as texts.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) \
         WHERE a <> b AND length(p) > 1 RETURN p",
        &[
            "CAST((start_id, node) IN (SELECT v1.start_id, v1.end_id FROM vlp_v1_near AS v1 \
             WHERE (v1.hop_count > 1)) AS UInt8) AS frontier",
            "vlp_v1_walked AS ( SELECT w.start_id AS start_id",
            "vlp_v1_shortest AS ( SELECT start_id, end_id, hop_count, path_nodes, path_edges, \
             path_node_values, path_rel_values FROM vlp_v1_walked UNION ALL \
             SELECT start_id, end_id, hop_count, path_nodes, path_edges, path_node_values, \
             path_rel_values FROM ( SELECT v1.start_id AS start_id, v1.end_id AS end_id, \
             v1.hop_count AS hop_count, v1.path_nodes AS path_nodes, \
             arrayMap(__x -> concat('', toString(__x)), v1.path_edges) AS path_edges, \
             v1.path_node_values AS path_node_values, v1.path_rel_values AS path_rel_values, \
             ROW_NUMBER() OVER",
            "FROM vlp_v1_shortest AS v1",
        ],
    );
    // A range of `*0..0` has no relationship.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*0..0]->(b:User)) WHERE length(p) % 2 = 0 \
         RETURN p",
        &["CAST([], 'Array(String)') AS path_edges, v1.path_node_values AS path_node_values"],
    );
}

#[test]
fn a_shortest_path_value_follows_the_pattern() {
    // Walked from its right end along the relationships: the reverse of the
    // pattern's order.
    has(
        "MATCH p = shortestPath((a:User)<-[:FOLLOWS*]-(b:User {user_id: 1})) RETURN nodes(p) AS ns",
        &[
            "ON vlp_v1_rel.follower_id = lv.parent AND vlp_v1_rel.followed_id = w.node",
            "arrayReverse(v1.path_node_values)",
        ],
    );
    // Walked from its left end against them: the pattern's order.
    let q =
        "MATCH p = shortestPath((a:User {user_id: 1})<-[:FOLLOWS*]-(b:User)) RETURN nodes(p) AS ns";
    has(
        q,
        &["ON vlp_v1_rel.followed_id = lv.parent AND vlp_v1_rel.follower_id = w.node"],
    );
    assert!(!sql(q).contains("arrayReverse"));
}

#[test]
fn an_optional_shortest_path_value_is_null_when_unmatched() {
    has(
        "MATCH (a:User) OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS*]->(b:User {user_id: 3})) \
         RETURN p",
        &["vlp_v1_walk", "IS NULL), NULL, CAST(arrayConcat([map("],
    );
}

#[test]
fn an_undirected_relationship_reads_its_table_in_both_directions() {
    // §4.6 `Alternatives`: each row once as stored and once reversed (a
    // self-loop only as stored); the stored columns keep their names, so the
    // relationship's identity and properties are its own either way.
    has(
        "MATCH (a:User)-[r:FOLLOWS]-(b:User) RETURN a.name, b.name, r.follow_date",
        &[
            r#"WITH v1_both AS ( SELECT e.follow_date AS "follow_date", e.follow_id AS "follow_id", e.followed_id AS "followed_id", e.follower_id AS "follower_id", e.follower_id AS "__cg_start_0", e.followed_id AS "__cg_end_0" FROM test_integration.user_follows_test AS e UNION ALL SELECT e.follow_date AS "follow_date", e.follow_id AS "follow_id", e.followed_id AS "followed_id", e.follower_id AS "follower_id", e.followed_id AS "__cg_start_0", e.follower_id AS "__cg_end_0" FROM test_integration.user_follows_test AS e WHERE e.follower_id <> e.followed_id )"#,
            "FROM test_integration.users_test AS v0 \
             JOIN v1_both AS v1 ON v1.__cg_start_0 = v0.user_id \
             JOIN test_integration.users_test AS v2 ON v1.__cg_end_0 = v2.user_id",
            r#"v1.follow_date AS "r.follow_date""#,
        ],
    );
    // Two undirected relationships of a clause differ by their stored
    // identity, whichever way each is read.
    has(
        "MATCH (a:User)-[r:FOLLOWS]-(b:User)-[s:FOLLOWS]-(c:User) RETURN count(*)",
        &["v1.follow_id <> v3.follow_id"],
    );
}

#[test]
fn an_undirected_relationship_the_schema_has_one_way_is_read_that_way() {
    let q = "MATCH (p:Post)-[:LIKED]-(u:User) RETURN count(*)";
    has(
        q,
        &["FROM test_integration.posts_test AS v0 \
           JOIN test_integration.post_likes_test AS v1 ON v1.post_id = v0.post_id \
           JOIN test_integration.users_test AS v2 ON v1.user_id = v2.user_id"],
    );
    assert!(!sql(q).contains("_both"));
}

#[test]
fn an_undirected_relationship_carries_the_columns_it_is_read_by() {
    // Named, not `*` (ClickHouse leaves ALIAS / MATERIALIZED columns out of
    // it): the mapped columns, and an undeclared property's same-named one.
    has(
        "MATCH (a:User)-[r:FOLLOWS]-(b:User) RETURN r.nope",
        &[
            r#"e.follower_id AS "follower_id", e.nope AS "nope", e.follower_id AS "__cg_start_0""#,
            r#"v1.nope AS "r.nope""#,
        ],
    );
}

/// S7b3: a variable-length relationship whose type has several schemas is a
/// walk of their union, between nodes of any label: `(:N)-[:T*2]-(:Z)` can
/// cross from a T between Ns to one from a Z. The walk follows only the
/// definitions a path between its ends can use, and ties each end's label.
#[test]
fn a_variable_length_relationship_of_a_type_with_several_schemas_walks_each() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: several
graph_schema:
  nodes:
    - { label: N, database: db, table: n, node_id: id, property_mappings: { id: id } }
    - { label: Z, database: db, table: z, node_id: id, property_mappings: { id: id } }
  edges:
    - { type: T, database: db, table: e, from_id: f, to_id: t, from_node: N, to_node: N, property_mappings: {} }
    - { type: T, database: db, table: em, from_id: f, to_id: t, from_node: Z, to_node: N, property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = |q: &str| {
        squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        )
    };
    // Undirected: each definition both ways (a T between Ns read reversed
    // leaves its self-loops out), between nodes of both labels.
    let both = got("MATCH (x:N)-[:T*1..2]-(y:Z) RETURN count(*)");
    for part in [
        "vlp_v1_nodes AS ( SELECT 'N' AS \"__cg_label\", e.id AS \"__cg_id_0\", \
         concat('N', ':', toString(e.id)) AS \"__cg_key\" FROM db.n AS e UNION ALL \
         SELECT 'Z' AS \"__cg_label\"",
        "concat('T:N:N:', toString(tuple(e.f, e.t))) AS \"__cg_key\" FROM db.e AS e UNION ALL",
        "FROM db.e AS e WHERE e.f <> e.t",
        "concat('T:Z:N:', toString(tuple(e.f, e.t))) AS \"__cg_key\" FROM db.em AS e UNION ALL",
        "JOIN v1_rels AS rel ON rel.__cg_start_label = vp.end_label AND rel.__cg_start_0 = vp.end_id \
         JOIN vlp_v1_nodes AS end_node ON end_node.__cg_label = rel.__cg_end_label \
         AND end_node.__cg_id_0 = rel.__cg_end_0 \
         WHERE vp.hop_count < 2 AND NOT has(vp.path_edges, rel.__cg_key)",
        "WHERE hop_count >= 1",
        "v1.end_label = 'Z'",
    ] {
        assert!(both.contains(part), "missing `{part}` in\n{both}");
    }
    // Directed from an N: a T from a Z never follows one, so it is not read.
    let directed = got("MATCH (a:N)-[:T*1..2]->(b:N) RETURN count(*)");
    assert!(directed.contains("FROM db.e AS e"), "{directed}");
    assert!(!directed.contains("db.em"), "{directed}");
    assert!(!directed.contains("'Z'"), "{directed}");
    // The path of none from a Z is a Z.
    let zero = got("MATCH (a:Z)-[:T*0..2]-(b:Z) RETURN count(*)");
    assert!(zero.contains("CAST(0 AS UInt32) AS hop_count"), "{zero}");
    assert!(!zero.contains("WHERE hop_count >="), "{zero}");
}

#[test]
fn an_undirected_relationship_reads_its_table_options_in_both_directions() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: both_options
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      property_mappings: { id: id }
  edges:
    - type: S
      database: db
      table: s
      from_id: x
      to_id: y
      from_node: A
      to_node: A
      filter: "kind = 'x'"
      view_parameters: [tenant]
      use_final: true
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let opts = ReadOptions {
        view_parameter_values: Some(HashMap::from([("tenant".to_string(), "t1".to_string())])),
        ..Default::default()
    };
    let got = squash(
        &translate_bound_plan("MATCH (a:A)-[:S]-(b:A) RETURN count(*)", &schema, &opts)
            .unwrap()
            .sql,
    );
    for part in [
        "FROM db.s(tenant = 't1') AS e FINAL WHERE ((e.kind = 'x')) UNION ALL",
        "FROM db.s(tenant = 't1') AS e FINAL WHERE (((e.kind = 'x')) AND e.x <> e.y) )",
        "JOIN v1_both AS v1 ON v1.__cg_start_0 = v0.id",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

#[test]
fn an_undirected_variable_length_relationship_walks_both_directions() {
    has(
        "MATCH (a:User)-[:FOLLOWS*1..2]-(b:User) RETURN count(*)",
        &[
            "v1_both AS ( SELECT e.follow_date",
            "JOIN v1_both AS rel ON start_node.user_id = rel.__cg_start_0 \
             JOIN test_integration.users_test AS node_1 ON rel.__cg_end_0 = node_1.user_id",
            // Trail uniqueness by the stored identity.
            "NOT (rel.follow_id = rel_2.follow_id)",
        ],
    );
    // Walked from its restricted end: from the right one, the path is the
    // reverse of the walk; from the left one, it is the walk.
    let right = "MATCH p = (a:User)-[:FOLLOWS*1..2]-(b:User {user_id: 1}) RETURN nodes(p) AS ns";
    has(right, &["arrayReverse(v1.path_node_values)"]);
    let left = "MATCH p = (a:User {user_id: 1})-[:FOLLOWS*1..2]-(b:User) RETURN nodes(p) AS ns";
    assert!(!sql(left).contains("arrayReverse"));
}

#[test]
fn an_undirected_shortest_path_searches_and_walks_both_directions() {
    has(
        "MATCH p = shortestPath((a:User {user_id: 1})-[:FOLLOWS*]-(b:User {user_id: 2})) RETURN p",
        &[
            "JOIN v1_both AS vlp_v1_rel ON vlp_v1_rel.__cg_start_0 = vlp_v1_frontier.node",
            "JOIN (SELECT * FROM v1_both WHERE __cg_end_0 IN",
            "ON vlp_v1_rel.__cg_start_0 = lv.parent AND vlp_v1_rel.__cg_end_0 = w.node",
        ],
    );
}

#[test]
fn an_undirected_relationship_returned_whole_carries_its_mapped_columns() {
    let got = sql("MATCH ()-[r:FOLLOWS]-() RETURN r LIMIT 25");
    assert!(!got.contains("e.*"), "{got}");
    assert!(
        squash(&got).contains(r#"e.follow_date AS "follow_date""#),
        "{got}"
    );
}

// ------------------------------------------------------------------ S7b1

#[test]
fn a_node_of_several_labels_is_one_relation_of_its_labels_tables() {
    // §4.6 `Alternatives`: one arm per label, each row with its label and
    // id; a property another label declares is NULL in an arm without it.
    has(
        "MATCH (n) WHERE n.user_id = 1 RETURN n.name, labels(n)",
        &[
            r#"WITH v0_labels AS ( SELECT 'Post' AS "__cg_label", e.post_id AS "__cg_id_0", NULL AS "p2_v0_name", NULL AS "p2_v0_user_id" FROM test_integration.posts_test AS e UNION ALL SELECT 'User' AS "__cg_label", e.user_id AS "__cg_id_0", e.full_name AS "p2_v0_name", e.user_id AS "p2_v0_user_id" FROM test_integration.users_test AS e )"#,
            r#"SELECT v0.p2_v0_name AS "n.name", [v0.__cg_label] AS "labels(n)" FROM v0_labels AS v0 WHERE v0.p2_v0_user_id = 1"#,
        ],
    );
    // A label test reads the label column.
    has(
        "MATCH (n) WHERE n:User RETURN n.name",
        &["FROM v0_labels AS v0 WHERE v0.__cg_label = 'User'"],
    );
}

#[test]
fn a_property_no_label_declares_follows_the_undeclared_property_rule() {
    // The same-named column in every arm; NULL in Neo4j-compat mode.
    has(
        "MATCH (n) RETURN n.nickname",
        &[
            r#"e.post_id AS "__cg_id_0", e.nickname AS "p2_v0_nickname__cg0", NULL AS "p2_v0_nickname__cg1" FROM test_integration.posts_test"#,
            r#"e.user_id AS "__cg_id_0", NULL AS "p2_v0_nickname__cg0", e.nickname AS "p2_v0_nickname__cg1" FROM test_integration.users_test"#,
        ],
    );
    has_compat(
        "MATCH (n) RETURN n.nickname",
        &[r#"e.post_id AS "__cg_id_0", NULL AS "p2_v0_nickname""#],
    );
    // Values of two tables: one column each, read as one value of one type
    // or an error (review findings: with no common type ClickHouse makes a
    // `Variant`, whose NULLs `count` counts; a common type converts `Bool`
    // to `UInt8`, `Float32` to `Float64`, `Date` to `DateTime`).
    has(
        "MATCH (n) RETURN count(n.nickname)",
        &[
            "count(CAST(coalesce(v0.p2_v0_nickname__cg0, v0.p2_v0_nickname__cg1), \
             if(replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(v0.p2_v0_nickname__cg0), ",
            // The Variant check (`Int64` and `UInt64` are one class but a
            // `Variant` of two values), exempt only for complex columns.
            "(toTypeName(coalesce(v0.p2_v0_nickname__cg0, v0.p2_v0_nickname__cg1)) NOT LIKE 'Variant(%' OR \
             ((toTypeName(v0.p2_v0_nickname__cg0) LIKE 'Array(%'",
            "toTypeName(coalesce(v0.p2_v0_nickname__cg0, v0.p2_v0_nickname__cg1)), \
             'ClickGraph_property_has_different_types_on_different_labels_or_types')))",
        ],
    );
    // A property one label has is that label's column type: unguarded.
    has(
        "MATCH (n) RETURN n.name",
        &[r#"SELECT v0.p2_v0_name AS "n.name""#],
    );
}

#[test]
fn nodes_of_several_labels_are_equal_by_label_and_id() {
    // A post and a user with the same id are two nodes.
    has(
        "MATCH (a), (b) WHERE a = b RETURN count(*)",
        &["WHERE (v0.__cg_label = v1.__cg_label AND v0.__cg_id_0 = v1.__cg_id_0)"],
    );
    has(
        "MATCH (a:User), (b) WHERE a = b RETURN count(*)",
        &["WHERE ('User' = v1.__cg_label AND v0.user_id = v1.__cg_id_0)"],
    );
    // Counted by both, NULL (not counted) where an OPTIONAL MATCH left it so.
    has(
        "MATCH (n) RETURN count(DISTINCT n)",
        &["count(DISTINCT CASE WHEN v0.__cg_label IS NULL THEN NULL ELSE tuple(v0.__cg_label, v0.__cg_id_0) END)"],
    );
}

#[test]
fn a_relationship_holds_its_label_at_a_node_of_several_labels() {
    // Carried by a WITH, the node is its label and id: the relationship's
    // end is a User here.
    has(
        "MATCH (n) WITH n MATCH (n)-[:FOLLOWS]->(m) RETURN m.name",
        &[
            r#"with_w2 AS ( SELECT v0.__cg_label AS "v1____cg_label", v0.__cg_id_0 AS "v1____cg_id_0" FROM v0_labels AS v0 )"#,
            "FROM with_w2 AS w2 JOIN test_integration.user_follows_test AS v2 ON v2.follower_id = w2.v1____cg_id_0",
            "WHERE w2.v1____cg_label = 'User'",
        ],
    );
    // A written label is one of its labels.
    has(
        "MATCH (n) WITH n MATCH (n:User) RETURN count(*)",
        &["FROM with_w2 AS w2 WHERE w2.v1____cg_label = 'User'"],
    );
}

#[test]
fn a_node_of_several_labels_returned_whole_is_a_node_value() {
    // Its label differs by row: Bolt, the graph output and embedded read it
    // from the value, as for a node of a path.
    let (sql, shape) = shaped("MATCH (n) RETURN n", &social());
    assert!(
        sql.contains(
            "map('elementId', CAST(concat(v0.__cg_label, ':', toString(v0.__cg_id_0), '-'), \
             'Dynamic'), 'labels', CAST([v0.__cg_label], 'Dynamic'), 'properties'"
        ),
        "{sql}"
    );
    assert_eq!(
        kinds(&shape),
        vec![column("n", ResultKind::Graph(GraphType::Node))]
    );
    // DISTINCT by its identity (ClickHouse groups no `Dynamic`).
    let (sql, _) = shaped("MATCH (n) RETURN DISTINCT n", &social());
    assert!(
        sql.contains("LIMIT 1 BY v0.__cg_label, v0.__cg_id_0"),
        "{sql}"
    );
    // ... and by its properties, which an ORDER BY can read (review finding:
    // Code 215 without them).
    let (sql, _) = shaped("MATCH (n) RETURN DISTINCT n ORDER BY n.title", &social());
    let key = "v0.p2_v0_title";
    let (group, order) = sql.split_once(" ORDER BY ").unwrap();
    assert!(
        group
            .split(" GROUP BY ")
            .nth(1)
            .is_some_and(|g| g.contains(key))
            && order.starts_with(key),
        "{sql}"
    );
}

/// Labels with table options, and one with a composite id.
fn labels_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_labels
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      filter: "kind = 'x'"
      view_parameters: [tenant]
      property_mappings: { id: id, name: a_name }
    - label: B
      database: db
      table: b
      node_id: id
      use_final: true
      property_mappings: { id: id, name: b_name }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

#[test]
fn a_node_of_several_labels_reads_each_table_with_its_options() {
    let options = ReadOptions {
        view_parameter_values: Some(HashMap::from([("tenant".to_string(), "t1".to_string())])),
        ..ReadOptions::default()
    };
    let sql = squash(
        &translate_bound_plan("MATCH (n) RETURN n.name", &labels_schema(), &options)
            .unwrap()
            .sql,
    );
    for part in [
        r#"SELECT 'A' AS "__cg_label", e.id AS "__cg_id_0", e.a_name AS "p2_v0_name__cg0", NULL AS "p2_v0_name__cg1" FROM db.a(tenant = 't1') AS e WHERE ((e.kind = 'x'))"#,
        r#"SELECT 'B' AS "__cg_label", e.id AS "__cg_id_0", NULL AS "p2_v0_name__cg0", e.b_name AS "p2_v0_name__cg1" FROM db.b AS e FINAL"#,
    ] {
        assert!(sql.contains(part), "missing `{part}` in\n{sql}");
    }
}

#[test]
fn a_node_whose_labels_ids_differ_in_arity_is_not_lowered() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_arity
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      property_mappings: { id: id }
    - label: B
      database: db
      table: b
      node_id: [x, y]
      property_mappings: { x: x, y: y }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    match translate_bound_plan(
        "MATCH (n) RETURN count(*)",
        &schema,
        &ReadOptions::default(),
    ) {
        Err(e) if e.contains("different arities (S8)") => {}
        other => panic!("expected not lowered, got {:?}", other.map(|t| t.sql)),
    }
}

/// Relationship types of several definitions: `LIKES` to two labels (one
/// with an `edge_id`), `MENTIONS` both ways between two labels, with table
/// options.
fn rels_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_rels
graph_schema:
  nodes:
    - label: Person
      database: db
      table: people
      node_id: id
      property_mappings: { id: id, name: name }
      property_types: { id: integer, name: string }
    - label: Post
      database: db
      table: posts
      node_id: id
      property_mappings: { id: id, title: title }
      property_types: { id: integer, title: string }
    - label: Company
      database: db
      table: companies
      node_id: id
      property_mappings: { id: id, name: name }
      property_types: { id: integer, name: string }
  edges:
    - type: KNOWS
      database: db
      table: knows
      from_id: a
      to_id: b
      from_node: Person
      to_node: Person
      property_mappings: { since: since, w: w }
      property_types: { since: integer, w: integer }
    - type: LIKES
      database: db
      table: likes
      edge_id: eid
      from_id: pid
      to_id: post
      from_node: Person
      to_node: Post
      view_parameters: [tenant]
      property_mappings: { since: since }
      property_types: { since: integer }
    - type: LIKES
      database: db
      table: likes_co
      from_id: pid
      to_id: cid
      from_node: Person
      to_node: Company
      use_final: true
      property_mappings: { since: liked_on }
      property_types: { since: integer }
    - type: MENTIONS
      database: db
      table: pm
      from_id: post
      to_id: person
      from_node: Post
      to_node: Person
      filter: "visible = 1"
      property_mappings: {}
    - type: MENTIONS
      database: db
      table: mp
      from_id: person
      to_id: post
      from_node: Person
      to_node: Post
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn rels_sql(q: &str) -> String {
    let options = ReadOptions {
        view_parameter_values: Some(HashMap::from([("tenant".to_string(), "t1".to_string())])),
        ..ReadOptions::default()
    };
    squash(
        &translate_bound_plan(q, &rels_schema(), &options)
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .sql,
    )
}

fn rels_has(q: &str, parts: &[&str]) {
    let got = rels_sql(q);
    for p in parts {
        assert!(got.contains(p), "{q}\nmissing `{p}` in\n{got}");
    }
}

#[test]
fn a_relationship_of_several_types_is_one_relation_of_their_definitions() {
    // One arm per definition, each its table with its options; the identity
    // of the narrower definition is NULL-padded; the rows carry their type
    // and the labels and ids of the nodes they leave and enter.
    rels_has(
        "MATCH (p:Person)-[r:KNOWS|LIKES]->(x) RETURN type(r) AS t, x.id AS i",
        &[
            r#"SELECT 'KNOWS' AS "__cg_type", 'Person' AS "__cg_from_label", 'Person' AS "__cg_to_label", e.a AS "__cg_rid_0", e.b AS "__cg_rid_1", e.a AS "__cg_from_0", e.b AS "__cg_to_0", e.a AS "__cg_start_0", e.b AS "__cg_end_0", 'Person' AS "__cg_start_label", 'Person' AS "__cg_end_label", concat('KNOWS:Person:Person:', toString(tuple(e.a, e.b))) AS "__cg_key" FROM db.knows AS e"#,
            r#"SELECT 'LIKES' AS "__cg_type", 'Person' AS "__cg_from_label", 'Company' AS "__cg_to_label", e.pid AS "__cg_rid_0", e.cid AS "__cg_rid_1", e.pid AS "__cg_from_0", e.cid AS "__cg_to_0", e.pid AS "__cg_start_0", e.cid AS "__cg_end_0", 'Person' AS "__cg_start_label", 'Company' AS "__cg_end_label", concat('LIKES:Person:Company:', toString(tuple(e.pid, e.cid))) AS "__cg_key" FROM db.likes_co AS e FINAL"#,
            r#"SELECT 'LIKES' AS "__cg_type", 'Person' AS "__cg_from_label", 'Post' AS "__cg_to_label", e.eid AS "__cg_rid_0", NULL AS "__cg_rid_1", e.pid AS "__cg_from_0", e.post AS "__cg_to_0", e.pid AS "__cg_start_0", e.post AS "__cg_end_0", 'Person' AS "__cg_start_label", 'Post' AS "__cg_end_label", concat('LIKES:Person:Post:', toString(e.eid)) AS "__cg_key" FROM db.likes(tenant = 't1') AS e"#,
            r#"SELECT v1.__cg_type AS "t""#,
            // A node of several labels holds the label the row enters.
            "FROM db.people AS v0 JOIN v1_rels AS v1 ON v1.__cg_start_0 = v0.id JOIN v2_labels AS v2 ON v1.__cg_end_label = v2.__cg_label AND v1.__cg_end_0 = v2.__cg_id_0",
        ],
    );
}

#[test]
fn an_undirected_relationship_of_two_definitions_reads_each_its_way() {
    // `pm` as stored, `mp` reversed: every row leaves the post. A definition
    // between nodes of one label read both ways reads a self-loop once.
    rels_has(
        "MATCH (p:Post)-[r:MENTIONS]-(q:Person) RETURN count(*)",
        &[
            r#"e.post AS "__cg_start_0", e.person AS "__cg_end_0", 'Post' AS "__cg_start_label", 'Person' AS "__cg_end_label", concat('MENTIONS:Post:Person:', toString(tuple(e.post, e.person))) AS "__cg_key" FROM db.pm AS e WHERE ((e.visible = 1))"#,
            r#"e.post AS "__cg_start_0", e.person AS "__cg_end_0", 'Post' AS "__cg_start_label", 'Person' AS "__cg_end_label", concat('MENTIONS:Person:Post:', toString(tuple(e.person, e.post))) AS "__cg_key" FROM db.mp AS e"#,
        ],
    );
    let sql = rels_sql("MATCH (a:Person)-[r:KNOWS|MENTIONS]-(b) RETURN count(*)");
    assert!(
        sql.contains(r#"'Person' AS "__cg_end_label", concat('KNOWS:Person:Person:', toString(tuple(e.a, e.b))) AS "__cg_key" FROM db.knows AS e WHERE e.a <> e.b"#),
        "{sql}"
    );
    assert_eq!(sql.matches("WHERE e.a <> e.b").count(), 1, "{sql}");
}

#[test]
fn a_property_of_several_types_reads_each_definitions_mapping() {
    // Each definition's mapping; NULL where another type declares it; read
    // through the one-type guard where several definitions have a value.
    rels_has(
        "MATCH (p:Person)-[r:KNOWS|LIKES]->(x) RETURN r.since AS s, r.w AS w",
        &[
            // `since` of three definitions: a column each, the two
            // orientations of one sharing it.
            r#"e.since AS "p2_v1_since__cg0", NULL AS "p2_v1_since__cg1", NULL AS "p2_v1_since__cg2", e.w AS "p2_v1_w" FROM db.knows"#,
            r#"NULL AS "p2_v1_since__cg0", e.liked_on AS "p2_v1_since__cg1", NULL AS "p2_v1_since__cg2", NULL AS "p2_v1_w" FROM db.likes_co"#,
            "CAST(coalesce(v1.p2_v1_since__cg0, v1.p2_v1_since__cg1, v1.p2_v1_since__cg2), if(",
            r#"v1.p2_v1_w AS "w""#,
        ],
    );
}

#[test]
fn relationships_of_several_types_are_equal_by_definition_and_identity() {
    // Its definition, then its identity (NULL-safely: past a definition's
    // own arity it is NULL); and relationships of one MATCH differ.
    rels_has(
        "MATCH (a:Person)-[r:KNOWS|LIKES]->(b), (c:Person)-[s:LIKES]->(d:Post) WHERE r = s RETURN count(*)",
        &[
            "(v1.__cg_type <> 'LIKES' OR v1.__cg_from_label <> 'Person' OR v1.__cg_to_label <> 'Post' OR v1.__cg_rid_0 <> v4.eid)",
            "(v1.__cg_type = 'LIKES' AND v1.__cg_from_label = 'Person' AND v1.__cg_to_label = 'Post' AND (v1.__cg_rid_0 = v4.eid OR (v1.__cg_rid_0 IS NULL AND v4.eid IS NULL)))",
        ],
    );
    // Of no definition in common: never the same.
    let sql = rels_sql(
        "MATCH (a:Person)-[r:KNOWS|LIKES]->(b), (c:Post)-[s:MENTIONS]->(d) RETURN count(*)",
    );
    assert!(!sql.contains("<> 'MENTIONS'"), "{sql}");
}

#[test]
fn a_relationship_of_several_types_returned_whole_is_a_relationship_value() {
    let (sql, shape) = shaped(
        "MATCH (a:Person)-[r:KNOWS|LIKES]->(b) RETURN DISTINCT r",
        &rels_schema(),
    );
    for part in [
        // The edge id of a definition that declares one (#1334).
        r#"map('elementId', CAST(concat(v1.__cg_type, ':', CASE WHEN (v1.__cg_type = 'LIKES' AND v1.__cg_from_label = 'Person' AND v1.__cg_to_label = 'Post') THEN concat(concat(CASE WHEN v1.__cg_rid_0 IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(v1.__cg_rid_0), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':') ELSE '' END, toString(v1.__cg_from_0), '->', toString(v1.__cg_to_0), '-'), 'Dynamic')"#,
        "'startNodeElementId', CAST(concat(v1.__cg_from_label, ':', toString(v1.__cg_from_0), '-'), 'Dynamic')",
        "'type', CAST(v1.__cg_type, 'Dynamic')",
        // Limited by its definition, identity and properties.
        "LIMIT 1 BY v1.__cg_type, v1.__cg_from_label, v1.__cg_to_label, v1.__cg_rid_0, v1.__cg_rid_1,",
    ] {
        assert!(sql.contains(part), "missing `{part}` in\n{sql}");
    }
    assert_eq!(
        kinds(&shape),
        vec![column("r", ResultKind::Graph(GraphType::Relationship))]
    );
}

#[test]
fn a_carried_relationship_of_several_types_ties_its_stored_ends() {
    // Its stored ends' labels and ids: a node of one label holds the row's
    // label, one of several equals it.
    rels_has(
        "MATCH (a)-[r]->(b) WITH r MATCH (x:Person)-[r]->(y) RETURN count(*)",
        &[
            r#"v1.__cg_from_0 AS "v3____cg_from_0", v1.__cg_to_0 AS "v3____cg_to_0""#,
            "JOIN db.people AS v4 ON w4.v3____cg_from_0 = v4.id",
            "JOIN v5_labels AS v5 ON w4.v3____cg_to_label = v5.__cg_label AND w4.v3____cg_to_0 = v5.__cg_id_0",
            "WHERE w4.v3____cg_from_label = 'Person'",
        ],
    );
    // A written type is one of its types.
    rels_has(
        "MATCH (a)-[r]->(b) WITH r MATCH ()-[r:KNOWS|MENTIONS]->() RETURN count(*)",
        &["(w4.v3____cg_type = 'KNOWS' OR w4.v3____cg_type = 'MENTIONS')"],
    );
}

#[test]
fn a_relationship_bound_before_matched_undirected_is_read_both_ways() {
    // The rows so far, each in two orientations: the left end is the stored
    // `from` as stored, the `to` reversed; a self-loop is read once.
    has(
        "MATCH ()-[r:FOLLOWS]->() WITH r MATCH (a)-[r]-(b) RETURN count(*)",
        &[
            r#"v3_turns2 AS ( SELECT 0 AS "__cg_turn" UNION ALL SELECT 1 AS "__cg_turn" )"#,
            "FROM with_w1 AS w1 JOIN v3_turns2 AS v3_t2 ON 1 = 1",
            "JOIN test_integration.users_test AS v4 ON CASE WHEN v3_t2.__cg_turn = 1 THEN w1.v3__followed_id ELSE w1.v3__follower_id END = v4.user_id",
            "JOIN test_integration.users_test AS v5 ON CASE WHEN v3_t2.__cg_turn = 1 THEN w1.v3__follower_id ELSE w1.v3__followed_id END = v5.user_id",
            "WHERE (w1.v3__follower_id <> w1.v3__followed_id OR NOT v3_t2.__cg_turn = 1)",
        ],
    );
    // Ends joined before the orientation are tied in WHERE.
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) MATCH (b)-[r]-(a) RETURN count(*)",
        &[
            "JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id JOIN v1_turns1 AS v1_t1 ON 1 = 1",
            "CASE WHEN v1_t1.__cg_turn = 1 THEN v1.followed_id ELSE v1.follower_id END = v2.user_id",
        ],
    );
}
#[test]
fn a_relationship_read_both_ways_beside_a_path_joins_after_its_orientation() {
    // The path's relation goes first (`path_first`), and each tie follows
    // the relations it reads, inside a `CASE` too (review finding: the tie
    // preceded the orientation join, Code 47).
    let sql = rels_sql(
        "MATCH (a:Person)-[r:KNOWS|LIKES]->(b) WITH r MATCH (x)-[r]-(y)-[:KNOWS*1..2]-(z) RETURN count(*)",
    );
    let select = sql
        .rsplit_once(r#"SELECT count(*) AS "count(*)""#)
        .unwrap()
        .1;
    let turns = select
        .find("JOIN v3_turns5 AS v3_t5")
        .expect("the orientation join");
    let first_read = select.find("v3_t5.__cg_turn").expect("a tie through it");
    assert!(turns < first_read, "{select}");
}

/// #1360: union-walk end keys CAST edge parts to the node column type.
/// Day(Date) nodes; E1 ends DateTime, E2 ends Date (fed by discovery, as in
/// production). The BOTH_START/END key columns must wrap the DateTime side
/// in CAST(... AS Date); node-side keys stay bare.
#[test]
fn union_walk_casts_mixed_type_end_keys_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_mixed_keys
graph_schema:
  nodes:
    - label: Day
      database: db
      table: days
      node_id: d
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: E1
      database: db
      table: e1
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      auto_discover_columns: true
      property_mappings: {}
    - type: E2
      database: db
      table: e2
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "days",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new("d".to_string(), "Date".to_string()),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "nm".to_string(),
                "String".to_string(),
            ),
        ],
    );
    columns.insert(
        "db",
        "e1",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "d1".to_string(),
                "DateTime".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "d2".to_string(),
                "DateTime".to_string(),
            ),
        ],
    );
    columns.insert(
        "db",
        "e2",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "d1".to_string(),
                "Date".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "d2".to_string(),
                "Date".to_string(),
            ),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p = shortestPath((a:Day)-[:E1|E2*1..]->(b:Day)) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // #1360: a walk key is compared as TEXT, so both sides are cast to the
    // part's least common type. Day is Date; E1 ends are DateTime and E2 ends
    // are Date, so E1's ends widen to the common DateTime — on BOTH sides.
    //
    // The previous version cast only the edge, down to the node's Date. That
    // widened the Date to midnight and manufactured matches that `=` refuses:
    // `toDate('2020-01-01') = toDateTime('2020-01-01 12:00:00')` is 0, while
    // `toDate(toDateTime(...)) = toDate(...)` is 1.
    assert!(
        got.contains("CAST(e.d1 AS DateTime64(3))"),
        "the DateTime end widens to the common type:\n{got}"
    );
    assert!(
        got.contains("CAST(e.d2 AS DateTime64(3))"),
        "the DateTime end widens to the common type:\n{got}"
    );
    // The node side is cast too, which is what makes the two texts agree.
    assert!(
        got.contains("CAST(e.d AS DateTime64(3))"),
        "the node side casts to the same common type:\n{got}"
    );
    // Never down to the narrower type — that is the bug this fixes.
    assert!(
        !got.contains("CAST(e.d1 AS Date)") && !got.contains("CAST(e.d AS Date)"),
        "nothing is cast down to the node's narrower type:\n{got}"
    );

    // E2's ends are Date against a Date node: the two already agree, so no cast
    // is emitted at all (this retires the blanket `CAST(... AS String)` the
    // first version added to every discovered String/String key).
    let e2_only = lowered(
        "MATCH p = shortestPath((a:Day)-[:E2*1..]->(b:Day)) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    assert!(
        !e2_only.contains("CAST(e.d"),
        "Date against Date needs no cast:\n{e2_only}"
    );

    // #1360: Bool node against UInt8 ends. These now DO cast, to the enum's
    // canonical integer: `toString(Bool)` is 'true' and `toString(UInt8)` is
    // '1', so the two could never match before.
    let bool_config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_mixed_keys_bool
graph_schema:
  nodes:
    - label: Flag
      database: db
      table: flags
      node_id: b
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: BE1
      database: db
      table: be1
      from_id: u1
      to_id: u2
      from_node: Flag
      to_node: Flag
      auto_discover_columns: true
      property_mappings: {}
    - type: BE2
      database: db
      table: be2
      from_id: u1
      to_id: u2
      from_node: Flag
      to_node: Flag
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut bool_columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    bool_columns.insert(
        "db",
        "flags",
        vec![crate::graph_catalog::column_info::ColumnInfo::new(
            "b".to_string(),
            "Bool".to_string(),
        )],
    );
    for t in ["be1", "be2"] {
        bool_columns.insert(
            "db",
            t,
            vec![
                crate::graph_catalog::column_info::ColumnInfo::new(
                    "u1".to_string(),
                    "UInt8".to_string(),
                ),
                crate::graph_catalog::column_info::ColumnInfo::new(
                    "u2".to_string(),
                    "UInt8".to_string(),
                ),
            ],
        );
    }
    let bool_schema = bool_config
        .to_graph_schema_with_columns(&bool_columns)
        .unwrap();
    let bool_got = lowered(
        "MATCH p = shortestPath((a:Flag)-[:BE1|BE2*1..]->(b:Flag)) RETURN count(*)",
        &bool_schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    assert!(
        bool_got.contains("__cg_start_key"),
        "union keys are built for the two-type walk:\n{bool_got}"
    );
    // Bool/UInt8 now casts on both sides, to the enum's canonical integer.
    assert!(
        bool_got.contains("CAST(e.b AS Int64)"),
        "the Bool node casts to the common integer:\n{bool_got}"
    );
    assert!(
        bool_got.contains("CAST(e.u1 AS Int64)") && bool_got.contains("CAST(e.u2 AS Int64)"),
        "the UInt8 ends cast to the same common integer:\n{bool_got}"
    );
}

/// #1360 / S15i (S7b3b): a multi-definition shortest path keys its nodes by
/// the walk CTEs' identity texts, and `UnionWalk::search` spells no cast of
/// its own (`Search.casts` empty by design) because both CTEs arrive cast.
/// This pins that claim end to end: the nodes CTE's `KEY` and every rels
/// arm's `__cg_start_key` / `__cg_end_key` carry the fold, and the search
/// only reads those columns -- it builds no raw `toString(id)` key of its
/// own. Fixture: `Day` ids are `Date`, E1's ends are `DateTime`, E2's are
/// `Date`, over two edge tables; the fold across all arms widens every
/// part to `DateTime64(3)` on both sides.
#[test]
fn a_union_shortest_path_casts_mixed_type_keys_1360() {
    use crate::graph_catalog::column_info::{ColumnInfo, DiscoveredColumns};
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_union_shortest_keys
graph_schema:
  nodes:
    - label: Day
      database: db
      table: days
      node_id: d
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: E1
      database: db
      table: e1
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      auto_discover_columns: true
      property_mappings: {}
    - type: E2
      database: db
      table: e2
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let col = |n: &str, t: &str| ColumnInfo::new(n.to_string(), t.to_string());
    let mut columns = DiscoveredColumns::default();
    columns.insert("db", "days", vec![col("d", "Date"), col("nm", "String")]);
    columns.insert(
        "db",
        "e1",
        vec![col("d1", "DateTime"), col("d2", "DateTime")],
    );
    columns.insert("db", "e2", vec![col("d1", "Date"), col("d2", "Date")]);
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let q = "MATCH p = shortestPath((a:Day)-[:E1|E2*1..]->(b:Day)) RETURN count(*)";
    let options = crate::bound_plan::lower::LowerOptions::default();
    let got = lowered(q, &schema, &options);

    let seg = |from: &str, to: &str| {
        let a = got
            .find(from)
            .unwrap_or_else(|| panic!("{from} in:\n{got}"));
        let b = got[a..]
            .find(to)
            .map(|i| a + i)
            .unwrap_or_else(|| panic!("{to} after {from} in:\n{got}"));
        &got[a..b]
    };
    // The nodes CTE's key is folded.
    let nodes = seg("vlp_v1_nodes AS (", "v1_rels AS (");
    assert!(
        nodes.contains("toString(CAST(e.d AS DateTime64(3)))") && nodes.contains("\"__cg_key\""),
        "the node CTE key carries the fold:\n{nodes}"
    );
    // Every rels arm's end keys carry the same fold (two arms, two casts
    // per end column: `__cg_start_key` from `d1`, `__cg_end_key` from `d2`).
    let rels = seg("v1_rels AS (", "vlp_v1_bfs AS (");
    for end in ["e.d1", "e.d2"] {
        let cast = format!("toString(CAST({end} AS DateTime64(3)))");
        assert_eq!(
            rels.matches(&cast).count(),
            2,
            "both arms spell {cast}:\n{rels}"
        );
    }
    assert!(
        rels.contains("\"__cg_start_key\"") && rels.contains("\"__cg_end_key\""),
        "the rels CTE carries the end keys:\n{rels}"
    );
    // The search reads the CTEs' keys and builds no raw key of its own.
    let bfs = seg("vlp_v1_bfs AS (", "vlp_v1_path AS (");
    assert!(
        bfs.contains("vlp_v1_start.__cg_key AS node")
            && bfs.contains("vlp_v1_rel.__cg_start_key = vlp_v1_frontier.node")
            && bfs.contains("vlp_v1_end.__cg_key = vlp_v1_rel.__cg_end_key"),
        "the search joins the pre-cast CTE keys:\n{bfs}"
    );
    assert!(
        !bfs.contains("toString("),
        "the search spells no raw text key:\n{bfs}"
    );
    assert!(
        !got.contains("CAST(e.d1 AS Date)") && !got.contains("CAST(e.d AS Date)"),
        "nothing is cast down to Date:\n{got}"
    );

    // The carve-out's pin (S15i, spec-internal decision, not yet
    // maintainer-ratified): with no type knowledge on a part the text key
    // stands raw -- no cast can be invented without a type.
    let raw_config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_union_shortest_keys_raw
graph_schema:
  nodes:
    - label: Day
      database: db
      table: days
      node_id: d
      property_mappings: {d: d, nm: nm}
  edges:
    - type: E1
      database: db
      table: e1
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      property_mappings: {}
    - type: E2
      database: db
      table: e2
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      property_mappings: {}
"#,
    )
    .unwrap();
    let raw = lowered(q, &raw_config.to_graph_schema().unwrap(), &options);
    for key in [
        "toString(e.d)) AS \"__cg_key\"",
        "toString(e.d1)) AS \"__cg_start_key\"",
        "toString(e.d2)) AS \"__cg_end_key\"",
    ] {
        assert!(
            raw.contains(key),
            "schema-only key stays raw ({key}):\n{raw}"
        );
    }
    assert!(
        !raw.contains("CAST(e.d AS")
            && !raw.contains("CAST(e.d1 AS")
            && !raw.contains("CAST(e.d2 AS"),
        "no fold without types:\n{raw}"
    );
}

/// #1360: a Nullable key column must not be cast to a non-nullable type —
/// that is `Code: 349 Cannot convert NULL value to non-Nullable type`, the
/// regression the first version introduced.
#[test]
fn union_walk_casts_nullable_key_parts_to_nullable_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_nullable_keys
graph_schema:
  nodes:
    - label: Day
      database: db
      table: days
      node_id: d
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: E1
      database: db
      table: e1
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      auto_discover_columns: true
      property_mappings: {}
    - type: E2
      database: db
      table: e2
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "days",
        vec![crate::graph_catalog::column_info::ColumnInfo::new(
            "d".to_string(),
            "Date".to_string(),
        )],
    );
    // Two types, so the walk goes by keys: a single-type walk joins the
    // columns directly and ClickHouse's own type promotion already agrees
    // with `=`, so there is nothing to fix there.
    // A dangling edge: its end can be NULL.
    for t in ["e1", "e2"] {
        columns.insert(
            "db",
            t,
            vec![
                crate::graph_catalog::column_info::ColumnInfo::new(
                    "d1".to_string(),
                    "Nullable(DateTime)".to_string(),
                ),
                crate::graph_catalog::column_info::ColumnInfo::new(
                    "d2".to_string(),
                    "Nullable(DateTime)".to_string(),
                ),
            ],
        );
    }
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p = shortestPath((a:Day)-[:E1|E2*1..]->(b:Day)) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    assert!(
        got.contains("CAST(e.d1 AS Nullable(DateTime64(3)))"),
        "a Nullable end keeps the wrapper:\n{got}"
    );
    assert!(
        got.contains("CAST(e.d AS Nullable(DateTime64(3)))"),
        "both sides share the Nullable target:\n{got}"
    );
    assert!(
        !got.contains("CAST(e.d1 AS DateTime64(3))"),
        "never cast Nullable into non-Nullable (Code 349):\n{got}"
    );
}

/// #1360: a composite id is described per PART, not by one dtype. `[k String,
/// v Date]` against mixed edge parts must cast each part on its own terms.
#[test]
fn union_walk_casts_composite_id_parts_independently_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_composite_keys
graph_schema:
  nodes:
    - label: Pair
      database: db
      table: pairs
      node_id: [k, v]
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: CE1
      database: db
      table: ce1
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE2
      database: db
      table: ce2
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "pairs",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "k".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new("v".to_string(), "Date".to_string()),
        ],
    );
    // Two arms, so the walk goes by keys. Part 0 is String against String on
    // one end and FixedString against String on the other; part 1 is Date
    // against DateTime on one end and Date against Date on the other.
    columns.insert(
        "db",
        "ce1",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv".to_string(),
                "DateTime".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk2".to_string(),
                "FixedString(8)".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv2".to_string(),
                "Date".to_string(),
            ),
        ],
    );
    columns.insert(
        "db",
        "ce2",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv".to_string(),
                "Date".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk2".to_string(),
                "FixedString(8)".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv2".to_string(),
                "Date".to_string(),
            ),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p = shortestPath((a:Pair)-[:CE1|CE2*1..]->(b:Pair)) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // Part 0 folds to String because one end is a FixedString. The other ends are
    // already String, so their cast is a no-op -- but it is still emitted,
    // because the node key is one CTE used for both the start and the end
    // side, and every side has to spell it identically.
    assert!(
        got.contains("CAST(e.k AS String)")
            && got.contains("CAST(e.kk AS String)")
            && got.contains("CAST(e.kk2 AS String)"),
        "part 0 agrees on String everywhere:\n{got}"
    );
    // Part 1 is cast: the shared node key and BOTH arms' ends, because the
    // node CTE is shared and one arm widened it (Date against DateTime).
    assert!(
        got.contains("CAST(e.v AS DateTime64(3))"),
        "the node side casts to the folded target:\n{got}"
    );
    assert!(
        got.contains("CAST(e.vv AS DateTime64(3))"),
        "the DateTime end casts:\n{got}"
    );
    // ...including the Date against Date end of the other arm, which must
    // widen too or it could no longer join the widened node key.
    assert!(
        got.contains("CAST(e.vv2 AS DateTime64(3))"),
        "every arm agrees with the shared node key:\n{got}"
    );
    // Nothing is cast down to the narrower Date.
    assert!(
        !got.contains("CAST(e.vv AS Date)")
            && !got.contains("CAST(e.v AS Date)")
            && !got.contains("CAST(e.vv2 AS Date)"),
        "never narrow to the node's own type:\n{got}"
    );
    // And the shortestPath search ties its ends back to their own tables
    // (`v0`/`v2`), so *those* keys have to spell the same folded targets the
    // CTE does -- or the whole walk finds the path and the tie-back drops it.
    // E2E caught this on the union composite walk: the endpoints tied on the
    // raw tuple while every inside key was cast, and the count fell to 0.
    assert!(
        got.contains("CAST(v0.k AS String)") && got.contains("CAST(v0.v AS DateTime64(3))"),
        "the first tie-back spells the folded parts:\n{got}"
    );
    assert!(
        got.contains("CAST(v2.k AS String)") && got.contains("CAST(v2.v AS DateTime64(3))"),
        "the last tie-back spells the folded parts:\n{got}"
    );
}

/// #1360 item 6 (S8d2a): the single-definition composite shortestPath holds
/// the same rule the union walk does — every BFS key one type per part,
/// folded across the node and both of the edge's ends. Before, its keys were
/// raw texts built straight on the tables (`toString(tuple(start_node.k,
/// start_node.v))`), so a DateTime end compared '2020-01-01 00:00:00' against
/// a Date node's '2020-01-01' and the search matched nothing.
#[test]
fn single_definition_bfs_casts_composite_id_parts_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_composite_keys
graph_schema:
  nodes:
    - label: Pair
      database: db
      table: pairs
      node_id: [k, v]
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: CE
      database: db
      table: ce1
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "pairs",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "k".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new("v".to_string(), "Date".to_string()),
        ],
    );
    columns.insert(
        "db",
        "ce1",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv".to_string(),
                "DateTime".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk2".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv2".to_string(),
                "Date".to_string(),
            ),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p = shortestPath((a:Pair)-[:CE*1..]->(b:Pair)) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // Part 0 is String on both sides: no cast (the parts already agree).
    assert!(
        !got.contains("CAST(vlp_v1_start.k AS") && !got.contains("CAST(vlp_v1_rel.kk AS"),
        "an agreeing part is not cast:\n{got}"
    );
    // Part 1 folds the node's Date with the edge's DateTime and the other
    // end's Date to one target, and every key spells it -- the seed, the
    // relationship's both ends, and the reached join.
    assert!(
        got.contains("toString(tuple(vlp_v1_start.k, CAST(vlp_v1_start.v AS DateTime64(3))))"),
        "the seed spells the folded part:\n{got}"
    );
    assert!(
        got.contains(
            "JOIN db.ce1 AS vlp_v1_rel ON \
                      toString(tuple(vlp_v1_rel.kk, CAST(vlp_v1_rel.vv AS DateTime64(3)))) = vlp_v1_frontier.node"
        ),
        "the step joins the relationship's casted from key:\n{got}"
    );
    assert!(
        got.contains(
            "JOIN db.pairs AS vlp_v1_end ON \
             toString(tuple(vlp_v1_end.k, CAST(vlp_v1_end.v AS DateTime64(3)))) = \
             toString(tuple(vlp_v1_rel.kk2, CAST(vlp_v1_rel.vv2 AS DateTime64(3))))"
        ),
        "the reached join casts both its sides:\n{got}"
    );
    // Never narrowed to the node's own Date.
    assert!(
        !got.contains("CAST(vlp_v1_start.v AS Date)")
            && !got.contains("CAST(vlp_v1_rel.vv AS Date)"),
        "never narrow to the node's own type:\n{got}"
    );
}

/// #1360 item 6 (S8d2a), the tie-back: with a condition over the path, the
/// pick joins the ends to their tables as the search spells a node -- the
/// same folded targets the BFS's keys were pre-spelled with, read from the
/// search itself rather than a walk's variable record (which an endpoint of
/// a single-definition walk never had, so this formerly spelled the raw
/// tuple and dropped the found path).
#[test]
fn single_definition_composite_tie_spells_the_folded_parts_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_composite_keys
graph_schema:
  nodes:
    - label: Pair
      database: db
      table: pairs
      node_id: [k, v]
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: CE
      database: db
      table: ce1
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "pairs",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "k".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new("v".to_string(), "Date".to_string()),
        ],
    );
    columns.insert(
        "db",
        "ce1",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv".to_string(),
                "DateTime".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "kk2".to_string(),
                "String".to_string(),
            ),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "vv2".to_string(),
                "Date".to_string(),
            ),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p = shortestPath((a:Pair)-[:CE*1..]->(b:Pair)) \
         WHERE a <> b AND length(p) > 1 RETURN length(p) AS l",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // The ends tie as the search keys a node: per part, folded. (The join is
    // spelled the relation's way around: `v1` joins its ends by their keys.)
    assert!(
        got.contains(
            "JOIN vlp_v1_shortest AS v1 ON v1.start_id = \
             toString(tuple(v0.k, CAST(v0.v AS DateTime64(3))))"
        ),
        "the first tie-back spells the folded parts:\n{got}"
    );
    assert!(
        got.contains(
            "JOIN db.pairs AS v2 ON v1.end_id = \
             toString(tuple(v2.k, CAST(v2.v AS DateTime64(3))))"
        ),
        "the last tie-back spells the folded parts:\n{got}"
    );
    // Never the raw tuple, which the searched keys could never match.
    assert!(
        !got.contains("= toString(tuple(v0.k, v0.v))")
            && !got.contains("= toString(tuple(v2.k, v2.v))"),
        "the tie-back never spells the raw tuple:\n{got}"
    );
}

/// The fold is recorded per walk at its start (`build_union_path`), from its
/// own arms, and dropped when it returns — so a walk spells its seed with its
/// own fold, and a later walk over the same label never reads an earlier
/// walk's. Nothing pinned the seed spell; this does, with two walks (each a
/// union of two types) over the same label whose folds disagree on both
/// parts: the first's part 1 widens to `DateTime64(3)` (part 0 needs none),
/// the second's part 0 to `String` (part 1 needs none).
///
/// The walks share the `e` row alias, so an assertion binds to its walk by
/// reading that walk's own segment of the flattened query.
#[test]
fn two_walks_sharing_a_label_spell_their_own_folds_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_composite_keys
graph_schema:
  nodes:
    - label: Pair
      database: db
      table: pairs
      node_id: [k, v]
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: CE1
      database: db
      table: ce1
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE2
      database: db
      table: ce2
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE4
      database: db
      table: ce4
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE5
      database: db
      table: ce5
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    let col = |name: &str, ty: &str| {
        crate::graph_catalog::column_info::ColumnInfo::new(name.to_string(), ty.to_string())
    };
    columns.insert("db", "pairs", vec![col("k", "String"), col("v", "Date")]);
    // Walk one (CE1|CE2): part 1 folds Date/DateTime to DateTime64(3); part 0
    // is String everywhere.
    columns.insert(
        "db",
        "ce1",
        vec![
            col("kk", "String"),
            col("vv", "DateTime"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    columns.insert(
        "db",
        "ce2",
        vec![
            col("kk", "String"),
            col("vv", "Date"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    // Walk two (CE4|CE5): part 0 folds to String through the FixedString ends;
    // part 1 is Date everywhere.
    columns.insert(
        "db",
        "ce4",
        vec![
            col("kk", "FixedString(8)"),
            col("vv", "Date"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    columns.insert(
        "db",
        "ce5",
        vec![
            col("kk", "String"),
            col("vv", "Date"),
            col("kk2", "FixedString(8)"),
            col("vv2", "Date"),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p1=(a:Pair)-[:CE1|CE2*1..2]->(b:Pair) WITH count(p1) AS c1 \
         MATCH p2=(d:Pair)-[:CE4|CE5*1..2]->(e:Pair) RETURN count(p2)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // Each walk's own fold, read from its own segment: the first walk runs
    // until the second's node CTE, and the second from there on (they share
    // the `e` row alias, so a fragment alone cannot tell them apart).
    let walk1 = match got.find("vlp_v6_nodes") {
        Some(to) => &got[..to],
        None => panic!("the second walk is not in\n{got}"),
    };
    let walk2 = match got.find("vlp_v6_nodes AS (") {
        Some(at) => &got[at..],
        None => panic!("the second walk's CTE is not in\n{got}"),
    };
    assert!(
        walk1.contains("CAST(e.v AS DateTime64(3))") && !walk1.contains("CAST(e.k AS String)"),
        "the first walk folds its part 1 only:\n{got}"
    );
    assert!(
        walk2.contains("CAST(e.k AS String)") && !walk2.contains("CAST(e.v AS"),
        "the second walk folds its part 0 only:\n{got}"
    );
}

/// #1360, review round 3, blocker 1: a filtered or bound END of a by-keys
/// union walk spells its seed rows before `walk_nodes` can record the fold —
/// so the seed (`walk_key`) read the fold from a label map no walk had
/// written yet and spelled the RAW tuple, which its own casted node CTE can
/// never match (the issue's own filtered query returned no rows, and queries
/// main gets right lost them). The fold is now recorded from the walk's own
/// arms before the first restriction is spelled; this pins the seed's key as
/// folded, and the walked CTE's key it must equal.
///
/// Same schema as the walks above: part 0 is String everywhere (never cast),
/// part 1 folds Date/DateTime to `DateTime64(3)`.
#[test]
fn a_filtered_seed_spells_the_folds_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_composite_keys
graph_schema:
  nodes:
    - label: Pair
      database: db
      table: pairs
      node_id: [k, v]
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: CE1
      database: db
      table: ce1
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE2
      database: db
      table: ce2
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    let col = |name: &str, ty: &str| {
        crate::graph_catalog::column_info::ColumnInfo::new(name.to_string(), ty.to_string())
    };
    columns.insert("db", "pairs", vec![col("k", "String"), col("v", "Date")]);
    columns.insert(
        "db",
        "ce1",
        vec![
            col("kk", "String"),
            col("vv", "DateTime"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    columns.insert(
        "db",
        "ce2",
        vec![
            col("kk", "String"),
            col("vv", "Date"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH (a:Pair {k: 'a'})-[:CE1|CE2*1..2]->(b:Pair) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // The seed's rows are THIS walk's fold: the key restricted to the node's
    // own table spells part 1 as the fold does.
    assert!(
        got.contains(
            "concat('Pair', ':', \
             toString(tuple(v0.k, CAST(v0.v AS DateTime64(3)))))"
        ),
        "the filtered seed spells the folded key:\n{got}"
    );
    // ...never the raw tuple, which the walked key (cast) can surely differ
    // from -- the fold must exist BEFORE the seed, or nothing joins.
    assert!(
        !got.contains("toString(tuple(v0.k, v0.v))"),
        "the seed never spells the raw tuple:\n{got}"
    );
    assert!(
        got.contains(
            "(SELECT DISTINCT 'Pair' AS \"label\", concat('Pair', ':', toString(tuple(v0.k, \
             CAST(v0.v AS DateTime64(3))))) AS \"id\" FROM db.pairs AS v0 WHERE v0.k = 'a')"
        ),
        "the seed's rows are the node's own table narrowed by its conjuncts:\n{got}"
    );
}

/// #1360, review round 3, blocker 1, the two-walk shape: the folds are keyed
/// by LABEL only so a later walk over the same label used to READ the first
/// walk's fold while spelling its own seed — right here, `{k: 'd'}`'s seed
/// for a walk whose own fold casts part 0 to String would borrow part 1's
/// `DateTime64(3)` from the walk before it, and restrict rows its own node
/// CTE spells raw. Each walk records its folds under its own arms and drops
/// them when it returns, so the second walk spells only its own.
///
/// Same schema as the test above, plus the CE4|CE5 arms of the two-walks
/// test: part 0 folds to String through the FixedString ends, part 1 is Date
/// everywhere (needs no cast).
#[test]
fn a_later_walks_filtered_seed_spells_its_own_fold_1360() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_composite_keys
graph_schema:
  nodes:
    - label: Pair
      database: db
      table: pairs
      node_id: [k, v]
      auto_discover_columns: true
      property_mappings: {}
  edges:
    - type: CE1
      database: db
      table: ce1
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE2
      database: db
      table: ce2
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE4
      database: db
      table: ce4
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
    - type: CE5
      database: db
      table: ce5
      from_id: [kk, vv]
      to_id: [kk2, vv2]
      from_node: Pair
      to_node: Pair
      auto_discover_columns: true
      property_mappings: {}
"#,
    )
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    let col = |name: &str, ty: &str| {
        crate::graph_catalog::column_info::ColumnInfo::new(name.to_string(), ty.to_string())
    };
    columns.insert("db", "pairs", vec![col("k", "String"), col("v", "Date")]);
    columns.insert(
        "db",
        "ce1",
        vec![
            col("kk", "String"),
            col("vv", "DateTime"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    columns.insert(
        "db",
        "ce2",
        vec![
            col("kk", "String"),
            col("vv", "Date"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    columns.insert(
        "db",
        "ce4",
        vec![
            col("kk", "FixedString(8)"),
            col("vv", "Date"),
            col("kk2", "String"),
            col("vv2", "Date"),
        ],
    );
    columns.insert(
        "db",
        "ce5",
        vec![
            col("kk", "String"),
            col("vv", "Date"),
            col("kk2", "FixedString(8)"),
            col("vv2", "Date"),
        ],
    );
    let schema = config.to_graph_schema_with_columns(&columns).unwrap();
    let got = lowered(
        "MATCH p1=(a:Pair)-[:CE1|CE2*1..2]->(b:Pair) WITH count(p1) AS c1 \
         MATCH p2=(d:Pair {k: 'd'})-[:CE4|CE5*1..2]->(e:Pair) RETURN count(p2)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    // The FIRST walk's node CTE widens part 1 (Date against DateTime)...
    assert!(
        got.contains("CAST(e.v AS DateTime64(3))"),
        "the first walk folds its part 1:\n{got}"
    );
    // ...yet the SECOND walk's filtered seed spells its OWN fold: part 0
    // cast to String (its arms' FixedString ends widened it), part 1 raw --
    // never the first walk's fold (a DateTime64 part 1), which it used to
    // read from a label still holding it, and whose widened key its own
    // node CTE spells raw. Pinned row for row:
    assert!(
        got.contains(
            "(SELECT DISTINCT 'Pair' AS \"label\", concat('Pair', ':', \
             toString(tuple(CAST(v5.k AS String), v5.v))) AS \"id\" FROM db.pairs AS v5 \
             WHERE v5.k = 'd')"
        ),
        "the second walk's seed spells its own fold only:\n{got}"
    );
    // The borrow: while spelling its seed, the second walk's PART 1 must
    // read raw. If the first walk's fold were still readable it would spell
    // `CAST(<alias>.v AS DateTime64(3))` in the seed's row select.
    let walk2 = match got.find("vlp_v6_nodes") {
        Some(at) => &got[at..],
        None => panic!("the second walk is not in\n{got}"),
    };
    assert!(
        !walk2.contains("AS DateTime64(3)"),
        "the second walk spells no DateTime64 fold at all:\n{walk2}"
    );
    assert!(
        got.contains("concat('Pair', ':', toString(tuple(CAST(e.k AS String), e.v)))"),
        "the second walk spells its own folded key:\n{got}"
    );
}

/// S7b3: a variable-length relationship of several types walks their union
/// from the restricted end, its nodes keyed by label and id. The first
/// node is restricted by its own conjuncts (a node of several labels too),
/// the relationship's property map holds inside the walk, and its nodes and
/// relationships are values when the path is.
#[test]
fn a_variable_length_relationship_of_several_types_walks_their_union() {
    let got = rels_sql(
        "MATCH p = (a:Person)-[:KNOWS|LIKES*1..3 {since: 2015}]->(b) WHERE a.id = 1 RETURN p",
    );
    for part in [
        // The first node: its label, and its own conjuncts' rows.
        "WHERE (start_node.__cg_label = 'Person') AND ((start_node.__cg_label, \
         start_node.__cg_id_0) IN (SELECT DISTINCT 'Person' AS \"label\", v0.id AS \"id\" \
         FROM db.people AS v0 WHERE v0.id = 1))",
        // Each definition's own spelling of the property map's property.
        "CAST(coalesce(rel.p2_v1_since__cg0, rel.p2_v1_since__cg1, rel.p2_v1_since__cg2)",
        "e.liked_on AS \"p2_v1_since__cg1\"",
        // Values: each node's and relationship's own.
        "[start_node.__cg_value] AS path_node_values",
        "arrayConcat(vp.path_rel_values, [rel.__cg_value]) AS path_rel_values",
        "FROM db.likes_co AS e FINAL",
        "FROM db.likes(tenant = 't1') AS e",
        "arraySlice(v1.path_node_values, 2)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // A first node of several labels: by label and id (each label the walk
    // visits is one of its: no condition on the label).
    let got = rels_sql(
        "MATCH (a:Person|Post)-[:KNOWS|MENTIONS*1..2]->(b) WHERE a.title = 'x' \
         RETURN count(*)",
    );
    for part in [
        "WHERE ((start_node.__cg_label, start_node.__cg_id_0) IN (SELECT DISTINCT \
         v0.__cg_label AS \"label\", v0.__cg_id_0 AS \"id\" FROM v0_labels AS v0",
        "v1.start_label = v0.__cg_label",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // Walked from the right end, its lists are reversed.
    let got = rels_sql("MATCH p = (a)-[:KNOWS|MENTIONS*1..2]->(b:Person) WHERE b.id = 1 RETURN p");
    for part in [
        // From a person, against the direction: each definition reversed.
        "e.b AS \"__cg_start_0\", e.a AS \"__cg_end_0\"",
        "(start_node.__cg_label, start_node.__cg_id_0) IN (SELECT DISTINCT 'Person' AS \"label\", \
         v2.id AS \"id\" FROM db.people AS v2 WHERE v2.id = 1)",
        "arrayReverse(v1.path_rel_values)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

/// S7b3: relationships of one MATCH are distinct (§4.6.3) by their
/// identities as texts when one is a walk of several definitions; every
/// scan spells a relationship as its definition and identity, so a path's
/// identity is one however its variable-length parts split it.
#[test]
fn a_walk_of_several_types_is_unique_and_spelled_by_definition() {
    for (q, part) in [
        (
            "MATCH (a:Person)-[:KNOWS|LIKES*1..2]->(b)<-[r:KNOWS]-(c) RETURN count(*)",
            "NOT has(v1.path_edges, concat('KNOWS:Person:Person:', toString(tuple(v3.a, v3.b))))",
        ),
        (
            "MATCH (a:Person)-[:KNOWS|LIKES*1..2]->(b)<-[r:KNOWS|LIKES]-(c) RETURN count(*)",
            "NOT has(v1.path_edges, v3.__cg_key)",
        ),
        (
            "MATCH (a:Person)-[:KNOWS|LIKES*1..2]->(b)<-[:KNOWS*1..2]-(c:Person) RETURN count(*)",
            "NOT hasAny(v1.path_edges, arrayMap(__x -> concat('KNOWS:Person:Person:', \
             toString(__x)), v3.path_edges))",
        ),
        (
            "MATCH (a:Person)-[:KNOWS|LIKES*1..2]->(b)<-[*1..2]-(c) RETURN count(*)",
            "NOT hasAny(v1.path_edges, v3.path_edges)",
        ),
    ] {
        let got = rels_sql(q);
        assert!(got.contains(part), "{q}\nmissing `{part}` in\n{got}");
    }
    // No definition in common: nothing to compare.
    let got = rels_sql("MATCH (a:Person)-[:LIKES*1..2]->(b)<-[r:MENTIONS]-(c) RETURN count(*)");
    assert!(!got.contains("NOT has(v1."), "{got}");
    // A path's identity: a union's relationship by its own key column, a
    // single table's and a walk's by type, end labels and identity.
    let got = rels_sql(
        "MATCH p = (a:Person)-[:KNOWS*0..1]->(m)-[r:KNOWS|LIKES]->(n)-[:KNOWS|MENTIONS*0..1]->(b) \
         WITH DISTINCT p RETURN count(*)",
    );
    for part in [
        "arrayMap(__x -> concat('KNOWS:Person:Person:', toString(__x)), v1.path_edges)",
        "[v3.__cg_key]",
        "v5.path_edges",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

/// S7b3: a walk of several types carried through a WITH keeps the labels of
/// its ends.
#[test]
fn a_carried_walk_of_several_types_keeps_its_end_labels() {
    rels_has(
        "MATCH p = (a:Person)-[:KNOWS|LIKES*1..2]->(b) WITH p, b RETURN p, labels(b) AS l",
        &["AS \"v1__start_label\"", "AS \"v1__end_label\""],
    );
}

/// S7b3a review: a walk prunes definitions by the labels the schema gives
/// their ends; a polymorphic edge's rows carry their own (`$any`). S8c: the
/// lowering reads it as a definition per end label, its rows those its label
/// column names, closed to `from_label_values`; a walk of them is the walk of
/// those definitions.
#[test]
fn a_walk_over_a_polymorphic_edge_walks_its_definitions() {
    let schema = poly_schema();
    let got = translate_bound_plan(
        "MATCH (u:User)-[:MEMBER_OF*1..5]->(g:Group) RETURN g.name",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    for part in [
        "'User' AS \"__cg_start_label\"",
        "'Group' AS \"__cg_start_label\"",
        "FROM db.memberships AS e\nWHERE ((e.\"member_type\" = 'User'))",
        "FROM db.memberships AS e\nWHERE ((e.\"member_type\" = 'Group'))",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // Closed to its label values: no other label's rows.
    assert!(!got.contains("'Doc' AS \"__cg_start_label\""), "{got}");
}

/// S8c: the schema the polymorphic tests read: a closed polymorphic end
/// (`MEMBER_OF`), a polymorphic table of several types and both ends
/// open (`interactions`), and two labels sharing a table by a label column.
fn poly_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: poly
graph_schema:
  nodes:
    - { label: User, database: db, table: users, node_id: id, property_mappings: { id: id, name: name }, property_types: { id: integer, name: string } }
    - { label: Group, database: db, table: groups, node_id: id, property_mappings: { id: id, name: name }, property_types: { id: integer, name: string } }
    - { label: Doc, database: db, table: objects, node_id: id, label_column: kind, label_value: doc, property_mappings: { id: id, title: title }, property_types: { id: integer, title: string } }
    - { label: Dir, database: db, table: objects, node_id: id, label_column: kind, label_value: dir, property_mappings: { id: id, title: title }, property_types: { id: integer, title: string } }
  edges:
    - polymorphic: true
      database: db
      table: memberships
      from_id: member_id
      to_id: group_id
      from_label_column: member_type
      from_label_values: [User, Group]
      to_node: Group
      type_values: [MEMBER_OF]
      property_mappings: {}
    - polymorphic: true
      database: db
      table: interactions
      from_id: from_id
      to_id: to_id
      type_column: kind
      from_label_column: from_type
      to_label_column: to_type
      type_values: [OWNS, VIEWED]
      property_mappings: { at: ts }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// S8c: a relationship of a polymorphic table is the rows its type and end
/// label columns name.
#[test]
fn a_polymorphic_relationship_is_its_discriminated_rows() {
    let schema = poly_schema();
    let got = translate_bound_plan(
        "MATCH (u:User)-[r:VIEWED]->(d:Doc) RETURN u.name, d.title, r.at",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    for part in [
        "FROM db.users AS v0",
        "JOIN db.interactions AS v1",
        "(((v1.\"kind\" = 'VIEWED') AND (v1.\"from_type\" = 'User')) AND (v1.\"to_type\" = 'Doc'))",
        "JOIN db.objects AS v2",
        "v2.\"kind\" = 'doc'",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

/// S8c: an end of a polymorphic relationship whose label is not written is
/// each label the schema allows there: every label for an open end, the
/// label values for a closed one.
#[test]
fn a_polymorphic_end_is_each_label_it_allows() {
    let schema = poly_schema();
    let got = translate_bound_plan(
        "MATCH (m)-[:MEMBER_OF]->(g:Group) RETURN count(*)",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    for label in ["User", "Group"] {
        assert!(
            got.contains(&format!("\"member_type\" = '{label}'")),
            "{label}: {got}"
        );
    }
    for label in ["Doc", "Dir"] {
        assert!(!got.contains(&format!("'{label}'")), "{label}: {got}");
    }
    let got = translate_bound_plan(
        "MATCH (u:User)-[:OWNS]->(x) RETURN count(*)",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    for label in ["User", "Group", "Doc", "Dir"] {
        assert!(
            got.contains(&format!("\"to_type\" = '{label}'")),
            "{label}: {got}"
        );
    }
}

/// S8c: a type both a table of its own and a polymorphic table's between
/// the same labels is two definitions the catalog holds one of: that pair is
/// not lowered (it read the table's rows only); the polymorphic table's other
/// pairs are.
#[test]
fn a_polymorphic_pair_another_definition_joins_is_not_lowered() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: both
graph_schema:
  nodes:
    - { label: User, database: db, table: users, node_id: id, property_mappings: { id: id } }
    - { label: Post, database: db, table: posts, node_id: id, property_mappings: { id: id } }
  edges:
    - { type: LIKES, database: db, table: likes, from_node: User, to_node: User, from_id: a, to_id: b, property_mappings: {} }
    - polymorphic: true
      database: db
      table: interactions
      from_id: from_id
      to_id: to_id
      type_column: kind
      from_label_column: from_type
      to_label_column: to_type
      type_values: [LIKES]
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let err = translate_bound_plan(
        "MATCH (a:User)-[:LIKES]->(b:User) RETURN count(*)",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(err.contains("not the standard layout (S8)"), "{err}");
    let got = translate_bound_plan(
        "MATCH (a:User)-[:LIKES]->(b:Post) RETURN count(*)",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    assert!(got.contains("\"to_type\" = 'Post'"), "{got}");
}

/// S8c review: an FK edge's rows are its owner's rows. On a table labels
/// share, they are the owner's label's rows (another label's row of the same
/// id is no reference); of two labels on the table, the owner is the end
/// whose columns hold its id.
#[test]
fn an_fk_edge_on_a_shared_table_reads_its_owners_rows() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: shared_fk
graph_schema:
  nodes:
    - { label: A, database: db, table: ent, node_id: id, label_column: kind, label_value: A, property_mappings: { id: id } }
    - { label: B, database: db, table: ent, node_id: id, label_column: kind, label_value: B, property_mappings: { id: id } }
  edges:
    - { type: IN_A, database: db, table: ent, from_node: B, to_node: A, from_id: id, to_id: parent, property_mappings: {} }
    - { type: HOLDS, database: db, table: ent, from_node: A, to_node: B, from_id: parent, to_id: id, property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for (q, edge) in [
        ("MATCH (b:B)-[:IN_A]->(a:A) RETURN count(*)", "v1"),
        ("MATCH (a:A)-[:HOLDS]->(b:B) RETURN count(*)", "v1"),
    ] {
        let got = translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql;
        let owner = format!("{edge}.\"kind\" = 'B'");
        let other = format!("{edge}.\"kind\" = 'A'");
        assert!(got.contains(&owner), "{q}: {got}");
        assert!(!got.contains(&other), "{q}: {got}");
    }
}

/// S8c: labels sharing a table are its rows of their label value; a
/// discriminator the filter grammar cannot hold leaves its table to legacy.
#[test]
fn labels_sharing_a_table_are_its_rows_of_their_value() {
    let schema = poly_schema();
    let got = translate_bound_plan(
        "MATCH (n) WHERE n.title = 'a' RETURN labels(n), n.id",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    for part in ["(e.\"kind\" = 'doc')", "(e.\"kind\" = 'dir')"] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    let quoted = GraphSchemaConfig::from_yaml_str(
        r#"
name: quoted
graph_schema:
  nodes:
    - { label: Doc, database: db, table: objects, node_id: id, label_column: kind, label_value: "it's", property_mappings: { id: id } }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let err = translate_bound_plan(
        "MATCH (d:Doc) RETURN d.id",
        &quoted,
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(err.contains("not the standard layout (S8)"), "{err}");
}

#[test]
fn a_walk_of_an_unknown_type_from_zero_is_the_path_of_none() {
    // The binder drops the type the schema doesn't have: only the path of no
    // relationship can match, and it has no type to check.
    for q in [
        "MATCH (a:Person)-[:NOPE*0..2]->(b) RETURN count(*)",
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:NOPE*0..1]->(b) RETURN a.id, b.id",
    ] {
        let got = rels_sql(q);
        assert!(got.contains("_trails"), "not walked: {q}\n{got}");
        assert!(!got.contains("WHERE false"), "matches nothing: {q}\n{got}");
    }
    // From one hop it matches nothing.
    let got = rels_sql("MATCH (a:Person)-[:NOPE*1..2]->(b) RETURN count(*)");
    assert!(!got.contains("_trails"), "walked: {got}");
}

#[test]
fn a_shortest_path_over_several_types_searches_their_union() {
    // Nodes by their identities as texts, through every definition.
    let got = rels_sql(
        "MATCH p = shortestPath((a:Person)-[:KNOWS|LIKES*]->(b)) WHERE a.id = 1 RETURN length(p)",
    );
    for part in [
        "concat('Person', ':', toString(e.pid)) AS \"__cg_start_key\", \
         concat('Company', ':', toString(e.cid)) AS \"__cg_end_key\" FROM db.likes_co AS e FINAL",
        "SELECT DISTINCT vlp_v1_start.__cg_key AS start_id, vlp_v1_start.__cg_key AS node",
        "JOIN v1_rels AS vlp_v1_rel ON vlp_v1_rel.__cg_start_key = vlp_v1_frontier.node \
         JOIN vlp_v1_nodes AS vlp_v1_end ON vlp_v1_end.__cg_key = vlp_v1_rel.__cg_end_key",
        // The pairs' ends: the nodes of those identities.
        "vlp_v1_ends AS ( SELECT vlp_v1_start.__cg_label AS start_label, \
         vlp_v1_start.__cg_id_0 AS start_id, vlp_v1_end.__cg_label AS end_label, \
         vlp_v1_end.__cg_id_0 AS end_id, p.hop_count AS hop_count FROM vlp_v1_path AS p \
         JOIN vlp_v1_nodes AS vlp_v1_start ON vlp_v1_start.__cg_key = p.start_id \
         JOIN vlp_v1_nodes AS vlp_v1_end ON vlp_v1_end.__cg_key = p.end_id )",
        "FROM vlp_v1_ends AS v1",
        "v1.end_label = v2.__cg_label AND v1.end_id = v2.__cg_id_0",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // Every node the walk visits can be its last: nothing to reach first.
    assert!(!got.contains("countIf"), "{got}");
    // A restricted last node bounds the search; every path is walked back.
    let got = rels_sql(
        "MATCH p = allShortestPaths((a:Person)-[:KNOWS|MENTIONS*]-(b:Post {id: 2})) \
         WHERE a.id = 1 RETURN p",
    );
    for part in [
        "HAVING countIf(node IN (SELECT vlp_v1_end.__cg_key FROM vlp_v1_nodes AS vlp_v1_end \
         WHERE (vlp_v1_end.__cg_label = 'Post') AND ((vlp_v1_end.__cg_label, vlp_v1_end.__cg_id_0) \
         IN (SELECT DISTINCT 'Post' AS \"label\", v2.id AS \"id\" FROM db.posts AS v2 \
         WHERE v2.id = 2))))",
        "groupUniqArray(vlp_v1_frontier.node) AS parents",
        "arrayConcat([vlp_v1_rel.__cg_key], w.path_edges) AS path_edges",
        "arrayConcat([vlp_v1_end.__cg_value], w.path_node_values) AS path_node_values",
        "JOIN vlp_v1_nodes AS vlp_v1_start ON vlp_v1_start.__cg_key = w.start_id",
        "p.path_nodes AS path_nodes, p.path_edges AS path_edges",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // Conditions: the trails of the pairs whose distance fails them, keyed
    // as the search is; an end they read joined by its identity as a text.
    let got = rels_sql(
        "MATCH p = shortestPath((a:Person)-[:KNOWS|LIKES*]->(b:Company)) \
         WHERE length(p) > 1 AND length(p) < b.id RETURN p",
    );
    for part in [
        "JOIN db.companies AS v2 ON concat('Company', ':', toString(v2.id)) = v1.end_id",
        "start_node.__cg_key AS start_key, start_node.__cg_key AS end_key",
        "vp.start_key AS start_key, end_node.__cg_key AS end_key",
        "SELECT start_key AS start_id, end_key AS end_id, hop_count",
        "start_node.__cg_key IN (SELECT start_id FROM (SELECT v1.start_id AS start_id",
        "vlp_v1_shortest",
        "FROM vlp_v1_shortest AS p",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // An end of several labels: its union, by label and id.
    let got = rels_sql(
        "MATCH p = shortestPath((a:Person)-[:KNOWS|LIKES*]->(b:Post|Company)) \
         WHERE length(p) < size(b.title) RETURN length(p)",
    );
    let part = "JOIN v2_labels AS v2 ON concat(v2.__cg_label, ':', toString(v2.__cg_id_0)) \
                = v1.end_id";
    assert!(got.contains(part), "missing `{part}` in\n{got}");
    // OPTIONAL, a condition reads the path for NULL by a column its search's
    // relations have.
    let got = rels_sql(
        "MATCH (a:Person) OPTIONAL MATCH p = shortestPath((a)-[:KNOWS|LIKES*]->(b:Company)) \
         WHERE length(p) > 1 RETURN a.id, length(p)",
    );
    let part = "FROM vlp_v1_near AS v1 JOIN db.companies AS v2 ON concat('Company', ':', \
                toString(v2.id)) = v1.end_id WHERE NOT coalesce((CASE WHEN (v2.id IS NULL OR \
                v1.start_id IS NULL)";
    assert!(got.contains(part), "missing `{part}` in\n{got}");
}

#[test]
fn a_shortest_path_condition_reads_an_end_as_its_label_has_it() {
    // An end a condition reads is joined as its rows are: through its
    // `filter:` and FINAL, one row per node (review of S7b3b: the raw table
    // joined a stale version once more).
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_filtered_end
graph_schema:
  nodes:
    - { label: A, database: db, table: a, node_id: id, filter: "cur = 1", use_final: true,
        property_mappings: { id: id, name: name }, property_types: { id: integer, name: string } }
    - { label: B, database: db, table: b, node_id: id, property_mappings: { id: id }, property_types: { id: integer } }
  edges:
    - { type: R, database: db, table: r, from_id: s, to_id: d, from_node: A, to_node: B,
        property_mappings: {} }
    - { type: S, database: db, table: s, from_id: s, to_id: d, from_node: B, to_node: A,
        property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH p = shortestPath((a:A)-[:R|S*]->(b:B)) WHERE length(p) > 2 OR a.name = 'x' \
             RETURN a.id, b.id, length(p)",
            &schema,
            &ReadOptions::default(),
        )
        .map(|t| t.sql)
        .unwrap_or_else(|e| e),
    );
    // `*` reads ALIAS / MATERIALIZED columns too (S11k review).
    let part = "JOIN (SELECT * FROM db.a AS e FINAL WHERE ((e.cur = 1)) SETTINGS \
                asterisk_include_alias_columns = 1, asterisk_include_materialized_columns = 1) \
                AS v0 ON concat('A', ':', toString(v0.id)) = v1.start_id";
    assert!(got.contains(part), "missing `{part}` in\n{got}");
}

/// S7c: UNWIND repeats each row once per element (`ARRAY JOIN`) in a CTE
/// exporting the scope plus the element.
#[test]
fn an_unwind_repeats_each_row_per_element() {
    // The one row: the elements in list order.
    has(
        "UNWIND [1, 2, 3] AS x RETURN x",
        &[
            r#"WITH with_w1 AS ( SELECT __cg_element AS "v0", __cg_position AS "__o0" FROM system.one AS __cg_one ARRAY JOIN [1, 2, 3] AS __cg_element, arrayEnumerate([1, 2, 3]) AS __cg_position )"#,
            r#"SELECT w1.v0 AS "x" FROM with_w1 AS w1 ORDER BY w1.__o0 ASC"#,
        ],
    );
    // Rows in no order: no position (and no order a later clause may use).
    has(
        "MATCH (a:User) UNWIND [1, 2] AS x RETURN a.name, x",
        &[
            r#"SELECT v0.user_id AS "v0__user_id", v0.full_name AS "p2_v0_name", __cg_element AS "v1" FROM test_integration.users_test AS v0 ARRAY JOIN [1, 2] AS __cg_element )"#,
            r#"SELECT w1.p2_v0_name AS "a.name", w1.v1 AS "x" FROM with_w1 AS w1"#,
        ],
    );
    assert!(!sql("MATCH (a:User) UNWIND [1, 2] AS x RETURN a.name, x").contains("ORDER BY"));
    // A LIMIT takes the elements in order: the rows are numbered in any
    // order first, each row's elements following it in list order (S11g).
    has(
        "MATCH (a:User) UNWIND [1, 2] AS x RETURN x LIMIT 1",
        &[
            r#"row_number() OVER () AS "__cg_row" FROM test_integration.users_test AS v0 )"#,
            r#"w1.__cg_row AS "__o0", __cg_position AS "__o1" FROM with_w1 AS w1 ARRAY JOIN [1, 2] AS __cg_element, arrayEnumerate([1, 2]) AS __cg_position )"#,
            "ORDER BY w2.__o0 ASC, w2.__o1 ASC LIMIT 1",
        ],
    );
    // So does a collect(); a count() does not.
    has(
        "MATCH (a:User) WITH a, [1, 2] AS l UNWIND l AS x WITH a, collect(x) AS c RETURN c",
        &["row_number() OVER ()"],
    );
    assert!(
        !sql("MATCH (a:User) WITH a, [1, 2] AS l UNWIND l AS x RETURN count(*) AS n")
            .contains("row_number"),
    );
    // An ORDER BY in between: the order before it does not matter.
    assert!(
        !sql("MATCH (a:User) UNWIND [1, 2] AS x RETURN x ORDER BY x LIMIT 1")
            .contains("row_number")
    );
    // Nor does a MATCH in between, which leaves its rows in no order.
    for q in [
        "MATCH (a:User) UNWIND [1, 2] AS x MATCH (a)-[:FOLLOWS]->(b:User) RETURN x, b.name LIMIT 1",
        "MATCH (a:User) UNWIND [1, 2] AS x OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) \
         RETURN collect(x) AS c",
    ] {
        assert!(!sql(q).contains("row_number"), "{q}");
    }
    // The numbered rows read twice (an OPTIONAL MATCH's or a subquery's
    // drive, a path's seed, a collected list joined back): ClickHouse
    // numbers them anew on each read, and the reads would disagree in no
    // order. Lowered stable (#1395): numbered in the order of every column.
    for q in [
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a, x LIMIT 3 \
         OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) WHERE b.user_id > x RETURN x, b.name",
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a, x LIMIT 3 \
         WHERE EXISTS { MATCH (a)-[:FOLLOWS]->(b:User) WHERE b.user_id > x } RETURN count(*) AS c",
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a, x LIMIT 3 \
         MATCH (a)-[:FOLLOWS*1..2]->(b:User) RETURN count(*) AS c",
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a, x LIMIT 3 \
         RETURN x, [(a)-[:FOLLOWS]->(b:User) WHERE b.user_id > x | b.name] AS ns",
    ] {
        let got = sql(q);
        assert!(
            got.contains("row_number() OVER (ORDER BY v0.user_id ASC)") && !got.contains("OVER ()"),
            "{q}\n{got}"
        );
    }
    // #1397 §1a: the collected list read later only by `size()` reads no
    // order, so the rows are not numbered at all (plain collect, fixed
    // order for the stable lowering).
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a.country AS g, collect(x) AS c \
         OPTIONAL MATCH (b:User) WHERE b.user_id = 5 AND size(c) > 0 RETURN count(b) AS m",
    ));
    assert!(!got.contains("row_number"), "{got}");
    assert!(got.contains("coalesce(groupArray(w1.v1), [])"), "{got}");
    // Read twice before the paging, which is the final SELECT's: the rows
    // are the same on each read, only their numbers differ; numbered
    // stable all the same (a CTE that numbers rows is read twice).
    has(
        "MATCH (a:User) UNWIND [1, 2] AS x \
         RETURN x, [(a)-[:FOLLOWS]->(b:User) WHERE b.user_id > x | b.name] AS ns LIMIT 3",
        &["row_number() OVER (ORDER BY v0.user_id ASC)", "LIMIT 3"],
    );
    // Read once, after the paging: lowered.
    has(
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a, x LIMIT 3 \
         MATCH (a)-[:FOLLOWS]->(b:User) RETURN x, b.name",
        &["row_number() OVER ()"],
    );
    // After an aggregation with no grouping item: one row.
    has(
        "MATCH (a:User) WITH collect(a.name) AS ns UNWIND ns AS n RETURN n",
        &[
            "FROM with_w1 AS w1 ARRAY JOIN w1.v1 AS __cg_element, arrayEnumerate(w1.v1) AS __cg_position",
            "ORDER BY w2.__o0 ASC",
        ],
    );
    // A list of lists: each element is a list.
    has(
        "UNWIND [[1, 2], [3]] AS l UNWIND l AS x RETURN x",
        &["ARRAY JOIN w2.v0 AS __cg_element, arrayEnumerate(w2.v0) AS __cg_position"],
    );
    // An unwound value ties a later MATCH.
    has(
        "UNWIND [1, 2] AS i MATCH (a:User {user_id: i}) RETURN a.name",
        &["FROM with_w1 AS w1 CROSS JOIN test_integration.users_test AS v1 WHERE v1.user_id = w1.v0"],
    );
}

/// #1487: `datetime()` and `localdatetime()` are the current timestamp, and
/// `localdatetime('…')` parses its string (ClickHouse refused each: Code 43).
#[test]
fn datetime_constructors_lower_to_now_or_a_parse_1487() {
    has(
        "RETURN datetime() AS a, localdatetime() AS b, \
         localdatetime('2024-03-15T10:30:00') AS c",
        &[
            r#"now64(3) AS "a""#,
            r#"now64(3) AS "b""#,
            r#"parseDateTime64BestEffort('2024-03-15T10:30:00', 3) AS "c""#,
        ],
    );
    let got = sql("RETURN localdatetime('2024-03-15T10:30:00') AS c");
    assert!(!got.contains("now64(parseDateTime64BestEffort"), "{got}");
}

/// #1487: component-map temporal constructors spell from their components
/// (`makeDate32` / `makeDateTime64` on ClickHouse, `make_date` /
/// `make_timestamp` on Databricks) instead of feeding a map to a parse
/// function (Code 43); unspellable forms are refused at lowering.
#[test]
fn temporal_map_constructors_1487() {
    has(
        "RETURN date({year: 2024, month: 3, day: 15}) AS d",
        &["makeDate32(2024, 3, 15)"],
    );
    has(
        "RETURN date({year: 2024}) AS d",
        &["makeDate32(2024, 1, 1)"],
    );
    has(
        "RETURN datetime({year: 2024}) AS d",
        &["makeDateTime64(2024, 1, 1, 0, 0, 0, 0, 3)"],
    );
    has(
        "RETURN localdatetime({year: 2024, month: 3, day: 15}) AS d",
        &["makeDateTime64(2024, 3, 15, 0, 0, 0, 0, 3)"],
    );
    // `nanosecond` folds into the fraction argument (milliseconds).
    has(
        "RETURN datetime({year: 2024, month: 3, day: 15, hour: 10, minute: 30, \
         second: 5, nanosecond: 500000000}) AS d",
        &["makeDateTime64(2024, 3, 15, 10, 30, 5, 500000000 / 1e6, 3)"],
    );
    has(
        "RETURN datetime({year: 2024, timezone: 'UTC'}) AS d",
        &["makeDateTime64(2024, 1, 1, 0, 0, 0, 0, 3, 'UTC')"],
    );
    // No map reaches a parse function.
    let got = sql("RETURN date({year: 2024, month: 3, day: 15}) AS d");
    assert!(!got.contains("toDate(map("), "{got}");
    let got = sql("RETURN datetime({year: 2024, month: 3, day: 15}) AS d");
    assert!(!got.contains("parseDateTime64BestEffort(map("), "{got}");
    // Refused at lowering: a non-UTC timezone, a missing `year`, and the
    // `epochseconds` map form.
    not_lowered(
        "RETURN datetime({year: 2024, timezone: '+01:00'}) AS d",
        "temporal map",
    );
    not_lowered("RETURN datetime({month: 3}) AS d", "temporal map");
    not_lowered("RETURN date({month: 3}) AS d", "temporal map");
    not_lowered(
        "RETURN datetime({epochseconds: 1700000000}) AS d",
        "temporal map",
    );
    // #1629 round 2: literal out-of-range components refused at lowering
    // (the engines clamp/roll them silently); leap-day and 1900 spell.
    not_lowered(
        "RETURN date({year: 2024, month: 13, day: 1}) AS d",
        "temporal map",
    );
    not_lowered(
        "RETURN date({year: 2024, month: 2, day: 30}) AS d",
        "temporal map",
    );
    not_lowered(
        "RETURN date({year: 2023, month: 2, day: 29}) AS d",
        "temporal map",
    );
    not_lowered(
        "RETURN datetime({year: 1800, month: 1, day: 1}) AS d",
        "temporal map",
    );
    not_lowered(
        "RETURN datetime({year: 2024, month: 1, day: 1, hour: 25}) AS d",
        "temporal map",
    );
    has(
        "RETURN date({year: 2024, month: 2, day: 29}) AS d",
        &["makeDate32(2024, 2, 29)"],
    );
    has(
        "RETURN date({year: 1900, month: 1, day: 1}) AS d",
        &["makeDate32(1900, 1, 1)"],
    );
    // `datetime({epochmillis: x})` keeps today's identity path.
    let got = sql("RETURN datetime({epochMillis: 1710000000000}) AS d");
    assert!(got.contains("1710000000000"), "{got}");
    assert!(
        !got.contains("makeDateTime64") && !got.contains("parseDateTime64BestEffort"),
        "{got}"
    );
    // Databricks spellings (`make_date` / `make_timestamp` / `to_timestamp`).
    let got = squash(
        &databricks_sql(
            "RETURN date({year: 2024, month: 3, day: 15}) AS d",
            &social(),
        )
        .unwrap(),
    );
    assert!(got.contains("make_date(2024, 3, 15)"), "{got}");
    let got = squash(&databricks_sql("RETURN datetime({year: 2024}) AS d", &social()).unwrap());
    assert!(got.contains("make_timestamp(2024, 1, 1, 0, 0, 0)"), "{got}");
    let got =
        squash(&databricks_sql("RETURN datetime('2024-03-15T10:30:00') AS d", &social()).unwrap());
    assert!(got.contains("to_timestamp('2024-03-15T10:30:00')"), "{got}");
    assert!(!got.contains("parseDateTime64BestEffort"), "{got}");
    let got = squash(
        &databricks_sql(
            "RETURN localdatetime('2024-03-15T10:30:00') AS d",
            &social(),
        )
        .unwrap(),
    );
    assert!(got.contains("to_timestamp('2024-03-15T10:30:00')"), "{got}");
}

/// #1487: `time('…')`/`localtime('…')` spell to the exact Neo4j
/// time-of-day string on ClickHouse 25.8 and 26.7 alike; a zone-offset
/// literal and the map form are refused, as is either where the dialect
/// has no TIME value.
#[test]
fn time_constructor_maps_to_time_1487() {
    // Formatted through `toTime`: plain `toTime('…')` is Code 43 on
    // 25.8 and the parse-through form renders its fixed-date DateTime
    // there, so the formatted String is the exact value on both (#1487
    // fix round 2, live-verified).
    has(
        "RETURN time('10:30:00') AS t",
        &["formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:00'), 3), '%H:%i:%S')"],
    );
    has(
        "RETURN localtime('10:30:00') AS t",
        &["formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:00'), 3), '%H:%i:%S')"],
    );
    has(
        "RETURN localtime() AS t",
        &["formatDateTime(CAST(toTime(now()) AS DateTime), '%H:%i:%S')"],
    );
    // A component of a `time()` reads the typed form, not the String.
    has(
        "RETURN time('10:30:00').hour AS h",
        &["toHour(parseDateTime64BestEffortOrNull(toString('10:30:00'), 3))"],
    );
    // #1629 round 2: the interval applies before the time-of-day format
    // (wrapping past midnight), never to the formatted text.
    has(
        "RETURN localtime('10:30:15') + duration({hours: 1}) AS v",
        &["formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:15'), 3) + toIntervalHour(1), '%H:%i:%S')"],
    );
    has(
        "RETURN localtime('10:30:15') - duration({hours: 1}) AS v",
        &["formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:15'), 3) - toIntervalHour(1), '%H:%i:%S')"],
    );
    has(
        "RETURN duration({hours: 1}) + localtime('10:30:15') AS v",
        &["formatDateTime(toIntervalHour(1) + parseDateTime64BestEffortOrNull(toString('10:30:15'), 3), '%H:%i:%S')"],
    );
    // A second duration applies inside the format too: the sum of a time and a
    // duration is still a time, not text to add an interval to.
    has(
        "RETURN localtime('10:30:15') + duration({hours: 1}) - duration({minutes: 5}) AS v",
        &["formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:15'), 3) + toIntervalHour(1) - toIntervalMinute(5), '%H:%i:%S')"],
    );
    not_lowered("RETURN time('10:30:00+01:00') AS t", "time()");
    not_lowered("RETURN time('10:30:00Z') AS t", "time()");
    not_lowered("RETURN time({hour: 10, minute: 30}) AS t", "temporal map");
    let err = databricks_sql("RETURN time('10:30:00') AS t", &social()).unwrap_err();
    assert!(err.contains("time()"), "{err}");
    let err = databricks_sql("RETURN localtime('10:30:00') AS t", &social()).unwrap_err();
    assert!(err.contains("localtime()"), "{err}");
}

#[test]
fn an_undeclared_scalar_property_unwinds_as_a_one_element_list_1419() {
    // #1419: an undeclared property (no `property_types`) whose column is a
    // known scalar must not be read as a list (arrayConcat fails on a scalar).
    // It is wrapped in a one-element list instead, matching Neo4j's "UNWIND of
    // a non-list value gives one row of itself". The column type is supplied
    // via `column_types` (T1), since unit tests have no live database.
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name }
      column_types: { user_id: UInt64, full_name: String }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = translate_bound_plan(
        "MATCH (u:User) UNWIND u.name AS x RETURN x",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    assert!(
        got.contains("if(isNull(v0.full_name), [], [v0.full_name])"),
        "expected value_list wrap, got: {got}"
    );
    assert!(
        !got.contains("arrayConcat"),
        "must not use arrayConcat, got: {got}"
    );
}

/// #1419: `UNWIND` of an undeclared property spreads a column that can hold
/// a list (`Array`, `SimpleAggregateFunction(…, Array(…))`, `Dynamic`,
/// `Variant`) as it did, and wraps only a column known to be a plain value.
/// A wrapped list would be one row holding the list, not its elements.
#[test]
fn an_unwind_wraps_only_a_column_known_to_be_a_plain_value_1419() {
    // `UNWIND t.v` over one label whose `v` is a column of type `ty`.
    let unwind_of = |ty: &str| {
        let yaml = format!(
            r#"
name: t
graph_schema:
  nodes:
    - label: T
      database: db
      table: t
      node_id: id
      property_mappings: {{ id: id, v: v }}
      column_types: {{ id: UInt64, v: "{ty}" }}
  edges: []
"#
        );
        let schema = GraphSchemaConfig::from_yaml_str(&yaml)
            .unwrap()
            .to_graph_schema()
            .unwrap();
        squash(
            &translate_bound_plan(
                "MATCH (t:T) UNWIND t.v AS x RETURN x",
                &schema,
                &ReadOptions::default(),
            )
            .unwrap()
            .sql,
        )
    };
    // A plain value: one row of itself (none for NULL).
    for ty in [
        "String",
        "UInt64",
        "Nullable(Int32)",
        "Date",
        "LowCardinality(String)",
    ] {
        let got = unwind_of(ty);
        assert!(got.contains("if(isNull(v0.v), [], [v0.v])"), "{ty}: {got}");
        assert!(!got.contains("arrayConcat"), "{ty}: {got}");
    }
    // A list: spread element by element.
    let got = unwind_of("Array(String)");
    assert!(got.contains("ARRAY JOIN v0.v AS __cg_element"), "{got}");
    assert!(!got.contains("if(isNull("), "{got}");
    // A column that can hold a list, not known to be a value: as before.
    for ty in [
        "SimpleAggregateFunction(anyLast, Array(Int64))",
        "Variant(Array(Int64), String)",
        "Map(String, Int64)",
    ] {
        let got = unwind_of(ty);
        assert!(got.contains("arrayConcat(v0.v)"), "{ty}: {got}");
        assert!(!got.contains("[v0.v])"), "{ty}: {got}");
    }
    // A proven Dynamic column (#1419 review): cast to Array(Dynamic) so
    // ARRAY JOIN spreads the lists it holds. `arrayConcat` alone is a
    // Dynamic, which ARRAY JOIN refuses (Code 53, live on 25.8 and 26.7);
    // the cast keeps arrayConcat's refusal of scalars and maps.
    let got = unwind_of("Dynamic");
    assert!(
        got.contains("ARRAY JOIN CAST(arrayConcat(v0.v) AS Array(Dynamic)) AS __cg_element"),
        "Dynamic: {got}"
    );
    // An unknown-type column is never cast: it stays on arrayConcat,
    // loud on a scalar column at ClickHouse.
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: T
      database: db
      table: t
      node_id: id
      property_mappings: { id: id, v: v }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH (t:T) UNWIND t.v AS x RETURN x",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(got.contains("arrayConcat(v0.v)"), "unknown: {got}");
    assert!(!got.contains("Array(Dynamic)"), "unknown: {got}");
}

/// #1419: a property held as a list by one label and as a value by another
/// is not known to be a value: `UNWIND` spreads it as before.
#[test]
fn an_unwind_of_a_property_that_is_a_list_in_one_label_is_not_wrapped_1419() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      property_mappings: { id: id, v: v }
      column_types: { id: UInt64, v: String }
    - label: B
      database: db
      table: b
      node_id: id
      property_mappings: { id: id, v: v }
      column_types: { id: UInt64, v: "Array(String)" }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH (n) UNWIND n.v AS x RETURN x",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(got.contains("arrayConcat("), "{got}");
    assert!(!got.contains("if(isNull("), "{got}");
}

/// #1419(a): a list literal whose elements are lists and NULL meets in one
/// type per element (list_meeting_type, recursively). ClickHouse refuses
/// both `CAST(NULL AS Array(...))` (Code 70) and `Nullable(Array(...))`
/// (Code 43) on 25.8 and 26.7 alike (live oracle), and a typed empty array
/// in the NULL slot would read back as `[]`, not NULL, wherever no row
/// condition carries it: so where `UNWIND` spreads it, the elements are
/// spelled as `Dynamic`, which holds a NULL list beside lists on both
/// versions (review round 2 scopes the spelling to the spread list).
#[test]
fn unwind_a_list_literal_with_a_null_list_element_1419() {
    has(
        "UNWIND [[1, 2], [3], null] AS l RETURN l",
        &["[CAST([1, 2] AS Dynamic), CAST([3] AS Dynamic), CAST(NULL AS Dynamic)]"],
    );
}

/// #1419(a) sibling, review round 2: the same literal in RETURN keeps
/// main's plain spelling — the `Dynamic` meeting is only for the list
/// `UNWIND` spreads (above). Spelling it here too is what broke the
/// `#1478` comparisons main answers (the printer folds plain literal
/// lists; it cannot fold `CAST`s).
#[test]
fn a_list_literal_with_a_null_list_element_1419() {
    has("RETURN [[1, 2], [3], null] AS l", &["[[1, 2], [3], NULL]"]);
    let got = sql("RETURN [[1, 2], [3], null] AS l");
    assert!(!got.contains("AS Dynamic"), "{got}");
}

/// #1419 review round 2: the `Dynamic` spelling is only for the list
/// `UNWIND` spreads. A list that is returned, compared or carried by
/// `WITH` keeps main's spelling (plain literal lists fold at print time
/// and compare as main's do); `count(l)` of the unwound element skips
/// its NULL element present-only, as a variant-unwound scalar's does
/// (#1624).
#[test]
fn dynamic_list_spelling_is_scoped_to_unwind_spread_lists_1419() {
    for q in [
        "RETURN [[1, 2], [3], null] AS l",
        "WITH [[1], null] AS a RETURN a = [[1], [2]] AS e",
        "WITH [[1], null] AS a RETURN a = [[1], null] AS e",
        "WITH [[1, 2], [3], null] AS a RETURN a AS l",
    ] {
        let got = sql(q);
        assert!(
            !got.contains("AS Dynamic"),
            "{q}: no Dynamic spelling outside UNWIND spread:\n{got}"
        );
    }
    // The spread list keeps it, and the element counts present-only.
    has(
        "UNWIND [[1, 2], [3], null] AS l RETURN count(l) AS c",
        &["countIf(NOT isNull("],
    );
}

/// #1419(b): `size()` of a proven string counts codepoints, not bytes:
/// an UNWIND element (or WITH-carried one) whose source list's elements
/// are strings, or a declared-String property. A CTE column's type is not
/// guessed at render time; the proof is at lowering (`Lowerer::shape`).
#[test]
fn size_of_an_unwound_string_element_1419() {
    has(
        "UNWIND ['héllo'] AS s RETURN size(s) AS n",
        &["lengthUTF8("],
    );
    has(
        "UNWIND ['héllo'] AS s WITH s RETURN size(s) AS n",
        &["lengthUTF8("],
    );
    // An array's size is unchanged: no guessing CTE columns.
    let got = sql("UNWIND [[1, 2]] AS s RETURN size(s) AS n");
    assert!(!got.contains("lengthUTF8("), "{got}");
    // A declared-String property.
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name }
      property_types: { name: string }
      column_types: { user_id: UInt64, full_name: String }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = translate_bound_plan(
        "MATCH (u:User) RETURN size(u.name) AS n",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    assert!(got.contains("lengthUTF8("), "{got}");
}

/// S7c: rows in an order keep it, each row's elements after it in list
/// order: the rows are numbered first.
#[test]
fn an_unwind_keeps_the_order_of_ordered_rows() {
    has(
        "MATCH (a:User) WITH a ORDER BY a.name UNWIND [1, 2] AS x RETURN a.name, x",
        &[
            r#"row_number() OVER (ORDER BY w1.__o0 ASC) AS "__cg_row" FROM with_w1 AS w1 )"#,
            r#"w2.__cg_row AS "__o0", __cg_position AS "__o1" FROM with_w2 AS w2 ARRAY JOIN [1, 2] AS __cg_element, arrayEnumerate([1, 2]) AS __cg_position )"#,
            "ORDER BY w3.__o0 ASC, w3.__o1 ASC",
        ],
    );
    // `collect` relies on that order: the values in the order of the
    // element's position, a number the lowering made (no numbering of its
    // own).
    let l = sql("UNWIND [3, 1] AS x RETURN collect(x) AS l");
    assert!(
        squash(&l).contains(
            "SELECT arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w1.__o0, w1.v0), \
             NOT isNull(w1.v0)))) AS \"l\" FROM with_w1 AS w1"
        ),
        "{l}"
    );
    assert!(!l.contains("row_number"), "{l}");
    // Rows in no order, numbered for the UNWIND: #1397 collects each
    // source row's list first (position-sorted, grouped by the row's
    // number) and flattens the row lists in row-number order.
    has(
        "MATCH (a:User) UNWIND [1, 2] AS x RETURN collect(x) AS l",
        &[
            "arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w2.__o1, w2.v1), \
             NOT isNull(w2.v1)))) AS \"__cg_list\"",
            "GROUP BY w2.__o0",
            "arrayFlatten(arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w3.__cg_row, \
             w3.__cg_list), true)))) AS \"l\"",
        ],
    );
}

/// #1397: a `collect()` over one UNWIND's elements, over rows numbered for
/// that UNWIND, collects each source row's list first (position-sorted
/// inside the row) and flattens the row lists in row-number order: one
/// sort key per source row, not per element.
#[test]
fn collect_after_unwind_flattens_per_row_lists() {
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [1, 2] AS x RETURN collect(x) AS l",
    ));
    // Inner: grouped by the row number, the list position-sorted.
    assert!(got.contains("AS \"__cg_list\""), "{got}");
    assert!(
        got.contains("arraySort(t -> t.1, groupArrayIf((w2.__o1, w2.v1), NOT isNull(w2.v1)))"),
        "inner position-sorted list missing:\n{got}"
    );
    assert!(
        got.contains("GROUP BY w2.__o0"),
        "inner groups by row:\n{got}"
    );
    // Outer: one (row, list) key per source row, flattened once.
    assert!(
        got.contains(
            "arrayFlatten(arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w3.__cg_row, \
             w3.__cg_list), true))))"
        ),
        "outer flatten missing:\n{got}"
    );
    assert!(
        !got.contains("tuple(w2.__o0, w2.__o1)"),
        "per-element key:\n{got}"
    );
}

/// #1397: grouped per-row collect: the inner segment groups by the group
/// key and the row number.
#[test]
fn collect_after_unwind_flattens_per_row_lists_grouped() {
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [1, 2] AS x WITH a.country AS g, collect(x) AS l RETURN g, l",
    ));
    assert!(got.contains("AS \"__cg_list\""), "{got}");
    assert!(
        got.contains("GROUP BY w2.p2_v0_country, w2.__o0"),
        "inner groups by key and row:\n{got}"
    );
    assert!(got.contains("arrayFlatten(arrayMap(t -> t.2"), "{got}");
    assert!(
        !got.contains("tuple(w2.__o0, w2.__o1)"),
        "per-element key:\n{got}"
    );
    // The element site (`collect` of an unwound node) flattens likewise.
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [a] AS b RETURN collect(b) AS l",
    ));
    assert!(got.contains("arrayFlatten(arrayMap(t -> t.2"), "{got}");
    assert!(!got.contains("groupArrayIf((tuple(w"), "{got}");
}

/// #1397 (§1a): a `collect()` whose order nothing reads does not number
/// the rows nor carry positions: plain `groupArrayIf`.
#[test]
fn size_of_collect_after_unwind_reads_no_order() {
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [1, 2] AS x RETURN size(collect(x)) AS s",
    ));
    assert!(!got.contains("__cg_row"), "{got}");
    assert!(!got.contains("__cg_position"), "{got}");
    assert!(!got.contains("__o1"), "{got}");
    // The plain unordered spelling: no ordered-collect wrapper at all.
    assert!(got.contains("coalesce(groupArray(w1.v1), [])"), "{got}");
    // The same through a WITH: the collected list read later only by
    // `size()` reads no order either.
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [1, 2] AS x WITH collect(x) AS l RETURN size(l) AS s",
    ));
    assert!(!got.contains("__cg_row"), "{got}");
    assert!(!got.contains("__cg_position"), "{got}");
    assert!(!got.contains("arraySort"), "{got}");
    // But a subquery body reading the collected list is a later use the
    // item scan cannot see: the order stays relied on.
    let got = squash(&sql(
        "MATCH (a:User) UNWIND [1, 2] AS x WITH collect(x) AS l \
         RETURN size([(n:User) WHERE n.user_id IN l | n]) AS s",
    ));
    assert!(got.contains("__cg_row"), "{got}");
}

/// #1397 carve-outs keep the per-element spelling: an `ORDER BY`-numbered
/// collect (no UNWIND), two UNWINDs read in first-seen order, and
/// Databricks (no per-row flatten).
#[test]
fn collect_carve_outs_keep_the_per_element_spelling() {
    // ORDER BY numbering (also `an_ordered_collect_distinct_keeps_the_first_of_each`).
    has(
        "MATCH (a:User) WITH a ORDER BY a.name RETURN collect(DISTINCT a.country) AS l",
        &["groupArrayIf((w2.__cg_row, w2.p2_v1_country), NOT isNull(w2.p2_v1_country))"],
    );
    // Two UNWINDs + LIMIT (also `a_collect_read_in_first_seen_order_over_renumbered_rows`).
    let got = squash(&sql(
        "UNWIND [3, 1, 2, 3] AS x UNWIND [1, 2] AS y WITH x, collect(y) AS ys LIMIT 10 RETURN x, ys",
    ));
    assert!(!got.contains("arrayFlatten"), "{got}");
    assert!(got.contains("groupArrayIf((w4.__cg_row, w4.v1)"), "{got}");
    // Databricks: per-element `collect_list`, never flattened.
    let got = squash(
        &databricks_sql(
            "MATCH (u:User) UNWIND [1, 2] AS x RETURN collect(x) AS l",
            &social(),
        )
        .unwrap(),
    );
    assert!(!got.contains("arrayFlatten"), "{got}");
    assert!(got.contains("collect_list"), "{got}");
}

/// S7c: an empty list or NULL gives no rows; a value that is not a list is
/// the list of itself (none when NULL); a value of unknown type must be a
/// list.
#[test]
fn an_unwind_of_what_is_not_a_list() {
    has(
        "UNWIND [] AS x RETURN x",
        &[r#"SELECT NULL AS "x" WHERE false"#],
    );
    has(
        "UNWIND null AS x RETURN x",
        &[r#"SELECT NULL AS "x" WHERE false"#],
    );
    // NULL by the schema: a property of an element that matches nothing.
    has(
        "MATCH (c:Nope) UNWIND c.tags AS x RETURN count(*)",
        &["WHERE false"],
    );
    // An empty list carried by a WITH: no rows.
    has(
        "WITH [] AS l UNWIND l AS x RETURN count(x)",
        &["CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END", "WHERE false"],
    );
    has(
        "UNWIND 5 AS x RETURN x",
        &["ARRAY JOIN if(isNull(5), [], [5]) AS __cg_element"],
    );
    // `isNull()`, not `IS NULL`: `NOT a IS NULL` is `NOT (a IS NULL)`.
    has(
        "MATCH (a:User) UNWIND NOT (a.age > 2) AS b RETURN b",
        &["ARRAY JOIN if(isNull(NOT v0.age > 2), [], [NOT v0.age > 2]) AS __cg_element"],
    );
    // A boolean element shows as true / false.
    has(
        "MATCH (a:User) UNWIND [a.age > 2, a.age IS NULL] AS b RETURN b",
        &[r#"CAST(__cg_element AS Nullable(Bool)) AS "v1""#],
    );
    // `split()` of NULL is NULL: no rows (ClickHouse's is `['']`).
    has(
        "MATCH (a:User) UNWIND split(a.name, ',') AS s RETURN s",
        &["ARRAY JOIN CASE WHEN isNull(v0.full_name) OR isNull(',') THEN [] ELSE"],
    );
    has(
        "MATCH (a:User) UNWIND a.name AS x RETURN x",
        &["ARRAY JOIN arrayConcat(v0.full_name) AS __cg_element"],
    );
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: typed
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      property_mappings: { id: id, age: age }
      property_types: { age: integer }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = lowered(
        "MATCH (a:A) UNWIND a.age AS x RETURN x",
        &schema,
        &LowerOptions::default(),
    );
    assert!(
        got.contains("ARRAY JOIN if(isNull(v0.age), [], [v0.age]) AS __cg_element"),
        "{got}"
    );
}

/// #1574: an element of a mixed-type list is a `Variant` on ClickHouse
/// (`use_variant_as_common_type`), whose NULL `count`/`toString` treat as a
/// value. The element is exported plain (a cast to `Dynamic` breaks
/// `IN`, joins and ordering — review); only count/count(DISTINCT)/
/// collect/toString spell present-only. A one-shape list is
/// byte-identical (untracked, no present-only spelling).
#[test]
fn unwound_variant_element_spells_present_only_1574() {
    let plain = sql("MATCH (x:User) UNWIND [x.name, x.age] AS e RETURN e");
    assert!(
        plain.contains(r#"__cg_element AS "v1""#),
        "element must export plain: {plain}"
    );
    assert!(
        !plain.contains("CAST(__cg_element AS"),
        "element must not be cast: {plain}"
    );
    // `IN` over the plain element (the reviewer's regression shape).
    let in_list =
        sql("MATCH (x:User) UNWIND [x.name, x.age] AS e WITH e WHERE e IN ['a', 'c'] RETURN e");
    assert!(
        !in_list.contains("CAST(__cg_element AS"),
        "IN shape must not cast the element: {in_list}"
    );
    // A one-type list unwound (SQL-only shape: no column types known, so
    // tracked): RETURN / ORDER BY / min spell as before, no cast.
    for q in [
        "MATCH (u:User) UNWIND [u.name, u.city] AS v RETURN v, count(*) AS c",
        "MATCH (u:User) UNWIND [u.name, u.city] AS v RETURN v ORDER BY v",
        "MATCH (u:User) UNWIND [u.name, u.city] AS v RETURN min(v) AS m",
    ] {
        let got = sql(q);
        assert!(
            !got.contains("CAST(__cg_element AS"),
            "{q}: element must not be cast: {got}"
        );
    }
    // Option 2 (#1574, live-proved): count/count(DISTINCT)/collect/toString
    // of a Variant NULL spell apart from every other consumer.
    has(
        "MATCH (x:User) UNWIND [x.name, x.age] AS e RETURN count(e) AS c",
        &["countIf(NOT isNull(w1.v1))"],
    );
    has(
        "MATCH (x:User) UNWIND [x.name, x.age] AS e RETURN count(DISTINCT e) AS c",
        &[
            "uniqExactIf(tuple(if(dynamicType(CAST(w1.v1 AS Dynamic)) IN (",
            ", NOT isNull(w1.v1))",
        ],
    );
    // Over unwound rows `collect` is the ordered form, already
    // conditioned on `NOT isNull` (spec check); the unordered scalar form
    // spells `groupArrayIf(v, NOT isNull(v))` in `aggregate_value`.
    has(
        "MATCH (x:User) UNWIND [x.name, x.age] AS e RETURN collect(e) AS c",
        &["groupArrayIf((w2.__o1, w2.v1), NOT isNull(w2.v1))"],
    );
    has(
        "MATCH (x:User) UNWIND [x.name, x.age] AS e RETURN toString(e) AS t",
        &["if(isNull(w1.v1), NULL, toString(w1.v1))"],
    );
    let one_shape = sql("UNWIND [1, 2] AS x RETURN count(x) AS c");
    assert!(
        !one_shape.contains("CAST(__cg_element AS"),
        "one-shape list must not be cast: {one_shape}"
    );
    assert!(
        !one_shape.contains("countIf(NOT isNull"),
        "one-shape count must stay plain: {one_shape}"
    );
    assert!(one_shape.contains("__cg_element AS"), "{one_shape}");
    let got = squash(
        &databricks_sql(
            "MATCH (x:User) UNWIND [x.name, x.age] AS e RETURN count(e) AS c",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        !got.contains("CAST(__cg_element AS"),
        "Databricks export must not cast the element: {got}"
    );
    assert!(
        got.contains("count_if(NOT isnull("),
        "Databricks count must spell present-only: {got}"
    );
}

/// #1574 review: `UNWIND x.v` over several labels is tracked when *some*
/// label's column is an `Array(Variant)` — `shape` classes differing
/// column types (or an undeclared one) `Mixed`, and that label's Variant
/// NULLs would otherwise be counted and printed. The element exports
/// plain; only the count spells present-only.
#[test]
fn unwound_variant_any_label_column_tracks_1574() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: variant_any_label
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      property_mappings: {id: id, v: v}
      column_types: {id: UInt64, v: 'Array(Variant(Int64, String))'}
    - label: B
      database: db
      table: b
      node_id: id
      property_mappings: {id: id, v: v}
      column_types: {id: UInt64, v: 'Array(String)'}
    - label: C
      database: db
      table: c
      node_id: id
      property_mappings: {id: id, v: v}
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "MATCH (x:A|B) UNWIND x.v AS e RETURN count(e) AS c",
        "MATCH (x:A|C) UNWIND x.v AS e RETURN count(e) AS c",
    ] {
        let got = lowered(q, &schema, &LowerOptions::default());
        assert!(
            !got.contains("CAST(__cg_element AS"),
            "{q}: element must not be cast in\n{got}"
        );
        assert!(
            got.contains("countIf(NOT isNull("),
            "{q}: no present-only count in\n{got}"
        );
    }
}

/// S7c: a list of nodes, relationships or paths, and a property of an
/// element, are lists S7e lowers.
#[test]
fn an_unwind_of_graph_values_is_not_lowered_yet() {
    // A walk of several types carries no element tuples (S7e2b).
    not_lowered(
        "MATCH (a:User)-[r:FOLLOWS|LIKED*1..2]->(b) UNWIND r AS x RETURN x",
        "list other than",
    );
    // A map of keys not known (a parameter's).
    not_lowered("UNWIND $rows AS m RETURN m.k AS k", "a property of a value");
}

/// The SQL of `q` over `schema` on Databricks (S12).
fn databricks_sql(q: &str, schema: &GraphSchema) -> Result<String, String> {
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let ctx = QueryContext {
        dialect: crate::sql_generator::SqlDialect::Databricks,
        ..QueryContext::default()
    };
    with_query_context_sync(ctx, || {
        set_current_schema(std::sync::Arc::new(schema.clone()));
        translate_bound_plan(q, schema, &ReadOptions::default()).map(|t| t.sql)
    })
}

/// #1416: an impossible pattern's aggregate-constant ORDER BY term is
/// dropped on Databricks (Spark rejects `ORDER BY CASE WHEN count(*)…`).
#[test]
fn databricks_impossible_pattern_drops_aggregate_order_by() {
    let got = squash(
        &databricks_sql(
            "MATCH (u1:User {user_id: 1})-[:FOLLOWS*1..2]-(u2:User), \
                  (u2)-[:AUTHORED]->(p:Post), \
                  (u2)<-[:LIKED]-(like:Post) \
             RETURN u2.user_id AS userId, COUNT(DISTINCT p) AS postCount, \
                    COUNT(DISTINCT like) AS likeCount \
             ORDER BY postCount DESC LIMIT 5",
            &social(),
        )
        .unwrap(),
    );
    assert!(got.contains("WHERE false"), "{got}");
    assert!(!got.contains("ORDER BY CASE"), "{got}");
    assert!(!got.contains("ORDER BY"), "{got}");
}

/// #1416: a non-impossible aggregate-constant term is not dropped: it
/// renders as its projection alias on Databricks; ClickHouse keeps the
/// expression (the rejected shape-only drop emitted no ORDER BY here).
#[test]
fn databricks_nonimpossible_aggregate_constant_order_renders_alias() {
    let q = "MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) \
             RETURN a.name AS name, count(b) AS c ORDER BY c DESC";
    let got = squash(&databricks_sql(q, &social()).unwrap());
    assert!(got.contains("ORDER BY `c` DESC"), "{got}");
    let got = squash(&sql(q));
    assert!(
        got.contains("ORDER BY CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END DESC"),
        "{got}"
    );
}

/// #1416 companion: an aggregate-constant ORDER BY term matching no returned
/// item is, on Databricks, ordered by as its value (`CASE WHEN count(*) >= 0
/// THEN x ELSE x END` is `x`): a constant orders nothing, a grouping key
/// orders by itself, and neither is refused or sent to Spark as the CASE.
#[test]
fn databricks_unreturned_aggregate_constant_order_by_reads_its_value() {
    let order = |term: &str| {
        let q = format!("MATCH (n:User) RETURN n.name AS k, count(*) AS c ORDER BY {term}, k DESC");
        let got = squash(&databricks_sql(&q, &social()).unwrap());
        got[got.rfind("ORDER BY").expect("an ORDER BY")..].to_string()
    };
    let plain = order("n.name");
    assert_eq!(
        order("CASE WHEN count(*) >= 0 THEN n.name ELSE n.name END"),
        plain
    );
    let constant = order("CASE WHEN count(*) >= 0 THEN 1 ELSE 1 END");
    assert!(
        !constant.contains("count(*)") && !constant.contains(','),
        "{constant}"
    );
}

/// The same below the binder, which refuses an aggregate ORDER BY equal to
/// no projected item: this binds an accepted query and rewrites its ORDER BY
/// to `count(b)`. ClickHouse accepts the raw CASE and keeps it; that plan
/// printed for Databricks is refused loudly by the emitter's own invariant.
#[test]
fn databricks_unreturned_aggregate_constant_below_the_binder() {
    use crate::bound_plan::{bind_statement, BoundOp};
    use crate::query_planner::logical_expr::{
        AggregateFnCall as LogicalAggregate, LogicalExpr, TableAlias as LogicalTableAlias,
    };
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let schema = social();
    let q = "MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) \
             RETURN a.name AS name, count(a) AS n ORDER BY n DESC";
    let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(q).unwrap();
    let mut bound = bind_statement(&stmt, &schema).unwrap();
    let b = bound
        .bindings
        .iter()
        .find(|x| x.name.as_deref() == Some("b"))
        .expect("the b binding")
        .id;
    let BoundOp::Project { projection, .. } = &mut bound.plan else {
        panic!("the final RETURN projection");
    };
    assert_eq!(projection.order_by.len(), 1);
    // Unreturned: `count(b)` is no projected item (`n` is `count(a)`).
    projection.order_by[0].expr = LogicalExpr::AggregateFnCall(LogicalAggregate {
        name: "count".to_string(),
        args: vec![LogicalExpr::TableAlias(LogicalTableAlias(b.name()))],
    });
    let db_ctx = || QueryContext {
        dialect: crate::sql_generator::SqlDialect::Databricks,
        ..QueryContext::default()
    };
    // Databricks lowering: the constant 0 orders nothing.
    let for_spark = with_query_context_sync(db_ctx(), || {
        set_current_schema(std::sync::Arc::new(schema.clone()));
        lower_statement(
            &bound,
            &schema,
            &LowerOptions {
                dialect: crate::sql_generator::SqlDialect::Databricks,
                ..LowerOptions::default()
            },
        )
    })
    .unwrap();
    assert!(for_spark.plan.order_by.0.is_empty());
    // ClickHouse: lowers, and renders the raw CASE (its documented case).
    let lowered = with_query_context_sync(QueryContext::new(None), || {
        set_current_schema(std::sync::Arc::new(schema.clone()));
        lower_statement(&bound, &schema, &LowerOptions::default()).unwrap()
    });
    let plan = lowered.plan.clone();
    let ch_plan = plan.clone();
    let got = squash(&with_query_context_sync(QueryContext::new(None), || {
        crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(ch_plan)
    }));
    assert!(
        got.contains("ORDER BY CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END"),
        "{got}"
    );
    // The emitter hole: rendering that plan for Databricks must refuse
    // loudly (assert), never emit the raw CASE and never drop it.
    let payload = with_query_context_sync(db_ctx(), || {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(plan)
        }))
    })
    .unwrap_err();
    let msg = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default();
    assert!(msg.contains("aggregate-constant"), "{msg}");
}

/// S12a: Spark has no ARRAY JOIN: an UNWIND is a `LATERAL VIEW`, its
/// positions from `posexplode` (the list read once: review), from one row
/// `(SELECT 1)`; a scalar is a list of itself or none.
#[test]
fn databricks_unwind_is_a_lateral_view() {
    let got = squash(&databricks_sql("UNWIND [1, 2] AS x RETURN x", &social()).unwrap());
    for part in [
        "FROM (SELECT 1) AS __cg_one",
        "LATERAL VIEW posexplode(array(1, 2)) AS __cg_position, __cg_element",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    let got =
        squash(&databricks_sql("MATCH (u:User) UNWIND [u.name] AS n RETURN n", &social()).unwrap());
    assert!(got.contains("LATERAL VIEW explode("), "{got}");
    assert!(!got.contains("ARRAY JOIN"), "{got}");
}

/// S12a: a node embedded in edge tables on Databricks: its rows are its
/// sources' rows, grouped by id; a property several sources hold is their
/// `coalesce` under a type guard, any of the rows' values not NULL.
#[test]
fn databricks_embedded_nodes() {
    let got =
        squash(&databricks_sql("MATCH (i:IP) RETURN i.ip AS ip", &embedded_schema()).unwrap());
    assert!(
        got.contains("WHERE NOT isnull(e.ip) GROUP BY e.ip"),
        "{got}"
    );
    let got = squash(
        &databricks_sql("MATCH (a:Airport) RETURN a.city AS c", &embedded_schema()).unwrap(),
    );
    assert!(got.contains("any_value("), "{got}");
    assert!(got.contains(", true)"), "{got}");
    assert!(got.contains("raise_error("), "{got}");
}

/// #1426: a node embedded in several sources takes any of its sources'
/// non-NULL values: ClickHouse `any` keeps a `Variant`'s NULL (`NULL UNION
/// ALL` an `Array` column is a `Variant`), so a source without the property
/// could win; a group of NULLs only stays NULL (`-OrNull`: `anyIf` of a
/// `Nullable(Tuple)` is its default, review).
#[test]
fn embedded_property_skips_variant_nulls() {
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Airport) RETURN a.city AS c",
            &embedded_schema(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(got.contains("anyIfOrNull("), "{got}");
    assert!(got.contains(", NOT isNull("), "{got}");
    assert!(!got.contains(" any("), "{got}");
}

/// #531: the rows of one id of an embedded node holding several values of a
/// property are no node's. By default any of the values is read (main's
/// SQL); checked (`check_node_properties`), they are an error naming the
/// label and the property, counted by DISTINCT's keys (up to two hashes on
/// ClickHouse, their `min` and `max` on Spark). The id is read as before.
#[test]
fn embedded_property_of_several_values_is_an_error_when_checked() {
    let message = "ClickGraph: rows of one :Airport node hold several values of its property city";
    let checked = ReadOptions {
        check_node_properties: Some(true),
        ..ReadOptions::default()
    };
    let read = |q: &str, options: &ReadOptions| {
        squash(
            &translate_bound_plan(q, &embedded_schema(), options)
                .unwrap()
                .sql,
        )
    };
    let unchecked = read(
        "MATCH (a:Airport) RETURN a.city AS c",
        &ReadOptions::default(),
    );
    assert!(!unchecked.contains("throwIf("), "{unchecked}");
    assert!(unchecked.contains("anyIfOrNull("), "{unchecked}");
    let got = read("MATCH (a:Airport) RETURN a.city AS c", &checked);
    assert!(got.contains("arrayElement([anyIfOrNull("), "{got}");
    assert!(
        got.contains(
            "1 + throwIf(uniqUpToIf(1)(cityHash64(multiIf(((startsWith(replaceRegexpOne(dynamicType("
        ),
        "{got}"
    );
    assert!(got.contains(message), "{got}");
    // The id is the group's key, not a property's aggregate.
    let got = read("MATCH (i:IP) RETURN i.ip AS ip", &checked);
    assert!(!got.contains("throwIf(uniqUpToIf"), "{got}");
    // Spark: the least and greatest of DISTINCT's keys of the non-NULL
    // values (a VARIANT has no DISTINCT of its own).
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let ctx = QueryContext {
        dialect: crate::sql_generator::SqlDialect::Databricks,
        ..QueryContext::default()
    };
    let schema = embedded_schema();
    let got = with_query_context_sync(ctx, || {
        set_current_schema(std::sync::Arc::new(schema.clone()));
        translate_bound_plan("MATCH (a:Airport) RETURN a.city AS c", &schema, &checked)
            .map(|t| squash(&t.sql))
    })
    .unwrap();
    assert!(got.contains("CASE WHEN min(CASE WHEN "), "{got}");
    assert!(got.contains(") <> max(CASE WHEN "), "{got}");
    assert!(got.contains("schema_of_variant("), "{got}");
    assert!(got.contains(&format!("raise_error('{message}")), "{got}");
}

/// S12a review: Spark `sequence` is never empty (`sequence(1, 0)` is
/// `[1, 0]`): `range` is empty when its step leads away from its end, each
/// argument bound once;
/// an empty `split` delimiter stays empty (characters, no trailing "").
#[test]
fn databricks_range_and_split() {
    let got = databricks_sql("RETURN range(5, 1) AS r", &social()).unwrap();
    assert!(
        got.contains(
            "element_at(transform(array(named_struct('s', 5, 'e', 1, 't', 1)), __cg_r -> \
             CASE WHEN (__cg_r.t > 0 AND __cg_r.s > __cg_r.e) OR (__cg_r.t < 0 AND __cg_r.s < \
             __cg_r.e) THEN array() ELSE sequence(__cg_r.s, __cg_r.e, __cg_r.t) END), 1)"
        ),
        "{got}"
    );
    let got = databricks_sql("RETURN split('abc', '') AS s", &social()).unwrap();
    assert!(
        got.contains("split('abc', CASE WHEN '' = '' THEN '' ELSE concat("),
        "{got}"
    );
}

/// S12a: `size()` of a list is the dialect's list size (Spark `length` is
/// of a string only).
#[test]
fn databricks_size_of_a_list() {
    let got = databricks_sql(
        "MATCH (u:User) RETURN size(split(u.email, '@')) AS n",
        &social(),
    )
    .unwrap();
    assert!(got.contains("array_size(split("), "{got}");
    has(
        "MATCH (u:User) RETURN size(split(u.email, '@')) AS n",
        &["length(splitByString('@'"],
    );
}

/// S12b: Spark spells comprehensions with `filter` / `transform`, an ordered
/// `collect()` by sorting (key, value) structs on the key alone, a list's
/// node as a struct of positional fields, a pattern comprehension that
/// matches nothing as `[]` (Spark's unmatched LEFT JOIN column is NULL), and
/// a map as a `MAP<STRING, VARIANT>`.
#[test]
fn databricks_lists() {
    let got = squash(
        &databricks_sql(
            "RETURN [x IN [1, 2, 3] WHERE x > 1 | x * 10] AS l",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains("transform(filter(array(1, 2, 3), v1 -> v1 > 1), v0 -> v0 * 10)"),
        "{got}"
    );
    let got = squash(
        &databricks_sql(
            "MATCH (u:User) WITH u ORDER BY u.user_id RETURN collect(u.name) AS names",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains(
            "transform(array_sort(collect_list(CASE WHEN NOT isnull(w2.p2_v1_name) THEN \
             named_struct('k', w2.__cg_row, 'v', w2.p2_v1_name) END), (__cg_l, __cg_r) -> \
             CASE WHEN __cg_l.k < __cg_r.k THEN -1 WHEN __cg_l.k > __cg_r.k THEN 1 ELSE 0 END), \
             __cg_t -> __cg_t.v)"
        ),
        "{got}"
    );
    let got = squash(
        &databricks_sql(
            "MATCH (u:User)-[:FOLLOWS]->(f:User) RETURN u.user_id, [x IN collect(f) | x.name] AS n",
            &social(),
        )
        .unwrap(),
    );
    for part in [
        "collect_list(CASE WHEN NOT isnull(v2.user_id) THEN named_struct('_1', v2.user_id, '_2', v2.age,",
        "v3 -> (v3)._7)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    let got = squash(
        &databricks_sql(
            "MATCH (u:User) RETURN u.user_id, [(u)-[:FOLLOWS]->(f:User) | f.name] AS names",
            &social(),
        )
        .unwrap(),
    );
    for part in [
        "transform(collect_list(named_struct('v', v2.full_name)), __cg_t -> __cg_t.v)",
        "coalesce(s1.__value, array()) AS `names`",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    let got = squash(
        &databricks_sql(
            "RETURN {b: 'x', a: [1]} AS m, keys({b: 1, a: 2}) AS k",
            &social(),
        )
        .unwrap(),
    );
    for part in [
        "to_variant_object(map('a', CAST(array(1) AS VARIANT), 'b', CAST('x' AS VARIANT))) AS `m`",
        "map_keys(CAST(to_variant_object(map('a', CAST(2 AS VARIANT), 'b', CAST(1 AS VARIANT))) \
         AS MAP<STRING, VARIANT>)) AS `k`",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // Spark's IN takes a parenthesized list only (review); past a list's
    // end is NULL, not an error under ANSI mode.
    let got = squash(
        &databricks_sql(
            "MATCH (u:User) WHERE NOT 'x' IN [(u)-[:FOLLOWS]->(f:User) | f.name] \
             RETURN head([(u)-[:FOLLOWS]->(f:User) | f.name]) AS h, [1, 2][5] AS e",
            &social(),
        )
        .unwrap(),
    );
    for part in [
        "WHEN array_contains(coalesce(s1.__value, array()), 'x') THEN true",
        "try_element_at(coalesce(s2.__value, array()), 1) AS `h`",
        "try_element_at(array(1, 2), 6) AS `e`",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // A map value is made a VARIANT by `to_variant_object`; an empty list's
    // elements are of no type, which no VARIANT holds.
    let got = squash(&databricks_sql("RETURN {a: {b: 1}, c: [{d: 2}]} AS m", &social()).unwrap());
    assert!(
        got.contains(
            "to_variant_object(map('a', CAST(to_variant_object(map('b', CAST(1 AS VARIANT))) \
             AS VARIANT), 'c', CAST(array(to_variant_object(map('d', CAST(2 AS VARIANT)))) \
             AS VARIANT)))"
        ),
        "{got}"
    );
    let err = databricks_sql("RETURN {l: [[]]} AS m", &social()).unwrap_err();
    assert!(err.contains("a map holding an empty list"), "{err}");
    // Spark groups and de-duplicates no VARIANT: a map by its key (S12d).
    for q in [
        "MATCH (u:User) RETURN DISTINCT {c: u.country} AS m",
        "MATCH (u:User) RETURN {c: u.country} AS m, count(*) AS n",
    ] {
        let got = squash(&databricks_sql(q, &social()).unwrap());
        assert!(got.contains("GROUP BY CASE WHEN CAST("), "{q}: {got}");
        assert!(
            got.contains("concat('m:', to_json(transform_values("),
            "{q}: {got}"
        );
    }
}

/// S12e: on Spark a shortestPath search's steps are one parenthesized
/// recursive term (Spark takes one), with no early stop (no recursive
/// reference in an aggregate); a walk over several types is lowered.
/// S12f: `allShortestPaths` and a shortest path's nodes keep the paths in
/// the search (no grouped step, no second recursion reading it): a row per
/// shortest path, one per pair picked by its nodes from the last.
#[test]
fn databricks_shortest_path_search() {
    let got = squash(
        &databricks_sql(
            "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) \
             WHERE a.user_id = 1 AND b.user_id = 9 RETURN length(p) AS l",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains("UNION ALL (SELECT DISTINCT vlp_v1_frontier.start_id AS start_id"),
        "{got}"
    );
    assert!(
        got.contains("WHERE start_id IN (SELECT start_id FROM vlp_v1_bfs WHERE new = 1)) )"),
        "{got}"
    );
    assert!(!got.contains("HAVING"), "{got}");
    // A NULL id starts no search: Spark's `(a, b) NOT IN` of a row holding
    // NULL rejects every pair (review: 0 rows for 98).
    assert!(
        got.contains("WHERE vlp_v1_start.user_id IS NOT NULL AND"),
        "{got}"
    );
    // Counted: a row per path, without their columns.
    let got = squash(
        &databricks_sql(
            "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]->(b:User)) \
             WHERE a.user_id = 1 AND b.user_id = 9 RETURN count(*) AS n",
            &social(),
        )
        .unwrap(),
    );
    assert!(!got.contains("path_nodes"), "{got}");
    assert!(!got.contains("GROUP BY vlp_v1_frontier.start_id"), "{got}");
    assert!(
        got.contains("SELECT start_id, node AS end_id, depth AS hop_count FROM vlp_v1_bfs"),
        "{got}"
    );
    // The carried nodes reached, once each.
    assert!(
        got.contains("SELECT DISTINCT start_id, node, depth FROM vlp_v1_bfs"),
        "{got}"
    );
    // A path's nodes: the paths kept with their columns, one per pair
    // picked from the last.
    let got = squash(
        &databricks_sql(
            "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) \
             WHERE a.user_id = 1 AND b.user_id = 9 RETURN nodes(p) AS ns",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains("concat(vlp_v1_frontier.path_nodes, array(vlp_v1_end.user_id)) AS path_nodes"),
        "{got}"
    );
    assert!(!got.contains("GROUP BY vlp_v1_frontier.start_id"), "{got}");
    assert!(
        got.contains(
            "ROW_NUMBER() OVER (PARTITION BY start_id, node \
             ORDER BY reverse(path_nodes), reverse(path_edges)) AS pick"
        ),
        "{got}"
    );
    databricks_sql(
        "MATCH (a:User)-[:FOLLOWS|AUTHORED*1..2]->(x) WHERE a.user_id = 1 RETURN count(*) AS n",
        &social(),
    )
    .unwrap();
}

/// #1443: on a dialect whose recursive steps cannot read a predecessor
/// recursive relation (`nested_recursion: false`, Spark), a later walk's
/// anchor is not seeded from the first shortest path's result: it
/// enumerates from every start-label node and the seed identity tie joins
/// after the recursion. ClickHouse (`nested_recursion: true`) keeps the
/// seeded anchor.
#[test]
fn databricks_shortest_path_then_vlp_deseeds_second_walk() {
    let q = "MATCH p = shortestPath((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4 \
             MATCH (b)-[:FOLLOWS*1..2]->(c:User) RETURN count(*) AS c";
    let got = squash(&databricks_sql(q, &social()).unwrap());
    let anchor = got
        .split("vlp_v4_path AS (")
        .nth(1)
        .unwrap_or_else(|| panic!("no vlp_v4_path in\n{got}"))
        .split(") SELECT count(*)")
        .next()
        .unwrap();
    // #1099: the *1..2 walk expands flat on this dialect too, so its
    // first arm is the de-seeded anchor (no predecessor seeding at all).
    assert!(
        anchor.contains("FROM test_integration.users_test AS start_node"),
        "anchor not reading only the node table in\n{got}"
    );
    assert!(
        !anchor.contains("vlp_v1"),
        "anchor still seeded from the predecessor search in\n{got}"
    );
    // The seed identity tie is applied after the recursion, in the
    // consuming segment.
    assert!(
        got.contains("JOIN vlp_v4_path AS v4 ON v4.start_id = v2.user_id"),
        "no post-recursion tie in\n{got}"
    );
    // `allShortestPaths` in first position de-seeds the same way (#1442).
    let got = squash(
        &databricks_sql(
            "MATCH p = allShortestPaths((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4 \
             MATCH (b)-[:FOLLOWS*1..2]->(c:User) RETURN count(*) AS c",
            &social(),
        )
        .unwrap(),
    );
    let anchor = got
        .split("vlp_v4_path AS (")
        .nth(1)
        .unwrap_or_else(|| panic!("no vlp_v4_path in\n{got}"))
        .split(") SELECT count(*)")
        .next()
        .unwrap();
    assert!(
        !anchor.contains("vlp_v1"),
        "anchor still seeded from the predecessor search in\n{got}"
    );
    assert!(
        got.contains("JOIN vlp_v4_path AS v4 ON v4.start_id = v2.user_id"),
        "no post-recursion tie in\n{got}"
    );
    // ClickHouse keeps the seeded anchor, byte for byte in the seed.
    let got = squash(&sql(q));
    assert!(
        got.contains(
            "start_node.user_id IN (SELECT DISTINCT v2.user_id AS \"id\" \
             FROM test_integration.users_test AS v0 JOIN vlp_v1_path AS v1"
        ),
        "ClickHouse anchor lost its seed in\n{got}"
    );
}

#[test]
fn databricks_two_shortest_paths_deseed_second_search() {
    let q = "MATCH p = shortestPath((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4 \
             MATCH q = shortestPath((b)-[:FOLLOWS*]->(c:User)) RETURN count(*) AS c";
    let got = squash(&databricks_sql(q, &social()).unwrap());
    let anchor = got
        .split("vlp_v4_bfs AS (")
        .nth(1)
        .unwrap_or_else(|| panic!("no vlp_v4_bfs in\n{got}"));
    let anchor = anchor
        .split("UNION ALL (SELECT DISTINCT vlp_v4_frontier")
        .next()
        .unwrap();
    assert!(
        !anchor.contains("vlp_v1"),
        "second search still seeded from the first in\n{got}"
    );
    assert!(
        got.contains("JOIN vlp_v4_path AS v4 ON v4.start_id = v2.user_id"),
        "no post-recursion tie in\n{got}"
    );
    // A second `allShortestPaths` search de-seeds the same way.
    let got = squash(
        &databricks_sql(
            "MATCH p = shortestPath((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4 \
             MATCH q = allShortestPaths((b)-[:FOLLOWS*]->(c:User)) RETURN count(*) AS c",
            &social(),
        )
        .unwrap(),
    );
    let anchor = got
        .split("vlp_v4_bfs AS (")
        .nth(1)
        .unwrap_or_else(|| panic!("no vlp_v4_bfs in\n{got}"))
        .split("UNION ALL (SELECT vlp_v4_frontier")
        .next()
        .unwrap();
    assert!(
        !anchor.contains("vlp_v1"),
        "second search still seeded from the first in\n{got}"
    );
    // ClickHouse keeps the seeded anchor.
    let got = squash(&sql(q));
    assert!(
        got.contains(
            "vlp_v4_start.user_id IN (SELECT DISTINCT v2.user_id AS \"id\" \
             FROM test_integration.users_test AS v0 JOIN vlp_v1_path AS v1"
        ),
        "ClickHouse anchor lost its seed in\n{got}"
    );
}

/// #1443: only a search refuses a later recursion reading it (its steps
/// anti-join it). A plain walk after a plain walk keeps its seed on
/// Databricks, as it answers there: from every node it passes Spark's
/// recursion row limit on graphs the seeded walk answers.
#[test]
fn databricks_walk_after_a_walk_keeps_its_seed() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) MATCH (b)-[:FOLLOWS*1..3]->(c:User) \
         WHERE a.user_id = 4 RETURN count(*) AS c",
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) WHERE a.user_id = 4 WITH b \
         MATCH (b)-[:FOLLOWS*1..3]->(c:User) RETURN count(*) AS c",
    ] {
        let got = squash(&databricks_sql(q, &social()).unwrap());
        let anchor = got
            .rsplit("_path AS (")
            .next()
            .and_then(|a| a.split("UNION ALL").next())
            .unwrap_or_else(|| panic!("no second walk in\n{got}"));
        assert!(
            anchor.contains("IN (SELECT"),
            "the second walk lost its seed in\n{got}"
        );
    }
}

/// #1445: on a dialect whose shortest-path search cannot nest recursions
/// (`nested_recursion: false`, Spark), a union shortest path with a pure
/// length lower-bound condition enumerates its trails in two levels: a
/// fast level bounded at twice the least satisfying length (6 for
/// `length(p) > 2`), then — for the pairs that level did not satisfy
/// (`vlp_v1_remaining`) — the unbounded trails anchored only at their
/// first nodes. The bound is only a fast path: a pair whose shortest
/// satisfying trail is longer (a detour past any static bound) is still
/// answered by the unbounded level, never dropped. ClickHouse
/// (`nested_recursion: true`) keeps its single exhaustive level.
#[test]
fn databricks_union_shortest_path_length_condition_terminates_per_pair() {
    for mode in ["shortestPath", "allShortestPaths"] {
        let q = format!(
            "MATCH p = {mode}((a:User)-[:FOLLOWS|LIKED*]-(b)) \
             WHERE a.user_id = 4 AND length(p) > 2 RETURN count(*) AS c"
        );
        let got = squash(&databricks_sql(&q, &social()).unwrap());
        // The trails anchor stays seeded by the first node's conjuncts.
        assert!(got.contains("user_id = 4"), "{mode}: {got}");
        // The fast level: bounded trails, the only hop bound in the SQL.
        assert!(got.contains("vlp_v1_a_trails"), "{mode}: {got}");
        assert!(got.contains("vp.hop_count < 6"), "{mode}: {got}");
        assert_eq!(
            got.matches("hop_count <").count(),
            1,
            "{mode}: only the fast level may bound hops: {got}"
        );
        // The pairs the fast level left unsatisfied, and the unbounded
        // fallback anchored only at their first nodes.
        assert!(got.contains("vlp_v1_remaining"), "{mode}: {got}");
        assert!(got.contains("vlp_v1_b_trails"), "{mode}: {got}");
        assert!(
            got.contains("IN (SELECT start_id FROM vlp_v1_remaining)"),
            "{mode}: fallback anchor not restricted to remaining pairs: {got}"
        );
        assert!(
            got.contains("IN (SELECT start_id, end_id FROM vlp_v1_remaining)"),
            "{mode}: fallback rows not limited to remaining pairs: {got}"
        );
        // The remaining pairs are the fast trails' pairs with no
        // satisfying fast trail, grouped and marked — over the fast
        // trails only, never the search (Spark refuses that in an
        // anchor).
        assert!(got.contains("HAVING sum(sat) = 0"), "{mode}: {got}");
        assert!(
            !got.contains("GROUP BY vlp_v1_frontier.start_id"),
            "{mode}: {got}"
        );
        // ClickHouse keeps the exhaustive single level, byte for byte the
        // pre-#1445 shape (no ladder CTEs at all).
        let ch = squash(&sql(&q));
        assert!(
            !ch.contains("_remaining"),
            "{mode}: CH gained the ladder: {ch}"
        );
        assert!(
            !ch.contains("_a_trails"),
            "{mode}: CH gained the ladder: {ch}"
        );
        assert!(
            !ch.contains("hop_count <"),
            "{mode}: CH trails bounded: {ch}"
        );
    }
}

/// #1445 minor: a length lower bound at `i64::MAX` must not overflow the
/// `k + 1` step in `length_lower_bound` — the condition simply yields no
/// usable bound, the ladder gate stays closed, and lowering keeps the
/// single exhaustive trails enumeration (loud on Spark, never a panic).
#[test]
fn databricks_union_shortest_path_huge_length_bound_does_not_overflow() {
    let q = "MATCH p = shortestPath((a:User)-[:FOLLOWS|LIKED*]-(b)) \
             WHERE a.user_id = 4 AND length(p) > 9223372036854775807 \
             RETURN count(*) AS c";
    let got = squash(&databricks_sql(q, &social()).unwrap());
    assert!(!got.contains("vlp_v1_remaining"), "ladder opened: {got}");
    assert!(!got.contains("hop_count <"), "trails bounded: {got}");
}

/// #1427: a RETURN's ORDER BY reads a returned path's length (the item's
/// elements are the path's); returned with DISTINCT or an aggregation, as
/// any of its group's (the path, the group's key, determines it).
#[test]
fn order_by_length_of_a_returned_path() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN p ORDER BY length(p)",
        &["ORDER BY v1.hop_count ASC"],
    );
    // A fixed path's length is a constant: no order to apply.
    sql("MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN p ORDER BY length(p) DESC");
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p ORDER BY length(p)",
        &["ORDER BY anyIfOrNull(v1.hop_count, NOT isNull(v1.hop_count)) ASC"],
    );
    // Two walks: their lengths' sum is one aggregate, one row's (review).
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User)-[:FOLLOWS*1..2]->(c:User) \
         RETURN DISTINCT p ORDER BY length(p)",
        &["ORDER BY anyIfOrNull(v1.hop_count + v3.hop_count, NOT isNull(v1.hop_count + v3.hop_count)) ASC"],
    );
    // Its nodes are not the group's columns: refused, not an SQL error.
    for q in [
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p \
         ORDER BY [n IN nodes(p) | n.name]",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN p, count(*) AS c \
         ORDER BY [n IN nodes(p) | n.name]",
    ] {
        assert!(
            translate_bound_plan(q, &social(), &ReadOptions::default()).is_err(),
            "{q}"
        );
    }
    sql("MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH p RETURN p ORDER BY length(p)");
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH p RETURN p ORDER BY length(p)",
        &["ORDER BY w2.v1__hop_count ASC"],
    );
}

/// UNION (S7d): each arm is a CTE of its RETURN's columns in the UNION's
/// order (matched by name); a CTE is the UNION ALL of the arms, each value
/// read as a value of any type; UNION groups rows by Cypher's equality.
#[test]
fn a_union_reads_each_arm_from_its_own_cte() {
    has(
        "MATCH (u:User) RETURN u.name AS n, u.user_id AS i \
         UNION ALL MATCH (p:Post) RETURN p.post_id AS i, p.title AS n",
        &[
            r#"WITH with_w1 AS ( SELECT v0.full_name AS "__cg_w1_c0", v0.user_id AS "__cg_w1_c1" FROM test_integration.users_test AS v0 )"#,
            // The second arm's columns in the UNION's order.
            r#"with_w2 AS ( SELECT v3.post_title AS "__cg_w2_c0", v3.post_id AS "__cg_w2_c1" FROM"#,
            r#"with_w3 AS ( SELECT CAST(w1.__cg_w1_c0, 'Dynamic') AS "__cg_c0", CAST(w1.__cg_w1_c1, 'Dynamic') AS "__cg_c1" FROM with_w1 AS w1 UNION ALL SELECT CAST(w2.__cg_w2_c0, 'Dynamic') AS "__cg_c0", CAST(w2.__cg_w2_c1, 'Dynamic') AS "__cg_c1" FROM with_w2 AS w2 )"#,
            r#"SELECT w3.__cg_c0 AS "n", w3.__cg_c1 AS "i" FROM with_w3 AS w3"#,
        ],
    );
    // UNION: one row per group of equal rows, in no order. A column of
    // scalars is keyed by the plain key (no container to look into, which
    // would be planned for nothing: #1482).
    let got = squash(&sql("RETURN 1 AS a UNION RETURN 1.0 AS a"));
    assert!(
        got.contains(
            r#"SELECT any(w3.__cg_c0) AS "a" FROM with_w3 AS w3 GROUP BY tuple(multiIf(replaceRegexpOne(dynamicType(CAST(w3.__cg_c0, 'Dynamic')), '^LowCardinality\\((.*)\\)$', '\\1') = 'None', '', "#
        ) && got.ends_with(r#"toString(w3.__cg_c0)))"#),
        "{got}"
    );
    assert!(!got.contains("arrayFold"), "{got}");
    // A column of values of no known type (a property, here) may hold a
    // list or a map: the key looks into one.
    let got = squash(&sql(
        "MATCH (u:User) RETURN u.name AS a UNION MATCH (p:Post) RETURN p.post_title AS a",
    ));
    assert!(got.contains("GROUP BY multiIf(((startsWith("), "{got}");
    assert!(got.contains("arrayFold"), "{got}");
    // Three arms; the arms' WITH segments continue the CTE names.
    has(
        "MATCH (u:User) WITH u.name AS n RETURN n UNION ALL RETURN 'x' AS n \
         UNION ALL UNWIND ['y'] AS n RETURN n",
        &[
            "with_w1 AS ( SELECT v0.full_name AS \"v1\"",
            "with_w2 AS ( SELECT w1.v1 AS \"__cg_w2_c0\" FROM with_w1 AS w1 )",
            "with_w3 AS ( SELECT 'x' AS \"__cg_w3_c0\" )",
            "with_w5 AS ( SELECT w4.v4 AS \"__cg_w5_c0\"",
            "FROM with_w5 AS w5 ) SELECT w6.__cg_c0 AS \"n\" FROM with_w6 AS w6",
        ],
    );
}

/// An arm's ORDER BY, SKIP and LIMIT are its own (Neo4j: an ORDER BY /
/// LIMIT after the last arm is that arm's); UNION ALL keeps each arm's rows
/// in turn, in their order.
#[test]
fn a_union_arm_orders_and_pages_its_own_rows() {
    has(
        "MATCH (u:User) RETURN u.name AS n \
         UNION ALL MATCH (u:User) RETURN u.name AS n ORDER BY n DESC LIMIT 2",
        &[
            // The first arm has no order.
            r#"with_w1 AS ( SELECT v0.full_name AS "__cg_w1_c0" FROM test_integration.users_test AS v0 )"#,
            r#"with_w2 AS ( SELECT v2.full_name AS "__cg_w2_c0", v2.full_name AS "__cg_w2_o0" FROM test_integration.users_test AS v2 ORDER BY v2.full_name DESC NULLS FIRST LIMIT 2)"#,
            // Each arm's rows numbered in its order, after its LIMIT.
            r#"SELECT CAST(w1.__cg_w1_c0, 'Dynamic') AS "__cg_c0", 0 AS "__cg_arm", 0 AS "__cg_row" FROM with_w1 AS w1 UNION ALL SELECT CAST(w2.__cg_w2_c0, 'Dynamic') AS "__cg_c0", 1 AS "__cg_arm", row_number() OVER (ORDER BY w2.__cg_w2_o0 DESC NULLS FIRST) AS "__cg_row" FROM with_w2 AS w2"#,
            r#"ORDER BY w3.__cg_arm ASC, w3.__cg_row ASC"#,
        ],
    );
    // An ordered arm with no SKIP / LIMIT needs no ORDER BY in its CTE.
    let got = squash(&sql(
        "RETURN 1 AS n UNION ALL MATCH (u:User) RETURN u.user_id AS n ORDER BY n",
    ));
    assert!(
        got.contains(r#"with_w2 AS ( SELECT v1.user_id AS "__cg_w2_c0", v1.user_id AS "__cg_w2_o0" FROM test_integration.users_test AS v1 )"#),
        "{got}"
    );
    // UNION has no order: the arms export no sort key.
    let got = squash(&sql(
        "RETURN 1 AS n UNION MATCH (u:User) RETURN u.user_id AS n ORDER BY n LIMIT 1",
    ));
    assert!(
        got.contains(r#"with_w2 AS ( SELECT v1.user_id AS "__cg_w2_c0" FROM test_integration.users_test AS v1 ORDER BY v1.user_id ASC LIMIT 1)"#)
            && !got.contains("__cg_arm"),
        "{got}"
    );
}

/// Nodes and relationships keep their columns (one label or type in every
/// arm), and the result shape is the first arm's.
#[test]
fn a_union_of_elements() {
    let (sql, shape) = shaped(
        "MATCH (a:User) RETURN a, a.name AS n UNION MATCH (b:User)-[:FOLLOWS]->(:User) \
         RETURN b.name AS n, b AS a",
        &social(),
    );
    assert_eq!(
        kinds(&shape),
        vec![column("a", user()), column("n", ResultKind::Value)]
    );
    assert!(
        sql.contains(r#"SELECT any(w3.__cg_c0) AS "a.age","#)
            // The node's columns keep their types; the value is any type.
            && sql.contains(r#"SELECT w1.__cg_w1_c0 AS "__cg_c0","#)
            && sql.contains(r#"CAST(w2.__cg_w2_c8, 'Dynamic') AS "__cg_c8", w2.__cg_w2_k0 AS "__cg_k0" FROM with_w2 AS w2"#),
        "{sql}"
    );
    let (_, shape) = shaped(
        "MATCH (:T)-[c:C]->(:T) RETURN c UNION ALL MATCH (:T)-[c:C]->(:T) RETURN c",
        &shapes_schema(),
    );
    assert_eq!(
        shape[0].columns[0],
        ("#fromId_1".to_string(), "c.from_id_1".to_string())
    );
}

/// A map literal's entries are in key order: maps of the same entries are
/// equal (DISTINCT, grouping, UNION), whatever order they were written in.
#[test]
fn a_map_literal_is_in_key_order() {
    // Values keep their types (S7e3).
    has(
        "RETURN {b: 2, a: 1} AS m",
        &["map('a', CAST(1, 'Dynamic'), 'b', CAST(2, 'Dynamic')) AS \"m\""],
    );
}

/// Every arm's RETURN reads the properties of the elements it returns whole
/// (here from an OPTIONAL MATCH's CTE).
#[test]
fn a_union_arm_reads_what_it_returns() {
    has(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) RETURN f AS x \
         UNION MATCH (x:User) RETURN x",
        &[r#"o1.p2_v2_name AS "__cg_w2_c5""#],
    );
}

#[test]
fn a_union_of_columns_read_differently_is_not_lowered() {
    not_lowered(
        "MATCH (a:User) RETURN a AS x UNION MATCH ()-[r:FOLLOWS]->() RETURN r AS x",
        "UNION column `x` of a different kind or label in another arm",
    );
    not_lowered(
        "MATCH (a:User) RETURN a AS x UNION ALL RETURN 1 AS x",
        "UNION column `x` of a different kind or label in another arm",
    );
}

/// UNION groups by each returned element's identity too: rows equal in
/// every returned column can be different relationships (the `edge_id` is
/// not a property).
#[test]
fn a_union_keeps_elements_apart_by_identity() {
    let (sql, _) = shaped(
        "MATCH (:U)-[k:K]->(:U) RETURN k, 1 AS one UNION MATCH (:U)-[k:K]->(:U) RETURN k, 1 AS one",
        &shapes_schema(),
    );
    assert!(
        // Not a text column (#1362 round 2): main's raw identity key.
        sql.contains(r#"'-') AS "__cg_w1_c3", 1 AS "__cg_w1_c4", v1.kid AS "__cg_w1_k0" FROM"#)
            && sql.contains(r#"w2.__cg_w2_k0 AS "__cg_k0" FROM with_w2 AS w2"#)
            // Grouped by every column's key and the identity.
            && sql.contains(r#"SELECT any(w3.__cg_c0) AS "k.from_id","#)
            && sql.contains(r#"GROUP BY multiIf(((startsWith(replaceRegexpOne(dynamicType(CAST(w3.__cg_c0, "#)
            && sql.ends_with(r#"toString(w3.__cg_c4))), w3.__cg_k0"#),
        "{sql}"
    );
    // A relationship of several types is a graph value, whose `elementId`
    // is its ends': its identity is exported too.
    let (sql, _) = shaped(
        "MATCH (:User)-[r:FOLLOWS|LIKED]->() RETURN r \
         UNION MATCH (:User)-[r:LIKED|FOLLOWS]->() WHERE r.follow_date IS NULL RETURN r",
        &social(),
    );
    assert!(
        sql.contains(r#"v1.__cg_rid_0 AS "__cg_w3_k3""#)
            && sql.ends_with(
                "toString(w7.__cg_c0)))), w7.__cg_k0, w7.__cg_k1, w7.__cg_k2, w7.__cg_k3"
            ),
        "{sql}"
    );
    // UNION ALL needs no identity.
    let (sql, _) = shaped(
        "MATCH (:U)-[k:K]->(:U) RETURN k UNION ALL MATCH (:U)-[k:K]->(:U) RETURN k",
        &shapes_schema(),
    );
    assert!(!sql.contains("__cg_k0"), "{sql}");
}

/// #1362 (S15c): plain `UNION` of `[a, b]` and `nodes(p)` (and `[r]` /
/// `relationships(p)`) — both arms' `__cg_k0` spell the canonical identity
/// texts (`walk_key_sql` / `rel_key`, as `path_key` spells them), each
/// wrapped in the distinct key, so the shared list dedups to one row.
#[test]
fn plain_union_of_a_list_literal_and_nodes_p_1362() {
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [a, b] AS l \
         UNION MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN nodes(p) AS l",
    ));
    // The `[a, b]` arm: its tuples mapped to `walk_key_sql` texts, keyed.
    assert!(
        got.contains(
            "dynamicType(CAST(arrayMap(__cg_e -> concat('User', ':', \
             toString(tupleElement(__cg_e, 1))),"
        ),
        "{got}"
    );
    // The `nodes(p)` arm: `path_key`'s texts, keyed alike.
    assert!(
        got.contains("dynamicType(CAST([concat('User', ':', toString("),
        "{got}"
    );
    assert_eq!(got.matches(r#"AS "__cg_w1_k0""#).count(), 1, "{got}");
    assert_eq!(got.matches(r#"AS "__cg_w2_k0""#).count(), 1, "{got}");
    assert!(got.ends_with("w3.__cg_k0"), "{got}");
    // The `relationships(p)` sibling: `rel_key` texts from the tuples.
    let got = squash(&sql(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN [r] AS l \
         UNION MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN relationships(p) AS l",
    ));
    assert!(
        got.contains(
            "dynamicType(CAST(arrayMap(__cg_e -> concat('FOLLOWS:User:User:', \
             toString(tupleElement(__cg_e, 3))),"
        ),
        "{got}"
    );
    assert!(
        got.contains("dynamicType(CAST([concat('FOLLOWS:User:User:', toString("),
        "{got}"
    );
    // Carried by a WITH, the list still registers the canonical texts.
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH [a, b] AS l RETURN l \
         UNION MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN nodes(p) AS l",
    ));
    assert!(
        got.contains(
            "dynamicType(CAST(arrayMap(__cg_e -> concat('User', ':', \
             toString(tupleElement(__cg_e, 1))),"
        ),
        "{got}"
    );
    // UNION ALL exports no identity: its shape is unchanged.
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [a, b] AS l \
         UNION ALL MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN nodes(p) AS l",
    ));
    assert!(!got.contains("__cg_k0"), "{got}");
    assert!(got.contains(r#"AS "__cg_c0""#), "{got}");
}

/// #1360's Day schema (`Date` nodes; `E1` ends `DateTime`, `E2` ends `Date`,
/// types fed by discovery): a walk over `E1|E2` casts both sides' key texts
/// to `DateTime64(3)`, where a tuple arm spells its raw `Date` text.
fn day_walk_schema(datetime_edge: bool) -> GraphSchema {
    let edges = match datetime_edge {
        true => {
            "    - type: E1\n      database: db\n      table: e1\n      from_id: d1\n      \
             to_id: d2\n      from_node: Day\n      to_node: Day\n      \
             auto_discover_columns: true\n      property_mappings: {}\n"
        }
        false => "",
    };
    let config = GraphSchemaConfig::from_yaml_str(&format!(
        "name: lower_day_walk\ngraph_schema:\n  nodes:\n    - label: Day\n      \
         database: db\n      table: days\n      node_id: d\n      \
         auto_discover_columns: true\n      property_mappings: {{}}\n  edges:\n{edges}    \
         - type: E2\n      database: db\n      table: e2\n      from_id: d1\n      \
         to_id: d2\n      from_node: Day\n      to_node: Day\n      \
         auto_discover_columns: true\n      property_mappings: {{}}\n"
    ))
    .unwrap();
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "days",
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new("d".to_string(), "Date".to_string()),
            crate::graph_catalog::column_info::ColumnInfo::new(
                "nm".to_string(),
                "String".to_string(),
            ),
        ],
    );
    let ends = |t: &str| {
        vec![
            crate::graph_catalog::column_info::ColumnInfo::new("d1".to_string(), t.to_string()),
            crate::graph_catalog::column_info::ColumnInfo::new("d2".to_string(), t.to_string()),
        ]
    };
    if datetime_edge {
        columns.insert("db", "e1", ends("DateTime"));
    }
    columns.insert("db", "e2", ends("Date"));
    config.to_graph_schema_with_columns(&columns).unwrap()
}

/// #1362 review: on a `Date` id met by `DateTime` ends, a variable-length
/// arm's walk-key texts are cast (`value.rs` walk columns) where a tuple
/// arm's are raw, so a plain UNION would key the shared list apart and
/// silently return two rows. It is refused loud instead — in a plain UNION
/// arm only: UNION ALL and a standalone RETURN still lower, and a
/// homogeneous `Date` schema (no cast target) still lowers plain.
#[test]
fn plain_union_list_identity_refuses_walk_cast_targets_1362() {
    let schema = day_walk_schema(true);
    let refuse = |q: &str| match translate_bound_plan(q, &schema, &ReadOptions::default()) {
        Err(e) => e,
        Ok(t) => panic!("{q}: expected loud refusal, got:\n{}", t.sql),
    };
    let e = refuse(
        "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
         UNION MATCH p = (a:Day)-[:E1|E2*1..2]->(b:Day) RETURN nodes(p) AS l",
    );
    assert!(e.contains("plain UNION"), "{e}");
    let e = refuse(
        "MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l \
         UNION MATCH p = (a:Day)-[:E1|E2*1..2]->(b:Day) RETURN relationships(p) AS l",
    );
    assert!(e.contains("plain UNION"), "{e}");
    // UNION ALL exports no identity: unchanged, still lowered.
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
             UNION ALL MATCH p = (a:Day)-[:E1|E2*1..2]->(b:Day) RETURN nodes(p) AS l",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(!got.contains("__cg_k0"), "{got}");
    // A standalone list RETURN registers no exported identity: still lowered.
    translate_bound_plan(
        "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l",
        &schema,
        &ReadOptions::default(),
    )
    .unwrap();
    // No mixed end types (node and edge both `Date`): no cast target, plain
    // UNION still lowers with the canonical raw texts keyed.
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Day)-[:E2]->(b:Day) RETURN [a, b] AS l \
             UNION MATCH p = (a:Day)-[:E2]->(b:Day) RETURN nodes(p) AS l",
            &day_walk_schema(false),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains(
            "dynamicType(CAST(arrayMap(__cg_e -> concat('Day', ':', \
             toString(tupleElement(__cg_e, 1))),"
        ),
        "{got}"
    );
}

/// #1362 round 2: the canonical text identity (and its walk-cast refusal)
/// applies only where a plain UNION mixes a built list with a
/// `nodes(p)` / `relationships(p)` arm. When every arm builds its list,
/// the UNION keeps main's keys (the named tuple-list column, raw), so a
/// `Date` id met by `DateTime` ends no longer refuses UNIONs main
/// answers. A mixed arm against a FIXED path (no walk keys to cast)
/// still keys by the canonical texts and lowers.
#[test]
fn plain_union_all_built_lists_keep_main_keys_on_mismatched_ids_1362() {
    let schema = day_walk_schema(true);
    let lower = |q: &str| {
        squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap()
                .sql,
        )
    };
    // Every arm built: main's raw tuple-list identity, no text mapping,
    // no refusal — node lists and relationship lists alike.
    let got = lower(
        "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
         UNION MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l",
    );
    assert!(got.contains(r#"AS "__cg_w1_k0""#), "{got}");
    // The identity is the raw tuple list, not the canonical texts.
    assert!(
        !got.contains("concat('Day', ':', toString(tupleElement(__cg_e, 1)))"),
        "{got}"
    );
    let got = lower(
        "MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l \
         UNION MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l",
    );
    assert!(got.contains(r#"AS "__cg_w1_k0""#), "{got}");
    assert!(
        !got.contains("concat('E1:Day:Day:', toString(tupleElement(__cg_e, 3)))"),
        "{got}"
    );
    // Mixed against a fixed path: the canonical texts, keyed alike.
    let got = lower(
        "MATCH (a:Day)-[:E1]->(b:Day) RETURN [a, b] AS l \
         UNION MATCH p = (a:Day)-[:E1]->(b:Day) RETURN nodes(p) AS l",
    );
    assert!(
        got.contains(
            "dynamicType(CAST(arrayMap(__cg_e -> concat('Day', ':', \
             toString(tupleElement(__cg_e, 1))),"
        ),
        "{got}"
    );
    let got = lower(
        "MATCH (a:Day)-[r:E1]->(b:Day) RETURN [r] AS l \
         UNION MATCH p = (a:Day)-[:E1]->(b:Day) RETURN relationships(p) AS l",
    );
    assert!(
        got.contains("dynamicType(CAST(arrayMap(__cg_e -> concat('E1:Day:Day:',"),
        "{got}"
    );
}

/// S12d: on Spark a UNION's column of values is a VARIANT, grouped by a
/// key of its kind and text (Spark groups no VARIANT): `1` = `1.0`, not
/// `true` or `'1'`.
#[test]
fn databricks_union() {
    let got = squash(&databricks_sql("RETURN 1 AS x UNION RETURN 1.0 AS x", &social()).unwrap());
    for part in [
        "SELECT CAST(w1.__cg_w1_c0 AS VARIANT) AS `__cg_c0` FROM with_w1 AS w1 UNION ALL",
        "SELECT any_value(w3.__cg_c0) AS `x` FROM with_w3 AS w3 GROUP BY CASE WHEN",
        "WHEN schema_of_variant(CAST(w3.__cg_c0 AS VARIANT)) RLIKE '^(TINYINT|SMALLINT|INT|BIGINT)$' \
         THEN concat('n:', CAST(CAST(CAST(w3.__cg_c0 AS VARIANT) AS BIGINT) AS STRING))",
        // Any other number as a Cypher number: its double (review).
        "RLIKE '^(FLOAT|DOUBLE|DECIMAL)' THEN concat('n:', CASE WHEN \
         variant_get(CAST(w3.__cg_c0 AS VARIANT), '$', 'DOUBLE') = \
         floor(variant_get(CAST(w3.__cg_c0 AS VARIANT), '$', 'DOUBLE'))",
        // A list by its elements' keys; any other scalar by its type.
        "concat('l:', to_json(transform(CAST(CAST(w3.__cg_c0 AS VARIANT) AS ARRAY<VARIANT>), \
         __cg_e0 ->",
        "ELSE concat(schema_of_variant(CAST(w3.__cg_c0 AS VARIANT)), ':', \
         CAST(CAST(w3.__cg_c0 AS VARIANT) AS STRING)) END",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

/// S7e1: a list comprehension over values filters and maps by the
/// dialect's spellings; its parameter is printed by its generated name.
#[test]
fn a_list_comprehension_filters_and_maps() {
    has(
        "RETURN [x IN [1, 2, 3] WHERE x > 1 | x * 2] AS l",
        &[r#"SELECT arrayMap(v0 -> v0 * 2, arrayFilter(v1 -> v1 > 1, [1, 2, 3])) AS "l""#],
    );
    // NULL of a NULL list; a comprehension of a comprehension.
    has(
        "WITH [[1, 2], [3]] AS l RETURN [x IN null | x] AS n, [x IN l | [y IN x | y * 10]] AS m",
        &[
            r#"SELECT NULL AS "n", arrayMap(v2 -> arrayMap(v3 -> v3 * 10, v2), [[1, 2], [3]]) AS "m""#,
        ],
    );
    // A property and an aggregate in the list; a column read in the body.
    has(
        "MATCH (a:User) RETURN a.country AS c, [n IN collect(a.name) WHERE n <> a.country] AS l",
        &[
            "arrayFilter(v1 -> v1 <> v0.country, coalesce(groupArray(v0.full_name), [])) AS \"l\"",
            "GROUP BY v0.country",
        ],
    );
    // In a WHERE, and unwound.
    has(
        "UNWIND [x IN range(1, 4) WHERE x % 2 = 0] AS y RETURN y",
        &["ARRAY JOIN arrayFilter(v0 -> v0 % 2 = 0, range(1, (4) + 1)) AS __cg_element"],
    );
}

/// S7e1: ClickHouse holds a comparison as `UInt8`: a list's boolean
/// elements are cast, so the list shows booleans.
#[test]
fn a_list_of_booleans_shows_booleans() {
    has(
        "RETURN [1 > 0, false] AS l, [x IN [1, 2] | x > 1] AS m",
        &[
            r#"[CAST(1 > 0 AS Nullable(Bool)), false] AS "l""#,
            r#"arrayMap(v0 -> CAST(v0 > 1 AS Nullable(Bool)), [1, 2]) AS "m""#,
        ],
    );
    // `DISTINCT` applies to the whole argument (the parser reads it as a
    // prefix of the first operand).
    has(
        "MATCH (a:User) RETURN collect(DISTINCT a.user_id > 3) AS l",
        &[r#"coalesce(groupArray(DISTINCT CAST(v0.user_id > 3 AS Nullable(Bool))), []) AS "l""#],
    );
}

/// S7e1: `collect(DISTINCT x)` over ordered rows keeps each value where it
/// first occurs.
#[test]
fn an_ordered_collect_distinct_keeps_the_first_of_each() {
    has(
        "MATCH (a:User) WITH a ORDER BY a.name RETURN collect(DISTINCT a.country) AS l",
        &[
            "SELECT arrayDistinct(arrayMap(t -> t.2, arraySort(t -> t.1, \
           groupArrayIf((w2.__cg_row, w2.p2_v1_country), NOT isNull(w2.p2_v1_country))))) AS \"l\"",
        ],
    );
}

/// S7e1 review: `+` with a list concatenates (ClickHouse `plus` of arrays
/// adds them element by element); a value is appended as a list of itself,
/// and only when it is never NULL (`[1] + NULL` is NULL in Cypher).
#[test]
fn a_list_plus_concatenates() {
    has(
        "RETURN [x IN [1, 2] | x] + [x IN [3] | x] AS a, [x IN [1] | x] + 3 AS b, \
         [x IN [1] | x] + null AS c",
        &[
            r#"arrayConcat(arrayMap(v0 -> v0, [1, 2]), arrayMap(v1 -> v1, [3])) AS "a""#,
            r#"arrayConcat(arrayMap(v2 -> v2, [1]), [3]) AS "b""#,
            r#"NULL AS "c""#,
        ],
    );
    has(
        "UNWIND [1, 2] AS x RETURN collect(x) + collect(x * 10) AS c",
        &["arrayConcat(arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w1.__o0, w1.v0)"],
    );
    not_lowered(
        "MATCH (a:User) RETURN [x IN [1] | x] + (a.user_id - 1) AS l",
        "`+` of a list and a value that may be NULL",
    );
}

/// S7e1 review: comprehension parameters are printed as written, so the
/// emitter does not take `x = y` for a comparison of nodes.
#[test]
fn comprehension_parameters_compare_as_values() {
    has(
        "RETURN [x IN [1, 2] | [y IN [1, 2] WHERE y <> x]] AS l",
        &[r#"arrayMap(v0 -> arrayFilter(v1 -> v1 <> v0, [1, 2]), [1, 2]) AS "l""#],
    );
}

/// #1377 / #1364 / #1454 (user 2026-10-13): ClickHouse has no NULL array.
/// Where a list's NULL is known, what tells it from `[]` reads that
/// condition, the list as it takes it held with `[]` for NULL; a WITH
/// carries both beside the list as anything else reads it (`{v}__null`,
/// `{v}__held`); the final RETURN returns NULL where the condition holds.
#[test]
fn a_null_list_is_told_by_its_source() {
    has(
        "UNWIND [1, 2] AS x WITH x, CASE WHEN x > 1 THEN [x] END AS l \
         RETURN l, l IS NULL AS n, size(l) AS s, l + [9] AS p, {k: l} AS m",
        &[
            r#"CASE WHEN w1.v0 > 1 THEN [w1.v0] END AS "v2""#,
            r#"CASE WHEN w1.v0 > 1 THEN false ELSE true END AS "v2__null""#,
            r#"CASE WHEN w1.v0 > 1 THEN [w1.v0] ELSE [] END AS "v2__held""#,
            r#"if(w2.v2__null, NULL, CAST(w2.v2__held, 'Dynamic')) AS "l""#,
            r#"w2.v2__null AS "n""#,
            r#"CASE WHEN w2.v2__null THEN NULL ELSE length(w2.v2__held) END AS "s""#,
            "arrayFilter(__cg_e -> NOT (w2.v2__null), arrayConcat(w2.v2__held, [9]))",
            // Anything else reads the list as it always did.
            r#"map('k', CAST(w2.v2, 'Dynamic')) AS "m""#,
        ],
    );
    // count() / collect() skip it; grouped by it too.
    has(
        "UNWIND [1, 2] AS x WITH CASE WHEN x > 1 THEN [x] END AS l \
         RETURN count(l) AS c, count(DISTINCT l) AS d, collect(l) AS cl",
        &[
            r#"count(CASE WHEN w2.v1__null THEN NULL ELSE 1 END) AS "c""#,
            r#"length(arrayDistinct(groupArrayIf(w2.v1__held, NOT w2.v1__null))) AS "d""#,
            r#"groupArrayIf((w2.__o0, w2.v1__held), NOT w2.v1__null))), []) AS "cl""#,
        ],
    );
    has(
        "UNWIND [1, 2] AS x WITH CASE WHEN x > 1 THEN [x] END AS l RETURN l, count(*) AS c",
        &[
            r#"any(if(w2.v1__null, NULL, CAST(w2.v1__held, 'Dynamic'))) AS "l""#,
            "toString(w2.v1__held)))), w2.v1__null",
        ],
    );
    // split() of a CASE's NULL: NULL; of a column, as it always was.
    has(
        "UNWIND [1, 2] AS x RETURN split(CASE WHEN x > 1 THEN 'a,b' END, ',') IS NULL AS n, \
         split(toString(x), ',') AS t",
        &[
            r#"CASE WHEN w1.v0 > 1 THEN false ELSE true END AS "n""#,
            r#"splitByString(',', toString(w1.v0)) AS "t""#,
        ],
    );
    // ORDER BY: NULL last ascending (its condition first); reduce() over
    // it NULL; carried into an OPTIONAL MATCH and joined on.
    has(
        "UNWIND [1, 2] AS x WITH split(CASE WHEN x > 1 THEN 'a,b' END, ',') AS l \
         RETURN reduce(t = '', y IN l | t + y) AS r ORDER BY l",
        &[
            "CASE WHEN w2.v1__null THEN NULL ELSE arrayFold(",
            "ORDER BY w2.v1__null ASC, w2.v1 ASC",
        ],
    );
    has(
        "UNWIND [1, 2] AS x WITH x, split(CASE WHEN x > 1 THEN 'a,b' END, ',') AS l \
         OPTIONAL MATCH (u:User) WHERE u.user_id = 1 AND l IS NULL RETURN x, u.name",
        &[
            "d3.v2__null",
            "(w2.v2__null = o4.v2__null OR (w2.v2__null IS NULL AND o4.v2__null IS NULL))",
        ],
    );
    // A grouping projection's WHERE (HAVING) / ORDER BY read its item's
    // group: any one of the held lists, and the flag, a key (review).
    has(
        "UNWIND [1, 2] AS x WITH CASE WHEN x > 1 THEN [x] END AS l, count(*) AS c \
         WHERE size(l) > 0 RETURN l, c",
        &[
            "HAVING CASE WHEN CASE WHEN w1.v0 > 1 THEN false ELSE true END THEN NULL ELSE \
           length(any(CASE WHEN w1.v0 > 1 THEN [w1.v0] ELSE [] END)) END > 0",
        ],
    );
    // max() of a group with no list that is not NULL: NULL.
    has(
        "UNWIND [1, 2] AS x WITH x % 2 AS g, CASE WHEN x > 5 THEN [x] END AS l \
         RETURN g, max(l) AS m",
        &[
            "if(count(CASE WHEN w2.v2__null THEN NULL ELSE 1 END) = 0, NULL, \
             CAST(maxIf(w2.v2__held, NOT w2.v2__null), 'Dynamic')) AS \"m\"",
        ],
    );
    // A DISTINCT's sort key of a list item is no grouping key (it is an
    // `any()`; main failed with it in the GROUP BY).
    let got = squash(&sql(
        "MATCH (u:User) WITH DISTINCT [u.name] AS l ORDER BY l LIMIT 2 RETURN l",
    ));
    assert!(got.contains(r#"any([v0.full_name])"#), "{got}");
    assert!(!got.contains("GROUP BY any("), "{got}");
    // (As on `main`: the DISTINCT's group is not keyed by the list read back.)
    assert!(
        !got.contains("GROUP BY multiIf(((startsWith(replaceRegexpOne(dynamicType(CAST(any("),
        "{got}"
    );
    assert!(!got.contains("toString([v0.full_name]))), any("), "{got}");
    // Not held outside a reader: inside a list a NULL stays NULL (review).
    has(
        "UNWIND [1, 2] AS x RETURN [CASE WHEN x > 1 THEN [x] END, [5]] AS ll",
        &["[CASE WHEN w1.v0 > 1 THEN [w1.v0] END, [5]]"],
    );
    // A list that is never NULL: no condition.
    has(
        "UNWIND [1, 2] AS x WITH collect(x) AS l RETURN l IS NULL AS n, size(l) AS s",
        &[
            r#"CAST(false AS Nullable(Bool)) AS "n""#,
            r#"length(w2.v1) AS "s""#,
        ],
    );
}

/// #1491: a list of one comparable type keeps ClickHouse's native ORDER BY,
/// which orders `[3]` before `[12]`; only a list of mixed element types —
/// which ClickHouse refuses (Code 44/386) — gets the dialect's element-order
/// key (type rank, then the value in its own type).
#[test]
fn a_single_type_list_orders_natively_and_a_mixed_one_by_an_element_key() {
    let got = squash(&sql(
        "UNWIND [1, 2] AS x WITH [x * 3] AS l RETURN l ORDER BY l",
    ));
    assert!(got.contains("ORDER BY w2.v1 ASC"), "{got}");
    assert!(!got.contains("arrayMap(x -> tuple(multiIf("), "{got}");

    // The maintained example: a list of a string and a number (their column
    // types are not declared here, so it is not one comparable type).
    let got = squash(&sql(
        "MATCH (u:User) WITH [u.name, u.age] AS l RETURN l ORDER BY l",
    ));
    assert!(
        got.contains("ORDER BY arrayMap(x -> tuple(multiIf("),
        "{got}"
    );
    assert!(got.contains("'Array(Dynamic)')) ASC"), "{got}");
    // Numbers order numerically inside the key (a float first, then the exact
    // value), not by the text that put `[12]` before `[3]`.
    assert!(
        got.contains("ifNull(toFloat64OrNull(toString(x)), 0)"),
        "{got}"
    );
    assert!(
        got.contains("ifNull(toDecimal256OrNull(toString(x), 18), 0)"),
        "{got}"
    );
    assert!(!got.contains("ORDER BY w1.v1 ASC"), "{got}");
}

/// #1491 review: a list whose one element type is known keeps the native
/// ORDER BY even when `Kind` does not know it: `collect()` of a `Map` column
/// (whose map elements ordered numerically on main, not by text), and a
/// one-element list (`[u.name]`, 3 KB of SQL on main, not 7.5 KB).
#[test]
fn a_known_one_element_type_keeps_the_native_order_by_1491() {
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_order_one_type
graph_schema:
  nodes:
    - label: U
      database: db
      table: us
      node_id: id
      property_mappings: {id: id, name: name, m: m, dm: dm}
      column_types: {id: UInt64, name: String, m: 'Map(String, Int64)', dm: 'Map(String, Dynamic)'}
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    // A list of maps of one value type: ClickHouse orders it natively,
    // numerically, as main did.
    for q in [
        "MATCH (u:U) RETURN collect(u.m) AS l ORDER BY l",
        "MATCH (u:U) WITH collect(u.m) AS l ORDER BY l RETURN l",
        "MATCH (u:U) WITH DISTINCT [u.name] AS l ORDER BY l LIMIT 2 RETURN l",
        "MATCH (u:U) RETURN [u.name] AS l ORDER BY l",
    ] {
        let (sql, _) = shaped(q, &schema);
        assert!(
            sql.contains("ORDER BY") && !sql.contains("arrayMap(x -> tuple("),
            "{q}: {sql}"
        );
    }
    // A map of Dynamic values, and a list whose element type was not read:
    // only the key can order them.
    let (sql, _) = shaped("MATCH (u:U) RETURN collect(u.dm) AS l ORDER BY l", &schema);
    assert!(sql.contains("arrayMap(x -> tuple("), "{sql}");
    let untyped = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_order_one_type_untyped
graph_schema:
  nodes:
    - label: U
      database: db
      table: us
      node_id: id
      property_mappings: {id: id, name: name}
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let (sql, _) = shaped("MATCH (u:U) RETURN [u.name] AS l ORDER BY l", &untyped);
    assert!(sql.contains("arrayMap(x -> tuple("), "{sql}");
}

/// #1423: `x IN` a list expression is three-valued, as for a list of items
/// (ClickHouse's `x IN l` is false where an element is NULL): NULL where no
/// element is `x` and one is NULL, or `x` is NULL and the list is not empty.
#[test]
fn in_a_list_expression_is_three_valued() {
    let l = "arrayMap(v1 -> v1, [1, NULL])";
    has(
        "UNWIND [2] AS x RETURN x IN [y IN [1, null] | y] AS a",
        &[&format!(
            "CASE WHEN length({l}) = 0 THEN false \
             WHEN (w1.v0) IS NULL THEN NULL WHEN has({l}, w1.v0) THEN true \
             WHEN length(arrayFilter(__cg_in -> __cg_in IS NULL, {l})) > 0 THEN NULL \
             ELSE false END"
        )],
    );
    has(
        "UNWIND [2] AS x RETURN x NOT IN [y IN [1] | y] AS a",
        &[
            "length(arrayMap(v1 -> v1, [1])) = 0 THEN true",
            "has(arrayMap(v1 -> v1, [1]), w1.v0) THEN false",
            "THEN NULL ELSE true END",
        ],
    );
    // A filter's `x IN l` (through ANDs only) is ClickHouse's own: NULL and
    // false drop the row alike, and a walk's start reads it (review).
    has(
        "MATCH (u:User) WHERE u.age > 1 AND u.user_id IN [y IN [1, null] | y] \
         AND NOT u.user_id IN [y IN [2] | y] RETURN u.name",
        &[
            "v0.user_id IN arrayMap(v1 -> v1, [1, NULL])",
            "NOT CAST(CASE WHEN length(arrayMap(v2 -> v2, [2])) = 0",
        ],
    );
    has(
        "MATCH (a:User)-[:FOLLOWS*1..3]->(b:User) WHERE a.user_id IN $ids RETURN count(*)",
        &["WHERE (start_node.user_id IN $ids)"],
    );
    // A NULL value is not looked up (Spark refuses a NULL-typed one).
    has(
        "RETURN null IN [y IN [1] | y] AS a",
        &["CASE WHEN length(arrayMap(v0 -> v0, [1])) = 0 THEN false ELSE NULL END"],
    );
    // A NULL list (held as `[]`, `null_list.rs`): NULL by its source.
    has(
        "UNWIND [1, 2] AS x WITH x, CASE WHEN x > 1 THEN [x] END AS l RETURN 5 IN l AS i",
        &["CASE WHEN w2.v2__null THEN NULL WHEN length(w2.v2__held) = 0 THEN false"],
    );
    // `null IN []` is false; `x IN null` is NULL.
    has(
        "UNWIND [2, null] AS x RETURN x IN [] AS a, NOT x IN [] AS b, x IN null AS c",
        &[
            r#"CAST(false AS Nullable(Bool)) AS "a""#,
            r#"CAST(NOT false AS Nullable(Bool)) AS "b""#,
            r#"NULL AS "c""#,
        ],
    );
}

/// As in Neo4j: an aggregate is not evaluated per list element.
#[test]
fn an_aggregate_inside_a_comprehension_is_an_error() {
    not_lowered(
        "MATCH (a:User) RETURN [x IN collect(a.user_id) | x * count(*)] AS l",
        "Can't use aggregating expressions inside of expressions executing over lists",
    );
}

/// S7e2a: a list of nodes is an array of tuples of each node's id and
/// declared properties; an unwound element's property is its slot.
#[test]
fn a_list_of_nodes_holds_tuples_of_their_columns() {
    has(
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x RETURN x.name AS n",
        &[
            "SELECT groupArrayIf(tuple(v0.user_id, v0.age, v0.city, v0.country, \
             v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), \
             NOT isNull(v0.user_id)) AS \"v1\" FROM test_integration.users_test AS v0",
            "ARRAY JOIN w1.v1 AS __cg_element",
            r#"SELECT tupleElement(w2.v2, 7) AS "n""#,
        ],
    );
    // A fixed path's nodes, in a comprehension.
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN [n IN nodes(p) WHERE n.age > 30 | n.name] AS ns",
        &["arrayMap(v4 -> tupleElement(v4, 7), arrayFilter(v5 -> tupleElement(v5, 2) > 30, \
           [tuple(v0.user_id, "],
    );
    // An element equals a node of the relation by identity.
    has(
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x MATCH (b:User) WHERE b = x \
         RETURN count(*) AS c",
        &["WHERE v3.user_id = tupleElement(w2.v2, 1)"],
    );
    // Returned, the list is its nodes' values.
    has(
        "MATCH (a:User) RETURN collect(a) AS l",
        &[
            "arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1)), NULL, CAST(map('elementId', \
           CAST(concat('User:', toString(tupleElement(__cg_e, 1)), '-'), 'Dynamic')",
        ],
    );
}

/// S7e2a refusals: the tuples carry declared properties only. (An element
/// out of a list's range is NULL since S15b, #1378.)
#[test]
fn what_a_list_of_nodes_does_not_lower_yet() {
    not_lowered(
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x RETURN x.nope AS n",
        "an undeclared property of a list's node or relationship",
    );
    // (`head`/`last`/`tail`/`reverse` of a list of nodes lower since the
    // #1378 residuals, `head_last_and_tail_of_lists_of_nodes_1378` and
    // `reverse_of_lists_of_nodes_1378b`.)
    not_lowered(
        "MATCH (a:User), (b:User) RETURN coalesce(a, b) AS n",
        "coalesce() of nodes or relationships of a list",
    );
    // `length()` of a list other than a path's nodes / relationships (S11a
    // reads those as their size): Neo4j 5 refuses it, and the legacy
    // pipeline fails on a variable-length relationship's.
    not_lowered(
        "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) RETURN length(r) AS l",
        "length() of nodes or relationships of a list",
    );
    not_lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN length(collect(b)) AS l",
        "length() of nodes or relationships of a list",
    );
}

/// S7e2a review, updated by S15a (#1380): a list mixing labels (or types)
/// as a RETURN/WITH item lowers as graph values (below); mixing a node
/// with a relationship or with a value, and the loud contexts (grouping /
/// DISTINCT key, ORDER BY, `+`, IN, a property of a mixed element), stay
/// refused by name.
#[test]
fn a_list_mixing_labels_or_values_is_not_lowered() {
    for q in [
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN [a, r] AS l",
        "MATCH (a:User) RETURN [a, 1] AS l",
        "MATCH (a:User) RETURN [a.name, a] AS l",
        "MATCH (a:User), (p:Post) RETURN size([a, p]) AS n",
        "MATCH (a:User), (p:Post) RETURN DISTINCT [a, p] AS l",
        "MATCH (a:User), (p:Post) RETURN [a, p] AS l, count(*) AS c",
        "MATCH (a:User), (p:Post) RETURN [a, p] AS l ORDER BY l",
        "MATCH (a:User), (p:Post) WITH [a, p] AS l RETURN l[0].name AS n",
    ] {
        not_lowered(
            q,
            "a list of nodes or relationships of several labels or types",
        );
    }
    not_lowered(
        "MATCH (a:User), (p:Post) WITH a, [a, p] AS l RETURN a IN l AS x",
        "IN of a list of nodes or relationships of several labels",
    );
    not_lowered(
        "MATCH (a:User), (p:Post) RETURN size(collect(a) + collect(p)) AS n",
        "`+` of lists of nodes or relationships of different labels or types",
    );
    // (`ORDER BY x` of an unwound node lowers since #1378c:
    // `order_by_lists_of_nodes_1378c`.)
}

/// S15a review (#1380): relationships of one type but several definitions
/// (`R` from A to B and from A to C) in a list carried by a WITH: a
/// property of an element and ORDER BY the list stay refused by name in
/// the later segment (their scans are gone there). The same definition
/// twice keeps the tuple spelling and its property read.
#[test]
fn mixed_definitions_of_one_rel_type_stay_loud_after_a_with_1380() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: multi_def_rel
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      property_mappings: {id: id}
    - label: B
      database: db
      table: b
      node_id: id
      property_mappings: {id: id}
    - label: C
      database: db
      table: c
      node_id: id
      property_mappings: {id: id}
  edges:
    - type: R
      database: db
      table: r_ab
      from_id: from_id
      to_id: to_id
      from_node: A
      to_node: B
      property_mappings: {since: since}
    - type: R
      database: db
      table: r_ac
      from_id: from_id
      to_id: to_id
      from_node: A
      to_node: C
      property_mappings: {since: since}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let lowered = |q: &str| {
        translate_bound_plan(q, &schema, &ReadOptions::default())
            .map(|t| t.sql)
            .map_err(|e| e.to_string())
    };
    for q in [
        "MATCH (a:A)-[r1:R]->(b:B), (a)-[r2:R]->(c:C) WITH [r1, r2] AS l RETURN l[0].since AS s",
        "MATCH (a:A)-[r1:R]->(b:B), (a)-[r2:R]->(c:C) WITH [r1, r2] AS l RETURN l ORDER BY l",
    ] {
        match lowered(q) {
            Err(e) if e.contains("several labels or types") => {}
            other => panic!("{q}: expected refused by name, got {other:?}"),
        }
    }
    // One definition twice: the tuple list and its property lower.
    assert!(lowered(
        "MATCH (a:A)-[r1:R]->(b:B), (a)-[r2:R]->(b2:B) WITH [r1, r2] AS l \
             RETURN l[0].since AS s"
    )
    .is_ok());
}

/// S15a (#1380): a list of nodes of several labels returned (or carried by
/// a WITH) is spelled as graph values, each element by its own label's
/// map; a list of one label's spellings is unchanged.
#[test]
fn a_list_of_nodes_of_several_labels_returns_their_values_1380() {
    has(
        "MATCH (a:User), (p:Post) RETURN [a, p] AS l",
        &["'User:'", "'Post:'"],
    );
    has(
        "MATCH (a:User)-[:LIKED]->(x:Post) RETURN [a, x] AS l",
        &["'User:'", "'Post:'"],
    );
    sql("MATCH (a:User), (p:Post) WITH [a, p] AS l RETURN l");
    sql("MATCH (a:User), (p:Post) RETURN [[a], [p]] AS l");
    sql("MATCH (a:User), (p:Post) RETURN collect([a, p]) AS l");
    // One label's list keeps the tuple spelling, mapped to values.
    has(
        "MATCH (a:User), (b:User) RETURN [a, b] AS l",
        &["arrayMap(__cg_e ->"],
    );
}

/// S15a (#1380): `collect(nodes(p))` of a mixed path collects the path's
/// values (lists of maps), never tuples.
#[test]
fn collect_nodes_of_a_mixed_path_returns_their_values_1380() {
    has(
        "MATCH p = (a:User)-[:LIKED]->(x:Post) RETURN collect(nodes(p)) AS nss",
        &["'User:'", "'Post:'"],
    );
    sql("MATCH p = (a:User)-[:LIKED]->(x:Post) WITH collect(nodes(p)) AS nss RETURN nss");
    sql("MATCH p = (a:User)-[:FOLLOWS|AUTHORED*1..2]->(b) RETURN collect(nodes(p)) AS nss");
    sql("MATCH p = (a:User)-[:LIKED]->(x:Post) RETURN collect(relationships(p)) AS rss");
    // One label's path keeps the tuple spelling.
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN collect(nodes(p)) AS nss",
        &["arrayMap(__cg_e -> arrayMap(__cg_e1 ->"],
    );
}

/// S7e2a review: a property declared boolean on an integer column is cast
/// in the tuple, as a returned column is.
#[test]
fn a_listed_boolean_property_is_cast() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: listed_bool
graph_schema:
  nodes:
    - label: P
      database: db
      table: p
      node_id: id
      property_mappings: { id: id, ok: ok_flag }
      property_types: { ok: boolean }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH (p:P) WITH collect(p) AS l UNWIND l AS x RETURN x.ok AS ok",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("tuple(v0.id, v0.id, CAST(v0.ok_flag AS Nullable(Bool)))"),
        "{got}"
    );
}

/// S7e2b: a walk of one definition carries its nodes / relationships as
/// element tuples when they are read as a list's elements; the empty list
/// a zero arm starts from has their type.
#[test]
fn a_walk_carries_its_elements_as_tuples() {
    has(
        "MATCH p = (a:User)-[:FOLLOWS*0..2]->(b:User) RETURN [r IN relationships(p) | r.follow_date] AS d",
        &[
            "(SELECT groupArray(tuple(__cg_none.follower_id, __cg_none.followed_id, \
             __cg_none.follow_id, __cg_none.follow_date)) FROM test_integration.user_follows_test \
             AS __cg_none WHERE 0) as path_rel_tuples",
            "[tuple(rel.follower_id, rel.followed_id, rel.follow_id, rel.follow_date), \
             tuple(rel_2.follower_id, rel_2.followed_id, rel_2.follow_id, rel_2.follow_date)] \
             as path_rel_tuples",
        ],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN [n IN nodes(p) | n.name] AS ns",
        &[
            "arrayConcat([tuple(v0.user_id, ",
            "arraySlice(v1.path_node_tuples, 2))",
        ],
    );
    // A shortest path's search carries them too.
    has(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*]->(b:User)) RETURN [n IN nodes(p) | n.name] AS ns",
        &["(SELECT groupArray(tuple(__cg_none.user_id, ", "AS path_node_tuples"],
    );
    // A MATCH condition reads them (before the walk is built).
    has(
        "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) WHERE size([x IN r WHERE x.follow_date IS NULL]) = 0 \
         RETURN a.name",
        &["WHERE length(arrayFilter(v3 -> tupleElement(v3, 4) IS NULL, v1.path_rel_tuples))"],
    );
    // Returned as a value, a walk's nodes stay values (no tuples).
    let got = squash(&sql(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN nodes(p) AS ns",
    ));
    assert!(!got.contains("path_node_tuples"), "{got}");
}

/// S7e2b review, S8d2c: a walk whose relationships have a composite
/// `edge_id` carries them as tuples with a slot per column, read as a
/// list's elements.
#[test]
fn a_walk_of_a_composite_edge_id_carries_its_tuples() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: composite_edge
graph_schema:
  nodes:
    - label: U
      database: db
      table: u
      node_id: id
      property_mappings: { id: id }
  edges:
    - type: F
      database: db
      table: f
      from_id: a
      to_id: b
      edge_id: [a, b]
      from_node: U
      to_node: U
      property_mappings: { since: since }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let lower = |q: &str| translate_bound_plan(q, &schema, &ReadOptions::default());
    let got = lower("MATCH p = (a:U)-[:F*1..2]->(b:U) WITH relationships(p) AS rs RETURN rs")
        .map(|t| squash(&t.sql));
    // A composite `edge_id` has a tuple layout (a slot per column, S8d2c).
    assert!(
        matches!(&got, Ok(sql) if sql.contains("path_rel_tuples")),
        "{got:?}"
    );
    // Its relationships' properties are their slots.
    let got =
        lower("MATCH p = (a:U)-[:F*1..2]->(b:U) RETURN [r IN relationships(p) | r.since] AS s")
            .map(|t| squash(&t.sql));
    assert!(
        matches!(&got, Ok(sql) if sql.contains("tupleElement(v4, 5)")),
        "{got:?}"
    );
}

/// S7e3: a map literal is a `Map(String, Dynamic)` (as a graph value, S6c):
/// its values keep their types, maps of any keys are of one type; a map
/// that is a temporal or spatial constructor's argument stays as the
/// constructor reads it. A map's values are held as values of any type, so
/// reading one (`m.k`), comparing, sorting or aggregating maps is not
/// lowered (each would compare, sort or count unlike the value's own type).
#[test]
fn a_map_keeps_its_values_types() {
    has(
        "WITH {b: 'x', a: 1} AS m RETURN m",
        &["map('a', CAST(1, 'Dynamic'), 'b', CAST('x', 'Dynamic')) AS \"v0\""],
    );
    // Maps of different keys in one list keep their own keys.
    has(
        "UNWIND [{a: 1}, {b: 2}] AS m RETURN m",
        &["ARRAY JOIN [map('a', CAST(1, 'Dynamic')), map('b', CAST(2, 'Dynamic'))]"],
    );
    has(
        "RETURN {ok: 1 > 0} AS m, {} AS e",
        &[
            "map('ok', CAST(CAST(1 > 0 AS Nullable(Bool)), 'Dynamic'))",
            "CAST(CAST(map(), 'Map(String, String)'), 'Map(String, Dynamic)') AS \"e\"",
        ],
    );
    // Grouped and made distinct by S7d's DISTINCT key: `1` and `1.0` are
    // one.
    has(
        "MATCH (a:User) RETURN DISTINCT {c: a.country} AS m",
        &["toString(map('c', CAST(v0.country, 'Dynamic')))"],
    );
    has(
        "MATCH (a:User) RETURN a.name AS n, collect({c: a.country}) AS l",
        &["groupArray(map('c', CAST(v0.country, 'Dynamic')))"],
    );
    let got = squash(&sql("RETURN duration({days: 5}) AS d"));
    assert!(!got.contains("'Dynamic'"), "{got}");
    has(
        "WITH {b: 1, a: 2} AS m RETURN keys(m) AS k",
        &["mapKeys(w1.v0) AS \"k\""],
    );
    // A key of a map a WITH projected: the key's own column (S11m).
    has(
        "MATCH (u:User) WITH {n: u.name, k: u.user_id} AS m WHERE m.k > 5 \
         RETURN m.n AS n, m['k'] AS k, m.missing AS z",
        &[
            r#"v0.full_name AS "v1__k0""#,
            r#"v0.user_id AS "v1__k1""#,
            "WHERE v0.user_id > 5",
            r#"w1.v1__k0 AS "n", w1.v1__k1 AS "k", NULL AS "z""#,
        ],
    );
    // Through another WITH, and constant keys as they are.
    has(
        "MATCH (u:User) WITH {a: 1, n: u.name} AS m WITH m RETURN m.a AS a, m.n AS n",
        &[r#"w1.v1__k1 AS "v2__k1""#, r#"1 AS "a", w2.v2__k1 AS "n""#],
    );
    // Grouped by the map, its own HAVING / ORDER BY read any one of its
    // group's keys (review: a raw key there is not an aggregate).
    has(
        "MATCH (u:User) WITH {c: u.country} AS m, count(*) AS n WHERE m.c <> 'UK' \
         RETURN m.c AS c, n",
        &["HAVING any(v0.country) <> 'UK'"],
    );
    for (q, why) in [
        // A key of a key's value: not carried (review: read as NULL).
        (
            "MATCH (u:User) WITH {inner: {n: u.name}} AS m RETURN m.inner.n AS n",
            "a property of a map",
        ),
        (
            "WITH {days: 5} AS m RETURN duration(m) AS d",
            "duration() of a map",
        ),
        (
            "RETURN {a: 1} = {a: 1.0} AS e",
            "a comparison or operator over maps",
        ),
        (
            "WITH {a: 1} AS m RETURN m IN [m] AS e",
            "a comparison or operator over maps",
        ),
        (
            "MATCH (a:User) RETURN a.name AS n ORDER BY {c: a.country}",
            "ORDER BY a map",
        ),
        (
            "MATCH (a:User) RETURN collect(DISTINCT {c: a.country}) AS l",
            "collect() of maps",
        ),
        ("RETURN size({a: 1}) AS s", "size() of a map"),
    ] {
        not_lowered(q, why);
    }
}

/// A map's keys through UNWIND: where the list says what each key's value is,
/// `m.k` and `m['k']` read it as that type. A `Dynamic` read could not be
/// ordered, grouped, summed or `IN`-tested, and as a join key it matched no
/// row on ClickHouse 25.8 (and was Code 44 on 26.7).
#[test]
fn a_map_unwound_reads_its_keys_as_the_type_the_list_gives_them() {
    has(
        "UNWIND [{a: 1, s: 'x', f: -1.5, b: true}] AS m \
         RETURN m.a AS a, m['s'] AS s, m.f AS f, m.b AS b",
        &[
            r#"CAST(w1.v0['a'] AS Nullable(Int64)) AS "a""#,
            r#"CAST(w1.v0['s'] AS Nullable(String)) AS "s""#,
            r#"CAST(w1.v0['f'] AS Nullable(Float64)) AS "f""#,
            r#"CAST(w1.v0['b'] AS Nullable(Bool)) AS "b""#,
        ],
    );
    // A key a row's map lacks is NULL there (typed by the maps that have
    // it); one no map has, or one that is always NULL, is NULL.
    has(
        "UNWIND [{a: 1}, {b: 'x'}, {n: null}] AS m \
         RETURN m.a AS a, m.b AS b, m.n AS n, m.c AS c",
        &[
            r#"CAST(w1.v0['a'] AS Nullable(Int64)) AS "a""#,
            r#"CAST(w1.v0['b'] AS Nullable(String)) AS "b""#,
            r#"NULL AS "n", NULL AS "c""#,
        ],
    );
    // The key as a join key (the blocking case of #1587): typed, so the
    // join is on an `Int64`, whichever way the key reaches the MATCH.
    let join = "WHERE v1.user_id = CAST(w1.v0['id'] AS Nullable(Int64))";
    has(
        "UNWIND [{id: 1}, {id: 2}] AS m MATCH (u:User) WHERE u.user_id = m.id RETURN u.name AS n",
        &[join],
    );
    has(
        "UNWIND [{id: 1}, {id: 2}] AS m MATCH (u:User {user_id: m.id}) RETURN u.name AS n",
        &[join],
    );
    // Ordered, grouped: ClickHouse refuses a `Dynamic` there.
    has(
        "UNWIND [{a: 1}, {a: 2}] AS m RETURN m.a AS a, count(*) AS c ORDER BY a",
        &[
            "GROUP BY CAST(w1.v0['a'] AS Nullable(Int64))",
            "ORDER BY CAST(w1.v0['a'] AS Nullable(Int64)) ASC",
        ],
    );
    // A key with a backslash or a quote is read by its value, not its
    // Cypher text (`m['a\\b']` is the key `a\b`): the read names the key
    // the map was built with, or it would be NULL.
    has(
        r#"UNWIND [{`a\b`: 1, `it's`: 2}] AS m
           RETURN m.`a\b` AS x, m['a\\b'] AS y, m['it\'s'] AS z"#,
        &[
            r#"map('a\\b', CAST(1, 'Dynamic'), 'it\'s', CAST(2, 'Dynamic'))"#,
            r#"CAST(w1.v0['a\\b'] AS Nullable(Int64)) AS "x""#,
            r#"CAST(w1.v0['a\\b'] AS Nullable(Int64)) AS "y""#,
            r#"CAST(w1.v0['it''s'] AS Nullable(Int64)) AS "z""#,
        ],
    );
    // The same of a map a WITH holds (its key read was NULL before).
    has(
        r#"WITH {`a\b`: 1} AS m RETURN m['a\\b'] AS x"#,
        &[r#"1 AS "x""#],
    );
    // Through a WITH, the key stays typed (its own column).
    has(
        "UNWIND [{a: 1}] AS m WITH m RETURN m.a AS a",
        &[
            r#"CAST(w1.v0['a'] AS Nullable(Int64)) AS "v1__k0""#,
            r#"w2.v1__k0 AS "a""#,
        ],
    );
}

/// A key whose type the list does not give is not read: `m.k` is refused as
/// before, rather than read as a `Dynamic`. The values of a key that differ
/// in type, a value that is not a literal or a plain column's property, and
/// a list that is not written out (a concatenation, a function's result).
#[test]
fn a_map_unwound_refuses_a_key_whose_type_is_not_given() {
    for q in [
        // A number and a string, an integer and a float: no one type.
        "UNWIND [{a: 1}, {a: 'x'}] AS m RETURN m.a AS a",
        "UNWIND [{a: 1}, {a: 1.5}] AS m RETURN m.a AS a",
        // The same, as the key of a join (the silent case on 25.8).
        "UNWIND [{a: 1}, {a: 'x'}] AS m MATCH (u:User) WHERE u.user_id = m.a RETURN u.name AS n",
        // Values of kinds not read back: a list, a map, a date.
        "UNWIND [{a: [1]}] AS m RETURN m.a AS a",
        "UNWIND [{a: {b: 1}}] AS m RETURN m.a.b AS a",
        "UNWIND [{a: date('2020-01-01')}] AS m RETURN m.a AS a",
        // A value of an unwound variable, a function.
        "UNWIND range(1, 3) AS i UNWIND [{a: i}] AS m RETURN m.a AS a",
        "UNWIND [{a: toInteger('1')}] AS m RETURN m.a AS a",
        // A list not written out.
        "UNWIND [{a: 1}] + [{a: 2}] AS m RETURN m.a AS a",
        // A property whose column type is not known (the test schema
        // declares none).
        "MATCH (u:User) WITH collect({a: u.name}) AS ms UNWIND ms AS m RETURN m.a AS a",
    ] {
        not_lowered(q, "a property of a map");
    }
    // The map itself, as before.
    has(
        "UNWIND [{a: 1}, {a: 'x'}] AS m RETURN m, keys(m) AS k",
        &["ARRAY JOIN"],
    );
}

/// A collected map's property values are read as their columns' types.
#[test]
fn a_collected_map_unwound_reads_its_keys_as_its_columns_types() {
    let schema = |ty: &str| {
        GraphSchemaConfig::from_yaml_str(&format!(
            r#"
name: t
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: {{ user_id: user_id, name: full_name, score: score }}
      column_types: {{ user_id: UInt64, full_name: String, score: "{ty}" }}
  edges: []
"#
        ))
        .unwrap()
        .to_graph_schema()
        .unwrap()
    };
    let q = "MATCH (u:User) WITH collect({id: u.user_id, name: u.name, s: u.score}) AS rs \
             UNWIND rs AS r RETURN r.id AS id, r.name AS name, r.s AS s ORDER BY r.s DESC";
    let read = |ty: &str| {
        translate_bound_plan(q, &schema(ty), &ReadOptions::default()).map(|t| squash(&t.sql))
    };
    let got = read("Nullable(Float64)").unwrap();
    for part in [
        "CAST(w2.v2['id'] AS Nullable(UInt64)) AS \"id\"",
        "CAST(w2.v2['name'] AS Nullable(String)) AS \"name\"",
        "CAST(w2.v2['s'] AS Nullable(Float64)) AS \"s\"",
        "ORDER BY CAST(w2.v2['s'] AS Nullable(Float64)) DESC",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // A column type a `Dynamic` does not hand back as it went in (a date, a
    // wide integer, a list, a decimal): the key is refused, not read as
    // another type.
    for ty in [
        "Date",
        "DateTime",
        "Int128",
        "UInt256",
        "Array(Int64)",
        "Decimal(10, 2)",
    ] {
        match read(ty) {
            Err(e) if e.contains("a property of a map") => {}
            other => panic!("a `{ty}` key: expected refused, got {other:?}"),
        }
    }
}

/// #1585 item 3: a collected map's key whose value is an aggregate, an
/// arithmetic, a `coalesce`, a `CASE` or a `head` of provable parts reads
/// through `UNWIND` and off a subscript of the collected list in the type
/// those parts prove (the same agreement `map_key_values` holds a list of
/// maps to), never `Dynamic`. The bi-19 tail shape: the total is a `sum`.
#[test]
fn a_collected_map_unwound_reads_an_aggregates_keys_as_their_types_1585() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name, score: score, age: age }
      column_types: { user_id: UInt64, full_name: String, score: "Nullable(Float64)", age: Int64 }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let read = |q: &str| {
        translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .sql
    };
    // The bi-19 tail, adapted: `totalWeight` is a `sum` alias, the ids a
    // grouped property alias; the `WHERE` reads the collected list back.
    let got = squash(&read(
        "MATCH (u:User) WITH u.user_id AS person1Id, sum(u.score) AS totalWeight \
         WITH collect({person1Id: person1Id, totalWeight: totalWeight}) AS results \
         UNWIND results AS result \
         WITH result.person1Id AS person1Id, result.totalWeight AS totalWeight \
         WHERE totalWeight = results[0].totalWeight \
         RETURN person1Id, totalWeight ORDER BY person1Id",
    ));
    for part in [
        "CAST(w3.v4['person1Id'] AS Nullable(UInt64))",
        "CAST(w3.v4['totalWeight'] AS Nullable(Float64))",
        "CAST(arrayElementOrNull(w3.v3, 1)['totalWeight'] AS Nullable(Float64))",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // One key per shape, read off `results[0]` and through `UNWIND`.
    for (value, cast) in [
        ("sum(u.score)", "Nullable(Float64)"),
        ("avg(u.score)", "Nullable(Float64)"),
        ("min(u.score)", "Nullable(Float64)"),
        ("max(u.age)", "Nullable(Int64)"),
        ("sum(u.age)", "Nullable(Int64)"),
        ("sum(u.user_id)", "Nullable(UInt64)"),
        ("u.user_id + u.user_id", "Nullable(UInt64)"),
        // ClickHouse's difference of two unsigned numbers is signed.
        ("u.user_id - u.user_id", "Nullable(Int64)"),
        ("min(u.user_id - u.user_id)", "Nullable(Int64)"),
        ("u.score + 1.0", "Nullable(Float64)"),
        ("u.score * u.score", "Nullable(Float64)"),
        ("u.age + 1", "Nullable(Int64)"),
        ("u.age / 2", "Nullable(Int64)"),
        ("coalesce(u.score, 0.0)", "Nullable(Float64)"),
        (
            "CASE WHEN u.age > 0 THEN u.score ELSE 0.0 END",
            "Nullable(Float64)",
        ),
        ("head(collect(u.score))", "Nullable(Float64)"),
    ] {
        let q = format!(
            "MATCH (u:User) WITH {value} AS w \
             WITH collect({{w: w}}) AS results UNWIND results AS result \
             RETURN result.w AS w, results[0].w AS s"
        );
        let got = squash(&read(&q));
        assert!(
            got.matches(&format!("AS {cast}")).count() >= 2,
            "{value}: expected the `{cast}` cast on the UNWIND and subscript reads in\n{got}"
        );
    }
    // bi-20's `collect({...})[0] AS top` shape, the value a `sum` alias.
    let got = squash(&read(
        "MATCH (u:User) WITH u.user_id AS person1Id, sum(u.score) AS score \
         WITH collect({person1Id: person1Id, score: score})[0] AS top \
         RETURN top.person1Id AS a, top.score AS s",
    ));
    assert!(got.contains("__k0") && got.contains("__k1"), "{got}");
}

/// #1585 item 3, the unproved side stays as it was: a key whose value no
/// proof types (`sum` of text), or whose parts' types meet in none
/// (unsigned beside signed), leaves the whole collect's keys untyped, so
/// its `UNWIND` read is refused exactly as before.
#[test]
fn a_collected_map_unwound_refuses_a_key_no_proof_types_1585() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name, score: score, age: age }
      column_types: { user_id: UInt64, full_name: String, score: "Nullable(Float64)", age: Int64 }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "MATCH (u:User) WITH sum(u.name) AS w \
         WITH collect({w: w}) AS results UNWIND results AS result RETURN result.w AS w",
        "MATCH (u:User) WITH u.user_id + u.age AS w \
         WITH collect({w: w}) AS results UNWIND results AS result RETURN result.w AS w",
        // One unproved key leaves the proved one's read refused, as before.
        "MATCH (u:User) WITH u.user_id AS person1Id, sum(u.name) AS w \
         WITH collect({person1Id: person1Id, w: w}) AS results \
         UNWIND results AS result RETURN result.person1Id AS a",
        // Disagreeing maps of a list keep the refusal (#1587).
        "UNWIND [{a: 1}, {a: 'x'}] AS m RETURN m.a AS a",
    ] {
        match translate_bound_plan(q, &schema, &ReadOptions::default()) {
            Err(e) if e.contains("a property of a map") => {}
            other => panic!("{q}: expected refused, got {:?}", other.map(|t| t.sql)),
        }
    }
}

/// S8d: the schema of the composite-id walks: accounts by `(bank, num)`.
fn composite_walk_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: composite_walk
graph_schema:
  nodes:
    - { label: Acct, database: db, table: acct, node_id: [bank, num], property_mappings: { bank: bank, num: num, owner: owner }, property_types: { bank: string, num: string, owner: string } }
  edges:
    - { type: SENT, database: db, table: sent, from_node: Acct, to_node: Acct, from_id: [fb, fnum], to_id: [tb, tnum], property_mappings: {} }
    - { type: PAID, database: db, table: paid, from_node: Acct, to_node: Acct, from_id: [fb, fnum], to_id: [tb, tnum], edge_id: tid, property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// I6b: the server's `id()` of a composite node names its element id, whose
/// parts are escaped (a `|` in one is no separator) and a NULL one `\\N`:
/// the node of those parts, its NULL part `IS NULL`; a text of other parts
/// names none.
#[test]
fn an_id_of_a_composite_node_reads_its_escaped_parts() {
    let server = LowerOptions {
        id_lookup: Some(IdLookup {
            node: std::sync::Arc::new(|id| match id {
                1 => Some(("Acct".to_string(), "b\\|1|7".to_string())),
                2 => Some(("Acct".to_string(), "b|\\N".to_string())),
                3 => Some(("Acct".to_string(), "a|b|c".to_string())),
                // A part holding a backslash: a value, no escape.
                4 => Some(("Acct".to_string(), "e\\\\f|9".to_string())),
                _ => None,
            }),
            element: std::sync::Arc::new(|_| None),
        }),
        ..LowerOptions::default()
    };
    let got = lowered(
        "MATCH (a:Acct) WHERE id(a) = 1 RETURN a.owner",
        &composite_walk_schema(),
        &server,
    );
    assert!(got.contains("v0.bank = 'b|1' AND v0.num = '7'"), "{got}");
    let got = lowered(
        "MATCH (a:Acct) WHERE id(a) = 2 RETURN a.owner",
        &composite_walk_schema(),
        &server,
    );
    assert!(got.contains("v0.bank = 'b' AND v0.num IS NULL"), "{got}");
    let got = lowered(
        "MATCH (a:Acct) WHERE id(a) = 3 RETURN a.owner",
        &composite_walk_schema(),
        &server,
    );
    assert!(got.contains("WHERE false"), "{got}");
    let got = lowered(
        "MATCH (a:Acct) WHERE id(a) = 4 RETURN a.owner",
        &composite_walk_schema(),
        &server,
    );
    assert!(got.contains("v0.bank = 'e\\\\f' AND v0.num = '9'"), "{got}");
}

/// I5a (#1387): `id(n)` of a composite node, an item or a value, is one
/// text: the id's parts as its element id spells them (escaped, joined by
/// `|`, a NULL part `\N`), so no two ids share one and Bolt, which numbers it
/// from the element id, gives a node the number of its value. NULL where an
/// OPTIONAL MATCH found no node. (Before, a refusal.)
#[test]
fn an_id_of_a_composite_node_as_a_value_is_its_element_id_text() {
    let lower = |q: &str| {
        translate_bound_plan(q, &composite_walk_schema(), &ReadOptions::default())
            .map(|t| squash(&t.sql))
            .unwrap_or_else(|e| panic!("{q}: {e}"))
    };
    let text = |a: &str| {
        format!(
            "concat(CASE WHEN {a}.bank IS NULL THEN '\\\\N' ELSE \
             replaceAll(replaceAll(replaceAll(toString({a}.bank), '\\\\', '\\\\\\\\'), \
             ':', '\\\\:'), '|', '\\\\|') END, '|', CASE WHEN {a}.num IS NULL THEN '\\\\N' ELSE"
        )
    };
    // An item, and one a WITH carries or an ORDER BY reads.
    for q in [
        "MATCH (a:Acct) RETURN id(a) AS i",
        "MATCH (a:Acct) RETURN a.owner, id(a) AS i ORDER BY id(a)",
        "MATCH (a:Acct) WITH id(a) AS i RETURN i ORDER BY i",
        "MATCH (a:Acct) RETURN count(DISTINCT id(a)) AS n",
    ] {
        let got = lower(q);
        assert!(got.contains(&text("v0")), "{q}:\n{got}");
        assert!(
            !got.contains("v0.bank AS"),
            "{q}: the first part alone:\n{got}"
        );
    }
    // ORDER BY reads the whole text, not the first part.
    let got = lower("MATCH (a:Acct) RETURN a.owner ORDER BY id(a)");
    let order = got.split("ORDER BY").nth(1).unwrap_or_default();
    assert!(
        order.contains(&text("v0")) && order.contains("v0.num"),
        "{got}"
    );
    // NULL where an OPTIONAL MATCH found no node (every part NULL).
    let got = lower("OPTIONAL MATCH (a:Acct) RETURN id(a) AS i");
    assert!(
        got.contains("(o1.v0__bank IS NULL AND o1.v0__num IS NULL) THEN NULL ELSE concat("),
        "{got}"
    );
}

/// I5a review: a composite `id()` is a text, so a comparison with anything
/// but another `id()` is refused, not answered: a number (Bolt's) matches no
/// text, and a text of one label equals another label's. Only `id(a) = id(b)`
/// and a literal the server decodes (`id(a) = 5`) compare it.
#[test]
fn a_composite_id_compares_only_with_another_id() {
    let refused = |q: &str| {
        let err = translate_bound_plan(q, &composite_walk_schema(), &ReadOptions::default())
            .expect_err(q);
        assert!(
            err.contains("composite id compared with a value other than another id()"),
            "{q}: {err}"
        );
    };
    for q in [
        "MATCH (a:Acct) WHERE id(a) IN $ns RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) = $n RETURN a.owner",
        "MATCH (a:Acct) WHERE $n = id(a) RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) <> $n RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) >= $n RETURN a.owner",
        "MATCH (a:Acct) WHERE NOT id(a) IN $ns RETURN a.owner",
        "MATCH (a:Acct) RETURN id(a) = $n AS e",
        "MATCH (a:Acct), (b:Acct) WHERE id(a) IN [id(b)] RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) = 'x|1' RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) NOT IN $ns RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) < $n RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) <= $n RETURN a.owner",
        "MATCH (a:Acct) WHERE id(a) > $n RETURN a.owner",
        "MATCH (a:Acct) WHERE 5 IN [id(a)] RETURN a.owner",
        // A variable a WITH bound to the id is the same text.
        "MATCH (a:Acct) WITH id(a) AS k WHERE k IN $ns RETURN count(*)",
        "MATCH (a:Acct) WITH id(a) AS k WHERE NOT k IN [$n] RETURN count(*)",
        "MATCH (a:Acct) WITH id(a) AS k RETURN k IN [$n] AS e",
        "MATCH (a:Acct), (b:Acct) WITH id(a) AS ka, id(b) AS kb WHERE ka = kb RETURN ka",
        "MATCH (a:Acct) WITH id(a) AS k WITH k AS j WHERE j IN $ns RETURN count(*)",
        // An alias of the RETURN, read by its ORDER BY.
        "MATCH (a:Acct) RETURN a.owner AS o, id(a) AS k ORDER BY k IN [$n] DESC, o",
        "MATCH (a:Acct) RETURN a.owner AS o, id(a) AS k ORDER BY id(a) IN [$n], o",
        "MATCH (a:Acct) WITH id(a) AS k RETURN k ORDER BY k IN [$n]",
    ] {
        refused(q);
    }
    // A single-column node's id, carried or not, and a relationship's, are
    // compared as before (the guard is for the composite text only).
    let (sql, _) = shaped(
        "MATCH (a:User) WITH id(a) AS k WHERE k IN [1, 2] RETURN count(*) AS n",
        &social(),
    );
    assert!(
        sql.contains("IN (1, 2)") || sql.contains("IN [1, 2]"),
        "{sql}"
    );
    // Another `id()`, and the value in a RETURN item, are lowered.
    for q in [
        "MATCH (a:Acct), (b:Acct) WHERE id(a) = id(b) RETURN a.owner",
        "MATCH (a:Acct), (b:Acct) WHERE id(a) <> id(b) RETURN a.owner",
        "MATCH (a:Acct) RETURN id(a) AS i, a.owner ORDER BY i",
    ] {
        translate_bound_plan(q, &composite_walk_schema(), &ReadOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"));
    }
}

/// S8d: a walk between composite ids joins each step and ties its ends by
/// the ids' columns (their texts in `start_id` / `end_id` two ids share:
/// `('B|1', '2')`, `('B', '1|2')`), restricts its first node by the tuple of
/// them, and a hop beside it is unique against it by its stored ends.
#[test]
fn a_walk_between_composite_ids_goes_by_their_columns() {
    let got = translate_bound_plan(
        "MATCH (a:Acct)-[:SENT]->(b:Acct)-[:SENT*1..2]->(c:Acct) \
         WHERE b.owner = 'x' RETURN a.owner, c.owner",
        &composite_walk_schema(),
        &ReadOptions::default(),
    )
    .unwrap()
    .sql;
    for part in [
        "JOIN db.sent AS rel ON vp.end_bank = rel.fb AND vp.end_num = rel.fnum",
        "(start_node.bank, start_node.num) IN (SELECT DISTINCT",
        "v3.start_bank = v2.bank AND v3.start_num = v2.num",
        "v3.end_bank = v4.bank AND v3.end_num = v4.num",
        "NOT has(v3.path_edges, tuple(v1.fb, v1.fnum, v1.tb, v1.tnum))",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // (`start_id` / `end_id` / `path_nodes` keep the texts; nothing joins
    // or ties by them.)
    assert!(
        !got.contains("vp.end_id = concat("),
        "a step by the text:\n{got}"
    );
}

/// S8d2: a shortest path between composite ids searches nodes keyed by the
/// text of their id's tuple (not the generator's `|`-joined text, which
/// `('B|1', '2')` and `('B', '1|2')` share), computed where the search reads
/// a node or a relationship's end over the tables as they are, and ties its
/// ends by that key.
#[test]
fn a_shortest_path_between_composite_ids_keys_nodes_by_their_tuples() {
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Acct {owner: 'x'}), (b:Acct {owner: 'v'}) \
             MATCH p = shortestPath((a)-[:SENT*]->(b)) RETURN length(p)",
            &composite_walk_schema(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    for p in [
        "toString(tuple(vlp_v2_start.bank, vlp_v2_start.num)) AS start_id",
        "JOIN db.sent AS vlp_v2_rel ON toString(tuple(vlp_v2_rel.fb, vlp_v2_rel.fnum)) = vlp_v2_frontier.node \
         JOIN db.acct AS vlp_v2_end ON toString(tuple(vlp_v2_end.bank, vlp_v2_end.num)) = \
         toString(tuple(vlp_v2_rel.tb, vlp_v2_rel.tnum))",
        // A row with a NULL end part relates no node (a key's text of NULL
        // would equal itself; review).
        "(vlp_v2_rel.fb IS NOT NULL) AND (vlp_v2_rel.fnum IS NOT NULL)",
        "v2.start_id = toString(tuple(v0.bank, v0.num))",
        "v2.end_id = toString(tuple(v1.bank, v1.num))",
    ] {
        assert!(got.contains(p), "missing `{p}` in\n{got}");
    }
    assert!(!got.contains("'|'"), "{got}");
    // With a condition the search cannot hold, the pick reads the trails
    // keyed alike (their `start_<col>` / `end_<col>`), and restricts them to
    // the pairs failing it by that key.
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Acct), (b:Acct) WHERE a <> b \
             MATCH p = shortestPath((a)-[:SENT*]->(b)) WHERE length(p) >= 2 RETURN length(p)",
            &composite_walk_schema(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    for p in [
        "vlp_v2_keyed AS ( SELECT toString(tuple(start_bank, start_num)) AS start_id, \
         toString(tuple(end_bank, end_num)) AS end_id, hop_count, path_edges, path_nodes \
         FROM vlp_v2_path )",
        "FROM vlp_v2_keyed AS v2",
        "toString(tuple(start_node.bank, start_node.num)) IN (SELECT start_id FROM",
    ] {
        assert!(got.contains(p), "missing `{p}` in\n{got}");
    }
}

/// S8d2b: a walk of several definitions between composite ids goes by keys:
/// each node's id is its identity as a text (its label and the tuple of its
/// id's columns), as are the relationships' ends, which no two ids share; a
/// row whose end has a NULL part relates no node; the walk's first node is
/// restricted, and its ends tied, by that key.
#[test]
fn a_union_walk_between_composite_ids_goes_by_keys() {
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Acct {owner: 'x'})-[:SENT|PAID*1..2]->(b:Acct) RETURN b.owner",
            &composite_walk_schema(),
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    for p in [
        "concat('Acct', ':', toString(tuple(e.bank, e.num))) AS \"__cg_id_0\"",
        "concat('Acct', ':', toString(tuple(e.fb, e.fnum))) AS \"__cg_start_0\"",
        "concat('Acct', ':', toString(tuple(e.tb, e.tnum))) AS \"__cg_end_0\"",
        "e.fb IS NOT NULL AND e.fnum IS NOT NULL",
        "concat('Acct', ':', toString(tuple(v0.bank, v0.num))) AS \"id\"",
        "v1.start_id = concat('Acct', ':', toString(tuple(v0.bank, v0.num)))",
        "v1.end_id = concat('Acct', ':', toString(tuple(v2.bank, v2.num)))",
    ] {
        assert!(got.contains(p), "missing `{p}` in\n{got}");
    }
}

/// S8d2c: a composite id in a value or a list: its element id joins its
/// parts' texts, escaped, with `|` (the element-id contract, I6b: a NULL
/// part `\\N`, not the text `null`), its identity is the text
/// of its tuple (which no two ids share), and a list's element tuple holds a
/// slot per id column.
#[test]
fn composite_ids_in_values_and_lists() {
    let lower = |q: &str| {
        translate_bound_plan(q, &composite_walk_schema(), &ReadOptions::default())
            .map(|t| squash(&t.sql))
            .unwrap_or_else(|e| panic!("{q}: {e}"))
    };
    // A walk's nodes as values; its identity by the tuple text.
    let got = lower("MATCH p = (a:Acct)-[:SENT*0..1]->(b:Acct) WITH DISTINCT p RETURN p");
    for p in [
        "concat(CASE WHEN start_node.bank IS NULL THEN '\\\\N' ELSE \
         replaceAll(replaceAll(replaceAll(toString(start_node.bank), '\\\\', '\\\\\\\\'), \
         ':', '\\\\:'), '|', '\\\\|') END, '|', CASE WHEN start_node.num IS NULL",
        "toString(tuple(start_node.bank, start_node.num)) as start_id",
    ] {
        assert!(got.contains(p), "missing `{p}` in\n{got}");
    }
    // A list of composite nodes: a slot per column.
    let got = lower("MATCH (a:Acct)-[:SENT]->(b:Acct) RETURN collect(b) AS l");
    assert!(
        got.contains("tuple(v2.bank, v2.num, v2.bank, v2.num, v2.owner)"),
        "{got}"
    );
    // A node is NULL when every part of its id is: a real node's part can be
    // NULL (review).
    let got = lower("MATCH (a:Acct) WITH collect(a) AS l RETURN size(l) AS n");
    assert!(
        got.contains("(v0.bank IS NOT NULL OR v0.num IS NOT NULL)"),
        "{got}"
    );
    // A shortest path read as a path, with a condition the search cannot
    // hold: the trails carry its columns keyed alike.
    let got = lower(
        "MATCH (a:Acct), (b:Acct) WHERE a <> b \
         MATCH p = shortestPath((a)-[:SENT*]->(b)) WHERE length(p) >= 2 WITH DISTINCT p \
         RETURN count(*)",
    );
    assert!(
        got.contains("hop_count, path_edges, path_nodes FROM vlp_v2_path"),
        "{got}"
    );
}

/// S8d review: refused, not answered wrong or with a ClickHouse error: a
/// walk between composite ids one of whose columns is named `id` (the walk's
/// `start_id`), and a relationship whose end has fewer columns than its
/// node's id (a hop or walk tied part of the id).
#[test]
fn composite_ids_the_walk_cannot_carry_are_refused() {
    let named_id = GraphSchemaConfig::from_yaml_str(
        r#"
name: named_id
graph_schema:
  nodes:
    - { label: N, database: db, table: n, node_id: [id, region], property_mappings: { id: id, region: region } }
  edges:
    - { type: R, database: db, table: r, from_node: N, to_node: N, from_id: [fid, freg], to_id: [tid, treg], property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let err = translate_bound_plan(
        "MATCH (a:N)-[:R*1..2]->(b:N) RETURN count(*)",
        &named_id,
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(err.contains("with a column `id`"), "{err}");
    let fewer = GraphSchemaConfig::from_yaml_str(
        r#"
name: fewer
graph_schema:
  nodes:
    - { label: Acct, database: db, table: acct, node_id: [bank, num], property_mappings: { bank: bank, num: num } }
  edges:
    - { type: SENT, database: db, table: sent, from_node: Acct, to_node: Acct, from_id: fb, to_id: [tb, tnum], property_mappings: {} }
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "MATCH (a:Acct)-[:SENT]->(b:Acct) RETURN count(*)",
        "MATCH (a:Acct)-[:SENT*1..2]->(b:Acct) RETURN count(*)",
    ] {
        let err = translate_bound_plan(q, &fewer, &ReadOptions::default()).unwrap_err();
        assert!(err.contains("another number of columns"), "{q}: {err}");
    }
}

// ------------------------------------------------------------- S9 subqueries

#[test]
fn an_exists_subquery_joins_its_matches_grouped_by_the_correlation() {
    // Anchored on the shared node, read from the edge's endpoint column;
    // one group per node, so the rows are neither multiplied nor dropped.
    has(
        "MATCH (a:User) WHERE EXISTS { (a)-[:FOLLOWS]->(:User) } RETURN a.name",
        &[
            "subquery_s1 AS ( SELECT v1.follower_id AS \"v0__user_id\", \
             CAST(count(*) > 0 AS Nullable(Bool)) AS \"__value\"",
            "GROUP BY v1.follower_id",
            "LEFT JOIN subquery_s1 AS s1 ON v0.user_id = s1.v0__user_id",
            "WHERE coalesce(s1.__value, false)",
        ],
    );
    // A pattern predicate, `NOT`, and `exists()` are the same subquery.
    has(
        "MATCH (a:User) WHERE NOT (a)-[:FOLLOWS]->() RETURN a.name",
        &["WHERE NOT coalesce(s1.__value, false)"],
    );
    has(
        "MATCH (a:User) RETURN a.name, exists((a)-[:FOLLOWS]->()) AS e",
        &[
            "coalesce(s1.__value, false) AS \"e\"",
            "CAST(count(*) > 0 AS Nullable(Bool)) AS \"__value\"",
        ],
    );
}

#[test]
fn a_count_and_a_pattern_comprehension_are_the_groups_count_and_list() {
    has(
        "MATCH (a:User) RETURN a.name, size((a)-[:FOLLOWS]->()) AS c",
        &["coalesce(s1.__value, 0) AS \"c\""],
    );
    // `size()` of a pattern comprehension counts its matches.
    has(
        "MATCH (a:User) RETURN size([(a)-[:FOLLOWS]->(b) WHERE b.age > 3 | b]) AS c",
        &[
            "count(*) AS \"__value\"",
            "coalesce(s1.__value, 0) AS \"c\"",
        ],
    );
    // Every match's value, NULLs kept (`groupArray` skips them).
    has(
        "MATCH (a:User) RETURN [(a)-[:FOLLOWS]->(b) | b.name] AS l",
        &[
            "arrayMap(t -> t.1, groupArray(tuple(v2.full_name))) AS \"__value\"",
            "s1.__value AS \"l\"",
        ],
    );
}

#[test]
fn a_subquery_reading_a_relationship_or_a_value_is_driven_by_a_copy_of_the_rows() {
    // The rows so far, distinct by what the subquery reads, are its input;
    // the segment stays open (no `with_` CTE).
    let got = squash(&sql(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE EXISTS { ()-[r]->(c) WHERE c.age > 3 } \
         RETURN a.name",
    ));
    for p in [
        "subquery_d1 AS ( SELECT DISTINCT",
        "FROM subquery_d1 AS d1",
        "LEFT JOIN subquery_s2 AS s2 ON",
    ] {
        assert!(got.contains(p), "missing `{p}` in\n{got}");
    }
    assert!(!got.contains("with_w"), "{got}");
    // A value read only by the WHERE can be NULL and decide it: joined
    // NULL-safely.
    has(
        "MATCH (a:User) WITH a.age AS g MATCH (b:User) WHERE EXISTS { MATCH (c:User) WHERE c.age = g } \
         RETURN b.name",
        &["isNotDistinctFrom("],
    );
    // A drive copies the rows without the subqueries applied to them before
    // (each would otherwise copy every earlier one).
    let got = squash(&sql(
        "MATCH (a:User) WITH a.age AS g RETURN g, EXISTS { MATCH (b:User) WHERE b.age = g } AS e, \
         EXISTS { MATCH (b:User) WHERE b.age > g } AS f",
    ));
    let second_drive = got.find("subquery_d4 AS (").expect(&got);
    let its_end = got.find("subquery_s5 AS (").expect(&got);
    let its_body = &got[second_drive..its_end];
    assert!(!its_body.contains("subquery_s3"), "{its_body}");
}

#[test]
fn nested_subqueries_are_applied_to_their_matches() {
    // The inner one, reading the outermost node's property, is applied in
    // the outer one's matches, whose CTE is named after it.
    let got = squash(&sql(
        "MATCH (a:User) WHERE EXISTS { (a)-[:FOLLOWS]->(b) WHERE NOT EXISTS { \
         (b)-[:FOLLOWS]->(c) WHERE c.age < a.age } } RETURN a.name",
    ));
    for p in [
        "subquery_s2 AS (",
        "subquery_s3 AS (",
        "LEFT JOIN subquery_s2 AS s2 ON",
        "WHERE NOT coalesce(s2.__value, false)",
        "LEFT JOIN subquery_s3 AS s3 ON",
    ] {
        assert!(got.contains(p), "missing `{p}` in\n{got}");
    }
}

#[test]
fn a_subquery_in_an_optional_match_decides_its_matches() {
    let got = squash(&sql(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b) WHERE EXISTS { (b)-[:LIKED]->() } \
         RETURN a.name, b.name",
    ));
    let optional = got.find("optional_o").expect(&got);
    let applied = got.find("LEFT JOIN subquery_s1").expect(&got);
    assert!(applied > optional, "applied inside the matches:\n{got}");
}

#[test]
fn a_with_where_reading_a_subquery_filters_the_projected_rows() {
    // After the LIMIT (#1311): the WHERE reads the projected node.
    has(
        "MATCH (a:User) WITH a ORDER BY a.name LIMIT 3 WHERE EXISTS { (a)-[:FOLLOWS]->() } \
         RETURN a.name",
        &["LIMIT 3", "FROM with_w1 AS w1 LEFT JOIN subquery_s2"],
    );
}

#[test]
fn a_subquery_whose_pattern_matches_nothing_is_a_constant() {
    has(
        "MATCH (a:User) RETURN a.name, EXISTS { (a)-[:FOLLOWS]->(:Post) } AS e, \
         size((a)-[:FOLLOWS]->(:Post)) AS c, [(a)-[:FOLLOWS]->(p:Post) | p.title] AS l",
        &[
            "CAST(false AS Nullable(Bool)) AS \"e\"",
            "0 AS \"c\"",
            "[] AS \"l\"",
        ],
    );
}

#[test]
fn subquery_shapes_not_lowered() {
    // In a comprehension, reading none of its elements: one value a row
    // (S11o9).
    has(
        "MATCH (a:User) RETURN [x IN [1, 2] WHERE EXISTS { (a)-[:FOLLOWS]->() }] AS l",
        &["arrayFilter(v4 -> coalesce(s1.__value, false), [1, 2]) AS \"l\""],
    );
    not_lowered(
        "MATCH (a:User) RETURN [x IN [1, 2] WHERE EXISTS { (a)-[:FOLLOWS]->(b) WHERE b.age > x }] \
         AS l",
        "inside a list comprehension",
    );
    // An ORDER BY reading a projected name.
    not_lowered(
        "MATCH (a:User) RETURN a ORDER BY size((a)-[:FOLLOWS]->())",
        "reading a projected name",
    );
    not_lowered(
        "MATCH (a:User), (b:User) WITH a, count(b) AS n ORDER BY EXISTS { (a)-[:FOLLOWS]->() } \
         RETURN a.name",
        "reading a projected name, or of a DISTINCT or aggregating projection",
    );
    // A shortest path's WHERE conjunct reading the path and a subquery.
    not_lowered(
        "MATCH (a:User), (b:User) MATCH p = shortestPath((a)-[:FOLLOWS*]->(b)) \
         WHERE length(p) > size((a)-[:FOLLOWS]->()) RETURN length(p)",
        "a shortestPath's WHERE conjunct",
    );
}

/// `count()` of a path or a path's list, `length()` of a path's nodes /
/// relationships (their size, as Neo4j 4 read it; the legacy pipeline answers
/// it) and `size()` of a carried
/// list an OPTIONAL MATCH may leave NULL (P-4c S11a).
#[test]
fn counts_and_lengths_of_paths_and_their_lists() {
    for q in [
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN a.name, count(p) AS c",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN count(DISTINCT p) AS c",
        "MATCH (a:User) OPTIONAL MATCH p = (a)-[:AUTHORED]->(x:Post) RETURN count(p) AS c",
        "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) RETURN count(r) AS c, count(DISTINCT r) AS d",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN length(nodes(p)) AS n",
        "MATCH (a:User) OPTIONAL MATCH p = (a)-[:AUTHORED]->(x:Post) \
         WITH a, relationships(p) AS rs RETURN a.name, size(rs) AS n",
        // A signed size mixes with a negative number in a grouping key.
        "MATCH (a:User) OPTIONAL MATCH p = (a)-[:FOLLOWS*1..2]->(b:User) \
         WITH a, relationships(p) AS rs RETURN coalesce(size(rs), -1) AS s, count(*) AS c",
    ] {
        sql(q);
    }
    // count(p) reads no element value of the walk (review: building them
    // made it 20x slower).
    let counted = sql("MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN count(p) AS c");
    assert!(!counted.contains("map("), "{counted}");
    // A path that matches nothing counts 0, in one row.
    has(
        "MATCH p = (a:User)-[:NOPE]->(b:User) RETURN count(p) AS c",
        &["CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END AS \"c\""],
    );
}

/// `count()` / `count(DISTINCT)` of a list of nodes or relationships: its
/// rows, or its distinct lists by their elements' tuples in order, as
/// DISTINCT compares them (P-4c S11b, #1375; the legacy fallback miscounted
/// it).
#[test]
fn counts_of_lists_of_nodes_and_relationships() {
    for q in [
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH relationships(p) AS rs \
         RETURN count(DISTINCT rs) AS c, count(rs) AS d",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(c:User) WITH nodes(p) AS ns \
         RETURN count(DISTINCT ns) AS c",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN count(DISTINCT bs) AS c, count(bs) AS d",
    ] {
        sql(q);
    }
    // A list built over a list that may be NULL (`split(NULL)` is an array
    // here, NULL in Cypher) is counted over the rows where it is not NULL:
    // the WITH carries its NULL condition (`__null`, #1377 review updated
    // by S15b's present-list counting).
    sql(
        "MATCH (a:User) WITH [x IN split(CASE WHEN a.age > 26 THEN 'x' END, ',') | a] AS l \
         RETURN count(l) AS d",
    );
    // Distinct by whole tuples: parallel relationships of a type without
    // `edge_id` (same ends) are told apart by their properties (review).
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN count(DISTINCT bs) AS c",
        &["count(DISTINCT w1.v4)"],
    );
    // `collect(DISTINCT bs)` already lowered (S11b); pinned here (S15b).
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN collect(DISTINCT bs) AS l",
    );
}

/// S15b (#1378): a pattern comprehension of nodes or relationships lowers
/// collecting element tuples; `count()` of it counts its matches, and
/// returned it maps the tuples to values.
#[test]
fn count_of_a_pattern_comprehension_of_nodes_1378() {
    sql("MATCH (a:User) RETURN count([(a)-[:FOLLOWS]->(b:User) | b]) AS c");
    sql("MATCH (a:User) RETURN count(DISTINCT [(a)-[:FOLLOWS]->(b:User) | b]) AS c");
    sql("MATCH (a:User) RETURN count([(a)-[r:FOLLOWS]->(b:User) | r]) AS c");
    has(
        "MATCH (a:User) RETURN [(a)-[:FOLLOWS]->(b:User) | b] AS l",
        &["arrayMap(__cg_e ->"],
    );
    sql("MATCH (a:User) WITH [(a)-[:FOLLOWS]->(b:User) | b] AS bs \
         RETURN count(bs) AS c, size(bs) AS n");
    sql("MATCH (a:User) RETURN [(a)-[:FOLLOWS]->(b:User) | b.name] AS l");
}

/// S15b (#1378): a CASE of element lists of one kind lowers over held
/// lists; `count()` counts the rows where it is not NULL. Mixing element
/// kinds stays refused.
#[test]
fn count_of_a_case_of_a_list_of_nodes_1378() {
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN count(CASE WHEN a.age > 26 THEN bs END) AS c",
    );
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN CASE WHEN a.age > 26 THEN bs END AS l",
    );
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN count(CASE WHEN a.age > 26 THEN bs ELSE bs END) AS c",
    );
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN collect(CASE WHEN a.age > 26 THEN bs END) AS l",
    );
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         WITH CASE WHEN a.age > 26 THEN bs END AS l RETURN count(l) AS c",
    );
    sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         WITH a, CASE WHEN a.age > 26 THEN bs END AS l RETURN a.name, l",
    );
    not_lowered(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH a, collect(b) AS bs, collect(r) AS rs \
         RETURN count(CASE WHEN a.age > 26 THEN bs ELSE rs END) AS c",
        "CASE of nodes or relationships of a list",
    );
}

/// S15b (#1378): an index or slice of a list of nodes lowers: the element
/// (NULL out of range, or of a NULL bound), a list slice, a property of
/// the element. Grouping and DISTINCT by an indexed element stay loud;
/// `ORDER BY` by one lowers since #1378c (`order_by_lists_of_nodes_1378c`).
#[test]
fn element_and_slice_of_a_list_of_nodes_1378() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[0] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[-1] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[0].name AS n",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[0..1] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[null..1] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs, collect(a.age) AS ages \
         RETURN bs[ages[5]..] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN count(bs[0]) AS c, count(bs[0..1]) AS d, count(bs[null..1]) AS e, \
         size(bs[null..1]) AS n",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH nodes(p) AS ns RETURN ns[0] AS n",
        "MATCH (a:User)-[r:FOLLOWS*1..2]->(b:User) RETURN r[0] AS n",
    ] {
        sql(q);
    }
    not_lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN bs[0] AS x, count(*) AS c",
        "grouping by an element of a list of nodes or relationships",
    );
    not_lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN DISTINCT bs[0] AS x",
        "grouping by an element of a list of nodes or relationships",
    );
}

/// #1378b residual (S15b): `min`/`max` of a list of nodes or relationships
/// (at any list depth, one shape) aggregate over the per-row lists by a
/// lexicographic order key over their elements: an element's canonical
/// identity text (`elem_identity_text`: label + id text for a node, the
/// rel key for a relationship — Neo4j orders nodes by elementId,
/// `EXPLICIT_SCOPE.md` S15b) then its properties' text as DISTINCT compares
/// whole tuples. `argMinIf`/`argMaxIf` (Databricks `min_by`/`max_by`)
/// carries the tuple list of the least/greatest key; ClickHouse arrays of
/// such keys compare lexicographically, a shorter prefix smaller. NULL
/// lists are present-only (the `count()` precedent, S15b): of a group with
/// no list that is not NULL the result is NULL, told by `list_null` of the
/// aggregate (its count-of-present condition), as for scalar lists.
#[test]
fn min_and_max_of_lists_of_nodes_1378b() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(bs) AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN max(bs) AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(DISTINCT bs) AS m, max(DISTINCT bs) AS x",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH a, collect(r) AS rs RETURN min(rs) AS m, max(rs) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.name AS n, min(bs) AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs WITH a, collect(bs) AS bss RETURN min(bss) AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(CASE WHEN a.age > 26 THEN bs END) AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs WITH min(bs) AS m RETURN m AS l",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs WITH min(bs) AS m RETURN size(m) AS n, m[0].name AS x",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss RETURN max(nss) AS m",
        "MATCH (a:User) RETURN min([a]) AS m",
    ] {
        sql(q);
    }
    // The key is per element, inside the argMin/argMax: identity text
    // first, properties text second; present rows only for a may-NULL list.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(bs) AS m",
        &[
            "argMinIf(w1.v4, arrayMap(__cg_e -> tuple(concat('User', ':', toString(tupleElement(__cg_e, 1))), toString(tuple(tupleElement(__cg_e, 2)",
        ],
    );
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN max(bs) AS m",
        &["argMaxIf(w1.v4, arrayMap(__cg_e -> tuple(concat('User', ':',"],
    );
    // A may-NULL list: present-only, NULL of a group with none present
    // (count of the rows where it is not NULL).
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(CASE WHEN a.age > 26 THEN bs END) AS m",
        &[
            "argMinIf(",
            "count(CASE WHEN",
        ],
    );
    // Databricks: min_by/max_by over the same key.
    let got = squash(
        &databricks_sql(
            "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(bs) AS m",
            &social(),
        )
        .unwrap(),
    );
    assert!(got.contains("min_by(w1.v4,"), "{got}");
    assert!(got.contains("transform(w1.v4, __cg_e ->"), "{got}");
    // Mixed labels/types and a nested aggregate stay loud. (`ORDER BY`
    // the result lowers since #1378c, by this same key:
    // `order_by_lists_of_nodes_1378c`.)
    not_lowered(
        "MATCH (a:User), (p:Post) RETURN min([a, p]) AS m",
        "several labels or types, or with values",
    );
    not_lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(min(bs)) AS m",
        "nested aggregate",
    );
}

/// #1378b residual: `reverse()` of a list of nodes or relationships (any
/// depth, a path's nodes/relationships included) is the held list reversed;
/// NULL where the list is (its `list_null`), as `tail`'s is.
#[test]
fn reverse_of_lists_of_nodes_1378b() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN reverse(bs) AS l",
        "MATCH (a:User) WITH collect(a) AS l RETURN reverse(l) AS f",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN reverse(nodes(p)) AS n",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN reverse(relationships(p)) AS n",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN reverse(bs)[0].name AS n, size(reverse(bs)) AS s, count(reverse(bs)) AS c",
        "MATCH (a:User) WITH a, CASE WHEN a.age > 26 THEN [a] END AS l RETURN reverse(l) AS r",
    ] {
        sql(q);
    }
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN reverse(bs) AS l",
        &["reverse(w1.v4)"],
    );
}

/// #1378b residual: a map holding a list of nodes or relationships (one
/// shape, never NULL) renders its elements' values at depth in the whole
/// map, and a read-back `m.k` is typed as that list (returned as its
/// elements' values, indexed, sized). Internally the map still holds
/// tuple lists (grouping, UNWIND); only the final RETURN renders values.
/// Loud, never silent: a mixed-label list, a list that may be NULL, and
/// a map inside a map/list holding one (its key's kind would be lost on
/// read-back). (A direct node value lowers since #1378c:
/// `a_map_holding_a_node_directly_1378c`.)
#[test]
fn a_map_holding_a_node_list_1378b() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN {bs: [a, b]} AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN {bs: [a, b], n: 1} AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN {bs: bs} AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN {bs: reverse(bs)} AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH {bs: [a, b]} AS m RETURN m.bs AS l",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH {bs: [a, b]} AS m RETURN m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH {bs: [a, b]} AS m RETURN size(m.bs) AS n, m.bs[0].name AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH {bs: [[a], [b]]} AS m RETURN m.bs AS l",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN {rs: [r]} AS m",
    ] {
        sql(q);
    }
    // The whole map at RETURN: the list's elements as node values inside
    // the map, not their tuples.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN {bs: [a, b]} AS m",
        &[
            "map('bs', CAST(arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1))",
            "'elementId'",
        ],
    );
    // The read-back as a RETURN item: the list's values, as a top-level
    // node list is returned.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH {bs: [a, b]} AS m RETURN m.bs AS l",
        &["arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1))"],
    );
    // A map value carried by a WITH and returned whole renders at depth too.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH {bs: [a, b]} AS m RETURN m",
        &["map('bs', CAST(arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1))"],
    );
    for (q, why) in [
        (
            "MATCH (a:User), (p:Post) RETURN {bs: [a, p]} AS m",
            "several labels or types, or with values",
        ),
        (
            "MATCH (a:User) WITH a, CASE WHEN a.age > 26 THEN [a] END AS l RETURN {bs: l} AS m",
            "a list of nodes or relationships that may be NULL as a map value",
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN {outer: {bs: [a, b]}} AS m",
            "a map of nodes or relationships of a list",
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [{bs: [a, b]}] AS l",
            "a map of nodes or relationships of a list",
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN {bs: [{x: a}]} AS m",
            "a map of nodes or relationships of a list",
        ),
    ] {
        not_lowered(q, why);
    }
}

/// #1378c residual: `ORDER BY` a list of nodes or relationships (any
/// depth, one shape), by `bs[0]` (a list), `bs[0]`'s element, a path's
/// `nodes()` / `relationships()`, a `min`/`max` result, and a whole node
/// or relationship: by the same per-element order key `min`/`max` use
/// (`list_order_key`: identity text, then properties text; lists compare
/// lexicographically). A list that may be NULL keeps its preceding
/// NULL flag (`list_null`); a single element that may be NULL (an index
/// out of range) sorts by its presence flag first, so NULLs are last
/// ascending / first descending as Neo4j sorts. Mixed labels/types keep
/// the existing named refusal.
#[test]
fn order_by_lists_of_nodes_1378c() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.user_id AS id, bs AS l ORDER BY bs",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.user_id AS id, bs AS l ORDER BY bs DESC",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.user_id AS id ORDER BY bs",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs AS l ORDER BY l DESC",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH a, collect(r) AS rs RETURN a.user_id AS id, rs AS l ORDER BY rs",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss RETURN a.user_id AS id, nss AS l ORDER BY nss[0]",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN a.user_id AS id ORDER BY nodes(p)",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN a.user_id AS id ORDER BY relationships(p) DESC",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[0].user_id AS id ORDER BY bs[0]",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN min(bs) AS m ORDER BY m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN a AS n ORDER BY a",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs WITH a, CASE WHEN a.age > 26 THEN bs END AS l RETURN a.user_id AS id, l AS x ORDER BY l",
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x RETURN x.name AS n ORDER BY x",
        "MATCH (a:User) WITH {n: a} AS m RETURN m.n AS n ORDER BY m.n",
        "MATCH (a:User) WITH {n: a} AS m RETURN m.n AS n ORDER BY n",
    ] {
        sql(q);
    }
    // The key is the min/max key, in the ORDER BY: identity text first,
    // properties text second, per element inside the arrayMap.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.user_id AS id, bs AS l ORDER BY bs",
        &["ORDER BY arrayMap(__cg_e -> tuple(concat('User', ':', toString(tupleElement(__cg_e, 1))), toString(tuple(tupleElement(__cg_e, 2)"],
    );
    let got = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.user_id AS id, bs AS l ORDER BY bs DESC",
    ));
    assert!(
        got.contains("ORDER BY arrayMap(__cg_e -> tuple(concat('User', ':'")
            && got.contains("DESC"),
        "{got}"
    );
    // An indexed element: its presence (NULL out of range) orders first,
    // then its element key.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[0].user_id AS id ORDER BY bs[0]",
        &["IS NULL ASC, tuple(concat('User', ':',"],
    );
    // Databricks: the same key through `transform`.
    let got = squash(
        &databricks_sql(
            "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN a.user_id AS id, bs AS l ORDER BY bs",
            &social(),
        )
        .unwrap(),
    );
    assert!(got.contains("ORDER BY transform(w1.v4, __cg_e ->"), "{got}");
    // Mixed labels/types keep the named refusal, never a native order.
    not_lowered(
        "MATCH (a:User), (p:Post) RETURN [a, p] AS l ORDER BY l",
        "ORDER BY a list of nodes or relationships of several labels or types",
    );
    // A path's nodes of several labels, and a walk's nodes (their tuples
    // are not demanded for a sort key), stay loud as before.
    for q in [
        "MATCH p = (a:User)-[:AUTHORED]->(b:Post) RETURN a.name AS n ORDER BY nodes(p)",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN a.name AS n ORDER BY nodes(p)",
    ] {
        not_lowered(
            q,
            "nodes() of a path other than as a RETURN / WITH item or in size()",
        );
    }
}

/// #1378c residual: a direct node or relationship value inside a map
/// (`{k: a}`): internally the map holds the element's tuple (as a map
/// holding a node list holds tuple lists); the final RETURN renders
/// the entry as the element's value, and a read-back `m.k` / `m['k']`
/// is typed as the element (returned whole, or by its properties).
/// Loud, never silent tuples: a map inside a list/CASE/comprehension
/// holding one (no rendering seam there), a nested map holding one,
/// and a collected map holding one read whole (S11o8, unchanged).
#[test]
fn a_map_holding_a_node_directly_1378c() {
    for q in [
        "MATCH (a:User) RETURN {n: a} AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN {n: a, x: 1} AS m",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN {r: r, n: b.name} AS m",
        "MATCH (a:User) WITH {n: a} AS m RETURN m",
        "MATCH (a:User) WITH {n: a} AS m RETURN m.n AS n",
        "MATCH (a:User) WITH {n: a} AS m RETURN m['n'] AS n",
        "MATCH (a:User) WITH {n: a} AS m RETURN m.n.name AS n",
        "MATCH (a:User) WITH {n: a} AS m RETURN labels(m.n) AS l, m.n.name AS n",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN {n: bs[0]} AS m",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN {n: head(bs)} AS m",
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x RETURN {n: x} AS m",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) WITH {r: r} AS m RETURN m.r AS r, type(m.r) AS t",
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN {n: b} AS m",
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) WITH {n: b} AS m RETURN m.n AS n, m.n.name AS name",
    ] {
        sql(q);
    }
    // The whole map at RETURN: the entry as a node value, not a tuple.
    has(
        "MATCH (a:User) RETURN {n: a} AS m",
        &["map('n', CAST(if(isNull(tupleElement(tuple(", "'elementId'"],
    );
    // Read back whole through a WITH: the element's value.
    has(
        "MATCH (a:User) WITH {n: a} AS m RETURN m.n AS n",
        &["if(isNull(tupleElement(w1.v1__k0, 1))", "'elementId'"],
    );
    // A property of the read-back node: its tuple slot.
    has(
        "MATCH (a:User) WITH {n: a} AS m RETURN m.n.name AS n",
        &["tupleElement(w1.v1__k0,"],
    );
    for (q, why) in [
        (
            "MATCH (a:User) RETURN [{n: a}] AS l",
            "a map of nodes or relationships",
        ),
        (
            "MATCH (a:User) RETURN CASE WHEN a.age > 26 THEN {n: a} ELSE {n: 1} END AS m",
            "a map of nodes or relationships",
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [x IN [a, b] | {n: x}] AS l",
            "a map of nodes or relationships",
        ),
        (
            "MATCH (a:User) RETURN {outer: {n: a}} AS m",
            "a map of nodes or relationships of a list",
        ),
        (
            "MATCH (u:User)-[:FOLLOWS]->(f:User) WITH u, head(collect({n: f})) AS m RETURN m.n",
            "a node or relationship a collected map holds, read whole",
        ),
        // `elementId()` of any element is the server's, never lowered
        // here (as for a scan node itself).
        (
            "MATCH (a:User) WITH {n: a} AS m RETURN elementId(m.n) AS id",
            "elementId() of a node or relationship of a list",
        ),
        // A collected list of such maps, or one such collected map,
        // returned whole: no rendering seam (by its keys only, S11o8).
        (
            "MATCH (a:User) RETURN collect({n: a}) AS ms",
            "a map of nodes or relationships",
        ),
        (
            "MATCH (a:User) WITH {n: a} AS m RETURN collect(m) AS ms",
            "a map of nodes or relationships",
        ),
        (
            "MATCH (a:User) RETURN head(collect({n: a})) AS m",
            "head() of a map",
        ),
        (
            "MATCH (a:User) UNWIND [{n: a}] AS m RETURN m.n.name AS n",
            "a map of nodes or relationships",
        ),
    ] {
        not_lowered(q, why);
    }
}

/// #1378 residual (S15b): `head` / `last` / `tail` of a list of nodes or
/// relationships, and of a list of such lists, lower as for a subscript /
/// slice (S15b): an element out of range (or of a NULL list) is the NULL
/// element, a list out of range is NULL held as `[]` (`list_null`), and
/// `tail` is the slice from the second element. (A map holding a node list
/// lowers since #1378b: `a_map_holding_a_node_list_1378b`.)
#[test]
fn head_last_and_tail_of_lists_of_nodes_1378() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN head(bs) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN last(bs) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN tail(bs) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN last(bs).name AS n, \
         head(bs).age AS a2",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN count(head(bs)) AS c, \
         count(tail(bs)) AS d, count(last(bs)) AS e",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN head(nodes(p)) AS x, tail(nodes(p)) AS y, \
         last(relationships(p)) AS z",
        // Of a list of node lists (and deeper): the element is a node list.
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN head(collect(bs)) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN head([[a, b], [b]]) AS x, \
         last([[a, b], [b]]) AS y, tail([[a, b], [b]]) AS z",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss \
         RETURN head(nss) AS x, last(nss) AS y, tail(nss) AS z",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss \
         RETURN head(nss)[0] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs WITH head(collect(bs)) AS ns \
         RETURN ns AS l",
        "MATCH (a:User) WITH a, CASE WHEN a.age > 26 THEN [[a]] END AS nss RETURN head(nss) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN head([[[a, b]]]) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN size(head([[a, b]])) AS n, \
         count(head([[a, b]])) AS c",
    ] {
        sql(q);
    }
    // Of one node list, `head` is bounds-checked like `bs[0]`: a NULL
    // element outside the list, never a tuple of slot defaults.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN head(bs) AS x",
        &[
            "CASE WHEN length(w1.v4) = 0 THEN tuple(NULL,",
            "arrayElementOrNull(w1.v4, 1)",
        ],
    );
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN last(bs) AS x",
        &["arrayElementOrNull(w1.v4, if((-1) >= 0, (-1)+1, (-1)))"],
    );
    // A property of the head reads its tuple slot (and the index is the
    // first element's, not the second's).
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN head(bs).name AS n",
        &[
            "tupleElement(CASE WHEN length(w1.v4) = 0 THEN tuple(NULL,",
            "arrayElementOrNull(w1.v4, 1)",
        ],
    );
    // Of a list of node lists, `head` reads through `arrayElementOrNull`.
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss \
         RETURN head(nss) AS x",
        &["arrayElementOrNull("],
    );
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN tail(bs) AS x",
        &["arraySlice(w1.v4, 2)"],
    );
    // (A map holding a node list lowers since #1378b,
    // `a_map_holding_a_node_list_1378b`.) Grouping by a `head` that may be
    // NULL (its held `[]` would merge with the empty list) stays loud.
    not_lowered(
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss \
         RETURN head(nss) AS x, count(*) AS c",
        "grouping by a list of nodes or relationships that may be NULL",
    );
}

/// #1378 residual (S15b): three levels of nesting — `count` (DISTINCT or
/// not) and `collect` of a list of lists of node lists count/collect rows
/// (a present list counts once, as at one and two levels), never the
/// per-row sizes the legacy pipeline answered.
#[test]
fn count_and_collect_of_three_levels_of_node_lists_1378() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [[[a, b]]] AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN count([[[a]]]) AS c",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN count(DISTINCT [[[a]]]) AS c",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN count([[[a]]][0..1]) AS c",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         WITH collect(bs) AS x RETURN x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN collect(DISTINCT [[a, b]]) AS x",
        "MATCH (a:User) WITH a, CASE WHEN a.age > 26 THEN [[[a]]] END AS l \
         RETURN count(l) AS c",
    ] {
        sql(q);
    }
    // Nested aggregates in one pipe stage refuse loudly (they used to
    // inline into aggregate-in-aggregate SQL, Code 184 live).
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN collect(collect(bs)) AS x",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN count(collect(bs)) AS c",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN collect(collect(b)) AS x",
    ] {
        not_lowered(q, "nested aggregate");
    }
    // A list of node lists that may be NULL is no `collect()` argument
    // (its held `[]` would be collected as a list).
    not_lowered(
        "MATCH (a:User) WITH a, [x IN split(CASE WHEN a.age > 26 THEN 'x' END, ',') | [a]] AS l \
         RETURN collect(l) AS ls",
        "collect() of lists of nodes or relationships",
    );
}

/// Lists of lists of nodes or relationships: `collect()` of a list that is
/// never NULL, and returned lists of lists as their elements' values, a
/// parameter per depth (P-4c S11c).
#[test]
fn lists_of_lists_of_nodes_and_relationships() {
    for q in [
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) WITH a, count(DISTINCT relationships(p)) AS c, \
         collect(relationships(p)) AS rss RETURN a.name, c, size(rss) AS n",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN a.name, collect(nodes(p)) AS nss",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(nodes(p)) AS nss \
         UNWIND nss AS ns RETURN a.name, size(ns) AS n",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN collect(bs) AS bss",
    ] {
        sql(q);
    }
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [[a, b], [b]] AS l",
        &["arrayMap(__cg_e -> arrayMap(__cg_e1 -> "],
    );
    // A list that may be NULL is not collected (`split(NULL)`, #1377).
    not_lowered(
        "MATCH (a:User) WITH a, [x IN split(CASE WHEN a.age > 26 THEN 'x' END, ',') | a] AS l \
         RETURN collect(l) AS ls",
        "collect() of lists of nodes or relationships",
    );
}

/// `label(n)`: a node's one label as a string (a ClickGraph function, as the
/// legacy pipeline reads it); `id()` of an element that matches nothing is
/// NULL in a query with no rows (P-4c S11d).
#[test]
fn the_label_of_a_node_and_ids_of_what_matches_nothing() {
    has(
        "MATCH (u:User)-[:FOLLOWS]->(x:User) RETURN label(x) AS l",
        &["'User' AS \"l\""],
    );
    has(
        "MATCH (n) RETURN DISTINCT label(n) AS l",
        &["__cg_label AS \"l\""],
    );
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN label(b) AS l",
        &["CASE WHEN o1.v2__user_id IS NULL THEN NULL ELSE 'User' END AS \"l\""],
    );
    sql("MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN [x IN bs | label(x)] AS l");
    has(
        "MATCH (a:Post)-[r:AUTHORED]->(b:User) RETURN type(r), id(a), labels(a) LIMIT 5",
        &["NULL AS \"id(a)\"", "WHERE false"],
    );
    // The value type of what an OPTIONAL MATCH of the impossible left NULL.
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:AUTHORED]->(p:User) RETURN valueType(p) AS t",
        &["'NULL' AS \"t\""],
    );
    // label() of a relationship: neither pipeline reads it.
    not_lowered(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN label(r) AS l",
        "label() of a node or relationship",
    );
}

#[test]
fn ids_compared_with_integers() {
    // The library's `id(n)` is the node's key.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(o:User) WHERE id(a) = 2 RETURN o.name",
        &["WHERE v0.user_id = '2'"],
    );
    has(
        "MATCH (a:User) WHERE NOT id(a) IN [1, 2] RETURN a.name",
        &["WHERE NOT (v0.user_id = '1' OR v0.user_id = '2')"],
    );
    has(
        "MATCH (a:User) WHERE 3 <> id(a) RETURN a.name",
        &["NOT v0.user_id = '3'"],
    );
    // Of a node of several labels: its key, of whichever label.
    has(
        "MATCH (a) WHERE id(a) IN [1] RETURN a.name",
        &["toString(v0.__cg_id_0) = '1'"],
    );
    // `x IN []` is false, `x` NULL or not.
    has(
        "MATCH (a:User) WHERE id(a) IN [] RETURN a.name",
        &["WHERE false"],
    );
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN NOT id(b) IN [] AS x",
        &["CAST(NOT false AS Nullable(Bool)) AS \"x\""],
    );
    // On the server an integer is one of its ids: the node of that label
    // and key, or none.
    let server = LowerOptions {
        id_lookup: Some(IdLookup {
            node: std::sync::Arc::new(|id| match id {
                101 => Some(("User".to_string(), "2".to_string())),
                102 => Some(("Post".to_string(), "5".to_string())),
                104 => Some(("User".to_string(), "p|q".to_string())),
                _ => None,
            }),
            element: std::sync::Arc::new(|id| match id {
                201 => Some("FOLLOWS:7:1->2-".to_string()),
                202 => Some("LIKED:9:1->5-".to_string()),
                203 => Some("FOLLOWS:a\\:'b:1->2-".to_string()),
                _ => None,
            }),
        }),
        ..LowerOptions::default()
    };
    let on_server = |q: &str, parts: &[&str]| {
        let got = lowered(q, &social(), &server);
        for p in parts {
            assert!(got.contains(p), "{q}\nmissing `{p}` in\n{got}");
        }
    };
    on_server(
        "MATCH (a:User) WHERE id(a) IN [101, 102, 103] RETURN a.name",
        &["WHERE v0.user_id = '2'"],
    );
    on_server(
        "MATCH (a) WHERE id(a) = 102 RETURN a.name",
        &["(v0.__cg_label = 'Post' AND toString(v0.__cg_id_0) = '5')"],
    );
    on_server(
        "MATCH (a:User) WHERE id(a) = 102 RETURN a.name",
        &["WHERE false"],
    );
    // A key of one column is the id's whole text.
    on_server(
        "MATCH (a:User) WHERE id(a) = 104 RETURN a.name",
        &["WHERE v0.user_id = 'p|q'"],
    );
    on_server(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN id(b) = 103 AS x",
        &["CASE WHEN o1.v2__user_id IS NULL THEN NULL ELSE false END AS \"x\""],
    );
    // ORDER BY an `id()` sorts by the key, as its value is.
    has(
        "MATCH (a:User) RETURN a.name, id(a) AS i ORDER BY i DESC",
        &["v0.user_id AS \"i\"", "ORDER BY v0.user_id DESC"],
    );
    has(
        "MATCH (a:User) RETURN a.name ORDER BY id(a)",
        &["ORDER BY v0.user_id ASC"],
    );
    // Ordered against an integer: by the key (S11l).
    has(
        "MATCH (a:User) WHERE id(a) > 3 RETURN a.name",
        &["WHERE v0.user_id > 3"],
    );
    // A relationship's id is Bolt's number for it, only the server's.
    not_lowered(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE id(r) = 1 RETURN b.name",
        "id() of a relationship other than",
    );
    // On the server (#1410): the relationship of the element id it gave the
    // number, compared with the relationship's (`value.rs`); of another
    // type, or a number it did not give, none.
    let follows = format!(
        "concat('FOLLOWS:', concat({}), ':', toString(v1.follower_id), '->', toString(v1.followed_id), '-')",
        edge_text("v1.follow_id")
    );
    on_server(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE id(r) = 201 RETURN b.name",
        &[&format!("WHERE {follows} = 'FOLLOWS:7:1->2-'")],
    );
    on_server(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE id(r) IN [201, 202, 203, 204] RETURN b.name",
        &[&format!(
            r"WHERE ({follows} = 'FOLLOWS:7:1->2-' OR {follows} = 'FOLLOWS:a\\:''b:1->2-')"
        )],
    );
    on_server(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE NOT id(r) IN [201] RETURN b.name",
        &[&format!("WHERE NOT {follows} = 'FOLLOWS:7:1->2-'")],
    );
    on_server(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE id(r) = 202 RETURN b.name",
        &["WHERE false"],
    );
    // A relationship of several types: by its element id of its row's type.
    on_server(
        "MATCH (a:User)-[r:FOLLOWS|LIKED]->(b) WHERE id(r) = 202 RETURN b",
        &[
            "concat(v1.__cg_type, ':', CASE WHEN",
            "-') = 'LIKED:9:1->5-'",
        ],
    );
    // SQL that read the server's ids holds only while they are known: the
    // translation says so, and the server does not cache it (review).
    let with_mapper = |q: &str| {
        translate_bound_plan(
            q,
            &social(),
            &ReadOptions {
                id_mapper: Some(crate::server::bolt_protocol::id_mapper::IdMapper::new()),
                ..ReadOptions::default()
            },
        )
        .unwrap()
        .session_ids
    };
    assert!(with_mapper(
        "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE id(r) = 201 RETURN b.name"
    ));
    assert!(with_mapper("MATCH (a:User) WHERE id(a) = 5 RETURN a.name"));
    assert!(!with_mapper(
        "MATCH (a:User) WHERE a.user_id = 5 RETURN a.name"
    ));
    // A RETURN item of one is a boolean (review).
    on_server(
        "MATCH (a:User)-[r:FOLLOWS]->(b) RETURN id(r) = 201 AS x",
        &[&format!(
            "CAST({follows} = 'FOLLOWS:7:1->2-' AS Nullable(Bool)) AS \"x\""
        )],
    );
    // An OPTIONAL MATCH's NULL relationship: NULL.
    on_server(
        "MATCH (a:User) OPTIONAL MATCH (a)-[r:FOLLOWS]->(b:User) RETURN id(r) = 999 AS x",
        &["CASE WHEN", "IS NULL THEN NULL ELSE false END AS \"x\""],
    );
}

/// S11l (user 2026-10-11): `id()` as a value. A node's is its key; ids
/// compared with ids compare the elements; a WITH-carried node id is still
/// one when returned; a relationship's RETURN item holds its element id,
/// which the server and the library return as Bolt's number.
#[test]
fn ids_as_values() {
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE id(a) <> id(b) RETURN count(*) AS n",
        &["WHERE v0.user_id <> v2.user_id"],
    );
    // Of different labels: never equal, whatever their keys.
    has(
        "MATCH (a:User)-[:AUTHORED]->(p:Post) WHERE id(a) = id(p) RETURN count(*) AS n",
        &["WHERE false"],
    );
    let carried = translate_bound_plan(
        "MATCH (a:User) WITH id(a) AS i RETURN i",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap();
    assert!(
        matches!(&carried.shape[0].kind, ResultKind::NodeId { label } if label == "User"),
        "{:?}",
        carried.shape
    );
    let rel = translate_bound_plan(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN id(r) AS i",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap();
    assert!(
        matches!(rel.shape[0].kind, ResultKind::ElementIdNumber),
        "{:?}",
        rel.shape
    );
    assert!(
        squash(&rel.sql).contains(
            "toString(v1.follow_id), '\\\\', '\\\\\\\\'), ':', '\\\\:'), '|', '\\\\|') END), ':', \
             toString(v1.follower_id), '->', toString(v1.followed_id), '-') AS \"i\""
        ),
        "{}",
        rel.sql
    );
    // Of several types: its element id of its row's type (I3b).
    let rels = translate_bound_plan(
        "MATCH (a:User)-[r:FOLLOWS|LIKED]->(b) RETURN id(r) AS i",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap();
    assert!(
        matches!(rels.shape[0].kind, ResultKind::ElementIdNumber)
            && squash(&rels.sql).contains("concat(v1.__cg_type, ':', CASE WHEN"),
        "{:?}\n{}",
        rels.shape,
        rels.sql
    );
    // Bolt's number is computed after the query: nothing orders by it.
    for q in [
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN id(r) AS i ORDER BY i",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN id(r) AS i ORDER BY id(r) DESC",
    ] {
        not_lowered(q, "ORDER BY an id() the server numbers");
    }
    has(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User), (c:User)-[s:FOLLOWS]->(d:User) \
         WHERE id(r) <> id(s) RETURN count(*) AS n",
        &["v1.follow_id <> v4.follow_id"],
    );
}

/// `id(n)` of a node of several labels (I5b, #1383) is the node's element id,
/// which the server and the library return as Bolt's number for it, as a
/// relationship's is; a UNION column of `id()`s of different labels is so in
/// every arm.
#[test]
fn id_of_a_node_of_several_labels_is_its_element_id() {
    let (sql, shape) = shaped("MATCH (n) RETURN id(n) AS i", &social());
    assert!(
        matches!(shape[0].kind, ResultKind::ElementIdNumber)
            && sql.contains(r#"concat(v0.__cg_label, ':', toString(v0.__cg_id_0), '-') AS "i""#),
        "{shape:?}\n{sql}"
    );
    // Sorted by the node's identity, as `ORDER BY id(n)` is.
    let (sql, _) = shaped("MATCH (n) RETURN id(n) AS i ORDER BY i DESC", &social());
    assert!(
        sql.ends_with("ORDER BY v0.__cg_label DESC NULLS FIRST, v0.__cg_id_0 DESC NULLS FIRST"),
        "{sql}"
    );
    // NULL where an OPTIONAL MATCH found no node.
    let (sql, _) = shaped(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS|LIKED]->(m) RETURN id(m) AS i",
        &social(),
    );
    assert!(
        sql.contains(
            "CASE WHEN o1.v2____cg_label IS NULL THEN NULL ELSE \
             concat(o1.v2____cg_label, ':', toString(o1.v2____cg_id_0), '-') END"
        ),
        "{sql}"
    );
    // An expression of the item would read the element id's text.
    for q in [
        "MATCH (n) RETURN id(n) AS i ORDER BY i + 1",
        "MATCH (n) RETURN id(n) AS i ORDER BY toString(i)",
        "MATCH (n) RETURN id(n) AS i ORDER BY [i]",
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) RETURN id(r) AS i ORDER BY toString(i)",
    ] {
        not_lowered(q, "ORDER BY an expression of an id() the server numbers");
    }
    // No identity column is a column of a grouped or distinct result.
    for q in [
        "MATCH (n) RETURN id(n) AS i, count(*) AS c ORDER BY i",
        "MATCH (n) RETURN DISTINCT id(n) AS i ORDER BY i",
    ] {
        not_lowered(q, "ORDER BY an id() the server numbers");
    }
    let (sql, _) = shaped("MATCH (n) RETURN id(n) AS i, count(*) AS c", &social());
    assert!(
        sql.contains(r#"GROUP BY concat(v0.__cg_label, ':', toString(v0.__cg_id_0), '-')"#),
        "{sql}"
    );
    // Of different labels in a UNION column: every arm returns the element
    // id, under UNION as under UNION ALL (a text needs no element identity).
    for union in ["UNION ALL", "UNION"] {
        let (sql, shape) = shaped(
            &format!("MATCH (a:User) RETURN id(a) AS x {union} MATCH (p:Post) RETURN id(p) AS x"),
            &social(),
        );
        assert!(
            matches!(shape[0].kind, ResultKind::ElementIdNumber)
                && sql.contains("concat('User:', toString(v0.user_id), '-')")
                && sql.contains("concat('Post:', toString(v2.post_id), '-')"),
            "{union}: {shape:?}\n{sql}"
        );
    }
    // Of one label in every arm: the keys, as before.
    let (_, shape) = shaped(
        "MATCH (a:User) RETURN id(a) AS x UNION ALL MATCH (b:User) RETURN id(b) AS x",
        &social(),
    );
    assert!(
        matches!(&shape[0].kind, ResultKind::NodeId { label } if label == "User"),
        "{shape:?}"
    );
    // A node of several labels and a relationship in one column.
    let (_, shape) = shaped(
        "MATCH (n) RETURN id(n) AS x UNION ALL MATCH ()-[r:FOLLOWS]->() RETURN id(r) AS x",
        &social(),
    );
    assert!(
        matches!(shape[0].kind, ResultKind::ElementIdNumber),
        "{shape:?}"
    );
    // A key a WITH carried cannot be read as the element id.
    not_lowered(
        "MATCH (a:User) WITH id(a) AS i RETURN i AS x \
         UNION ALL MATCH (p:Post) RETURN id(p) AS x",
        "one carried by a WITH",
    );
}

/// S15g (#1383): a UNION column of `id()`s of different labels keeps the
/// element-id kind, so Bolt numbers it (metadata `ElementIdNumber`) while
/// HTTP and the library still read the element-id text. An impossible arm's
/// `id()` is NULL of that kind, so the UNION answers it.
#[test]
fn a_union_of_ids_keeps_the_element_id_kind_1383() {
    use crate::server::bolt_protocol::result_transformer::ReturnItemType as T;
    for union in ["UNION ALL", "UNION"] {
        let q = format!(
            "MATCH (p:Post) WHERE p.post_id = 1 RETURN id(p) AS i {union} \
             MATCH (u:User) WHERE u.user_id = 1 RETURN id(u) AS i"
        );
        let (sql, shape) = shaped(&q, &social());
        assert!(
            matches!(shape[0].kind, ResultKind::ElementIdNumber)
                && sql.contains("concat('Post:', toString(v0.post_id), '-')")
                && sql.contains("concat('User:', toString(v2.user_id), '-')"),
            "{union}: {shape:?}\n{sql}"
        );
        let (_, stmt) = crate::open_cypher_parser::parse_cypher_statement(&q).unwrap();
        let bound = crate::translate::translate_read(
            stmt,
            &social(),
            crate::translate::ReadOptions {
                cypher: q.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            matches!(bound.return_metadata()[0].item_type, T::ElementIdNumber),
            "{union}: {:?}",
            bound.return_metadata()
        );
    }
    // Impossible arm: its id() is NULL (no rows, or a NULL row under
    // OPTIONAL MATCH), and the UNION still answers.
    for q in [
        "MATCH (a:User)-[:NOPE]->(b:User) RETURN id(a) AS i \
         UNION ALL MATCH (u:User) RETURN id(u) AS i",
        "MATCH (a:User) OPTIONAL MATCH (a)-[:NOPE]->(b:User) RETURN id(b) AS i \
         UNION ALL MATCH (u:User) RETURN id(u) AS i",
        "MATCH (u:User) RETURN id(u) AS i \
         UNION ALL MATCH (a:User)-[:NOPE]->(b:User) RETURN id(a) AS i",
    ] {
        let (sql, shape) = shaped(q, &social());
        assert!(
            matches!(shape[0].kind, ResultKind::ElementIdNumber) && sql.contains("NULL"),
            "{q}: {shape:?}\n{sql}"
        );
    }
}

/// S15h (#1383): `label(x)` / `type(x)` / `labels(x)[0]` / `x.name` of a
/// `reduce` element spell as a comprehension element's do, with no
/// `label(` passthrough into `arrayFold`.
#[test]
fn functions_of_a_reduce_element_1383() {
    let (sql, _) = shaped(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) \
         RETURN reduce(s = '', x IN [a] | s + label(x)) AS z",
        &social(),
    );
    assert!(!sql.contains("label(") && sql.contains("'User'"), "{sql}");
    let (sql, _) = shaped(
        "MATCH (a:User)-[r:FOLLOWS]->(b:User) \
         RETURN reduce(s = '', x IN [r] | s + type(x)) AS z",
        &social(),
    );
    assert!(!sql.contains("type(") && sql.contains("'FOLLOWS'"), "{sql}");
    let (sql, _) = shaped(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) \
         RETURN reduce(s = '', x IN [a] | s + labels(x)[0]) AS z",
        &social(),
    );
    assert!(!sql.contains("labels(") && sql.contains("'User'"), "{sql}");
    let (sql, _) = shaped(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) \
         RETURN reduce(s = '', x IN [a] | s + x.name) AS z",
        &social(),
    );
    assert!(sql.contains("tupleElement("), "{sql}");
}

/// S15h (#1383): `label()` (and `type` / `labels` / `id` / `elementId`) of a
/// non-node value is refused by name, never passed through to ClickHouse.
#[test]
fn label_of_a_non_node_is_refused_1383() {
    for q in [
        "MATCH (a:User) RETURN label(null) AS z",
        "MATCH (a:User) RETURN label(a.name) AS z",
        "MATCH (a:User) RETURN label(1) AS z",
        // Of a value of unknown kind (fix round 1): a nested call, a list
        // of scalars, a parameter — nothing reaching the refusal can
        // execute, so all five names refuse there.
        "MATCH (a:User) RETURN label(label(a)) AS z",
        "MATCH (a:User) RETURN label(id(a)) AS z",
        "MATCH (a:User) RETURN label([1, 2]) AS z",
        "MATCH (a:User) RETURN label($p) AS z",
    ] {
        not_lowered(q, "label() of a non-node");
    }
    not_lowered(
        "MATCH (a:User) RETURN type(a.name) AS z",
        "type() of a non-relationship",
    );
    not_lowered(
        "MATCH (a:User) RETURN labels(a.name) AS z",
        "labels() of a non-node",
    );
    not_lowered(
        "MATCH (a:User) RETURN id(a.name) AS z",
        "id() of a non-node",
    );
    not_lowered(
        "MATCH (a:User) RETURN elementId(1) AS z",
        "elementId() of a non-node",
    );
}

/// A UNION ALL column whose arms hold nodes of different labels, or
/// relationships of different definitions, is a value in every arm (S11f).
#[test]
fn union_columns_of_different_labels_or_definitions() {
    let node = ResultKind::Graph(GraphType::Node);
    let (sql, shape) = shaped(
        "MATCH (u:User) RETURN u AS x, 1 AS k UNION ALL MATCH (p:Post) RETURN p AS x, 2 AS k",
        &social(),
    );
    assert_eq!(
        kinds(&shape),
        vec![column("x", node.clone()), column("k", ResultKind::Value)]
    );
    assert_eq!(sql.matches("map('elementId'").count(), 2, "{sql}");
    // A node of several labels in another arm.
    let (_, shape) = shaped(
        "MATCH (a:User)-->(o) RETURN o UNION ALL MATCH (a:User)<--(o) RETURN o",
        &social(),
    );
    assert_eq!(kinds(&shape), vec![column("o", node)]);
    // UNION (not ALL): the arms identify such elements differently.
    not_lowered(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:AUTHORED]->(p:Post) RETURN p AS x \
         UNION MATCH (n) WHERE n.post_id = 2 RETURN n AS x",
        "UNION (not ALL) of a column of nodes of different labels",
    );
    // Its properties as columns: of different names in each arm.
    not_lowered(
        "MATCH (u:User) RETURN u.* UNION ALL MATCH (u:Post) RETURN u.*",
        "`v.*` in a UNION column of different labels",
    );
    // Relationships of different types.
    let (_, shape) = shaped(
        "MATCH ()-[r:FOLLOWS]->() RETURN r AS x UNION ALL MATCH ()-[r:LIKED]->() RETURN r AS x",
        &social(),
    );
    assert_eq!(
        kinds(&shape),
        vec![column("x", ResultKind::Graph(GraphType::Relationship))]
    );
    // A node and a relationship, or a node and a value: not lowered.
    not_lowered(
        "MATCH (u:User) RETURN u AS x UNION ALL MATCH ()-[r:FOLLOWS]->() RETURN r AS x",
        "of a different kind or label",
    );
    not_lowered(
        "MATCH (u:User) RETURN u AS x UNION ALL MATCH (p:Post) RETURN p.title AS x",
        "of a different kind or label",
    );
}

/// S11h: an edge `constraints:` expression holds of every relationship of
/// its definition, read either way, in a union of definitions, along a
/// walk and in a shortest-path search.
#[test]
fn edge_constraints_keep_the_relationships_they_hold_of() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_constraints
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, age: age, born: born_year }
      property_types: { user_id: integer, age: integer, born: integer }
    - label: Post
      database: db
      table: posts
      node_id: post_id
      property_mappings: { post_id: post_id, ts: ts, label: computed }
      property_types: { post_id: integer, ts: integer, label: string }
  edges:
    - type: FOLLOWS
      database: db
      table: follows
      from_id: src
      to_id: dst
      from_node: User
      to_node: User
      property_mappings: {}
      constraints: "from.age > to.age OR from.born = to.born"
    - type: KNOWS
      database: db
      table: knows
      from_id: src
      to_id: dst
      from_node: User
      to_node: User
      property_mappings: {}
    - type: WROTE
      database: db
      table: wrote
      from_id: uid
      to_id: pid
      from_node: User
      to_node: Post
      property_mappings: {}
      constraints: "from.born <= to.ts"
    - type: TAGGED
      database: db
      table: tagged
      from_id: uid
      to_id: pid
      from_node: User
      to_node: Post
      property_mappings: {}
      constraints: "from.age < to.nonesuch"
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let sql = |q: &str| {
        translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .sql
    };
    let has = |q: &str, parts: &[&str]| {
        let got = squash(&sql(q));
        for p in parts {
            assert!(got.contains(p), "{q}\nmissing `{p}` in\n{got}");
        }
    };
    // One definition, each way: its stored `from` is the node it leaves.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN a.user_id, b.user_id",
        &["WHERE (v0.age > v2.age OR v0.born_year = v2.born_year)"],
    );
    has(
        "MATCH (a:User)<-[:FOLLOWS]-(b:User) RETURN a.user_id, b.user_id",
        &["WHERE (v2.age > v0.age OR v2.born_year = v0.born_year)"],
    );
    has(
        "MATCH (u:User)-[:WROTE]->(p:Post) RETURN p.post_id",
        &["WHERE v0.born_year <= v2.ts"],
    );
    // Read both ways: each row says which way it was stored.
    has(
        "MATCH (a:User)-[:FOLLOWS]-(b:User) RETURN count(*) AS n",
        &[
            r#"1 AS "__cg_forward""#,
            r#"0 AS "__cg_forward""#,
            "WHERE CASE WHEN v1.__cg_forward = 1 THEN (v0.age > v2.age OR v0.born_year = \
             v2.born_year) ELSE (v2.age > v0.age OR v2.born_year = v0.born_year) END",
        ],
    );
    // A union's constrained definition keeps its rows the constraint holds
    // of; the other's arm is unchanged.
    let union = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS|KNOWS]->(b:User) RETURN count(*) AS n",
    ));
    assert!(
        union.contains(
            "FROM db.follows AS e JOIN db.users AS __cg_cfrom ON __cg_cfrom.user_id = e.src \
             JOIN db.users AS __cg_cto ON __cg_cto.user_id = e.dst \
             WHERE (__cg_cfrom.age > __cg_cto.age OR __cg_cfrom.born_year = __cg_cto.born_year)"
        ),
        "{union}"
    );
    assert_eq!(union.matches("__cg_cfrom ON").count(), 1, "{union}");
    // A directed walk of one definition from its `from` end: the
    // generator's, forward, carrying what the next step reads of the node it
    // leaves; the constraint parenthesized among the step's conditions (an
    // `OR` would escape the hop limit and uniqueness: review).
    let walk = squash(&sql(
        "MATCH (a:User)-[:FOLLOWS*1..3]->(b:User) WHERE a.user_id = 7 RETURN b.user_id",
    ));
    for part in [
        "WHERE (start_node.age > end_node.age OR start_node.born_year = end_node.born_year)",
        "end_node.age as end_cg_age",
        "end_node.born_year as end_cg_born",
        "AND (vp.end_cg_age > end_node.age OR vp.end_cg_born = end_node.born_year)",
        "JOIN db.follows AS rel ON start_node.user_id = rel.src",
    ] {
        assert!(walk.contains(part), "missing `{part}` in\n{walk}");
    }
    // Undirected, a shortest path, or restricted only at its `to` end (the
    // generator would walk forward from every node: review): the walk of
    // its definitions, over the relationships the constraint keeps.
    for q in [
        "MATCH (a:User)-[:FOLLOWS*1..2]-(b:User) RETURN count(*) AS n",
        "MATCH p = shortestPath((a:User)-[:FOLLOWS*1..3]->(b:User)) \
         WHERE a.user_id = 1 AND b.user_id = 2 RETURN length(p)",
        "MATCH (a:User)-[:FOLLOWS*1..3]->(b:User) WHERE b.user_id = 7 RETURN a.user_id",
    ] {
        has(
            q,
            &["WHERE (__cg_cfrom.age > __cg_cto.age OR __cg_cfrom.born_year = __cg_cto.born_year)"],
        );
    }
    // An OPTIONAL MATCH reads the node it shares from its table: the
    // constraint reads its properties, also when another relationship of
    // the pattern reaches it first (review).
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) RETURN a.user_id, b.user_id",
        &["JOIN db.users AS v2 ON v1.dst = v2.user_id WHERE (v0.age > v2.age"],
    );
    has(
        "MATCH (a:User) OPTIONAL MATCH (b:User)<-[:KNOWS]-(a)-[:FOLLOWS]->(c:User) \
         RETURN a.user_id, b.user_id, c.user_id",
        &["WHERE (d2.p2_v0_age > v4.age OR d2.p2_v0_born = v4.born_year)"],
    );
    // A drive exports what the constraint reads of the shared node.
    has(
        "MATCH (a:User)-[:KNOWS]->(x:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User) \
         WHERE b.user_id > x.user_id RETURN a.user_id, b.user_id",
        &["AS \"p2_v0_age\""],
    );
    // A constraint of a property the node does not declare as a column is
    // not lowered (the generator could not apply it either).
    match translate_bound_plan(
        "MATCH (u:User)-[:TAGGED]->(p:Post) RETURN p.post_id",
        &schema,
        &ReadOptions::default(),
    ) {
        Err(e) if e.contains("edge constraint `from.age < to.nonesuch`") => {}
        other => panic!("expected the constraint refused, got {other:?}"),
    }
}

/// #1402: one Cypher binding for edge constraints in every mechanism. The
/// probe schema (spec §Problem): `P(id, age, born, name, tag)`, edge `K`
/// carrying `constraint`, edge `L` unconstrained. Each shape renders the
/// same predicate modulo its end aliases.
fn constraint_schema(constraint: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        r#"
name: lower_one_constraint
graph_schema:
  nodes:
    - label: P
      database: db
      table: p
      node_id: id
      property_mappings: {{ id: id, age: age, born: born, name: name, tag: tag }}
  edges:
    - type: K
      database: db
      table: k
      from_id: src
      to_id: dst
      from_node: P
      to_node: P
      property_mappings: {{}}
      constraints: "{constraint}"
    - type: L
      database: db
      table: l
      from_id: src
      to_id: dst
      from_node: P
      to_node: P
      property_mappings: {{}}
"#
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// The squashed SQL of `q` over a one-constraint schema, or its refusal.
fn constraint_sql(constraint: &str, q: &str) -> Result<String, String> {
    translate_bound_plan(q, &constraint_schema(constraint), &ReadOptions::default())
        .map(|t| squash(&t.sql))
        .map_err(|e| e.to_string())
}

/// Every shape of a `K` relationship, as `(name, query)`.
fn shape_queries() -> [(&'static str, &'static str); 4] {
    [
        ("single", "MATCH (a:P)-[:K]->(b:P) RETURN count(*) AS n"),
        (
            "walk1..1",
            "MATCH (a:P)-[:K*1..1]->(b:P) RETURN count(*) AS n",
        ),
        (
            "walk1..2",
            "MATCH (a:P)-[:K*1..2]->(b:P) RETURN count(*) AS n",
        ),
        ("union", "MATCH (a:P)-[:K|L]->(b:P) RETURN count(*) AS n"),
    ]
}

#[test]
fn edge_constraint_means_the_same_in_every_shape() {
    let c = "from.age > to.age OR from.born = to.born";
    let want: [(&str, &str); 4] = [
        ("(v0.age > v2.age OR v0.born = v2.born)", ""),
        (
            "(start_node.age > end_node.age OR start_node.born = end_node.born)",
            "",
        ),
        (
            "(start_node.age > end_node.age OR start_node.born = end_node.born)",
            "(vp.end_cg_age > end_node.age OR vp.end_cg_born = end_node.born)",
        ),
        (
            "(__cg_cfrom.age > __cg_cto.age OR __cg_cfrom.born = __cg_cto.born)",
            "",
        ),
    ];
    for ((shape, q), (base, rec)) in shape_queries().iter().zip(want.iter()) {
        let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert!(got.contains(base), "{shape}: missing `{base}` in\n{got}");
        if !rec.is_empty() {
            assert!(got.contains(rec), "{shape}: missing `{rec}` in\n{got}");
        }
    }
}

#[test]
fn edge_constraint_literal_from_dot_is_not_rewritten() {
    // A literal is data: `'from.tag'` stays verbatim in every shape.
    let c = "from.tag = 'from.tag'";
    for (shape, q) in shape_queries() {
        let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert!(
            got.contains("= 'from.tag'")
                && !got.contains("'start_node.tag'")
                && !got.contains("'vp.end_cg_tag'")
                && !got.contains("'__cg_cfrom.tag'"),
            "{shape}: literal rewritten in\n{got}"
        );
    }
    // `'from.x'` is data too: no property `x` lookup, lowers everywhere.
    let c = "from.tag = 'from.x'";
    for (shape, q) in shape_queries() {
        let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert!(
            got.contains("= 'from.x'"),
            "{shape}: missing literal in\n{got}"
        );
    }
}

#[test]
fn edge_constraint_chained_comparison_is_cypher_associative_in_every_shape() {
    let c = "from.born < to.born < 1990";
    let want: [&str; 4] = [
        "v0.born < v2.born AND v2.born < 1990",
        "start_node.born < end_node.born AND end_node.born < 1990",
        "vp.end_cg_born < end_node.born AND end_node.born < 1990",
        "__cg_cfrom.born < __cg_cto.born AND __cg_cto.born < 1990",
    ];
    for ((shape, q), frag) in shape_queries().iter().zip(want.iter()) {
        let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert!(got.contains(frag), "{shape}: missing `{frag}` in\n{got}");
    }
    // The *1..2 walk also holds the conjunction in its base step.
    let got = constraint_sql(c, shape_queries()[2].1).unwrap();
    assert!(
        got.contains(want[1]),
        "walk1..2 base: missing `{}` in\n{got}",
        want[1]
    );
}

#[test]
fn edge_constraint_cypher_only_syntax_in_every_shape() {
    // (constraint, single-hop fragment, from-alias, to-alias per shape are
    // read off the SQL: the dialect spelling, never a raw Cypher token.)
    let cases: [(&str, &str); 3] = [
        ("from.name STARTS WITH 'A'", "startsWith"),
        ("from.name =~ 'A.*'", "match"),
        ("(from.born > 1970) XOR (to.born > 1970)", "xor"),
    ];
    for (c, spelling) in cases {
        for (shape, q) in shape_queries() {
            let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape} {c}: {e}"));
            assert!(
                got.contains(&format!("{spelling}(")),
                "{shape} {c}: missing `{spelling}(` in\n{got}"
            );
            for raw in ["STARTS WITH", "=~", ") XOR ("] {
                assert!(!got.contains(raw), "{shape} {c}: raw `{raw}` in\n{got}");
            }
        }
    }
}

#[test]
fn edge_constraint_string_plus_is_the_same_in_every_shape() {
    let c = "from.name + to.name = 'AnnBob'";
    let want: [&str; 4] = [
        "v0.name + v2.name = 'AnnBob'",
        "start_node.name + end_node.name = 'AnnBob'",
        "vp.end_cg_name + end_node.name = 'AnnBob'",
        "__cg_cfrom.name + __cg_cto.name = 'AnnBob'",
    ];
    for ((shape, q), frag) in shape_queries().iter().zip(want.iter()) {
        let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert!(got.contains(frag), "{shape}: missing `{frag}` in\n{got}");
    }
}

#[test]
fn edge_constraint_division_spelling_agrees_in_every_shape() {
    let c = "from.born / 10 > to.born / 10";
    let want: [&str; 4] = [
        "v0.born / 10 > v2.born / 10",
        "start_node.born / 10 > end_node.born / 10",
        "vp.end_cg_born / 10 > end_node.born / 10",
        "__cg_cfrom.born / 10 > __cg_cto.born / 10",
    ];
    for ((shape, q), frag) in shape_queries().iter().zip(want.iter()) {
        let got = constraint_sql(c, q).unwrap_or_else(|e| panic!("{shape}: {e}"));
        assert!(got.contains(frag), "{shape}: missing `{frag}` in\n{got}");
    }
}

#[test]
fn edge_constraint_undeclared_property_is_refused_in_every_shape() {
    let c = "from.age < to.nonesuch";
    for (shape, q) in shape_queries() {
        assert!(
            constraint_sql(c, q).is_err(),
            "{shape}: undeclared property lowered"
        );
    }
    // An expression-mapped property is refused the same way (column-only).
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_one_constraint_expr
graph_schema:
  nodes:
    - label: P
      database: db
      table: p
      node_id: id
      property_mappings: { id: id, name: "concat(first, last)", first: first, last: last }
  edges:
    - type: K
      database: db
      table: k
      from_id: src
      to_id: dst
      from_node: P
      to_node: P
      property_mappings: {}
      constraints: "from.name = to.name"
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "MATCH (a:P)-[:K]->(b:P) RETURN count(*) AS n",
        "MATCH (a:P)-[:K*1..1]->(b:P) RETURN count(*) AS n",
        "MATCH (a:P)-[:K*1..2]->(b:P) RETURN count(*) AS n",
    ] {
        assert!(
            translate_bound_plan(q, &schema, &ReadOptions::default()).is_err(),
            "{q}: expression-mapped property lowered"
        );
    }
}

/// The migrated `constraint_compiler` unit tests (#1402): the bound
/// renderings of plain comparisons are the text compiler's, byte for byte
/// modulo aliases.
#[test]
fn edge_constraint_plain_comparisons_render_as_before() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_plain_constraints
graph_schema:
  nodes:
    - label: File
      database: db
      table: files
      node_id: id
      property_mappings: { id: id, timestamp: created_at, tenant: tenant_id, status: event_status }
  edges:
    - type: K
      database: db
      table: k
      from_id: src
      to_id: dst
      from_node: File
      to_node: File
      property_mappings: {}
      constraints: "from.tenant = to.tenant AND from.timestamp < to.timestamp"
    - type: L
      database: db
      table: l
      from_id: src
      to_id: dst
      from_node: File
      to_node: File
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:File)-[:K|L]->(b:File) RETURN count(*) AS n",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains(
            "(__cg_cfrom.tenant_id = __cg_cto.tenant_id AND __cg_cfrom.created_at < __cg_cto.created_at)"
        ),
        "{got}"
    );
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:File)-[:K]->(b:File) RETURN count(*) AS n",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("(v0.tenant_id = v2.tenant_id AND v0.created_at < v2.created_at)"),
        "{got}"
    );
}

/// S11n: a lambda written as a higher-order function's argument (the
/// `ch.*` passthrough) is the dialect's lambda over its local parameters,
/// which shadow variables of the same name.
#[test]
fn lambdas_of_higher_order_functions() {
    has(
        "RETURN ch.arrayMap((x, y) -> x + y, [1, 2], [10, 20]) AS s",
        &[r#"arrayMap((v0, v1) -> v0 + v1, [1, 2], [10, 20]) AS "s""#],
    );
    has(
        "MATCH (u:User) WITH collect(u.user_id) AS ids \
         RETURN ch.arrayMap(x -> x * 2, ch.arrayFilter(n -> n > 3, ids)) AS big",
        &["arrayMap(v2 -> v2 * 2, arrayFilter(v3 -> v3 > 3, w1.v1))"],
    );
    // A parameter named as a node shadows it.
    has(
        "MATCH (u:User) RETURN ch.arrayFilter(u -> u > 1, [1, 2]) AS l",
        &["arrayFilter(v1 -> v1 > 1, [1, 2])"],
    );
    // Its value is read as a value: a node, relationship or map the body
    // gives would be read as its tuple (S11n review).
    for q in [
        "MATCH (a:User) RETURN ch.arrayMap(x -> a, [1]) AS r",
        "MATCH (a:User)-[f:FOLLOWS]->(b:User) RETURN ch.arrayMap(x -> f, [1]) AS r",
        "MATCH (a:User) RETURN ch.arrayMap(x -> [a], [1]) AS r",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) RETURN ch.arrayMap(x -> nodes(p), [1]) AS r",
        "MATCH (a:User) WITH collect(a) AS us RETURN ch.arrayMap(x -> us, [1]) AS r",
        "MATCH (a:User) RETURN ch.arrayMap(x -> {k: x}, [1]) AS r",
    ] {
        not_lowered(q, "as a lambda's value");
    }
    // Its properties and identity are values.
    has(
        "MATCH (a:User) RETURN ch.arrayMap(x -> a.name, [1]) AS r",
        &["arrayMap(v1 -> v0.full_name, [1])"],
    );
}

/// S12c: on Spark a node, relationship or path value is a VARIANT object
/// (`to_variant_object` of a `MAP<STRING, VARIANT>`), a path an
/// `ARRAY<VARIANT>` of them; a composite identity's key is a JSON object of
/// its parts' texts (`CAST(struct AS STRING)` quotes none).
#[test]
fn databricks_graph_values() {
    let got = squash(
        &databricks_sql(
            "MATCH p = (u:User)-[r:FOLLOWS]->(f:User) RETURN p",
            &social(),
        )
        .unwrap(),
    );
    for part in [
        "SELECT array(to_variant_object(map('elementId', CAST(concat('User:', \
         CAST(v0.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), \
         'properties', CAST(to_variant_object(map_filter(map('age', CAST(v0.age AS VARIANT),",
        "(__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', \
         CAST(concat('FOLLOWS:', concat(CASE WHEN v1.follow_id IS NULL THEN '\\\\N' ELSE \
         replace(replace(replace(CAST(v1.follow_id AS STRING), '\\\\', '\\\\\\\\'), ':', \
         '\\\\:'), '|', '\\\\|') END), ':', CAST(v1.follower_id AS STRING), '->', \
         CAST(v1.followed_id AS STRING), '-') AS VARIANT)",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    let got = squash(
        &databricks_sql(
            "MATCH (a:Acct)-[r:SENT|PAID]->(b:Acct) RETURN r",
            &composite_walk_schema(),
        )
        .unwrap(),
    );
    assert!(
        got.contains(
            "concat('SENT:Acct:Acct:', to_json(named_struct('_1', CAST(e.fb AS STRING), \
             '_2', CAST(e.fnum AS STRING), '_3', CAST(e.tb AS STRING), \
             '_4', CAST(e.tnum AS STRING)), map('ignoreNullFields', 'false')))"
        ),
        "{got}"
    );
}

/// S12c review: a path's key spells a relationship (or a composite node)
/// alike whether a fixed hop or a walk holds it: the walk's typed tuples are
/// cast to strings field by field (`tuple_value_text`), as `tuple_text`
/// spells loose columns. Else one path cut two ways is two keys (DISTINCT
/// paths overcounted on Spark: 22 for 16).
#[test]
fn databricks_composite_keys_agree() {
    let got = squash(
        &databricks_sql(
            "MATCH p = (a:Acct)-[:SENT*0..1]->(b:Acct)-[:SENT]->(c:Acct)-[:SENT*0..1]->(d:Acct) \
             RETURN count(DISTINCT p) AS n",
            &composite_walk_schema(),
        )
        .unwrap(),
    );
    for part in [
        // A walk's relationships, typed tuples of four columns.
        "transform(v1.path_edges, __x -> concat('SENT:Acct:Acct:', \
         to_json(CAST(__x AS STRUCT<_1: STRING, _2: STRING, _3: STRING, _4: STRING>), \
         map('ignoreNullFields', 'false'))))",
        // A walk's composite nodes.
        "to_json(CAST(struct(end_node.bank, end_node.num) AS STRUCT<_1: STRING, _2: STRING>), \
         map('ignoreNullFields', 'false'))",
        // A node's key from its columns.
        "to_json(named_struct('_1', CAST(v0.bank AS STRING), '_2', CAST(v0.num AS STRING)), \
         map('ignoreNullFields', 'false'))",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    assert!(!got.contains("CAST(__x AS STRING)"), "{got}");
}

/// S11o2: a union label (`union_labels:`): `Message` of `Post` and `Comment`.
fn union_schema(extra: &str) -> Result<GraphSchema, String> {
    GraphSchemaConfig::from_yaml_str(&format!(
        r#"
name: union_labels
graph_schema:
  nodes:
    - label: Person
      database: db
      table: person
      node_id: id
      property_mappings: {{ id: id, name: name }}
    - label: Post
      database: db
      table: post
      node_id: id
      property_mappings: {{ id: id, content: content, imageFile: image_file }}
    - label: Comment
      database: db
      table: comment
      node_id: id
      property_mappings: {{ id: id, content: content }}
  edges:
    - type: HAS_CREATOR
      database: db
      table: post_creator
      from_id: post_id
      to_id: person_id
      from_node: Post
      to_node: Person
      property_mappings: {{}}
    - type: HAS_CREATOR
      database: db
      table: comment_creator
      from_id: comment_id
      to_id: person_id
      from_node: Comment
      to_node: Person
      property_mappings: {{}}
    - type: REPLY_OF
      database: db
      table: reply_post
      from_id: comment_id
      to_id: post_id
      from_node: Comment
      to_node: Post
      property_mappings: {{}}
{extra}
  union_labels:
    - label: Message
      labels: [Post, Comment]
"#
    ))
    .map_err(|e| e.to_string())?
    .to_graph_schema()
    .map_err(|e| e.to_string())
}

#[test]
fn union_labels() {
    let schema = union_schema("").unwrap();
    let sql = |q: &str| {
        squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        )
    };
    // A Message is a Post or a Comment: both tables, by label.
    let got = sql("MATCH (m:Message) RETURN m.content AS c");
    for part in [
        "FROM db.comment",
        "FROM db.post",
        "'Comment' AS \"__cg_label\"",
    ] {
        assert!(got.contains(part), "missing `{part}` in {got}");
    }
    // Its label test reads the row's label; `labels()` lists the union
    // label after the node's own.
    let got = sql("MATCH (m:Message) RETURN m:Comment AS c, m:Message AS d, labels(m) AS ls");
    for part in [
        "CAST(v0.__cg_label = 'Comment' AS Nullable(Bool)) AS \"c\"",
        "CAST((v0.__cg_label = 'Comment' OR v0.__cg_label = 'Post') AS Nullable(Bool)) AS \"d\"",
        "caseWithExpression(v0.__cg_label, 'Comment', ['Comment', 'Message'], 'Post', \
         ['Post', 'Message'], [v0.__cg_label]) AS \"ls\"",
    ] {
        assert!(got.contains(part), "missing `{part}` in {got}");
    }
    let got = sql("MATCH (p:Post) RETURN p:Message AS m, labels(p) AS ls");
    assert!(got.contains("['Post', 'Message'] AS \"ls\""), "{got}");
    assert!(!got.contains("__cg_label"), "{got}");
    // A relationship of a member: a Message that replies to a Post is a
    // Comment.
    let got = sql("MATCH (m:Message)-[:REPLY_OF]->(p:Post) RETURN count(*) AS n");
    assert!(got.contains("FROM db.comment"), "{got}");
    assert!(!got.contains("__cg_label"), "{got}");
    // `(m:Message|Person)` is a Post, a Comment or a Person.
    let got = sql("MATCH (m:Message|Person) RETURN count(*) AS n");
    assert!(got.contains("FROM db.person"), "{got}");
    // Refused: a union label as a relationship end, as a node label, of a
    // label the schema lacks.
    let end = "    - type: LIKES\n      database: db\n      table: likes\n      from_id: a\n      \
               to_id: b\n      from_node: Person\n      to_node: Message\n      property_mappings: {}";
    let err = union_schema(end).unwrap_err();
    assert!(
        err.contains("relationship end is the union label `Message`"),
        "{err}"
    );
    let err = GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Post\n      database: db\n      table: post\n      \
         node_id: id\n      property_mappings: { id: id }\n  union_labels:\n    - label: Post\n      \
         labels: [Post]\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap_err()
    .to_string();
    assert!(err.contains("is also a node label"), "{err}");
    let err = GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Post\n      database: db\n      table: post\n      \
         node_id: id\n      property_mappings: { id: id }\n  union_labels:\n    - label: Message\n      \
         labels: [Post, Nope]\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap_err()
    .to_string();
    assert!(err.contains("`Nope` is not a node label"), "{err}");
}

/// S11o3: a value used as a node (an UNWIND element of collected nodes, as
/// LDBC IC 6 / IC 9 / BI 8 write it) is the clause's node there, tied to it
/// by identity: in the WHERE of an OPTIONAL MATCH too, and one node for
/// every occurrence in the clause.
#[test]
fn a_value_used_as_a_node() {
    let tie = "v3.user_id = tupleElement(w2.v2, 1)";
    has(
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x \
         MATCH (x)-[:FOLLOWS]->(b:User) RETURN x.name AS n, b.name AS m",
        &[tie, "ON v4.follower_id = v3.user_id"],
    );
    has(
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x \
         MATCH (x)-[:FOLLOWS]->(b:User)-[:FOLLOWS]->(x) RETURN count(*) AS n",
        &[tie, "v6.followed_id = v3.user_id"],
    );
    has(
        "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x \
         OPTIONAL MATCH (x)-[:FOLLOWS]->(b:User) RETURN x.name AS n, b.name AS m",
        &[
            "WHERE v3.user_id = tupleElement(d3.v2, 1)",
            "LEFT JOIN optional_o4",
        ],
    );
    // A value that is no node (a number, a relationship): not lowered
    // (Neo4j: a type error); the name as a relationship too.
    for (q, why) in [
        (
            "UNWIND [1, 2] AS x MATCH (x)-[:FOLLOWS]->(b:User) RETURN count(*) AS n",
            "a value not known to be a node used as a node",
        ),
        (
            "MATCH (a:User)-[r:FOLLOWS]->() WITH collect(r) AS l UNWIND l AS x \
             MATCH (x)-[:FOLLOWS]->(y) RETURN count(*) AS n",
            "a value not known to be a node used as a node",
        ),
        (
            "MATCH (a:User) WITH collect(a) AS l UNWIND l AS x MATCH (x)-[x]->(y) \
             RETURN count(*) AS n",
            "is a node, used as a relationship",
        ),
    ] {
        let err = translate_bound_plan(q, &social(), &ReadOptions::default()).unwrap_err();
        assert!(err.contains(why), "{q}: {err}");
    }
}

/// S11o5: `x IN …` of nodes by identity (LDBC IC 3, IC 5, BI 13): a list
/// literal as `x = a OR x = b`; a collected list, or a path's nodes, by its
/// elements' identities (NULL where `x` or the list is).
#[test]
fn a_node_in_a_list() {
    has(
        "MATCH (a:User), (b:User) WHERE a.user_id = 1 AND b.user_id = 2 \
         MATCH (c:User) WHERE c IN [a, b] RETURN c.name AS n",
        &["(v2.user_id = v0.user_id OR v2.user_id = v1.user_id)"],
    );
    has(
        "MATCH (a:User) WHERE a.user_id < 3 WITH collect(a) AS l \
         MATCH (c:User) WHERE NOT c IN l RETURN count(*) AS n",
        &[
            "NOT CAST(CASE WHEN w1.v1 IS NULL THEN NULL WHEN length(w1.v1) = 0 THEN false \
           WHEN v2.user_id IS NULL THEN NULL ELSE length(arrayFilter(__cg_in -> \
           tupleElement(__cg_in, 1) = v2.user_id, w1.v1)) > 0 END AS Nullable(Bool))",
        ],
    );
    has(
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User), (c:User) WHERE c IN nodes(p) RETURN c",
        &["arrayFilter(__cg_in -> tupleElement(__cg_in, 1) = v4.user_id"],
    );
    // Of no item: false.
    has(
        "MATCH (a:User) WHERE a IN [] RETURN count(*) AS n",
        &["WHERE false"],
    );
    // `null IN` an empty collected list: false (Neo4j), as `[]` is empty.
    has(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:User {user_id: 99}) \
         WITH a, collect(b) AS l OPTIONAL MATCH (a)-[:AUTHORED]->(p:Post {post_id: 99}) \
         RETURN p IN l AS x",
        &["WHEN length(", ") = 0 THEN false"],
    );
}

/// S11o5 review: a part joined from its bound end whose middle node is read
/// from its relationships' columns (denormalized edges) keeps the tie
/// between them (it was left out: a product, 10 rows for 2).
#[test]
fn a_part_from_its_bound_end_over_denormalized_edges() {
    let schema = GraphSchemaConfig::from_yaml_str(include_str!(
        "../../../schemas/test/denormalized_flights.yaml"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &translate_bound_plan(
            "MATCH (a:Airport {code: 'LAX'}) WITH a \
             MATCH (x:Airport)-[:FLIGHT]->(m:Airport)-[:FLIGHT]->(a) RETURN x.code AS x",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(!got.contains("CROSS JOIN"), "{got}");
}

/// S11o5: a pattern part whose first node is new and whose last the
/// relation has (an earlier clause's) is joined from its last node, not as
/// a product with the relation (LDBC IC 5 ran past 300 s).
#[test]
fn a_part_joined_from_its_bound_end() {
    let got = squash(&sql("MATCH (a:User) WHERE a.user_id = 1 WITH a \
         MATCH (x:User)-[:FOLLOWS]->(a) RETURN count(*) AS n"));
    assert!(!got.contains("CROSS JOIN"), "{got}");
    assert!(
        got.contains(
            "FROM with_w1 AS w1 JOIN test_integration.user_follows_test AS v3 ON \
             v3.followed_id = w1.v1__user_id JOIN test_integration.users_test AS v2 ON \
             v3.follower_id = v2.user_id"
        ),
        "{got}"
    );
}

/// S11o5: right after an aggregating WITH, an OPTIONAL MATCH correlated on
/// all its keys is not joined on its aggregated values (ClickHouse reads
/// the WITH's CTE again for them: a `collect()` in another order joined no
/// match; LDBC IC 5).
#[test]
fn an_optional_match_after_a_grouping_with_joins_on_the_keys() {
    let got = squash(&sql(
        "MATCH (u:User)-[:FOLLOWS]->(f:User) WITH u, collect(f) AS fs \
         OPTIONAL MATCH (u)-[:FOLLOWS]->(g:User) WHERE g IN fs \
         RETURN u.name AS n, count(g) AS c",
    ));
    assert!(
        got.contains("LEFT JOIN optional_o3 AS o3 ON w1.v3__user_id = o3.v3__user_id GROUP BY"),
        "joined on the collected list: {got}"
    );
}

/// #1425: `collect(f) + [u]` in an aggregating WITH: `u` is grouped by its
/// identity alone, so the non-identity slots of `[u]`'s tuple are read as
/// any one of their group's values (slot-level `any()` at the tuple build,
/// not a select-item wrap), on both dialects. A tuple built inside an
/// aggregate (`collect(u)`) keeps its bare slots (no nested aggregate), and
/// with no grouping item for `u` nothing is wrapped (today's refusal path).
#[test]
fn collect_plus_a_grouped_node_in_an_aggregation_1425() {
    let q = "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
             WITH u, collect(f) + [u] AS l RETURN [x IN l | x.user_id] AS ids";
    let got = squash(&sql(q));
    assert!(
        got.contains(
            "[tuple(v0.user_id, any(v0.age), any(v0.city), any(v0.country), \
                      any(v0.email_address), any(v0.is_active), any(v0.full_name), \
                      any(v0.registration_date), any(v0.user_id))])"
        ),
        "grouped node's tuple slots any()-wrapped: {got}"
    );
    assert!(got.contains("GROUP BY v0.user_id"), "{got}");
    assert!(!got.contains("GROUP BY v0.user_id, v0.age"), "{got}");
    // A tuple inside the aggregate itself: no nested `any()`.
    let got = squash(&sql(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         WITH u, collect(u) AS all, collect(f) + [u] AS l RETURN size(all) AS n",
    ));
    assert!(
        got.contains("collect_if") || got.contains("groupArrayIf"),
        "{got}"
    );
    assert!(
        !got.contains("tuple(any(v0.user_id), any(v0.age)"),
        "collect(u) tuple wrapped: {got}"
    );
    // No grouping item for `u`: refused (as before, at binding), never wrapped.
    let err = translate_bound_plan(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         WITH collect(f) + [u] AS l RETURN [x IN l | x.user_id] AS ids",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("neither aggregated nor a grouping key"),
        "{err}"
    );
    // The Databricks twin: `any_value` slots, grouped by the identity alone.
    let got = squash(&databricks_sql(q, &social()).unwrap());
    assert!(
        got.contains("any_value(v0.age, true)"),
        "databricks slots unwrapped: {got}"
    );
    assert!(got.contains("GROUP BY v0.user_id"), "{got}");
    assert!(!got.contains("GROUP BY v0.user_id, v0.age"), "{got}");
}

/// #1425 review: an item with no aggregate in it is a grouping key, so the
/// grouped node's tuple in it (`[u] AS s`) reads its columns as they are, in
/// the SELECT and in the GROUP BY alike; only the item with an aggregate
/// (`collect(f) + [u]`) reads `any()` of them.
#[test]
fn a_list_of_a_grouped_node_without_an_aggregate_reads_its_columns_1425() {
    for item in [
        "[u]",
        "[x IN [u] | x]",
        "[x IN [u] | x.name]",
        "{a: [x IN [u] | x.city]}",
    ] {
        let q = format!(
            "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
             WITH u, {item} AS s, count(f) AS c RETURN u.user_id AS id, c"
        );
        for got in [sql(&q), databricks_sql(&q, &social()).unwrap()] {
            let got = squash(&got);
            let at = got.find("GROUP BY").expect("a GROUP BY");
            assert!(!got[at..].contains("any"), "an aggregate key in\n{got}");
            assert!(
                !got.contains("tuple(v0.user_id, any(v0.age)")
                    && !got.contains("any_value(v0.age, true), any_value(v0.city, true)"),
                "slots read of the group in\n{got}"
            );
        }
    }
    // Beside one that has: each its own way.
    let got = squash(&sql(
        "MATCH (u:User)-[:FOLLOWS]->(f:User) WITH u, [u] AS s, collect(f) + [u] AS l \
         RETURN size(s) AS a, size(l) AS b",
    ));
    assert!(got.contains("[tuple(v0.user_id, v0.age,"), "{got}");
    assert!(got.contains("[tuple(v0.user_id, any(v0.age)"), "{got}");
}

/// S11o6: `collect(CASE … THEN null ELSE [..] END)` collects the lists only
/// (ClickHouse holds no NULL array: the NULL read `[]`, which it kept), and
/// a list of values grouped by is grouped by its key (its items may be of
/// several types, a `Variant`, which ClickHouse groups by no more than
/// `Dynamic`) (LDBC IC 1).
#[test]
fn a_collect_of_lists_or_null_and_a_list_grouping_key() {
    has(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         RETURN u.user_id AS id, collect(CASE WHEN f IS NULL THEN null ELSE [f.name, f.age] END) AS l",
        &["coalesce(groupArrayIf(CASE WHEN o1.v2__user_id IS NULL THEN [o1.p2_v2_name, \
           o1.p2_v2_age] ELSE [o1.p2_v2_name, o1.p2_v2_age] END, CASE WHEN o1.v2__user_id IS \
           NULL THEN false ELSE true END), [])"],
    );
    // Over ordered rows (S11o6 review): the ordered collect has the flag.
    let got = squash(&sql(
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) WITH u, f ORDER BY f.user_id \
         RETURN u.user_id AS id, collect(CASE WHEN f IS NULL THEN null ELSE [f.name, f.age] END) AS l",
    ));
    assert!(!got.contains("THEN [] ELSE"), "{got}");
    assert!(got.contains("THEN false ELSE true END"), "{got}");
    let got = squash(&sql(
        "MATCH (u:User) WITH [u.name, u.age] AS l, count(*) AS c RETURN l, c",
    ));
    assert!(
        got.contains("GROUP BY multiIf(((startsWith(replaceRegexpOne(dynamicType(CAST("),
        "{got}"
    );
}

/// #1482: a grouped list or map is keyed by its elements' own types, not by
/// its text alone: `[date(…)]` and `['…']` (both print `'…'`) are two
/// groups, `{a: date(…)}` and `{a: '…'}` too. A list's key carries its
/// element types (`';c:'` + the `Array` type), a map's its own type
/// (a typed map's value list is empty) and each value's.
#[test]
fn a_grouped_list_or_map_is_keyed_by_its_elements_types_1482() {
    let list = squash(&sql(
        "MATCH (u:User) WITH [u.name] AS l, count(*) AS c RETURN l, c",
    ));
    // A list of one type is its classed type and its text (no element is
    // looked at); a list that may hide its elements' types is keyed by them.
    assert!(list.contains("concat('c:', replaceRegexpAll("), "{list}");
    assert!(
        list.contains("dynamicType(CAST([v0.full_name], 'Dynamic'))"),
        "{list}"
    );
    // The type is classed as the scalar branch classes a value (one number
    // class, one string class, no `Nullable` / `LowCardinality`): equal values
    // of two storage types are one key, a `Date` and a `String` two.
    assert!(list.contains("'Number')"), "{list}");
    assert!(list.contains(r"(Nullable|LowCardinality)\\("), "{list}");
    // A map's values are looked at by `deep_key`: level by level, its
    // elements' kinds and texts.
    let map = squash(&sql(
        "MATCH (u:User) WITH {a: u.name} AS m, count(*) AS c RETURN m, c",
    ));
    assert!(map.contains("arrayFold((acc, i) -> "), "{map}");
    assert!(map.contains("'Array(Tuple(String, Dynamic))')"), "{map}");
    // The key of a map that is looked into is its kind and its tokens.
    assert!(map.contains("toString(f.2)"), "{map}");
    // A typed map's value list is empty: its type tells.
    assert!(map.contains("mapValues(dynamicElement(CAST("), "{map}");
    assert!(map.contains("'Map(String, Dynamic)')"), "{map}");
}

/// S11o6: `ORDER BY id(o)` of a node of several labels (the Neo4j
/// Browser's node expand) sorts by its label, then its key: its identity
/// (two labels' keys may be equal: no one number).
#[test]
fn order_by_id_of_a_node_of_several_labels() {
    has(
        "MATCH (a:User) WHERE a.user_id = 1 WITH a, size([(a)--() | 1]) AS allNeighboursCount \
         MATCH path = (a)--(o) RETURN path, allNeighboursCount ORDER BY id(o) LIMIT 100",
        &["ORDER BY v7.__cg_label ASC, v7.__cg_id_0 ASC"],
    );
}

/// S11o7: `p IS [NOT] NULL` of a path of the relation (LDBC IC 13): NULL
/// where a node of it is (an OPTIONAL MATCH left it so).
#[test]
fn a_path_is_null() {
    has(
        "MATCH (a:User {user_id: 1}) OPTIONAL MATCH p = (a)-[:FOLLOWS]->(b:User {user_id: 99}) \
         RETURN p IS NULL AS n",
        &["CAST((v0.user_id IS NULL OR o1.v2__user_id IS NULL) AS Nullable(Bool)) AS \"n\""],
    );
}

/// S11o8: `head(collect({…}))` / `collect({…})[i]` carried by a WITH (LDBC
/// IC 7, BI 14): its keys each a column, from the collected tuples of the
/// map's values (in the rows' order where they have one); a key's node read
/// by its properties (`m.k.p`); a node of several labels carried as the
/// properties read of it; the map read whole, not lowered.
#[test]
fn a_collected_map_read_by_its_keys() {
    has(
        "MATCH (u:User) WITH collect({a: u.name, b: u.age})[0] AS top RETURN top.a AS a, top.b AS b",
        &["CASE WHEN length(arrayMap(t -> t.1, groupArray(tuple(tuple(v0.full_name, \
           v0.age))))) > 0 THEN tupleElement(arrayElementOrNull(arrayMap(t -> t.1, \
           groupArray(tuple(tuple(v0.full_name, v0.age)))), 1), 1) ELSE NULL END AS \"v1__k0\""],
    );
    let got = squash(&sql(
        "MATCH (u:User)-[:FOLLOWS]->(f:User) WITH u, f ORDER BY f.user_id \
         WITH u, head(collect({msg: f, t: f.age})) AS l RETURN u.name AS n, l.t AS t, l.msg.name AS m",
    ));
    assert!(got.contains("arraySort("), "in the rows' order: {got}");
    // A node of several labels: the properties read of it.
    has(
        "MATCH (u:User)-[:AUTHORED|FOLLOWS]->(x) WITH u, head(collect({m: x})) AS l \
         RETURN l.m.name AS n",
        &["groupArray(tuple(tuple(v2.p2_v2_name)))), 1), 1) ELSE NULL END AS \"v4__k0\""],
    );
    // A missing row (an index past the end): a node's property reads NULL
    // (S11o8 review: a tuple's defaults).
    has(
        "MATCH (u:User)-[:FOLLOWS]->(x:User) WITH u, collect({n: x})[2] AS m \
         RETURN m.n.name AS n",
        &["CASE WHEN w1.v4__k0 THEN", "ELSE NULL END AS \"n\""],
    );
    for (q, why) in [
        (
            "MATCH (u:User) WITH collect({a: u.name})[0] AS top RETURN top",
            "a collected map other than by its keys",
        ),
        (
            "MATCH (u:User)-[:FOLLOWS]->(f:User) WITH u, head(collect({n: f})) AS m RETURN m.n",
            "a node or relationship a collected map holds, read whole",
        ),
        (
            "MATCH (u:User)-[:FOLLOWS]->(x:User) WITH u, collect({l: [x.name]})[5] AS m \
             RETURN m.l",
            "a list or map in a collected map",
        ),
        (
            "MATCH (u:User)-[:AUTHORED|FOLLOWS]->(x) WITH u, head(collect({m: x})) AS l \
             RETURN l.m AS m",
            "read whole",
        ),
    ] {
        let err = translate_bound_plan(q, &social(), &ReadOptions::default()).unwrap_err();
        assert!(err.contains(why), "{q}: {err}");
    }
}

/// S11o9: a pattern predicate of a list comprehension's element (LDBC
/// IC 10's `[p IN posts WHERE (p)-[:HAS_TAG]->()<-[:HAS_INTEREST]-(person)]`)
/// is whether the element is one of the nodes in its place of the matches,
/// by its label and identity: looked for from the list's elements (a row per
/// element, the rows joined by a hash of the list's identities); false for a
/// NULL element, and when the node cannot have the element's label.
#[test]
fn a_pattern_predicate_of_a_comprehension_element() {
    let follows =
        "MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) WITH u, collect(f) AS fs ";
    has(
        &format!("{follows}RETURN size([x IN fs WHERE (x)-[:AUTHORED]->()]) AS a"),
        &[
            "cityHash64(arraySort(arrayDistinct(arrayMap(__cg_e -> tuple(tupleElement(__cg_e, \
             1)), w2.v4)))) AS \"__cg_members\"",
            "ARRAY JOIN arrayDistinct(arrayMap(__cg_e -> tuple(tupleElement(__cg_e, 1)), w2.v4)) \
             AS __cg_member",
            "JOIN test_integration.posts_test AS v6 ON v6.author_id = d3.v5__user_id",
            "arrayDistinct(arrayMap(t -> t.1, groupArray(tuple(tuple('User', d3.v5__user_id)))))",
            "CASE WHEN tupleElement(v9, 1) IS NULL THEN false WHEN has(arrayIntersect(s4.__value, \
             arrayMap(__cg_e -> tuple('User', tupleElement(__cg_e, 1)), w2.v4)), tuple('User', \
             tupleElement(v9, 1))) THEN true ELSE false END",
            "LEFT JOIN subquery_s4 AS s4 ON cityHash64(arraySort(arrayDistinct(arrayMap(__cg_e -> \
             tuple(tupleElement(__cg_e, 1)), w2.v4)))) = s4.__cg_members",
        ],
    );
    // The node may have several labels: the element's only.
    let got = squash(&sql(&format!(
        "{follows}RETURN size([x IN fs WHERE (x)<-[:FOLLOWS|AUTHORED]-()]) AS a"
    )));
    assert!(got.contains("ARRAY JOIN"), "{got}");
    assert!(!got.contains("_labels"), "no union of labels: {got}");
    // A label the element cannot have: false, no subquery.
    has(
        &format!("{follows}RETURN size([x IN fs WHERE (x:Post)<-[:LIKED]-()]) AS z"),
        &["length(arrayFilter(v9 -> false, w2.v4)) AS \"z\""],
    );
    // A list reading another comprehension's element: the matches in the
    // whole graph.
    let got = squash(&sql(&format!(
        "{follows}RETURN [x IN fs | size([y IN [x] WHERE (y)-[:AUTHORED]->()])] AS a"
    )));
    assert!(!got.contains("ARRAY JOIN"), "{got}");
    assert!(got.contains("has(arrayIntersect("), "{got}");
    not_lowered(
        &format!("{follows}RETURN [x IN fs WHERE size([y IN fs WHERE (x)-->(y)]) > 0] AS a"),
        "a subquery expression inside a list comprehension, reduce or lambda",
    );
    not_lowered(
        &format!("{follows}RETURN [x IN fs WHERE EXISTS {{ (x)-->(y) WHERE x.age > 3 }}] AS a"),
        "a subquery expression inside a list comprehension, reduce or lambda",
    );
    not_lowered(
        &format!("{follows}RETURN [x IN fs WHERE (x)-[:FOLLOWS]->(y)] AS a"),
        "PatternExpressions are not allowed to introduce new variables: 'y'",
    );
    // A shortest path reading the element reads it (review: it was bound as
    // one value per row, `x` a new or the outer variable).
    for q in [
        "RETURN size([x IN fs WHERE EXISTS { shortestPath((x)-[:FOLLOWS*]->(:User {user_id: 1})) }]) AS n",
        "RETURN [x IN fs | EXISTS { allShortestPaths((x)-[:FOLLOWS*]->(:User {user_id: 1})) }] AS n",
    ] {
        not_lowered(
            &format!("{follows}{q}"),
            "a subquery expression inside a list comprehension, reduce or lambda",
        );
    }
    not_lowered(
        "MATCH (x:User {user_id: 1}) MATCH (u:User) OPTIONAL MATCH (u)-[:FOLLOWS]->(f:User) \
         WITH x, u, collect(f) AS fs \
         RETURN size([x IN fs WHERE EXISTS { shortestPath((u)-[:FOLLOWS*]->(x)) }]) AS n",
        "a subquery expression inside a list comprehension, reduce or lambda",
    );
}

/// `datetime({epochMillis: x})` is `x`; a component of it converts it
/// first, inline as through a WITH (LDBC IC 10's `birthday.month`).
#[test]
fn a_component_of_an_epoch_millis_datetime() {
    has(
        "MATCH (u:User) WITH u, datetime({epochMillis: u.age}) AS b \
         WHERE b.month = 6 RETURN b.day AS d, datetime({epochMillis: u.age}).year AS y",
        &[
            "toMonth(fromUnixTimestamp64Milli(v0.age)) = 6",
            "toDayOfMonth(fromUnixTimestamp64Milli(w1.v2)) AS \"d\"",
            "toYear(fromUnixTimestamp64Milli(w1.p2_v1_age)) AS \"y\"",
        ],
    );
}

/// #1470: a comparison's value is a boolean, which ClickHouse holds as
/// `UInt8`. `toString()` of it is `'true'`; compared with a number or a
/// string it is not equal and has no order (NULL with a NULL operand), as
/// in Neo4j; `x IN [ … ]` of the two is an `=` per element.
#[test]
fn a_boolean_compared_with_a_number_is_a_boolean() {
    has(
        "WITH 1 < 2 AS b RETURN toString(b) AS s, b < 3 AS lt, b = 1 AS eq, \
         1 <> b AS ne, b IN [1, true] AS i, toString(true) AS t, toString(1) AS n",
        &[
            "toString(CAST(1 < 2 AS Nullable(Bool))) AS \"s\"",
            "NULL AS \"lt\"",
            "CASE WHEN (1 < 2) IS NULL THEN NULL ELSE false END AS \"eq\"",
            "CASE WHEN (1 < 2) IS NULL THEN NULL ELSE true END AS \"ne\"",
            "(CASE WHEN (1 < 2) IS NULL THEN NULL ELSE false END OR (1 < 2) = true)",
            "toString(true) AS \"t\"",
            "toString(1) AS \"n\"",
        ],
    );
    // Literals: no NULL test.
    has(
        "RETURN true < 1 AS a, true = 1 AS b",
        &["NULL AS \"a\"", "CAST(false AS Nullable(Bool)) AS \"b\""],
    );
    // A boolean against a boolean, a number against a number: as before.
    has(
        "WITH 1 < 2 AS b, 2 AS n RETURN b = true AS x, n < 3 AS y",
        &["(1 < 2) = true", "2 < 3"],
    );
    for (q, why) in [
        (
            "WITH 1 < 2 AS b RETURN [b] = [1] AS w",
            "a list of booleans compared with a list of other values",
        ),
        (
            "WITH 1 < 2 AS b RETURN b IN range(0, 3) AS w",
            "a boolean looked up in a list of other values (IN)",
        ),
        (
            "WITH 1 < 2 AS b RETURN [b] < [1, 2] AS w",
            "a list of booleans compared with a list of other values",
        ),
        (
            "WITH 1 < 2 AS b RETURN 'a' + b AS w",
            "arithmetic of a boolean",
        ),
        (
            "WITH 1 < 2 AS b RETURN b - 1 AS w",
            "arithmetic of a boolean",
        ),
    ] {
        not_lowered(q, why);
    }
    // With NULL, `+` is NULL; lists of different lengths are not equal.
    has(
        "WITH 1 < 2 AS b RETURN b + null AS r, [b] = [true, false] AS l",
        &["(1 < 2) + NULL AS \"r\""],
    );
    // A simple CASE's branch of the other kind never matches.
    has(
        "WITH 1 < 2 AS b RETURN CASE b WHEN 1 THEN 'one' ELSE 'other' END AS c, \
         CASE b WHEN 1 THEN 'one' END AS d, \
         CASE b WHEN true THEN 't' WHEN 1 THEN 'one' END AS e",
        &[
            "'other' AS \"c\"",
            "NULL AS \"d\"",
            "CASE WHEN (1 < 2) = true THEN 't' END AS \"e\"",
        ],
    );
}

/// #1478: `=` / `<>` of lists holding NULL elements is three-valued (NULL
/// where a pair is NULL and none differs), spelled by the mapper's
/// `arrayZip` CASE, never a plain `=` between the lists. Literal-literal
/// lists still fold in the binder; bool/number element lists stay refused.
#[test]
fn list_equality_with_null_elements_1478() {
    let q = "UNWIND [1] AS u WITH [y IN [1,null] | y] AS a, [y IN [1,2] | y] AS b \
             RETURN a = [y IN [1,null] | y] AS e1, a = b AS e2, a IN [b] AS e3, \
             [1,3] IN [y IN [[1,2],[1,null]] | y] AS e6";
    let got = squash(&sql(q));
    assert!(
        got.contains("arrayZip(w2.v3, arrayResize(w2.v4, length(w2.v3)))"),
        "no arrayZip CASE in\n{got}"
    );
    // The different-length arm, on the two list columns.
    assert!(
        got.contains("length(w2.v3) <> length(w2.v4)"),
        "no length arm in\n{got}"
    );
    // No plain `=` between the two list columns (`e1`, `e2`, or `e3`'s
    // one-element list).
    for plain in ["w2.v3 = w2.v4", "w2.v3 = arrayMap("] {
        assert!(!got.contains(plain), "plain `{plain}` in\n{got}");
    }
    // Regression pins: a literal fold stays a fold, and a scalar `IN`
    // keeps its `has()` spelling.
    let folded = squash(&sql("RETURN [1, null] = [1, null] AS e"));
    assert!(
        folded.contains("CAST(null AS Nullable(Bool))") && !folded.contains("arrayZip"),
        "literal fold changed:\n{folded}"
    );
    let scalar_in = squash(&sql(
        "UNWIND [2] AS x RETURN x IN [y IN [1, null] | y] AS a",
    ));
    assert!(
        scalar_in.contains("has(arrayMap(") && !scalar_in.contains("arrayZip"),
        "scalar IN spelling changed:\n{scalar_in}"
    );
    // Two bool-and-number lists compare by key (#1573); a bool-only list
    // beside a number list stays loudly refused.
    let got = squash(&sql("RETURN [true, 1] = [1, true] AS e"));
    assert!(got.contains("dynamicType("), "{got}");
    not_lowered(
        "WITH 1 < 2 AS b RETURN [true, b] = [1, true] AS e",
        "a list of booleans compared with a list of other values",
    );
}

/// #1478: `<>` of lists is the differs-first CASE (true where a pair
/// differs or lengths do, NULL where a pair is NULL and none differs),
/// never a negated plain `<>` and never the negation of the `=` text.
#[test]
fn list_not_equal_with_null_elements_1478() {
    let q = "WITH [y IN [1,null] | y] AS a RETURN a <> [1,2] AS e";
    let got = squash(&sql(q));
    assert!(
        got.contains("arrayZip(w1.v1, arrayResize([1, 2], length(w1.v1)))"),
        "no arrayZip CASE in\n{got}"
    );
    assert!(
        got.contains("length(w1.v1) <> length([1, 2]) THEN true"),
        "no differs-first length arm in\n{got}"
    );
    assert!(
        got.contains("p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2"),
        "no differs predicate in\n{got}"
    );
    assert!(
        got.contains("p.1 IS NULL OR p.2 IS NULL"),
        "no NULL-pair predicate in\n{got}"
    );
    assert!(!got.contains("<> [1, 2] AS"), "plain `<>` in\n{got}");
}

/// #1478: `x IN l` of a list-typed `x` (a searched list in a list of lists,
/// and `a IN [b]`) is the three-valued per-element `list_equal` test: no
/// bare `has(` / `array_contains` around the list-typed `x`.
#[test]
fn in_list_of_lists_with_null_elements_1478() {
    let q = "WITH [y IN [1,null] | y] AS a, [y IN [1,2] | y] AS b \
             RETURN a IN [b] AS e3, [1,3] IN [y IN [[1,2],[1,null]] | y] AS e6";
    let got = squash(&sql(q));
    assert!(
        got.contains("arrayZip(__cg_in, arrayResize("),
        "no per-element arrayZip test in\n{got}"
    );
    assert!(!got.contains("has("), "bare `has(` in\n{got}");
    // Found ⇔ an element's list_equal is true; NULL ⇔ one's is NULL.
    assert!(
        got.contains("length(arrayFilter(__cg_in -> (CASE WHEN length("),
        "no found filter in\n{got}"
    );
    assert!(
        got.contains("IS NULL, [w1.v3])"),
        "no NULL-element filter in\n{got}"
    );
}

/// #1478: list equality recurses to the operands' nesting depth: a
/// depth-2 pair compares its sublists by the same CASE.
#[test]
fn nested_list_equality_recurses_1478() {
    let q = "UNWIND [[[1, null]]] AS a RETURN a = [[1, 2]] AS e";
    let got = squash(&sql(q));
    // At every level the other side is resized to this side's length, so
    // the zip cannot throw.
    assert!(
        got.contains("arrayZip(w1.v0, arrayResize([[1, 2]], length(w1.v0)))"),
        "no resized recursed zip in\n{got}"
    );
    assert!(
        got.contains("arrayZip(p.1, arrayResize(p.2, length(p.1)))"),
        "no recursed arrayZip in\n{got}"
    );
    assert!(
        got.contains("length(p.1) <> length(p.2)"),
        "no recursed length arm in\n{got}"
    );
    assert!(!got.contains("= [[1, 2]] AS"), "plain `=` in\n{got}");
}

/// #1478 review: lists of different lengths compare by the length arm —
/// the zip must not throw (Code 190 on `arrayZip`): the other side is
/// resized, at every level.
#[test]
fn list_equality_different_lengths_1478() {
    for q in [
        "RETURN [y IN [1, 2] | y] = [1] AS e",
        "UNWIND [[1, 2]] AS a RETURN a = [1] AS e, a <> [1] AS f",
        "RETURN range(1, 3) = [1, 2, 3] AS e, range(1, 3) <> [1, 2] AS f",
    ] {
        let got = squash(&sql(q));
        assert!(
            got.contains("arrayResize("),
            "{q}: no resized zip in\n{got}"
        );
        assert!(got.contains("<> length("), "{q}: no length arm in\n{got}");
    }
    // Nested lists.
    let got = squash(&sql("UNWIND [[[1, 2]]] AS a RETURN a = [[1]] AS e"));
    assert!(
        got.contains("arrayResize([[1]], length(w1.v0))"),
        "no resized zip in\n{got}"
    );
}

/// #1478 review: only two lists proved to hold the same plain values pair
/// their elements. Everything else keeps the SQL it had (`VALUE_TYPES.md`
/// §1): what the zips cannot take (`[]`, a parameter, values or sublists of
/// several types, a NULL list, a map's key) and what they would compare as
/// something else (a date as a number).
#[test]
fn list_equality_not_proved_is_as_before_1478() {
    for q in [
        "UNWIND [[]] AS a RETURN a = [] AS e",
        "UNWIND [[1]] AS a RETURN [] <> a AS e, a IN [[]] AS f",
        "UNWIND [[1]] AS a RETURN a = $l AS e, a IN $l AS f, [1, 2] = $l AS g",
        "WITH {a: ''} AS m RETURN m.a = [] AS e, [m.a] = ['b'] AS f",
        "WITH [x IN [1, 'a'] | x] AS a RETURN a = [1, 'a'] AS e",
        "UNWIND [[1, 'a'], ['a', 1]] AS a RETURN a = ['a', 1] AS e",
        "UNWIND [1] AS u RETURN [[u], ['a']] = [[1], ['a']] AS e",
        "UNWIND [1] AS u RETURN [u] = ['a'] AS e, [u] = [true] AS f",
        "UNWIND [1] AS u RETURN [u] IN [null] AS e, [u] IN [null, [1]] AS f",
        "UNWIND [1] AS u RETURN [u] = [datetime('1970-01-01T00:00:01')] AS e",
        "UNWIND [1] AS u RETURN [u] = [null] AS e",
    ] {
        let got = squash(&sql(q));
        assert!(!got.contains("arrayZip"), "{q}: a zip in\n{got}");
    }
}

/// #1478 review: a `reduce` takes its accumulator's type from the initial
/// value, which a comparison that may be NULL does not fit (Code 53): its
/// body compares as before, and what surrounds it does not.
#[test]
fn list_equality_in_reduce_is_as_before_1478() {
    let q = "UNWIND [[1]] AS a RETURN reduce(s = false, x IN [1, 2] | s OR a = [1]) AS e";
    let got = squash(&sql(q));
    assert!(!got.contains("arrayZip"), "a zip in\n{got}");
    let q = "UNWIND [[1]] AS a RETURN reduce(s = 0, x IN a | s + x) = 1 AND a = [1] AS e";
    let got = squash(&sql(q));
    assert!(got.contains("arrayZip"), "no zip in\n{got}");
}

/// #1478 review: a WITH item that is a literal list lowers as the list, so
/// two of them fold as two literals do.
#[test]
fn list_equality_of_literal_with_items_1478() {
    let got = squash(&sql(
        "WITH [[1], null] AS a RETURN a = [[1], [2]] AS e, a = [[2], [2]] AS f",
    ));
    assert!(!got.contains("arrayZip"), "not folded in\n{got}");
}

/// #1478 review: a NULL element of a list of lists is a NULL pair at the
/// outer level too — above the last level the pair itself is tested
/// NULL, not only its recursed equality.
#[test]
fn nested_null_pair_is_null_1478() {
    let q = "UNWIND [[[1], [2]]] AS a RETURN a = [[1], [2]] AS e";
    let got = squash(&sql(q));
    assert!(
        got.contains("p.1 IS NULL OR p.2 IS NULL OR (CASE WHEN length(p.1)"),
        "no NULL-pair guard above the last level in\n{got}"
    );
}

/// #1478 review: the CASE recurses to four levels; deeper lists keep the
/// plain `=` (the named residual: a NULL element there is a value).
#[test]
fn list_equality_depth_cap_1478() {
    let depth4 = squash(&sql(
        "UNWIND [[[[[1, 2]]]]] AS a RETURN a = [[[[1, 2]]]] AS e",
    ));
    assert!(depth4.contains("arrayResize("), "no CASE in\n{depth4}");
    let depth5 = squash(&sql(
        "UNWIND [[[[[[1, 2]]]]]] AS a RETURN a = [[[[[1, 2]]]]] AS e, a IN [[[[[[1, 2]]]]]] AS f",
    ));
    assert!(
        depth5.contains("w1.v0 = [[[[[1, 2]]]]]") && !depth5.contains("arrayZip"),
        "not the plain `=` in\n{depth5}"
    );
}

/// #1664: the kind of a bound parameter's JSON value: all numbers (an
/// integer and a float together: numbers compare across their types) or
/// all strings, NULLs among them, prove a list; a scalar number, string
/// or NULL proves its element kind inside a literal list; booleans, an
/// empty or all-NULL list, mixed or nested values and objects prove
/// nothing (the zip refuses some of those, Code 48/43).
#[test]
fn param_kind_from_json_value_1664() {
    use serde_json::json;
    for (value, want) in [
        (json!(1), Some(ParamKind::Num)),
        (json!(1.5), Some(ParamKind::Num)),
        (json!("a"), Some(ParamKind::Str)),
        (json!(null), Some(ParamKind::Null)),
        (json!(true), None),
        (json!([1, null]), Some(ParamKind::ListNum)),
        (json!([1, 2.5]), Some(ParamKind::ListNum)),
        (json!(["a", null]), Some(ParamKind::ListStr)),
        (json!([null, 1]), Some(ParamKind::ListNum)),
        (json!([]), None),
        (json!([null, null]), None),
        (json!([1, "a"]), None),
        (json!([[1], null]), None),
        (json!([true, false]), None),
        (json!({"a": 1}), None),
        (json!([{"a": 1}]), None),
    ] {
        assert_eq!(param_kind(&value), want, "{value}");
    }
    let kinds = param_kinds_of(&HashMap::from([
        ("l".to_string(), json!([1, null])),
        ("b".to_string(), json!(true)),
        ("i".to_string(), json!(null)),
    ]));
    assert_eq!(
        kinds,
        HashMap::from([
            ("l".to_string(), ParamKind::ListNum),
            ("i".to_string(), ParamKind::Null),
        ])
    );
}

/// The issue's schema (#1664), with its column types declared: `Tag.nums`
/// an `Array(Int64)`, `User.user_id` an `Int64`.
fn schema_1664() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_param_list_null
graph_schema:
  nodes:
    - label: Tag
      database: db
      table: tags
      node_id: id
      column_types: {id: UInt64, nums: 'Array(Int64)'}
      property_mappings: {id: id, nums: nums}
    - label: User
      database: db
      table: users
      node_id: user_id
      column_types: {user_id: Int64}
      property_mappings: {user_id: user_id}
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// Lower `q` over [`schema_1664`] with `params` bound (#1664).
fn lowered_typed_with_params(q: &str, params: &[(&str, serde_json::Value)]) -> String {
    lowered(
        q,
        &schema_1664(),
        &LowerOptions {
            parameter_kinds: param_kinds_of(
                &params
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.clone()))
                    .collect(),
            ),
            ..LowerOptions::default()
        },
    )
}

/// Lower `q` with `params` bound (#1664), as HTTP / Bolt bind them.
fn lowered_with_params(q: &str, params: &[(&str, serde_json::Value)]) -> String {
    let kinds = param_kinds_of(
        &params
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    );
    lowered(
        q,
        &social(),
        &LowerOptions {
            parameter_kinds: kinds,
            ..LowerOptions::default()
        },
    )
}

/// #1664: a list parameter of all numbers or all strings compares
/// NULL-aware (#1478's CASE), in `=`, `<>`, `NOT` and `IN`, returned or
/// in a WHERE; the issue's rows (`t.nums = $l` with `l = [1, null]`,
/// `$l = $m`) spell the zip over the `$` placeholders substitution fills.
#[test]
fn list_parameter_equality_is_null_aware_1664() {
    use serde_json::json;
    // `$l = $m`, `l = [1, null]`, `m = [1, 2]`.
    let got = lowered_with_params(
        "RETURN $l = $m AS e",
        &[("l", json!([1, null])), ("m", json!([1, 2]))],
    );
    assert!(
        got.contains("arrayZip($l, arrayResize($m, length($l)))"),
        "no zip in\n{got}"
    );
    assert!(
        got.contains("p.1 IS NULL OR p.2 IS NULL"),
        "no NULL-pair predicate in\n{got}"
    );
    // The issue's first row itself: `t.nums = $l`, `t.nums` an
    // `Array(Int64)` column, `l = [1, null]`.
    let got = lowered_typed_with_params(
        "MATCH (t:Tag) RETURN t.nums = $l AS e, t.nums <> $l AS f",
        &[("l", json!([1, null]))],
    );
    assert!(
        got.contains("arrayZip(v0.nums, arrayResize($l, length(v0.nums)))"),
        "no zip in\n{got}"
    );
    assert!(!got.contains("= $l AS"), "plain `=` in\n{got}");
    // A proved list against `$l` (`t.nums = $l`'s shape), `<>` differs-first.
    let got = lowered_with_params(
        "UNWIND [[1, 2]] AS a RETURN a = $l AS e, a <> $l AS f, NOT (a = $l) AS g",
        &[("l", json!([1, null]))],
    );
    assert!(
        got.contains("arrayResize($l, length(w1.v0))"),
        "no zip in\n{got}"
    );
    assert!(
        got.contains("length(w1.v0) <> length($l) THEN true"),
        "no differs-first arm in\n{got}"
    );
    assert!(!got.contains("= $l AS"), "plain `=` in\n{got}");
    // Strings, and an integer/float mix (one number kind).
    for (q, params) in [
        (
            "UNWIND [['a', 'b']] AS a RETURN a = $l AS e",
            vec![("l", json!(["b", null]))],
        ),
        (
            "RETURN $l = $m AS e",
            vec![("l", json!([1, 2.5])), ("m", json!([1.5, 2]))],
        ),
    ] {
        let got = lowered_with_params(q, &params);
        assert!(got.contains("arrayZip("), "{q}: no zip in\n{got}");
    }
    // In a WHERE (masked there, spelled alike) and in `IN` of a list.
    let got = lowered_with_params(
        "UNWIND [[1, 2], [1, null]] AS a WITH a WHERE a = $l RETURN count(*) AS n",
        &[("l", json!([1, null]))],
    );
    assert!(got.contains("arrayZip("), "no zip in WHERE in\n{got}");
    let got = lowered_with_params(
        "UNWIND [[1, 2]] AS a RETURN a IN [$l] AS e",
        &[("l", json!([1, null]))],
    );
    assert!(
        got.contains("arrayZip(__cg_in,"),
        "no per-element zip in\n{got}"
    );
    // A scalar `IN` keeps its `has()` spelling (#1478): already NULL-aware
    // through `in_values`, whatever the list's kind.
    let got = lowered_with_params(
        "UNWIND [2] AS x RETURN x IN $l AS e",
        &[("l", json!([1, null]))],
    );
    assert!(
        got.contains("has(") && !got.contains("arrayZip"),
        "scalar IN changed:\n{got}"
    );
}

/// #1664 exclusions: an unbound parameter (SQL-only output), an empty,
/// mixed, nested, boolean or all-NULL list parameter, an object, and a
/// NULL whole operand keep today's plain spelling (no zip).
#[test]
fn list_parameter_equality_unproved_is_as_before_1664() {
    use serde_json::json;
    let q = "UNWIND [[1, 2]] AS a RETURN a = $l AS e, a <> $l AS f, a IN [$l] AS g";
    for params in [
        vec![],
        vec![("l", json!([]))],
        vec![("l", json!([1, "a"]))],
        vec![("l", json!([[1], null]))],
        vec![("l", json!([true, false]))],
        vec![("l", json!([null, null]))],
        vec![("l", json!({"a": 1}))],
        vec![("l", json!(null))],
    ] {
        let got = lowered_with_params(q, &params);
        assert!(!got.contains("arrayZip"), "{params:?}: a zip in\n{got}");
    }
    // The same query through the read seam with no kinds bound (the
    // library / SQL-only path) is the plain spelling too.
    let got = squash(&sql("UNWIND [[1, 2]] AS a RETURN a = $l AS e"));
    assert!(!got.contains("arrayZip"), "a zip in\n{got}");
}

/// #1664: a null-valued scalar parameter inside a literal list proves
/// that list's elements NULL: its pair is NULL whatever the other side
/// holds (lengths still differ first), so `[$i]` (`i = null`) pairs with
/// a proved list of numbers or strings at depth 1, and a NULL parameter
/// among proved elements is skipped as a NULL literal is. A pure `[null]`
/// keeps #1478's plain spelling.
#[test]
fn null_parameter_element_in_literal_list_1664() {
    use serde_json::json;
    // The issue's row: `[u.user_id] = [$i]`, `i = null`.
    let got = lowered_typed_with_params(
        "MATCH (u:User) RETURN [u.user_id] = [$i] AS e",
        &[("i", json!(null))],
    );
    assert!(
        got.contains("arrayZip(") && got.contains("p.1 IS NULL OR p.2 IS NULL"),
        "no zip in\n{got}"
    );
    assert!(!got.contains("= [$i]"), "plain `=` in\n{got}");
    // The same seam over an unwound number, a numbered scalar parameter,
    // proved elements beside the NULL one, and a string.
    for (q, params) in [
        (
            "UNWIND [1] AS u RETURN [u] = [$i] AS e",
            vec![("i", json!(null))],
        ),
        (
            "UNWIND [1] AS u RETURN [u] = [$i] AS e",
            vec![("i", json!(5))],
        ),
        (
            "UNWIND [1] AS u RETURN [u, $i] = [1, 2] AS e",
            vec![("i", json!(null))],
        ),
        (
            "UNWIND [['a']] AS a RETURN a = [$i] AS e",
            vec![("i", json!("b"))],
        ),
        (
            "UNWIND [1] AS u RETURN [$i] IN [[1, 2]] AS e",
            vec![("i", json!(null))],
        ),
    ] {
        let got = lowered_with_params(q, &params);
        assert!(got.contains("arrayZip("), "{q}: no zip in\n{got}");
    }
    // A pure `[null]` (no parameter) is #1478's as before.
    let got = squash(&sql("UNWIND [1] AS u RETURN [u] = [null] AS e"));
    assert!(!got.contains("arrayZip"), "a zip in\n{got}");
}

/// #1412: a simple CASE compares with `=`, three-valued: a NULL input or
/// `WHEN` value never matches (ClickHouse's `caseWithExpression` takes NULL
/// for equal to NULL).
#[test]
fn a_simple_case_never_matches_null() {
    has(
        "UNWIND [1, null] AS x RETURN CASE x WHEN null THEN 'n' WHEN 1 THEN 'one' \
         ELSE 'other' END AS a, CASE x WHEN x THEN 'self' END AS b, \
         CASE x WHEN null THEN 'n' END AS c",
        &[
            r#"CASE WHEN w1.v0 = 1 THEN 'one' ELSE 'other' END AS "a""#,
            r#"CASE WHEN w1.v0 = w1.v0 THEN 'self' END AS "b""#,
            r#"NULL AS "c""#,
        ],
    );
    // So in `collect()` of a CASE of lists; a node is compared by identity,
    // and of NULL is not compared (review).
    has(
        "UNWIND [1, null] AS x RETURN collect(CASE x WHEN null THEN [0] WHEN 1 THEN [1] END) AS c",
        &["CASE WHEN w1.v0 = 1 THEN [1] ELSE [0] END), CASE WHEN w1.v0 = 1 THEN true ELSE false END"],
    );
    has(
        "MATCH (n:User), (m:User) RETURN sum(CASE n WHEN null THEN 1 ELSE 0 END) AS a, \
         sum(CASE n WHEN m THEN 1 ELSE 0 END) AS b",
        &[
            "coalesce(sum(0), 0) AS \"a\"",
            "sum(CASE WHEN v0.user_id = v1.user_id THEN 1 ELSE 0 END), 0) AS \"b\"",
        ],
    );
}

/// #1470: a property the schema declares boolean or numeric is compared
/// with the other kind as Cypher does, in a pattern's property map as in a
/// WHERE.
#[test]
fn a_declared_property_against_the_other_kind() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: typed
graph_schema:
  nodes:
    - label: P
      database: db
      table: p
      node_id: id
      property_mappings: { id: id, ok: ok_flag, n: n }
      property_types: { ok: boolean, n: integer }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = |q: &str| {
        squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        )
    };
    for q in [
        "MATCH (p:P {ok: 1}) RETURN p.id AS i",
        "MATCH (p:P) WHERE p.ok = 1 RETURN p.id AS i",
    ] {
        let sql = got(q);
        assert!(
            sql.contains("CASE WHEN v0.ok_flag IS NULL THEN NULL ELSE false END"),
            "{q}: {sql}"
        );
    }
    let sql = got("MATCH (p:P {n: true}) WHERE NOT p.ok IN [1, 2] RETURN p.id AS i");
    for part in [
        "CASE WHEN v0.n IS NULL THEN NULL ELSE false END",
        "NOT (CASE WHEN v0.ok_flag IS NULL THEN NULL ELSE false END \
         OR CASE WHEN v0.ok_flag IS NULL THEN NULL ELSE false END)",
    ] {
        assert!(sql.contains(part), "missing `{part}` in {sql}");
    }
    // Of one kind: compared as before.
    assert!(got("MATCH (p:P {ok: true}) RETURN p.id AS i").contains("v0.ok_flag = true"));
}

/// A comparison, `IN`, `IS NULL` or `NOT` operand of another is
/// parenthesized: ClickHouse reads `false = 1 < 2` as `(false = 1) < 2`
/// and `a IS NULL = b IS NULL` as `((a IS NULL) = b) IS NULL`.
#[test]
fn a_comparison_operand_of_a_comparison_is_parenthesized() {
    has(
        "WITH 1 < 2 AS b RETURN false = b AS x",
        &["false = (1 < 2)"],
    );
    has(
        "UNWIND [true, null] AS a \
         RETURN (a AND true) IS NULL = (true AND a) IS NULL AS r",
        &["((w1.v0 AND true) IS NULL) = ((true AND w1.v0) IS NULL)"],
    );
}

/// #1355: a parenthesized comparison on either side of '=' must render as a
/// plain boolean equality, NOT as a chained-comparison desugar. The old parser
/// produced '(u.age > 20) AND (20 = u.age > 28)'. Renders through the bound
/// plan (both dialects print from the same `needs_comparison_parens` rule).
#[test]
fn paren_comparison_equal_not_chained_1355() {
    let q = "MATCH (u:User) RETURN (u.age > 20) = (u.age > 28) AS x";
    let got = squash(&sql(q));
    assert!(
        got.contains("age > 20") && got.contains("age > 28"),
        "#1355: both comparisons must render:\n{got}"
    );
    assert!(
        !got.contains(" AND "),
        "#1355: no chain desugar allowed:\n{got}"
    );
    assert!(
        got.contains(") = ("),
        "#1355: nested comparisons keep parens:\n{got}"
    );
}

/// #1355: over a variable-length walk, a parenthesized comparison compared
/// with a boolean stays one comparison (main read it as
/// `a.age > 20 AND 20 = false`).
#[test]
fn paren_comparison_in_vlp_where_renders_1355() {
    let q =
        "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) WHERE (a.age > 20) = false RETURN count(*) AS c";
    let got = squash(&sql(q));
    assert!(
        got.contains("age > 20) = false") && !got.contains("20 = false"),
        "#1355: the comparison is compared, not chained:\n{got}"
    );
}

/// VALUE_TYPES.md T1 (#1360 item 1): a schema that declares its properties
/// gets the same walk-key casts once its tables' column types are read (or
/// declared in `column_types`), and none without them.
#[test]
fn declared_union_walk_casts_mixed_type_end_keys_with_read_types() {
    use crate::graph_catalog::column_info::{ColumnInfo, DiscoveredColumns};
    const YAML: &str = r#"
name: lower_declared_mixed_keys
graph_schema:
  nodes:
    - label: Day
      database: db
      table: days
      node_id: d
      property_mappings: {d: d, nm: nm}
  edges:
    - type: E1
      database: db
      table: e1
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      property_mappings: {}
    - type: E2
      database: db
      table: e2
      from_id: d1
      to_id: d2
      from_node: Day
      to_node: Day
      property_mappings: {}
"#;
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(YAML).unwrap();
    let col = |n: &str, t: &str| ColumnInfo::new(n.to_string(), t.to_string());
    let mut columns = DiscoveredColumns::default();
    columns.insert("db", "days", vec![col("d", "Date"), col("nm", "String")]);
    columns.insert(
        "db",
        "e1",
        vec![col("d1", "DateTime"), col("d2", "DateTime")],
    );
    columns.insert("db", "e2", vec![col("d1", "Date"), col("d2", "Date")]);
    let q = "MATCH p = shortestPath((a:Day)-[:E1|E2*1..]->(b:Day)) RETURN count(*)";
    let options = crate::bound_plan::lower::LowerOptions::default();

    let read = lowered(
        q,
        &config.to_graph_schema_with_columns(&columns).unwrap(),
        &options,
    );
    for cast in [
        "CAST(e.d1 AS DateTime64(3))",
        "CAST(e.d2 AS DateTime64(3))",
        "CAST(e.d AS DateTime64(3))",
    ] {
        assert!(read.contains(cast), "{cast}:\n{read}");
    }

    // The same types declared in the YAML, with no connection.
    let declared = YAML
        .replace(
            "      node_id: d\n",
            "      node_id: d\n      column_types: {d: Date}\n",
        )
        .replace(
            "      table: e1\n",
            "      table: e1\n      column_types: {d1: DateTime, d2: DateTime}\n",
        )
        .replace(
            "      table: e2\n",
            "      table: e2\n      column_types: {d1: Date, d2: Date}\n",
        );
    let declared = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(&declared)
        .unwrap()
        .to_graph_schema()
        .unwrap();
    assert_eq!(lowered(q, &declared, &options), read);

    // Unknown types: the SQL is what it was before T1.
    let unknown = lowered(q, &config.to_graph_schema().unwrap(), &options);
    assert!(!unknown.contains("CAST(e.d"), "{unknown}");
}

/// A part whose type is unknown on one side tells nothing: it is not read as
/// an `Integer` (whose `Bool` / `Integer` rule would cast the known `Bool`
/// side to `Int64`), while the part known on every side is still folded.
#[test]
fn an_unknown_key_part_is_not_folded() {
    let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_partly_typed_keys
graph_schema:
  nodes:
    - label: P
      database: db
      table: ps
      node_id: [b, d]
      column_types: {b: Bool, d: Date}
      property_mappings: {b: b, d: d}
  edges:
    - type: E
      database: db
      table: es
      from_id: [fb, fd]
      to_id: [tb, td]
      from_node: P
      to_node: P
      column_types: {fd: DateTime, td: DateTime}
      property_mappings: {}
"#,
    )
    .unwrap();
    let schema = config.to_graph_schema().unwrap();
    let got = lowered(
        "MATCH p = shortestPath((a:P)-[:E*1..]->(b:P)) RETURN count(*)",
        &schema,
        &crate::bound_plan::lower::LowerOptions::default(),
    );
    assert!(
        !got.contains("AS Int64)"),
        "the Bool part is not cast:\n{got}"
    );
    assert!(
        got.contains("CAST(vlp_v1_start.d AS DateTime64(3))"),
        "the Date part is folded with the DateTime ends:\n{got}"
    );
}

/// #1528: where an id part is one SQL alone spells (a Float, a FixedString, a
/// 128-bit integer, a Decimal of 16 digits or more), a node returned whole
/// carries its element id from SQL and its relationship's ends are texts;
/// any other id's SQL is as it was.
#[test]
fn an_id_part_sql_alone_spells_is_spelled_in_sql() {
    let schema = |node_type: &str| {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(&format!(
            r#"
name: lower_exotic_ids
graph_schema:
  nodes:
    - label: P
      database: db
      table: ps
      node_id: k
      column_types: {{k: "{node_type}"}}
      property_mappings: {{k: k, name: name}}
  edges:
    - type: E
      database: db
      table: es
      from_id: fk
      to_id: tk
      from_node: P
      to_node: P
      column_types: {{fk: "{node_type}", tk: "{node_type}"}}
      property_mappings: {{}}
"#
        ))
        .unwrap()
        .to_graph_schema()
        .unwrap()
    };
    for exotic in [
        "Float64",
        "Float32",
        "FixedString(4)",
        "Int128",
        "UInt256",
        "Decimal(18, 2)",
        "Decimal128(4)",
    ] {
        let schema = schema(exotic);
        let (sql, shape) = shaped("MATCH (a:P) RETURN a", &schema);
        assert!(
            sql.contains(r#"AS "a.elementId""#) && sql.contains("concat('P:', toString("),
            "{exotic}: {sql}"
        );
        assert!(
            shape[0]
                .columns
                .iter()
                .any(|(k, c)| k == crate::bound_plan::lower::NODE_ELEMENT_ID_KEY
                    && c == "a.elementId"),
            "{exotic}: {:?}",
            shape[0].columns
        );
        // The ends of its relationship are texts.
        let (sql, _) = shaped("MATCH (a:P)-[r:E]->(b:P) RETURN r", &schema);
        assert!(
            sql.contains(r#"toString(v1.fk) AS "r.from_id""#)
                && sql.contains(r#"toString(v1.tk) AS "r.to_id""#),
            "{exotic}: {sql}"
        );
        // id(n) is the key, as it was.
        let (_, shape) = shaped("MATCH (a:P) RETURN id(a) AS i", &schema);
        assert!(
            matches!(shape[0].kind, ResultKind::NodeId { .. }),
            "{exotic}: {shape:?}"
        );
    }
    // Other ids: no element id column, the ends as they are, id(n) the key.
    for plain in [
        "Int64",
        "UInt64",
        "String",
        "Decimal(10, 2)",
        "Date",
        "UUID",
    ] {
        let schema = schema(plain);
        let (sql, _) = shaped("MATCH (a:P) RETURN a", &schema);
        assert!(!sql.contains("a.elementId"), "{plain}: {sql}");
        let (sql, _) = shaped("MATCH (a:P)-[r:E]->(b:P) RETURN r", &schema);
        assert!(sql.contains(r#"v1.fk AS "r.from_id""#), "{plain}: {sql}");
        let (_, shape) = shaped("MATCH (a:P) RETURN id(a) AS i", &schema);
        assert!(
            matches!(shape[0].kind, ResultKind::NodeId { .. }),
            "{plain}: {shape:?}"
        );
    }
}

/// #1536: ClickHouse writes a 128/256-bit integer as a JSON number, which
/// the server reads as a double. With the opt-in exact wide-number output, the
/// final RETURN spells such a property as text, keeping every digit; a 64-bit
/// integer and a Decimal (quoted by the session setting) are returned as they
/// are, and an ORDER BY still reads the number. Off (the default), nothing
/// changes.
#[test]
fn a_wide_integer_property_is_returned_as_text_1536() {
    use crate::server::query_context::with_wide_numbers_as_text;
    let schema = |ty: &str| {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(&format!(
            r#"
name: lower_wide_integer
graph_schema:
  nodes:
    - label: U
      database: db
      table: us
      node_id: id
      property_mappings: {{id: id, v: v}}
      column_types: {{id: UInt64, v: "{ty}"}}
  edges: []
"#
        ))
        .unwrap()
        .to_graph_schema()
        .unwrap()
    };
    // Off by default: the number, as before.
    let (sql, _) = shaped("MATCH (u:U) RETURN u.v AS v", &schema("Int128"));
    assert!(!sql.contains("toString(v0.v)"), "{sql}");
    with_wide_numbers_as_text(true, || {
        for wide in ["Int128", "UInt128", "Int256", "UInt256", "Nullable(Int128)"] {
            let (sql, _) = shaped("MATCH (u:U) RETURN u.v AS v ORDER BY u.v", &schema(wide));
            assert!(sql.contains(r#"toString(v0.v) AS "v""#), "{wide}: {sql}");
            // The order key is the number, not its text.
            assert!(sql.contains("ORDER BY v0.v"), "{wide}: {sql}");
            assert!(!sql.contains("ORDER BY toString(v0.v)"), "{wide}: {sql}");
        }
        for plain in ["Int64", "UInt64", "Decimal(38, 10)"] {
            let (sql, _) = shaped("MATCH (u:U) RETURN u.v AS v", &schema(plain));
            assert!(!sql.contains("toString(v0.v)"), "{plain}: {sql}");
        }
        // A node returned whole carries the wide property as text too.
        let (sql, _) = shaped("MATCH (u:U) RETURN u", &schema("Int128"));
        assert!(sql.contains(r#"toString(v0.v) AS "u.v""#), "{sql}");
        assert!(sql.contains(r#"v0.id AS "u.id""#), "{sql}");
        // A WITH keeps the number; the final RETURN of it is text.
        let (sql, _) = shaped("MATCH (u:U) WITH u.v AS x RETURN x", &schema("Int128"));
        assert!(sql.contains("v0.v AS"), "{sql}");
        assert!(sql.contains(r#"SELECT toString(w1.v1) AS "x""#), "{sql}");
        // A UNION column wide in one arm is text in every arm (#1536
        // review): one column never mixes a string with a number.
        let both = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
            r#"
name: lower_wide_integer_union
graph_schema:
  nodes:
    - label: U
      database: db
      table: us
      node_id: id
      property_mappings: {id: id, v: v}
      column_types: {id: UInt64, v: "Int128"}
    - label: S
      database: db
      table: ss
      node_id: id
      property_mappings: {id: id, v: v}
      column_types: {id: UInt64, v: UInt64}
  edges: []
"#,
        )
        .unwrap()
        .to_graph_schema()
        .unwrap();
        let (sql, _) = shaped(
            "MATCH (u:U) RETURN u.v AS x UNION ALL MATCH (s:S) RETURN s.v AS x",
            &both,
        );
        assert!(
            sql.contains(r#"toString(v0.v) AS "__cg_w1_c0""#)
                && sql.contains(r#"toString(v2.v) AS "__cg_w2_c0""#),
            "{sql}"
        );
    });
}

/// #1528: composite ids with one such part, an OPTIONAL MATCH that finds no
/// node, the node's and the end's types known on one side only, and Databricks.
#[test]
fn sql_spelled_ids_by_layout() {
    let schema = |node_types: &str, edge_types: &str| {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(&format!(
            r#"
name: lower_exotic_layouts
graph_schema:
  nodes:
    - label: C
      database: db
      table: cs
      node_id: [b, k]
      {node_types}
      property_mappings: {{b: b, k: k}}
  edges:
    - type: E
      database: db
      table: es
      from_id: [fb, fk]
      to_id: [tb, tk]
      from_node: C
      to_node: C
      {edge_types}
      property_mappings: {{}}
"#
        ))
        .unwrap()
        .to_graph_schema()
        .unwrap()
    };
    // One part of two is a Float64: the node and its ends are spelled in SQL;
    // the other end part (a String) is as it was.
    let both = schema(
        "column_types: {b: String, k: Float64}",
        "column_types: {fb: String, fk: Float64, tb: String, tk: Float64}",
    );
    let (sql, _) = shaped("MATCH (a:C) RETURN a", &both);
    assert!(sql.contains(r#"AS "a.elementId""#), "{sql}");
    let (sql, _) = shaped("MATCH (a:C)-[r:E]->(b:C) RETURN r", &both);
    assert!(
        sql.contains(r#"v1.fb AS "r.from_id_1""#)
            && sql.contains(r#"toString(v1.fk) AS "r.from_id_2""#)
            && sql.contains(r#"toString(v1.tk) AS "r.to_id_2""#),
        "{sql}"
    );
    // ... NULL where an OPTIONAL MATCH found no node (a NULL part of a
    // composite id is `\\N` in its text, never a NULL).
    let (sql, _) = shaped("MATCH (m:C) OPTIONAL MATCH (m)-[:E]->(n:C) RETURN n", &both);
    assert!(
        sql.contains(") THEN NULL ELSE concat('C:', ") && sql.contains(r#"END AS "n.elementId""#),
        "{sql}"
    );
    // The node's type decides with the end's: a plain node (known) with an
    // exotic stored end: the end is text (the node spells its id plain, the
    // JSON of a FixedString is padded); an exotic node with a plain end: text.
    let plain_node = schema(
        "column_types: {b: String, k: Int64}",
        "column_types: {fb: String, fk: Float64, tb: String, tk: Int64}",
    );
    let (sql, _) = shaped("MATCH (a:C)-[r:E]->(b:C) RETURN r", &plain_node);
    assert!(
        !sql.contains("a.elementId")
            && sql.contains(r#"toString(v1.fk) AS "r.from_id_2""#)
            && sql.contains(r#"v1.tk AS "r.to_id_2""#),
        "{sql}"
    );
    let exotic_node = schema(
        "column_types: {b: String, k: Float64}",
        "column_types: {fb: String, fk: Int64, tb: String, tk: Int64}",
    );
    let (sql, _) = shaped("MATCH (a:C)-[r:E]->(b:C) RETURN r", &exotic_node);
    assert!(
        sql.contains(r#"toString(v1.fk) AS "r.from_id_2""#)
            && sql.contains(r#"toString(v1.tk) AS "r.to_id_2""#),
        "{sql}"
    );
    // The node's types unknown (a node embedded in an edge table's are), or
    // only the other part's known: the ends are as they were, spelled in
    // Rust with the node.
    let part_known = schema(
        "column_types: {b: String}",
        "column_types: {fb: String, fk: Float64, tb: String, tk: Float64}",
    );
    let (sql, _) = shaped("MATCH (a:C)-[r:E]->(b:C) RETURN r", &part_known);
    assert!(
        !sql.contains("toString(v1.fk)") && sql.contains(r#"v1.fk AS "r.from_id_2""#),
        "{sql}"
    );
    let unknown_node = schema(
        "",
        "column_types: {fb: String, fk: Float64, tb: String, tk: Float64}",
    );
    let (sql, _) = shaped("MATCH (a:C)-[r:E]->(b:C) RETURN r", &unknown_node);
    assert!(
        !sql.contains("toString(v1.fk)") && sql.contains(r#"v1.fk AS "r.from_id_2""#),
        "{sql}"
    );
    // Databricks spells the text in its own function.
    let got = squash(&databricks_sql("MATCH (a:C) RETURN a", &both).unwrap());
    assert!(
        got.contains("AS STRING") && got.contains(r#"AS `a.elementId`"#),
        "{got}"
    );
    let got = squash(&databricks_sql("MATCH (a:C)-[r:E]->(b:C) RETURN r", &both).unwrap());
    assert!(
        got.contains("AS `r.from_id_2`") && !got.contains("toString("),
        "{got}"
    );
}

/// An escaped (backtick-quoted) name is the name: at every place a query
/// names something it lowers as the plain spelling does (#1489, #1421,
/// #1381).
#[test]
fn escaped_names_lower_as_the_names_1489() {
    for (escaped, plain) in [
        (
            "MATCH (a:`User`) RETURN a.name AS n",
            "MATCH (a:User) RETURN a.name AS n",
        ),
        (
            "MATCH (a:User)-[r:`FOLLOWS`]->(b) RETURN count(*) AS c",
            "MATCH (a:User)-[r:FOLLOWS]->(b) RETURN count(*) AS c",
        ),
        (
            "MATCH (a:User)-[r:`FOLLOWS`|`LIKED`]->(b) RETURN count(*) AS c",
            "MATCH (a:User)-[r:FOLLOWS|LIKED]->(b) RETURN count(*) AS c",
        ),
        (
            "MATCH (`my node`:User)-[`r`:FOLLOWS]->(b) \
             RETURN `my node`.`name` AS `x`, `r`.follow_date AS d",
            "MATCH (a:User)-[r:FOLLOWS]->(b) RETURN a.name AS x, r.follow_date AS d",
        ),
        (
            "MATCH (a:User {`name`: 'Alice'}) RETURN a.user_id AS u",
            "MATCH (a:User {name: 'Alice'}) RETURN a.user_id AS u",
        ),
        (
            "MATCH `p` = (a:User)-[:FOLLOWS]->(b) RETURN length(`p`) AS l",
            "MATCH p = (a:User)-[:FOLLOWS]->(b) RETURN length(p) AS l",
        ),
        (
            "MATCH (a:User) WITH a.age AS `the age` WHERE `the age` > 30 RETURN `the age` AS x",
            "MATCH (a:User) WITH a.age AS t WHERE t > 30 RETURN t AS x",
        ),
        (
            "UNWIND [1, 2] AS `x` RETURN `x` AS y",
            "UNWIND [1, 2] AS x RETURN x AS y",
        ),
        (
            "RETURN [`x y` IN [1, 2] WHERE `x y` > 1 | `x y` * 2] AS z",
            "RETURN [x IN [1, 2] WHERE x > 1 | x * 2] AS z",
        ),
        (
            "RETURN reduce(`s` = 0, `x` IN [1, 2] | `s` + `x`) AS z",
            "RETURN reduce(s = 0, x IN [1, 2] | s + x) AS z",
        ),
        (
            "MATCH (a:User) WHERE a:`User` RETURN `toUpper`(a.name) AS n",
            "MATCH (a:User) WHERE a:User RETURN toUpper(a.name) AS n",
        ),
        (
            "MATCH (a:User) WHERE a.user_id = $`id` RETURN a.name AS n",
            "MATCH (a:User) WHERE a.user_id = $id RETURN a.name AS n",
        ),
        // A keyword is a name where a name is expected; escaped, the
        // literals `true` / `null` are variables.
        (
            "WITH 1 AS `true`, 2 AS `null` RETURN `true` + `null` AS s",
            "WITH 1 AS t, 2 AS n RETURN t + n AS s",
        ),
        // A name may start with `_` in a pattern too.
        (
            "MATCH (_n:User)-[_r:FOLLOWS]->(b) RETURN _n.name AS n",
            "MATCH (n:User)-[r:FOLLOWS]->(b) RETURN n.name AS n",
        ),
        // `a.b.c` is `(a.b).c`: a variable's key path, as before.
        (
            "MATCH (a:User) RETURN a.`name`.`x` AS n",
            "MATCH (a:User) RETURN a.name.x AS n",
        ),
    ] {
        assert_eq!(sql(escaped), sql(plain), "{escaped}");
    }
}

/// An escaped name may hold any character; in the SQL a column or alias is
/// always quoted unless plain, a quote or backslash escaped (#1489).
#[test]
fn escaped_names_are_quoted_in_the_sql_1489() {
    has(
        "RETURN 1 AS `a\\`, 2 AS `c\"d`, 3 AS `e``f`, {`it's`: 1, `k``l`: 2} AS m",
        &[
            r#"1 AS "a\\""#,
            r#"2 AS "c""d""#,
            r#"3 AS "e`f""#,
            r"'it\'s', CAST(1, 'Dynamic')",
            r"'k`l', CAST(2, 'Dynamic')",
        ],
    );
    // Undeclared properties read the same-named column, quoted.
    has(
        "MATCH (a:User) WHERE a.`q x` = 1 RETURN a.`é` AS e, a.`x;y` AS s",
        &[r#"v0."é" AS "e""#, r#"v0."x;y" AS "s""#, r#"v0."q x" = 1"#],
    );
}

/// Security: reduce/lambda binder names written with SQL syntax in
/// backticks must never reach the SQL text: the binder renames them
/// to generated names (`v0`, `v1`), and the lowering additionally
/// refuses any non-plain name a future path might feed it unrenamed.
#[test]
fn exotic_binder_names_are_renamed_never_emitted() {
    let reduce = translate_bound_plan(
        "RETURN reduce(`a + (SELECT 1) --` = 0, x IN [1, 2] | `a + (SELECT 1) --` + x) AS v",
        &social(),
        &ReadOptions::default(),
    )
    .expect("renamed reduce lowers");
    let flat = squash(&reduce.sql);
    assert!(flat.contains("arrayFold(v0, v1 -> v0 + v1"), "{flat}");
    assert!(!flat.contains("SELECT 1"), "payload text emitted: {flat}");

    let lambda = translate_bound_plan(
        "RETURN ch.arrayMap(`x y` -> `x y` + 1, [1, 2]) AS v",
        &social(),
        &ReadOptions::default(),
    )
    .expect("renamed lambda lowers");
    let flat = squash(&lambda.sql);
    assert!(flat.contains("arrayMap(v0 -> v0 + 1"), "{flat}");
    assert!(!flat.contains("x y"), "written name emitted: {flat}");
}

/// What an escaped name can name that ClickGraph cannot carry is refused,
/// never read as another name (#1489).
#[test]
fn escaped_names_that_are_refused_1489() {
    // `v.k1.k2` is carried as the key path `k1.k2`.
    not_lowered(
        "MATCH (a:User) RETURN a.`q.x` AS q",
        "a property key containing '.'",
    );
    not_lowered(
        "WITH {a: {b: 1}} AS m RETURN m.a.`b.c` AS q",
        "a property key containing '.'",
    );
    // A parameter's value is put in its place by a plain name.
    not_lowered("RETURN $`p q` AS p", "a parameter named `p q`");
}

/// A property of a list's element, of a call, of a parenthesized
/// expression (#1381): its key of the value, as `e['key']`.
#[test]
fn a_property_of_any_value_1381() {
    assert_eq!(
        sql("WITH [{name: 'x'}, {name: 'y'}] AS ms RETURN ms[0].name AS n, ms[-1].name AS m"),
        sql("WITH [{name: 'x'}, {name: 'y'}] AS ms RETURN ms[0]['name'] AS n, ms[-1]['name'] AS m"),
    );
    assert_eq!(
        sql("WITH [[{name: 'a'}]] AS nss RETURN [x IN nss | x[-1].name] AS l, nss[0][0].name AS m"),
        sql("WITH [[{name: 'a'}]] AS nss RETURN [x IN nss | x[-1]['name']] AS l, nss[0][0]['name'] AS m"),
    );
    assert_eq!(
        sql("MATCH (a:User) RETURN (a).name AS n"),
        sql("MATCH (a:User) RETURN a.name AS n"),
    );
    // Of a list of nodes (#1378, S15b): its element's property slot.
    has(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs RETURN bs[0].name AS f",
        &["tupleElement(CASE WHEN (0) IS NULL THEN tuple(NULL,"],
    );
}

/// A schema whose every slot column of `User` has a declared type (#1381).
fn typed_user_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: reduce1381
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      column_types: {user_id: UInt64, name: String, age: UInt64}
      property_mappings: {user_id: user_id, name: name, age: age}
  edges:
    - type: FOLLOWS
      database: db
      table: follows
      from_id: follower_id
      to_id: followed_id
      from_node: User
      to_node: User
      column_types: {follower_id: UInt64, followed_id: UInt64}
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// `reduce(acc = [], …)`: the empty accumulator is spelled as a typed
/// empty array of the folded list's element type (#1381).
#[test]
fn reduce_with_an_empty_list_accumulator_1381() {
    // A scalar list of literals: the meeting type of its elements.
    has(
        "RETURN reduce(acc = [], x IN [1, 2, 3] | acc + [x]) AS r",
        &["CAST([], 'Array(Int64)')"],
    );
    has(
        "RETURN reduce(acc = [], x IN ['a', 'b'] | acc + [x]) AS r",
        &["CAST([], 'Array(String)')"],
    );
    // A list of lists folded with `acc + x`: the accumulator's elements
    // are the inner list's elements.
    has(
        "RETURN reduce(acc = [], x IN [[1, 2], [3]] | acc + x) AS r",
        &["CAST([], 'Array(Int64)')"],
    );
    // The canonical forms through a CASE's branches.
    has(
        "RETURN reduce(acc = [], x IN [1, 2] | CASE WHEN x > 1 THEN acc + [x] ELSE acc END) AS r",
        &["CAST([], 'Array(Int64)')"],
    );
    // An element list (`collect(b)`): slots are the id column, then the
    // declared properties in name order.
    let schema = typed_user_schema();
    let got = squash(&lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH collect(b) AS bs \
         RETURN reduce(acc = [], x IN bs | acc + [x]) AS r",
        &schema,
        &LowerOptions::default(),
    ));
    assert!(
        got.contains("CAST([], 'Array(Tuple(UInt64, UInt64, String, UInt64))')"),
        "{got}"
    );
    // The element variable is registered: `x.name` in the body is the
    // tuple's slot read, and the accumulator is of that slot's type.
    let got = squash(&lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH collect(b) AS bs \
         RETURN reduce(acc = [], x IN bs | acc + [x.name]) AS r",
        &schema,
        &LowerOptions::default(),
    ));
    assert!(
        got.contains("CAST([], 'Array(String)')") && got.contains("tupleElement(v"),
        "{got}"
    );
    // Databricks spells the same initial in its own cast.
    let got = squash(
        &databricks_sql(
            "RETURN reduce(acc = [], x IN [1, 2, 3] | acc + [x]) AS r",
            &social(),
        )
        .unwrap(),
    );
    assert!(got.contains("CAST(array() AS ARRAY<BIGINT>)"), "{got}");
    let got = squash(
        &databricks_sql(
            "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH collect(b) AS bs \
             RETURN reduce(acc = [], x IN bs | acc + [x]) AS r",
            &schema,
        )
        .unwrap(),
    );
    assert!(
        got.contains(
            "CAST(array() AS ARRAY<STRUCT<_1: BIGINT, _2: BIGINT, _3: STRING, _4: BIGINT>>)"
        ) || got.contains("ARRAY<STRUCT<"),
        "{got}"
    );
}

/// `reduce(acc = [], …)` whose accumulator's element type is not provable
/// keeps the bare `[]` it had (#1381 review): the server answers where
/// nothing is appended, and refuses the rest. Typing it from the list alone
/// would silently coerce a transformed element.
#[test]
fn reduce_with_an_unproved_empty_accumulator_is_as_before_1381() {
    for q in [
        "RETURN reduce(acc = [], x IN $l | acc + [x]) AS r",
        "RETURN reduce(acc = [], x IN [] | acc + [x]) AS r",
        "WITH [] AS l RETURN reduce(acc = [], x IN l | acc + [x]) AS r",
        "RETURN reduce(acc = [], x IN [1, 2] | []) AS r",
        // A transformed element's type is not the list's.
        "RETURN reduce(acc = [], x IN ['1', '2'] | acc + [toInteger(x)]) AS r",
        "RETURN reduce(acc = [], x IN [1, 2] | acc + [toString(x)]) AS r",
        "RETURN reduce(acc = [], x IN ['1'] | CASE WHEN true THEN acc + [toInteger(x)] ELSE acc END) AS r",
    ] {
        let got = squash(&sql(q));
        assert!(!got.contains("CAST([]"), "{q}: a typed `[]` in\n{got}");
    }
    // The social schema declares no column types: a node's tuple slots are
    // of unknown type there, which no server appends to `[]` (Code 53).
    not_lowered(
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH collect(b) AS bs \
         RETURN reduce(acc = [], x IN bs | acc + [x]) AS r",
        "`+` of lists of nodes or relationships",
    );
}

/// Review of #1489: the empty name, dotted keys in a pattern map, a
/// parameter's property.
#[test]
fn escaped_names_review_1489() {
    not_lowered("RETURN 1 AS `` ", "an empty name (``) as a column");
    not_lowered("MATCH (a:User) RETURN a.`` AS x", "an empty property key");
    not_lowered(
        "MATCH (a:User {`q.x`: 1}) RETURN a.name AS n",
        "a property key containing '.'",
    );
    // `$p.year` is the accessor; `$p.days` a property, no parse error.
    has(
        "RETURN $p.year AS y",
        &["toYear(fromUnixTimestamp64Milli($p))"],
    );
    if let Err(e) = translate_bound_plan("RETURN $p.days AS d", &social(), &ReadOptions::default())
    {
        assert!(!e.contains("Parse error"), "{e}");
    }
}

/// Comparison chains and predicate binding as in Neo4j (#1398): a chain of
/// any length, `<>` included, is the conjunction of its adjacent
/// comparisons; IN and IS NULL bind tighter than `=` and apply to an
/// additive operand.
#[test]
fn comparison_chains_and_predicates_1398() {
    has(
        "MATCH (a:User), (b:User) RETURN a.age <> b.age <> a.age AS x",
        &["(v0.age <> v1.age AND v1.age <> v0.age)"],
    );
    has(
        "MATCH (a:User), (b:User), (c:User) RETURN a.age < b.age < c.age < b.age AS x",
        &["((v0.age < v1.age AND v1.age < v2.age) AND v2.age < v1.age)"],
    );
    has(
        "MATCH (a:User) RETURN true = a.age IN [25, 30] AS x, a.age + 1 IS NULL AS y",
        &["true = (v0.age IN [25, 30])", "v0.age + 1 IS NULL"],
    );
    // A parenthesized NOT is no node pattern.
    has(
        "WITH true AS x RETURN (NOT false) = x AS y",
        &["(NOT false) = true"],
    );
}

/// XOR (#1398): between AND and OR, three-valued; ClickHouse `xor`, Spark
/// `<>` of the two booleans.
#[test]
fn xor_1398() {
    has(
        "MATCH (a:User) WHERE a.age > 30 XOR a.country = 'USA' OR a.age < 20 RETURN a.name AS n",
        &["(xor(v0.age > 30, v0.country = 'USA') OR v0.age < 20)"],
    );
    let got = squash(
        &databricks_sql(
            "MATCH (a:User) WHERE a.age > 30 XOR a.country = 'USA' RETURN a.name AS n",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains("(CAST(v0.age > 30 AS BOOLEAN) <> CAST(v0.country = 'USA' AS BOOLEAN))"),
        "{got}"
    );
}

/// Review of #1507: clause keywords are words too (`RETURN distinctcountry`
/// read as `RETURN DISTINCT country`), ASCENDING / DESCENDING, and an
/// operator without an operand leaves the error at the operator.
#[test]
fn keywords_are_words_in_clauses_1398() {
    assert_eq!(
        sql("MATCH (n:User) WITH n.country AS country, n.user_id AS distinctcountry \
             RETURN distinctcountry"),
        sql("MATCH (n:User) WITH n.country AS country, n.user_id AS dc RETURN dc AS distinctcountry"),
    );
    assert!(
        !sql("MATCH (n:User) WITH n.user_id AS distinctx RETURN distinctx").contains("DISTINCT")
    );
    assert_eq!(
        sql("MATCH (n:User) RETURN n.age AS a ORDER BY a DESCENDING"),
        sql("MATCH (n:User) RETURN n.age AS a ORDER BY a DESC"),
    );
    assert_eq!(
        sql("MATCH (n:User) RETURN n.age AS a ORDER BY a ASCENDING"),
        sql("MATCH (n:User) RETURN n.age AS a ORDER BY a"),
    );
    let err = translate_bound_plan(
        "MATCH (u:User) WHERE u.name = 'x' AND u.age > ? RETURN u",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("> ? RETURN u") && !err.contains("at `MATCH"),
        "{err}"
    );
    let err = translate_bound_plan(
        "MATCH (u:User) WHERE u.age IN ? RETURN u",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("IN ? RETURN u") && !err.contains("at `MATCH"),
        "{err}"
    );
    // `AS` is a word: `ASage` is no alias.
    assert!(translate_bound_plan(
        "MATCH (n:User) RETURN n.age ASage",
        &social(),
        &ReadOptions::default()
    )
    .is_err());
}

/// The list predicates (#1420) lower as their list comprehensions do, over
/// values and over a list of nodes, on both dialects; a NULL list is NULL.
#[test]
fn list_predicates_1420() {
    has(
        "MATCH (u:User) WHERE any(x IN [1, 2] WHERE x = u.user_id) RETURN u.name AS n",
        &[
            "CASE WHEN length(arrayFilter(v1 -> true, [1, 2])) IS NULL THEN NULL",
            "WHEN length(arrayFilter(v2 -> v2 = v0.user_id, [1, 2])) > 0 THEN true",
            "WHEN length(arrayFilter(v3 -> (v3 = v0.user_id) IS NULL, [1, 2])) > 0 THEN NULL \
             ELSE false END",
        ],
    );
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a, collect(b) AS bs \
         RETURN all(x IN bs WHERE x.age > 30) AS l, single(x IN bs WHERE x.age > 30) AS s",
        "MATCH p = (a:User)-[:FOLLOWS*1..2]->(b:User) \
         RETURN none(n IN nodes(p) WHERE n.age > 30) AS x",
        "WITH [[1, 2], [3]] AS nss RETURN all(x IN nss WHERE size(x) > 0) AS a",
    ] {
        sql(q);
        databricks_sql(q, &social()).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    let got = squash(
        &databricks_sql("RETURN single(x IN [1, null] WHERE x > 0) AS s", &social()).unwrap(),
    );
    assert!(
        got.contains("CASE WHEN array_size(filter(array(1, NULL), "),
        "{got}"
    );
}

/// Review of #1508: on Databricks the NULL-list guard is the size of a
/// comprehension (`array_size(filter(…)) IS NULL`), never `length(list)`
/// (strings only there) nor `size(list)` (-1 of NULL without ANSI).
#[test]
fn list_predicate_null_guard_on_databricks_1420() {
    let schema = GraphSchemaConfig::from_yaml_str(include_str!(
        "../../../schemas/test/array_property_probe.yaml"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(
        &databricks_sql(
            "MATCH (i:Item) RETURN any(t IN i.tags WHERE t = 'a') AS a",
            &schema,
        )
        .unwrap(),
    );
    assert!(
        got.contains("CASE WHEN array_size(filter(v0.tags, ") && !got.contains("length("),
        "{got}"
    );
    let got = squash(
        &databricks_sql(
            "WITH CASE WHEN false THEN [1] END AS l RETURN all(x IN l WHERE x > 0) AS a",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains("CASE WHEN array_size(filter(w1.v0, ") && !got.contains(" size("),
        "{got}"
    );
}

/// `COUNT { }` lowers as `size()` of its pattern does, `COLLECT { … RETURN e }`
/// as the pattern comprehension `[pattern WHERE c | e]` (#1492); other bodies
/// are refused by name.
#[test]
fn count_and_collect_subqueries_1492() {
    for (sub, equivalent) in [
        (
            "MATCH (a:User) RETURN COUNT { (a)-[:FOLLOWS]->() } AS c",
            "MATCH (a:User) RETURN size([(a)-[:FOLLOWS]->() | 1]) AS c",
        ),
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) WHERE b.age > 30 } AS c",
            "MATCH (a:User) RETURN size([(a)-[:FOLLOWS]->(b) WHERE b.age > 30 | 1]) AS c",
        ),
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) RETURN b.name } AS c",
            "MATCH (a:User) RETURN size([(a)-[:FOLLOWS]->(b) | 1]) AS c",
        ),
        (
            "MATCH (a:User) RETURN COLLECT { MATCH (a)-[:FOLLOWS]->(b) WHERE b.age > 30 \
             RETURN b.user_id } AS c",
            "MATCH (a:User) RETURN [(a)-[:FOLLOWS]->(b) WHERE b.age > 30 | b.user_id] AS c",
        ),
    ] {
        assert_eq!(sql(sub), sql(equivalent), "{sub}");
        databricks_sql(sub, &social()).unwrap_or_else(|e| panic!("{sub}: {e}"));
    }
    sql("MATCH (a:User) WHERE COUNT { (a)-[:FOLLOWS]->() } > 1 RETURN count(*) AS c");
    sql("MATCH (a:User) WITH a, COUNT { (a)-[:FOLLOWS]->() } AS c RETURN sum(c) AS s");
    for (q, why) in [
        (
            "MATCH (a:User) RETURN COLLECT { MATCH (a)-[:FOLLOWS]->(b) RETURN b.name ORDER BY b.name } AS c",
            "DISTINCT, ORDER BY, SKIP or LIMIT",
        ),
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) RETURN DISTINCT b.country } AS c",
            "DISTINCT, ORDER BY, SKIP or LIMIT",
        ),
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) WITH b RETURN b } AS c",
            "of other than one MATCH",
        ),
        (
            "MATCH (a:User) RETURN COLLECT { (a)-[:FOLLOWS]->(b) } AS c",
            "a COLLECT { } without RETURN",
        ),
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) MATCH (b)-[:FOLLOWS]->(c) } AS c",
            "of other than one pattern or one MATCH",
        ),
        (
            "MATCH (a:User) RETURN COUNT { (a)-[:FOLLOWS]->(b), (b)-[:FOLLOWS]->(c) } AS c",
            "of other than one pattern or one MATCH",
        ),
    ] {
        not_lowered(q, why);
    }
}

/// A call of a function of fixed arity with too few or too many arguments is
/// refused, as Neo4j does (#1413: `count()` read as `count(*)`).
#[test]
fn function_arity_1413() {
    for (q, msg) in [
        (
            "MATCH (a:User) RETURN count() AS c",
            "Insufficient parameters for function 'count'",
        ),
        (
            "MATCH (a:User) RETURN COUNT() AS c",
            "Insufficient parameters for function 'COUNT'",
        ),
        (
            "RETURN size([1], 2) AS c",
            "Too many parameters for function 'size'",
        ),
        (
            "RETURN rand(1) AS c",
            "Too many parameters for function 'rand'",
        ),
        (
            "RETURN substring('a') AS c",
            "Insufficient parameters for function 'substring'",
        ),
        (
            "MATCH (a:User) WITH a WHERE size([x IN [1] WHERE toUpper() = 'A']) > 0 RETURN a",
            "Insufficient parameters for function 'toUpper'",
        ),
        // A COUNT { }'s RETURN items are bound for their errors.
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) RETURN size() } AS c",
            "Insufficient parameters for function 'size'",
        ),
        (
            "MATCH (a:User) RETURN COUNT { MATCH (a)-[:FOLLOWS]->(b) RETURN nope } AS c",
            "Variable `nope` not defined",
        ),
    ] {
        match translate_bound_plan(q, &social(), &ReadOptions::default()) {
            Err(e) if e.contains(msg) => {}
            other => panic!("{q}: {:?}", other.map(|t| t.sql)),
        }
    }
    for q in [
        "MATCH (a:User) RETURN count(*) AS c, substring(a.name, 1) AS s, round(1.25, 1) AS r",
        "RETURN coalesce(null, null, 1) AS c, range(1, 5, 2) AS g, rand() AS x",
    ] {
        sql(q);
    }
}
/// VALUE_TYPES.md T2 (#1485): a property whose column is an `Array` is a
/// list, so an OPTIONAL MATCH's unmatched node reads it as NULL (its source)
/// rather than as the `[]` ClickHouse holds; without the column's type it
/// reads as before.
#[test]
fn an_array_column_property_is_a_list_1485() {
    const YAML: &str = r#"
name: lower_array_property
graph_schema:
  nodes:
    - label: Person
      database: db
      table: person
      node_id: id
      column_types: {id: Int64, tags: 'Array(String)', name: 'Nullable(String)'}
      property_mappings: {id: id, tags: tags, name: name}
  edges:
    - type: KNOWS
      database: db
      table: knows
      from_id: a
      to_id: b
      from_node: Person
      to_node: Person
      property_mappings: {}
"#;
    let schema = |yaml: &str| {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(yaml)
            .unwrap()
            .to_graph_schema()
            .unwrap()
    };
    let options = crate::bound_plan::lower::LowerOptions::default();
    let q = "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(q:Person) \
             RETURN q.tags IS NULL AS n, size(q.tags) AS s";
    let typed = lowered(q, &schema(YAML), &options);
    assert!(
        typed.contains(r#"CAST(o1.v2__id IS NULL AS Nullable(Bool)) AS "n""#),
        "{typed}"
    );
    assert!(
        typed.contains("CASE WHEN o1.v2__id IS NULL THEN NULL ELSE length(o1.p2_v2_tags) END"),
        "{typed}"
    );
    // A scalar column's property keeps its kind (unknown) and its SQL.
    let scalar = "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(q:Person) RETURN q.name IS NULL";
    let untyped_yaml = YAML.replace(
        "      column_types: {id: Int64, tags: 'Array(String)', name: 'Nullable(String)'}\n",
        "",
    );
    assert_eq!(
        lowered(scalar, &schema(YAML), &options),
        lowered(scalar, &schema(&untyped_yaml), &options)
    );
    // Without the column's type: as before (the list unknown).
    let untyped = lowered(q, &schema(&untyped_yaml), &options);
    assert!(
        !untyped.contains("o1.v2__id IS NULL AS Nullable(Bool)"),
        "{untyped}"
    );
}

/// T2a review findings: an `Array` column's property in a collected map
/// reads as before (not refused), `isEmpty()` of one an OPTIONAL MATCH may
/// leave NULL is a boolean, and one never NULL groups as its column.
#[test]
fn array_column_properties_keep_what_they_did_1485() {
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_array_property_review
graph_schema:
  nodes:
    - label: Person
      database: db
      table: person
      node_id: id
      column_types: {id: Int64, tags: 'Array(String)', m: 'Array(Map(String, Int64))', ad: 'Array(Dynamic)'}
      property_mappings: {id: id, tags: tags, m: m, ad: ad}
  edges:
    - type: KNOWS
      database: db
      table: knows
      from_id: a
      to_id: b
      from_node: Person
      to_node: Person
      property_mappings: {}
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let options = crate::bound_plan::lower::LowerOptions::default();
    let sql = |q: &str| lowered(q, &schema, &options);
    sql(
        "MATCH (p:Person) WITH p ORDER BY p.id WITH collect({t: p.tags, i: p.id})[0] AS m \
         RETURN m.t, m.i",
    );
    let empty =
        sql("MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(q:Person) RETURN isEmpty(q.tags) AS e");
    assert!(
        empty.contains("ELSE CAST(empty(o1.p2_v2_tags) AS Nullable(Bool)) END"),
        "{empty}"
    );
    let grouped = sql("MATCH (p:Person) RETURN p.tags, count(*)");
    assert!(grouped.contains("GROUP BY v0.tags"), "{grouped}");
    // Lists made of such a property read as before too (round 2).
    for e in [
        "p.tags + ['z']",
        "tail(p.tags)",
        "coalesce(p.tags, [])",
        "p.tags[0..1]",
    ] {
        sql(&format!(
            "MATCH (p:Person) WITH p ORDER BY p.id WITH collect({{t: {e}}})[0] AS m RETURN m.t"
        ));
    }
    // So do they carried through a WITH or an UNWIND (round 3).
    for q in [
        "MATCH (p:Person) WITH p, p.tags AS t ORDER BY p.id WITH collect({x: t})[0] AS m RETURN m.x",
        "MATCH (p:Person) WITH p.id AS i, tail(p.tags) AS t ORDER BY i WITH collect({x: t})[1] AS m RETURN m.x",
        "MATCH (p:Person) UNWIND [p.tags] AS n WITH p, n ORDER BY p.id WITH collect({x: n})[0] AS m RETURN m.x",
        // A pattern comprehension's / COLLECT { }'s list (round 4).
        "MATCH (p:Person) WITH p ORDER BY p.id \
         WITH collect({x: head([(p)-[:KNOWS]->(q:Person) | q.tags])})[0] AS m RETURN m.x",
        "MATCH (p:Person) WITH p, [(p)-[:KNOWS]->(q:Person) | q.tags] AS l ORDER BY p.id \
         WITH collect({x: head(l)})[0] AS m RETURN m.x",
    ] {
        sql(q);
    }
    // An `Array(Dynamic)` is not of one type: keyed, as before.
    let dynamic = sql("MATCH (p:Person) RETURN p.ad, count(*)");
    assert!(!dynamic.contains("GROUP BY v0.ad"), "{dynamic}");
}

/// VALUE_TYPES.md T4a (#1396): a list of a `UInt64` and a signed column has
/// no ClickHouse common type (a `Variant`, in which equal integers are two
/// values), so its elements meet in `Int128`; lists with a common type, or
/// with an element of unknown type, keep their SQL; Spark has no unsigned
/// integers.
#[test]
fn list_elements_of_mixed_signedness_meet_in_int128_1396() {
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_mixed_signedness_list
graph_schema:
  nodes:
    - label: Item
      database: db
      table: item
      node_id: id
      column_types: {id: UInt64, k: Int64, u: UInt32, b: Bool}
      property_mappings: {id: id, k: k, u: u, s: s, b: b}
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let options = crate::bound_plan::lower::LowerOptions::default();
    let sql = |q: &str| lowered(q, &schema, &options);
    let mixed = sql("MATCH (n:Item) UNWIND [n.id, n.k] AS x RETURN count(DISTINCT x)");
    assert!(
        mixed.contains("[CAST(v0.id AS Nullable(Int128)), CAST(v0.k AS Nullable(Int128))]"),
        "{mixed}"
    );
    // A negative literal is signed too.
    let literal = sql("MATCH (n:Item) RETURN [n.id, -1]");
    assert!(
        literal.contains("CAST(v0.id AS Nullable(Int128))"),
        "{literal}"
    );
    for q in [
        "MATCH (n:Item) RETURN [n.id, 1]",
        "MATCH (n:Item) RETURN [n.u, n.k]",
        "MATCH (n:Item) RETURN [n.id, n.k, n.s]",
        // A boolean is no integer: `[1, -20, true]`, not `[1, -20, 1]`.
        "MATCH (n:Item) RETURN [n.id, n.k, n.b]",
    ] {
        assert!(!sql(q).contains("Int128"), "{q}:\n{}", sql(q));
    }
    let spark = databricks_sql(
        "MATCH (n:Item) UNWIND [n.id, n.k] AS x RETURN count(DISTINCT x)",
        &schema,
    )
    .unwrap();
    assert!(!spark.contains("CAST("), "{spark}");
}

/// #1419 review: a float beside a UInt64/signed gap must never fold the
/// gap away into `Float64` — in either order, a `UInt64` above 2^53 would
/// silently lose precision (`9007199254740993` cast to Float64 is
/// `...992`, live). The list is left uncast as before (loud, or the
/// backend's exact common type), never quietly rounded.
#[test]
fn a_float_beside_an_integer_gap_is_not_cast_over_the_gap_1419() {
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
        r#"
name: lower_float_gap_list
graph_schema:
  nodes:
    - label: Item
      database: db
      table: item
      node_id: id
      column_types: {id: UInt64, k: Int64}
      property_mappings: {id: id, k: k}
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let options = crate::bound_plan::lower::LowerOptions::default();
    for q in [
        "MATCH (n:Item) RETURN [1.5, n.id, -1] AS l",
        "MATCH (n:Item) RETURN [n.id, -1, 1.5] AS l",
        "MATCH (n:Item) RETURN [[1.5], [n.id], [-1]] AS l",
        "MATCH (n:Item) RETURN [[n.id], [-1], [1.5]] AS l",
    ] {
        let got = lowered(q, &schema, &options);
        assert!(!got.contains("Float64"), "{q}:\n{got}");
        assert!(!got.contains("CAST(v0.id"), "{q}:\n{got}");
    }
    // Without the float, the gap still meets in Int128 as before.
    let got = lowered("MATCH (n:Item) RETURN [n.id, -1] AS l", &schema, &options);
    assert!(got.contains("CAST(v0.id AS Nullable(Int128))"), "{got}");
}

/// ELEMENT_IDENTITY.md I1 (#1358): where a `UInt64` node id meets `Int64`
/// relationship ends, every producer of an identity part for comparison casts
/// it to the label's comparable type (`Int128`), so every site agrees: a
/// hop's tie, an undirected relationship's two directions, a union of types,
/// a several-labels node, a directed walk's edge, a union walk's node CTE, an
/// OPTIONAL MATCH (no elided endpoint). Without a gap, the SQL is as before.
#[test]
fn identity_parts_meet_in_one_comparable_type_1358() {
    const YAML: &str = r#"
name: lower_identity_comparable
graph_schema:
  nodes:
    - label: U
      database: db
      table: u
      node_id: id
      column_types: {id: UInt64}
      property_mappings: {id: id, name: name}
    - label: T
      database: db
      table: t
      node_id: id
      column_types: {id: Int64}
      property_mappings: {id: id, name: name}
    - label: V
      database: db
      table: v
      node_id: id
      column_types: {id: UInt64}
      property_mappings: {id: id, name: name}
    - label: X
      database: db
      table: x
      node_id: id
      column_types: {id: UInt128}
      property_mappings: {id: id, name: name}
  edges:
    - type: XX
      database: db
      table: xx
      from_node: X
      to_node: X
      from_id: src
      to_id: dst
      column_types: {src: UInt128, dst: UInt128}
      property_mappings: {}
    - type: VV
      database: db
      table: vv
      from_node: V
      to_node: V
      from_id: src
      to_id: dst
      column_types: {src: UInt64, dst: UInt64}
      property_mappings: {}
    - type: F
      database: db
      table: fe
      from_node: U
      to_node: U
      from_id: src
      to_id: dst
      column_types: {src: UInt64, dst: Int64}
      property_mappings: {}
    - type: H
      database: db
      table: h
      from_node: U
      to_node: T
      from_id: uid
      to_id: tid
      column_types: {uid: UInt64, tid: Int64}
      property_mappings: {}
"#;
    let schema = |yaml: &str| {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(yaml)
            .unwrap()
            .to_graph_schema()
            .unwrap()
    };
    let mixed = schema(YAML);
    let options = crate::bound_plan::lower::LowerOptions::default();
    let sql = |q: &str| lowered(q, &mixed, &options);
    let has = |q: &str, parts: &[&str]| {
        let got = sql(q);
        for p in parts {
            assert!(got.contains(p), "{q}: `{p}` missing:\n{got}");
        }
    };
    has(
        "MATCH (a:U)-[:F]->(b:U) RETURN a.name, b.name",
        &["CAST(v1.dst AS Int128) = CAST(v2.id AS Int128)"],
    );
    has(
        "MATCH (a:U)-[:F]-(b:U) RETURN count(*)",
        &[
            r#"CAST(e.src AS Int128) AS "__cg_start_0""#,
            r#"CAST(e.dst AS Int128) AS "__cg_start_0""#,
        ],
    );
    has(
        "MATCH (x:U|T)-[:H]-(y) RETURN x.name, y.name",
        &[r#"CAST(e.id AS Int128) AS "__cg_id_0""#],
    );
    has(
        "MATCH (a:U)-[:F*1..2]->(b:U) RETURN count(*)",
        &[
            "v1_ends AS ( SELECT",
            r#"CAST(e.dst AS Int128) AS "__cg_end_0""#,
        ],
    );
    has(
        "MATCH (x)-[:H*1..2]-(y) RETURN count(*)",
        &[
            "vlp_v1_nodes AS ( SELECT",
            r#"CAST(e.id AS Int128) AS "__cg_id_0""#,
        ],
    );
    has(
        "MATCH (a:U) OPTIONAL MATCH (a)<-[:F]-(b:U) RETURN a.name, b.name",
        &["AS Int128) = CAST("],
    );
    // A label whose own ids and ends agree keeps its SQL, whatever other
    // labels' gaps (a cast join key blocks ClickHouse's key pushdown).
    for q in [
        "MATCH (v:V)-[:VV]->(w:V) WHERE v.id = 1 RETURN w.name",
        "MATCH (v:V)-[:VV*1..2]->(w:V) RETURN count(*)",
        "MATCH (v:V) OPTIONAL MATCH (v)<-[:VV]-(w:V) RETURN v.name, w.name",
    ] {
        assert!(!sql(q).contains("Int128"), "{q}:\n{}", sql(q));
    }
    // A wider id is never cast to `Int128` (it would wrap): in a column that
    // mixes it with a gap label, it meets the cast ids as itself.
    let wide = sql("MATCH (a:X|U) WITH a MATCH (a)-[:XX]->(b) RETURN a.name, b.name");
    assert!(wide.contains("CAST(e.id AS Int128)"), "{wide}");
    assert!(
        !wide.contains("CAST(e.id AS Int128) AS \"__cg_id_0\" FROM db.x"),
        "{wide}"
    );
    assert!(!wide.contains("CAST(v1.src AS Int128)"), "{wide}");
    // No gap (every id and end UInt64): the SQL of before.
    let agreeing = schema(&YAML.replace("Int64}", "UInt64}"));
    for q in [
        "MATCH (a:U)-[:F]->(b:U) RETURN a.name, b.name",
        "MATCH (a:U)-[:F]-(b:U) RETURN count(*)",
        "MATCH (a:U)-[:F*1..2]->(b:U) RETURN count(*)",
        "MATCH (x)-[:H*1..2]-(y) RETURN count(*)",
    ] {
        let got = lowered(q, &agreeing, &options);
        assert!(!got.contains("Int128"), "{q}:\n{got}");
        assert!(!got.contains("_ends AS"), "{q}:\n{got}");
    }
}

/// ELEMENT_IDENTITY.md I2 (#1393): where the schema's labels hold an id part
/// in values of several kinds (an integer id and a string one), a column
/// that mixes labels holds it as a text, so the string `'01'` is not read as
/// the integer `1` (a `Variant`'s), joins of it meet, and it groups. Each
/// label spells its text in the type its ids and ends meet in (a `Date` id
/// with `DateTime` ends: the `DateTime`'s), and a typed side compared with
/// such a column spells it so too; a node's element id reads its text back in
/// its own type. Ids of one kind: the SQL of before.
#[test]
fn ids_of_several_kinds_meet_as_texts_1393() {
    const YAML: &str = r#"
name: lower_identity_texts
graph_schema:
  nodes:
    - label: A
      database: db
      table: a
      node_id: id
      column_types: {id: UInt64, name: String}
      property_mappings: {name: name}
    - label: B
      database: db
      table: b
      node_id: code
      column_types: {code: String, name: String}
      property_mappings: {name: name}
    - label: C
      database: db
      table: c
      node_id: id
      column_types: {id: Int64, name: String}
      property_mappings: {name: name}
    - label: D
      database: db
      table: d
      node_id: day
      column_types: {day: Date, name: String}
      property_mappings: {name: name}
  edges:
    - type: AB
      database: db
      table: ab
      from_node: A
      to_node: B
      from_id: a_id
      to_id: b_code
      column_types: {a_id: UInt64, b_code: String}
      property_mappings: {}
    - type: CA
      database: db
      table: ca
      from_node: C
      to_node: A
      from_id: c_id
      to_id: a_id
      column_types: {c_id: Int64, a_id: UInt64}
      property_mappings: {}
    - type: DB
      database: db
      table: dbe
      from_node: D
      to_node: B
      from_id: at
      to_id: b_code
      column_types: {at: DateTime, b_code: String}
      property_mappings: {}
"#;
    let schema = |yaml: &str| {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(yaml)
            .unwrap()
            .to_graph_schema()
            .unwrap()
    };
    let mixed = schema(YAML);
    let options = crate::bound_plan::lower::LowerOptions::default();
    let sql = |q: &str| lowered(q, &mixed, &options);
    let has = |q: &str, parts: &[&str]| {
        let got = sql(q);
        for p in parts {
            assert!(got.contains(p), "{q}: `{p}` missing:\n{got}");
        }
    };
    // A node of several labels: each arm's id as a text (a string's as
    // itself), a `Date` in its ends' `DateTime`.
    has(
        "MATCH (n) RETURN count(DISTINCT n)",
        &[
            r#"CAST(e.id AS Nullable(String)) AS "__cg_id_0" FROM db.a"#,
            r#"e.code AS "__cg_id_0" FROM db.b"#,
            r#"CAST(CAST(e.day AS Nullable(DateTime64(3))) AS Nullable(String)) AS "__cg_id_0" FROM db.d"#,
        ],
    );
    // Its ties to one label's ends, an equality with a node of one label,
    // a walk's ties and restriction, and the two orientations of a
    // relationship between two labels spell those as texts too.
    has(
        "MATCH (n) WITH n MATCH (n)-[:AB]->(b) RETURN b.name",
        &["ON CAST(v2.a_id AS Nullable(String)) = w2.v1____cg_id_0"],
    );
    has(
        "MATCH (a:A), (n) WHERE a = n RETURN count(*)",
        &["CAST(v0.id AS Nullable(String)) = v1.__cg_id_0"],
    );
    has(
        "MATCH (x:C)-[*1..2]-(y) RETURN y.name",
        &[
            r#"CAST(e.c_id AS Nullable(String)) AS "__cg_start_0""#,
            "ON v1.start_id = CAST(v0.id AS Nullable(String))",
        ],
    );
    has(
        "MATCH (x:C) WHERE x.name = 'c' MATCH (x)-[*1..2]-(y) RETURN y.name",
        &[r#"CAST(v0.id AS Nullable(String)) AS "id""#],
    );
    has(
        "MATCH ()-[r:AB]->() MATCH (x)-[r]-(y) RETURN x.name",
        &["THEN v1.b_code ELSE CAST(v1.a_id AS Nullable(String)) END = v3.__cg_id_0"],
    );
    // An element id reads its text back in its label's own type: a `D`'s
    // is its `Date`'s, as of a node of label `D`.
    has(
        "MATCH (n) RETURN n",
        &["CASE WHEN v0.__cg_label = 'D' THEN CAST(CAST(CAST(v0.__cg_id_0 AS Nullable(DateTime64(3))) AS Nullable(Date)) AS Nullable(String)) ELSE v0.__cg_id_0 END"],
    );
    // Times are spelled as instants of one zone: a `DateTime` id with ends
    // in another zone meets them (review finding: each side's own zone's
    // wall clock matched nothing).
    let zoned = schema(
        &YAML
            .replace(
                "{at: DateTime, b_code: String}",
                "{at: 'DateTime(''Asia/Tokyo'')', b_code: String}",
            )
            .replace(
                "column_types: {day: Date, name: String}",
                "column_types: {day: 'DateTime(''UTC'')', name: String}",
            ),
    );
    let got = lowered("MATCH (n) RETURN count(DISTINCT n)", &zoned, &options);
    assert!(
        got.contains(
            r#"CAST(CAST(e.day AS Nullable(DateTime64(0, 'UTC'))) AS Nullable(String)) AS "__cg_id_0""#
        ),
        "{got}"
    );
    let got = lowered(
        "MATCH (n) WITH n MATCH (n)-[:DB]->(b) RETURN b.name",
        &zoned,
        &options,
    );
    assert!(
        got.contains(".at AS Nullable(DateTime64(0, 'UTC'))) AS Nullable(String)) = w"),
        "{got}"
    );
    // A `Date` id with times of several zones: a time is its date's text
    // where it is midnight in its own zone, else its time's (no one cast).
    let several = schema(&format!(
        "{}    - type: DD\n      database: db\n      table: dd\n      from_node: D\n      to_node: D\n      from_id: s\n      to_id: t\n      column_types: {{s: 'DateTime(''UTC'')', t: 'DateTime(''UTC'')'}}\n      property_mappings: {{}}\n    - type: DT\n      database: db\n      table: dt\n      from_node: D\n      to_node: D\n      from_id: s\n      to_id: t\n      column_types: {{s: 'DateTime(''Asia/Tokyo'')', t: 'DateTime(''Asia/Tokyo'')'}}\n      property_mappings: {{}}\n",
        YAML.replace(
            "{at: DateTime, b_code: String}",
            "{at: 'DateTime(''Asia/Tokyo'')', b_code: String}",
        )
    ));
    let got = lowered("MATCH (n) RETURN count(DISTINCT n)", &several, &options);
    assert!(
        got.contains(
            r#"replaceRegexpOne(toString(e.day), ' 00:00:00(\\.0+)?$', '') AS "__cg_id_0""#
        ),
        "{got}"
    );
    // So does a union of relationships between nodes of that one label,
    // its columns typed one zone otherwise, and the node side meeting them.
    let got = lowered(
        "MATCH (x:D)-[r:DD|DT]->(y:D) RETURN y.name",
        &several,
        &options,
    );
    assert!(
        got.contains(
            r#"replaceRegexpOne(toString(e.s), ' 00:00:00(\\.0+)?$', '') AS "__cg_from_0""#
        ),
        "{got}"
    );
    assert!(got.contains("replaceRegexpOne(toString(v0.day)"), "{got}");
    // So does a walk: its nodes, its relationships' ends and its keys.
    let got = lowered(
        "MATCH (x:D)-[:DD|DT*1..2]->(y:D) RETURN y.name",
        &several,
        &options,
    );
    for part in [
        r#"replaceRegexpOne(toString(e.day), ' 00:00:00(\\.0+)?$', '') AS "__cg_id_0""#,
        r#"replaceRegexpOne(toString(e.s), ' 00:00:00(\\.0+)?$', '') AS "__cg_start_0""#,
        "concat('D', ':', toString(replaceRegexpOne(toString(e.day)",
    ] {
        assert!(got.contains(part), "`{part}` missing:\n{got}");
    }
    // Spark spells that text with its own functions.
    let got = squash(
        &databricks_sql("MATCH (x:D)-[:DD|DT*1..2]->(y:D) RETURN y.name", &several).unwrap(),
    );
    assert!(
        got.contains("regexp_replace(CAST(e.day AS STRING), ' 00:00:00(\\\\.0+)?$', '')"),
        "{got}"
    );
    assert!(!got.contains("replaceRegexpOne"), "{got}");
    // A walk whose ends are times of several zones keys them as instants of
    // one zone (each in its own zone's wall clock matched nothing).
    let got = lowered(
        "MATCH (x:D)-[:DB|DD*1..2]->(y) RETURN y.name",
        &zoned,
        &options,
    );
    assert!(
        got.contains("toString(CAST(e.day AS DateTime64(0, 'UTC')))"),
        "{got}"
    );
    // Ids of one kind (no `B`, no `D`): the SQL of before.
    let one_kind = schema(
        &YAML
            .replace(
                "column_types: {code: String, name: String}",
                "column_types: {code: UInt64, name: String}",
            )
            .replace(
                "{a_id: UInt64, b_code: String}",
                "{a_id: UInt64, b_code: UInt64}",
            )
            .replace(
                "{at: DateTime, b_code: String}",
                "{at: UInt64, b_code: UInt64}",
            )
            .replace(
                "column_types: {day: Date, name: String}",
                "column_types: {day: UInt64, name: String}",
            ),
    );
    for q in [
        "MATCH (n) RETURN count(DISTINCT n)",
        "MATCH (n) WITH n MATCH (n)-[:AB]->(b) RETURN b.name",
        "MATCH (a:A), (n) WHERE a = n RETURN count(*)",
        "MATCH (x:C)-[*1..2]-(y) RETURN y.name",
        "MATCH (n) RETURN n",
    ] {
        let got = lowered(q, &one_kind, &options);
        assert!(!got.contains("AS Nullable(String))"), "{q}:\n{got}");
    }
    // Spark: as before.
    let got = squash(&databricks_sql("MATCH (n) RETURN count(DISTINCT n)", &mixed).unwrap());
    assert!(!got.contains("AS STRING)"), "{got}");
}

/// ELEMENT_IDENTITY.md I3 (#1334): a relationship whose schema declares an
/// `edge_id` carries it in its element id (escaped) and returns it as a
/// column, from which Bolt spells the same; its ends' ids are spelled as
/// their nodes spell theirs (a `Date` node's `D:2020-01-01-`, not its
/// `DateTime` end's text), in its value, its columns and `id(r)`.
#[test]
fn relationship_element_ids_carry_edge_ids_and_their_nodes_ids_1334() {
    const YAML: &str = r#"
name: lower_rel_element_ids
graph_schema:
  nodes:
    - label: U
      database: db
      table: u
      node_id: id
      column_types: {id: UInt64}
      property_mappings: {name: name}
    - label: D
      database: db
      table: d
      node_id: day
      column_types: {day: Date}
      property_mappings: {name: name}
    - label: T
      database: db
      table: t
      node_id: ts
      column_types: {ts: "DateTime('Asia/Tokyo')"}
      property_mappings: {name: name}
  edges:
    - type: P
      database: db
      table: p
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: pid
      column_types: {a: UInt64, b: UInt64, pid: String}
      property_mappings: {w: w}
    - type: DU
      database: db
      table: du
      from_node: D
      to_node: U
      from_id: at
      to_id: u
      column_types: {at: DateTime, u: UInt64}
      property_mappings: {}
    - type: TT
      database: db
      table: tt
      from_node: T
      to_node: T
      from_id: at
      to_id: bt
      column_types: {at: "DateTime('UTC')", bt: "DateTime('Asia/Tokyo')"}
      property_mappings: {}
    - type: PE
      database: db
      table: pe
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: pid
      column_types: {a: UInt64, b: UInt64, pid: String, x: String}
      property_mappings: {edge_id: pid, elementId: x}
    - type: FD
      database: db
      table: fd
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: e
      column_types: {a: UInt64, b: UInt64, e: Date}
      property_mappings: {}
    - type: FDT
      database: db
      table: fdt
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: e
      column_types: {a: UInt64, b: UInt64, e: DateTime}
      property_mappings: {}
    - type: FDT64
      database: db
      table: fdt64
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: e
      column_types: {a: UInt64, b: UInt64, e: "DateTime64(3)"}
      property_mappings: {}
    - type: FI
      database: db
      table: fi
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: e
      column_types: {a: UInt64, b: UInt64, e: Int64}
      property_mappings: {}
    - type: FU
      database: db
      table: fu
      from_node: U
      to_node: U
      from_id: a
      to_id: b
      edge_id: e
      column_types: {a: UInt64, b: UInt64, e: UInt64}
      property_mappings: {}
    - type: TM
      database: db
      table: tm
      from_node: T
      to_node: T
      from_id: at
      to_id: bt
      column_types: {at: "DateTime64(3, 'Asia/Tokyo')", bt: "DateTime('Asia/Tokyo')"}
      property_mappings: {}
"#;
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(YAML)
        .unwrap()
        .to_graph_schema()
        .unwrap();
    let options = LowerOptions::default();
    let has = |q: &str, parts: &[&str]| {
        let got = lowered(q, &schema, &options);
        for p in parts {
            assert!(got.contains(p), "{q}: `{p}` missing:\n{got}");
        }
    };
    let edge = format!("concat({}), ':'", edge_text("v1.pid"));
    // Returned whole: its element id a column after its properties (Bolt's),
    // a value's element id, `id(r)`.
    has(
        "MATCH (a:U)-[r:P]->(b:U) RETURN r",
        &[&format!(
            r#"v1.b AS "r.to_id", v1.w AS "r.w", concat('P:', {edge}, toString(v1.a), '->', toString(v1.b), '-') AS "r.elementId" FROM"#
        )],
    );
    has(
        "MATCH p = (a:U)-[r:P]->(b:U) RETURN p",
        &[&format!(
            "concat('P:', {edge}, toString(v1.a), '->', toString(v1.b), '-')"
        )],
    );
    has(
        "MATCH (a:U)-[r:P]->(b:U) RETURN id(r) AS i",
        &[&format!("concat('P:', {edge}, toString(v1.a)")],
    );
    // In a list and a walk.
    has(
        "MATCH (a:U)-[r:P]->(b:U) WITH collect(r) AS rs RETURN rs",
        &["concat('P:', concat(CASE WHEN tupleElement("],
    );
    has(
        "MATCH p = (a:U)-[:P*1..2]->(b:U) RETURN p",
        &[&format!(
            "concat('P:', concat({}), ':'",
            edge_text("rel.pid")
        )],
    );
    // A `DateTime` end of a `Date` node: the node's text where `=` holds.
    let day = r#"replaceRegexpOne(toString(v1.at), ' 00:00:00(\\.0+)?$', '')"#;
    has(
        "MATCH (a:D)-[r:DU]->(b:U) RETURN r",
        &[&format!(
            r#"SELECT {day} AS "r.from_id", v1.u AS "r.to_id""#
        )],
    );
    has(
        "MATCH p = (a:D)-[r:DU]->(b:U) RETURN p",
        &[
            &format!("'elementId', CAST(concat('DU:', toString({day}), '->'"),
            &format!("'startNodeElementId', CAST(concat('D:', toString({day}), '-')"),
        ],
    );
    // Rows equal in its columns are one relationship: the spelling is one to
    // one, so DISTINCT with an aggregation still lowers.
    has(
        "MATCH (a:D)-[r:DU]->(b:U) RETURN DISTINCT r, count(*) AS c",
        &[&format!("GROUP BY {day}, v1.u, v1.at")],
    );
    // A time of another zone: as an instant in the node's; of its own, as is.
    has(
        "MATCH (a:T)-[r:TT]->(b:T) RETURN r",
        &[
            r#"SELECT CAST(v1.at AS Nullable(DateTime('Asia/Tokyo'))) AS "r.from_id", v1.bt AS "r.to_id""#,
        ],
    );
    // Properties named `edge_id` and `elementId` keep their columns; the
    // element id's is another, under a key no property has.
    let (sql, shape) = {
        let t = crate::server::query_context::with_query_context_sync(
            crate::server::query_context::QueryContext::new(None),
            || {
                crate::server::query_context::set_current_schema(std::sync::Arc::new(
                    schema.clone(),
                ));
                translate_bound_plan(
                    "MATCH (a:U)-[r:PE]->(b:U) RETURN r",
                    &schema,
                    &ReadOptions::default(),
                )
                .unwrap()
            },
        );
        (squash(&t.sql), t.shape)
    };
    assert!(
        sql.contains(r#"v1.pid AS "r.edge_id", v1.x AS "r.elementId", concat('PE:'"#)
            && sql.contains(r#"AS "r.elementId_2" FROM"#),
        "{sql}"
    );
    assert!(
        shape[0]
            .columns
            .iter()
            .any(|(k, c)| k == crate::bound_plan::lower::REL_ELEMENT_ID_KEY && c == "r.elementId_2"),
        "{:?}",
        shape[0].columns
    );
    // A union holds a `DateTime` edge id with a `DateTime64` one in the
    // wider type: each read back in its own.
    has(
        "MATCH (a:U)-[r:FDT|FDT64]->(b:U) RETURN r",
        &["CASE WHEN CAST(v1.__cg_rid_0 AS Nullable(DateTime)) IS NULL"],
    );
    // I3c: edge ids of several kinds (a `Date` and a `DateTime`, a string
    // and an integer) are held as texts, which a GROUP BY and a walk take
    // (a `Variant` they refuse); integers of no common type meet in
    // `Int128`.
    has(
        "MATCH (a:U)-[r:FD|FDT]->(b:U) RETURN DISTINCT r",
        &[
            r#"'FD' AS "__cg_type", 'U' AS "__cg_from_label", 'U' AS "__cg_to_label", CAST(e.e AS Nullable(String)) AS "__cg_rid_0""#,
            r#"'FDT' AS "__cg_type", 'U' AS "__cg_from_label", 'U' AS "__cg_to_label", CAST(e.e AS Nullable(String)) AS "__cg_rid_0""#,
        ],
    );
    has(
        "MATCH (a:U)-[r:P|FI]->(b:U) RETURN DISTINCT r",
        &[
            r#"CAST(e.pid AS Nullable(String)) AS "__cg_rid_0""#,
            r#"'FI' AS "__cg_type", 'U' AS "__cg_from_label", 'U' AS "__cg_to_label", CAST(e.e AS Nullable(String)) AS "__cg_rid_0""#,
        ],
    );
    // A union in a wider type compared with one of texts: each definition's
    // part read back in its own type first, so it meets its own text (a
    // `DateTime` as a `DateTime64` spells its fraction; review).
    has(
        "MATCH ()-[r1:FDT|FDT64]->() MATCH ()-[r2:FDT|FI]->() WHERE r1 = r2 RETURN count(*) AS c",
        &["THEN CAST(CAST(v1.__cg_rid_0 AS Nullable(DateTime)) AS Nullable(String))"],
    );
    // A walk over one definition of a union held as texts: the union's
    // part read back in the walk's type on that definition's rows (review).
    has(
        "MATCH (a:U)-[r1:FD|FDT]-(b:U)-[r2:FDT*1..2]-(c:U) RETURN count(*) AS c",
        &["CASE WHEN (v1.__cg_type = 'FDT' AND v1.__cg_from_label = 'U' AND v1.__cg_to_label = 'U') THEN CAST(v1.__cg_rid_0 AS Nullable(DateTime)) ELSE NULL END"],
    );
    has(
        "MATCH p = (a:U)-[:FI|FU*1..2]->(b:U) RETURN p",
        &[r#"CAST(e.e AS Nullable(Int128)) AS "__cg_rid_0", e.a AS "__cg_from_0""#],
    );
    // A time finer than its node's: the node's text where its value in the
    // node's type is it, else its own.
    has(
        "MATCH (a:T)-[r:TM]->(b:T) RETURN r",
        &[
            r#"SELECT CASE WHEN CAST(v1.at AS Nullable(DateTime('Asia/Tokyo'))) = v1.at THEN toString(CAST(v1.at AS Nullable(DateTime('Asia/Tokyo')))) ELSE toString(v1.at) END AS "r.from_id""#,
        ],
    );
    // Spark spells the escapes with `replace`.
    let got = squash(&databricks_sql("MATCH p = (a:U)-[r:P]->(b:U) RETURN p", &schema).unwrap());
    assert!(
        got.contains(r#"concat('P:', concat(CASE WHEN v1.pid IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(v1.pid AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':'"#),
        "{got}"
    );
}

/// ELEMENT_IDENTITY.md I6 / I6c (#1354; user 2026-10-19, revised
/// 2026-10-24): a row whose composite id has a NULL part is a node, whose
/// part is compared NULL-safely where it is the node's own identity (`a =
/// b`, a walk's ends, a subquery's correlation, a list's elements) and with
/// `=` where a relationship's end ties to it; a row whose id is all NULL, or
/// a single-column NULL id, is no node, in every scan of its label. Where
/// its id's columns cannot be NULL, or their types are unknown, the SQL is
/// as before.
#[test]
fn a_composite_id_with_a_null_part_is_a_node_1354() {
    const YAML: &str = r#"
name: lower_null_id_parts
graph_schema:
  nodes:
    - label: M
      database: db
      table: m
      node_id: [a, b, c]
      column_types: {a: String, b: UInt32, c: "Nullable(String)", name: String}
      property_mappings: {name: name}
    - label: K
      database: db
      table: k
      node_id: [a, b, c]
      column_types: {a: String, b: UInt32, c: String, name: String}
      property_mappings: {name: name}
    - label: U
      database: db
      table: u
      node_id: [a, b, c]
      column_types: {name: String}
      property_mappings: {name: name}
    - label: A
      database: db
      table: an
      node_id: [a, b, c]
      column_types: {a: "Nullable(String)", b: "Nullable(UInt32)", c: "Nullable(String)", name: String}
      property_mappings: {name: name}
    - label: S
      database: db
      table: s
      node_id: id
      column_types: {id: "Nullable(Int64)", name: String}
      property_mappings: {name: name}
  edges:
    - type: E
      database: db
      table: e
      from_node: M
      to_node: M
      from_id: [fa, fb, fc]
      to_id: [ta, tb, tc]
      column_types: {fa: String, fb: UInt32, fc: "Nullable(String)", ta: String, tb: UInt32, tc: "Nullable(String)"}
      property_mappings: {}
"#;
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(YAML)
        .unwrap()
        .to_graph_schema()
        .unwrap();
    let options = LowerOptions::default();
    let sql = |q: &str| lowered(q, &schema, &options);
    // A part that may be NULL is no filter: such a row is a node.
    let got = sql("MATCH (n:M) RETURN n.name");
    assert!(!got.contains("IS NOT NULL"), "{got}");
    // An id that is all NULL, or of one NULL column, is none.
    let got = sql("MATCH (n:A) RETURN n.name");
    assert!(
        got.contains("(v0.a IS NOT NULL OR v0.b IS NOT NULL OR v0.c IS NOT NULL)"),
        "{got}"
    );
    let got = sql("MATCH (n:S) RETURN n.name");
    assert!(got.contains("WHERE v0.id IS NOT NULL"), "{got}");
    // Each arm of a node of several labels.
    let got = sql("MATCH (n:M|A) RETURN count(n) AS c");
    assert!(
        got.contains(
            "FROM db.an AS e WHERE (e.a IS NOT NULL OR e.b IS NOT NULL OR e.c IS NOT NULL)"
        ),
        "{got}"
    );
    assert!(!got.contains("FROM db.m AS e WHERE"), "{got}");
    // A node is itself: its NULL-able part compared NULL-safely, the others
    // with `=`; of an id that cannot be NULL, or of unknown types, as before.
    let got = sql("MATCH (x:M), (y:M) WHERE x = y RETURN x.name");
    assert!(
        got.contains("v0.a = v1.a AND v0.b = v1.b AND (isNotDistinctFrom(v0.c, v1.c) AND true)"),
        "{got}"
    );
    let got = sql("MATCH (x:M), (y:M) WHERE x <> y RETURN x.name");
    assert!(
        got.contains("NOT (isNotDistinctFrom(v0.c, v1.c) AND true)"),
        "{got}"
    );
    for label in ["K", "U"] {
        let got = sql(&format!(
            "MATCH (x:{label}), (y:{label}) WHERE x = y RETURN x.name"
        ));
        assert!(!got.contains("isNotDistinctFrom"), "{got}");
    }
    // A relationship's end ties with `=` (none attaches to a NULL part); a
    // walk's ends, read from its nodes' rows, are its nodes.
    let got = sql("MATCH (x:M)-[:E]->(y:M) RETURN x.name, y.name");
    assert!(!got.contains("isNotDistinctFrom"), "{got}");
    let got = sql("MATCH (x:M)-[:E*0..2]->(y:M) RETURN x.name, y.name");
    assert!(
        got.contains("(isNotDistinctFrom(v1.start_c, v0.c) AND true)"),
        "{got}"
    );
    assert!(got.contains("node_1.c = rel_2.fc"), "{got}");
    // A subquery's correlation and a list's elements.
    let got = sql("MATCH (x:M) WHERE EXISTS { MATCH (x) WHERE x.name = 'n' } RETURN x.name");
    assert!(got.contains("isNotDistinctFrom(v0.c, s1.v0__c)"), "{got}");
    let got = sql("MATCH (x:M) WITH collect(x) AS l MATCH (y:M) WHERE y IN l RETURN y.name");
    assert!(
        got.contains("isNotDistinctFrom(tupleElement(__cg_in, 3), v2.c)"),
        "{got}"
    );
    assert!(
        got.contains("WHEN v2.a IS NULL AND v2.b IS NULL AND v2.c IS NULL THEN NULL"),
        "{got}"
    );
    // Of an id that cannot be NULL, a list's `x` is NULL where any column
    // is, as before.
    let got = sql("MATCH (x:K) WITH collect(x) AS l MATCH (y:K) WHERE y IN l RETURN y.name");
    assert!(
        got.contains("WHEN v2.a IS NULL OR v2.b IS NULL OR v2.c IS NULL THEN NULL"),
        "{got}"
    );
    // A walk from earlier rows: its first nodes by their tuple's text (a
    // tuple holding NULL is `IN` no rows).
    let got = sql("MATCH (x:M) WITH x MATCH (x)-[:E*0..2]->(y:M) RETURN x.name, y.name");
    assert!(
        got.contains(
            "toString(tuple(start_node.a, start_node.b, start_node.c)) IN (SELECT DISTINCT"
        ),
        "{got}"
    );
    let got = sql("MATCH (x:K) WITH x MATCH (x)-[:E*0..2]->(y:M) RETURN x.name");
    assert!(!got.contains("toString(tuple(start_node"), "{got}");
    // Spark spells it `<=>`.
    let got =
        squash(&databricks_sql("MATCH (x:M), (y:M) WHERE x = y RETURN x.name", &schema).unwrap());
    assert!(got.contains("((v0.c <=> v1.c) AND true)"), "{got}");
    // On the server, `id(n) = N`'s part the node's may hold NULL in is false,
    // not NULL, where it is NULL.
    let server = LowerOptions {
        id_lookup: Some(IdLookup {
            node: std::sync::Arc::new(|id| match id {
                1 => Some(("M".to_string(), "x|1|y".to_string())),
                _ => None,
            }),
            element: std::sync::Arc::new(|_| None),
        }),
        ..LowerOptions::default()
    };
    let got = lowered(
        "MATCH (x:M) WHERE id(x) <> 1 RETURN x.name",
        &schema,
        &server,
    );
    assert!(
        got.contains("v0.a = 'x' AND v0.b = '1' AND coalesce(v0.c = 'y', false)"),
        "{got}"
    );
}

/// ELEMENT_IDENTITY.md I6d (#1354 comment): a relationship whose `edge_id`
/// may be NULL is identified by its stored ends and its `edge_id` (as its
/// element id `TYPE:\N:from->to-` tells it apart), the `edge_id` compared
/// NULL-safely; it is present where its ends are (`count(r)`); its element
/// id spells the `edge_id` alone. An `edge_id` that cannot be NULL, or of
/// unknown types, keeps its SQL.
#[test]
fn a_relationship_whose_edge_id_has_a_null_part_is_one() {
    const YAML: &str = r#"
name: lower_null_edge_id
graph_schema:
  nodes:
    - {label: N, database: db, table: n, node_id: id, column_types: {id: Int64}, property_mappings: {name: name}}
  edges:
    - type: E
      database: db
      table: e
      from_node: N
      to_node: N
      from_id: fa
      to_id: ta
      edge_id: eid
      column_types: {eid: "Nullable(Int64)", fa: Int64, ta: Int64}
      property_mappings: {w: w}
    - type: K
      database: db
      table: k
      from_node: N
      to_node: N
      from_id: fa
      to_id: ta
      edge_id: eid
      column_types: {eid: Int64, fa: Int64, ta: Int64}
      property_mappings: {w: w}
"#;
    let schema = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(YAML)
        .unwrap()
        .to_graph_schema()
        .unwrap();
    let rs = schema.get_rel_schema("E").unwrap();
    assert!(rs.edge_id_nullable());
    assert_eq!(rs.identity_columns(), vec!["fa", "ta", "eid"]);
    let options = LowerOptions::default();
    let sql = |q: &str| lowered(q, &schema, &options);
    // Present where its ends are; its identity's tuple counted.
    let got = sql("MATCH ()-[r:E]->() RETURN count(r) AS c, count(DISTINCT r) AS d");
    assert!(got.contains("tuple(v1.fa, v1.ta, v1.eid)"), "{got}");
    assert!(got.contains("WHEN v1.fa IS NULL THEN NULL"), "{got}");
    // Relationships of one MATCH differ NULL-safely.
    let got = sql("MATCH (a)-[r1:E]->(b)-[r2:E]->(c) RETURN count(*) AS c");
    assert!(
        got.contains("(v1.fa <> v3.fa OR v1.ta <> v3.ta OR NOT (isNotDistinctFrom(v1.eid, v3.eid) AND true))"),
        "{got}"
    );
    // A walk's relationships by its ends and `edge_id`.
    let got = sql("MATCH (a:N)-[:E*1..2]->(b:N) RETURN count(*) AS c");
    assert!(got.contains("tuple(rel.fa, rel.ta, rel.eid)"), "{got}");
    // Its element id: the `edge_id` alone before its ends.
    let got = sql("MATCH ()-[r:E]->() RETURN r");
    assert!(
        got.contains("'E:', concat(CASE WHEN v1.eid IS NULL"),
        "{got}"
    );
    // An `edge_id` that cannot be NULL: by it alone, as before.
    let got = sql("MATCH (a)-[r1:K]->(b)-[r2:K]->(c) RETURN count(*) AS c");
    assert!(got.contains("v1.eid <> v3.eid"), "{got}");
    assert!(!got.contains("isNotDistinctFrom"), "{got}");
    // A union of types: its identity past its definition NULL-safely,
    // two-valued (review).
    let got = sql("MATCH (x)-[r1:E|K]->(y), (x)-[r2:E|K]->(y) RETURN count(*) AS c");
    assert!(got.contains("NOT (isNotDistinctFrom("), "{got}");
    let got = sql("MATCH (x)-[r1:E|K]->(y) MATCH (x)-[r2:E|K]->(y) RETURN r1 = r2 AS s");
    assert!(got.contains("(isNotDistinctFrom("), "{got}");
    assert!(!got.contains(" IS NULL AND "), "{got}");
    // An OPTIONAL MATCH after it joins on its properties too (two with a
    // NULL `edge_id` and the same ends are one).
    let got =
        sql("MATCH (a)-[r:E]->(b) OPTIONAL MATCH (b)-[s:K]->(c) WHERE s.w > r.w RETURN r.w, s.w");
    assert!(
        got.contains("(w1.p2_v1_w = o3.p2_v1_w OR (w1.p2_v1_w IS NULL AND o3.p2_v1_w IS NULL))"),
        "{got}"
    );
}

/// #1495: a value drawn in a CTE read more than once (rand() /
/// randomUUID() / the clock draw again on every read) decides the result
/// across the reads when it is joined back as a join key of the reads.
#[test]
fn a_drawn_value_joined_back_across_two_reads_is_refused() {
    let err = translate_bound_plan(
        "MATCH (a:User) WITH a, rand() AS r \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND r < 2 \
         RETURN count(*), count(b)",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    // The refusal names the re-read CTE and the call family (the slice
    // review: no pooling, no canned blame).
    assert!(
        err.contains("draws again on every read")
            && err.contains("is a join key of its reads")
            && err.contains("WITH with_w1")
            && err.contains("rand()"),
        "{err}"
    );
    // A literal on the other side does not agree the reads either.
    let err = translate_bound_plan(
        "MATCH (a:User) WITH a, rand() AS r \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND r = 0.5 \
         RETURN count(*), count(b)",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(err.contains("is a join key of its reads"), "{err}");
}

/// #1495: the same on Databricks, whose drawn spellings are `rand` and
/// `current_timestamp` (the refusal machinery is dialect-shared).
#[test]
fn a_databricks_drive_that_joins_on_a_drawn_value_is_refused() {
    let err = databricks_sql(
        "MATCH (a:User) WITH a, rand() AS r \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND r < 2 \
         RETURN count(*), count(b)",
        &social(),
    )
    .unwrap_err();
    assert!(err.contains("is a join key of its reads"), "{err}");
    // The clock draws its own blame: the refusal names the re-read CTE and
    // the family, not rand's (the pooled message did).
    let err = translate_bound_plan(
        "MATCH (a:User) WITH a, timestamp() AS t \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND t < 2 \
         RETURN count(*), count(b)",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("the clock (now64(3) / current_timestamp() / now())")
            && err.contains("WITH with_w1")
            && err.contains("is a join key of its reads")
            && !err.contains("rand()"),
        "{err}"
    );
}

/// #1495: a drawn call's name inside a quoted literal is a search's text,
/// not a call — the whole-word scan reads the quotes before the tokens.
#[test]
fn a_drawn_name_inside_a_quoted_literal_is_not_a_call() {
    let got = sql("MATCH (a:User) WHERE a.name = 'r now() rand()' \
         WITH a \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*), count(b)");
    assert!(got.contains("'r now() rand()'"), "{got}");
}

/// #1495: a drawn call that filters (orders, groups) the rows of a CTE
/// read more than once keeps a different row set per read (the counts of
/// the drive and of the final read disagree).
#[test]
fn a_drawn_filter_of_a_reread_cte_is_refused() {
    for q in [
        "MATCH (a:User) WHERE rand() < 0.5 \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*), count(b)",
        "MATCH (a:User) WITH a WHERE rand() < 0.5 \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*), count(b)",
    ] {
        let err = translate_bound_plan(q, &social(), &ReadOptions::default()).unwrap_err();
        assert!(
            err.contains("draws again on every read")
                && err.contains("selects different rows on every read")
                && err.contains("WITH with_w1"),
            "{q}: {err}"
        );
    }
}

/// #1495: the drawn-filter refusal is dialect-shared (Databricks).
#[test]
fn a_databricks_drawn_filter_of_a_reread_cte_is_refused() {
    let err = databricks_sql(
        "MATCH (a:User) WHERE rand() < 0.5 \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*), count(b)",
        &social(),
    )
    .unwrap_err();
    assert!(
        err.contains("selects different rows on every read"),
        "{err}"
    );
}

/// #1495: the clock, drawn and joined back on Databricks, is refused and
/// blamed by its own family.
#[test]
fn a_databricks_drawn_clock_joined_back_is_refused() {
    let err = databricks_sql(
        "MATCH (a:User) WITH a, current_timestamp() AS t \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND t < 2 \
         RETURN count(*), count(b)",
        &social(),
    )
    .unwrap_err();
    assert!(
        err.contains("the clock (now64(3) / current_timestamp() / now())")
            && err.contains("is a join key of its reads"),
        "{err}"
    );
}

/// #1495: a drawn value that cannot decide across the reads lowers as
/// before: dropped by the drive, read once, summed or counted, or a
/// same-day draw whose reads agree.
#[test]
fn a_drawn_value_that_cannot_decide_across_reads_lowers_as_before() {
    // Carried and unread by the drive: the drive drops the column, and
    // the join is by identity alone.
    let got = sql("MATCH (a:User) WITH a, rand() AS r \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*), count(b)");
    assert!(got.contains(r#"randCanonical() AS "v2""#), "{got}");
    assert!(!got.contains("w1.v2 = o3.v2"), "{got}");
    // Read once, by the inner MATCH only (no re-read is left to
    // disagree): one external draw.
    let got = sql("MATCH (a:User) WITH a, rand() AS r \
         MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*) AS c, sum(r) AS s");
    assert!(got.contains(r#"coalesce(sum(w1.v2), 0) AS "s""#), "{got}");
    // Read again, but its drawn column is only summed over the final
    // SELECT's own rows: never a join key.
    has(
        "MATCH (a:User) WITH a, rand() AS r \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*) AS c, sum(r) AS s",
        &[
            r#"coalesce(sum(w1.v2), 0) AS "s""#,
            "ON w1.v1__user_id = o3.v1__user_id",
        ],
    );
    // The clock drawn carried (a nested drawn call), unread.
    let got = sql("MATCH (a:User) WITH a, timestamp() AS t \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*) AS c, count(t) AS n");
    assert!(got.contains(r#"toUnixTimestamp(now()) AS "v2""#), "{got}");
    // randomUUID() maps to the dialect's generator (#1540); carried,
    // unread — the spelling below is the mapping's own, and the refusal
    // battery of this PR (after the #1539 rebase) refuses the same drawn
    // shape once it decides across the reads.
    let got = sql("MATCH (a:User) WITH a, randomUUID() AS u \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*) AS c, count(u) AS n");
    assert!(got.contains(r#"generateUUIDv4() AS "v2""#), "{got}");
    // A same-day draw whose drawn column IS carried and joined back: the
    // reads agree within the day, so this is correct as it is.
    let got = sql("MATCH (a:User) WITH a, date() AS d \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND d < date('2030-01-01') \
         RETURN count(*), count(b)");
    assert!(
        got.contains(r#"toDate(today()) AS "v2""#) && got.contains("w1.v2 = o3.v2"),
        "{got}"
    );
}

/// #1539 review: the registry is where a drawn call's dialect spelling is
/// decided, so a spelling change must carry its detector token in the
/// same change — otherwise the detector silently stops refusing and the
/// silent-wrong join shape returns (the #1540 class: `randomUUID`
/// mapping to `generateUUIDv4()` / `uuid()`). Every dialect spelling the
/// mapping resolves to is probed through the scan itself; an unmapped
/// drawn call is spelled verbatim (`randomUUID()`, today). The clock's
/// spellings (`now64(3)` / `now()` / `current_timestamp()`) are authored
/// inside arg transforms, not mapping names — the battery's clock
/// refusals (`a_drawn_value_joined_back_across_two_reads_is_refused`,
/// the Databricks clock pair) pin them behaviorally.
#[test]
fn detector_tokens_spell_every_dialect_spelling_of_the_mapped_drawn_calls() {
    use crate::sql_generator::emitters::clickhouse::function_registry::get_function_mapping;
    use crate::sql_generator::SqlDialect;

    for (cypher, family) in [("rand", "rand()"), ("randomUUID", "randomUUID()")] {
        match get_function_mapping(cypher) {
            None => {
                // Unmapped: the rendered SQL spells the Cypher name verbatim.
                assert_eq!(
                    super::unwind::drawn_call_families(&format!("{cypher}()")),
                    vec![(0, family)],
                    "`{cypher}` is unmapped, so the detector must recognize the \
                     verbatim spelling",
                );
            }
            Some(mapping) => {
                for (dialect, spelling) in [
                    (SqlDialect::ClickHouse, mapping.clickhouse_name),
                    (
                        SqlDialect::Databricks,
                        mapping.name_for(SqlDialect::Databricks),
                    ),
                ] {
                    assert_eq!(
                        super::unwind::drawn_call_families(&format!("{spelling}()")),
                        vec![(0, family)],
                        "the detector does not recognize `{spelling}`, the \
                         {dialect:?} spelling of `{cypher}`: the mapper's spelling \
                         and the detector's tokens have drifted",
                    );
                }
            }
        }
    }
}
/// #1545 review: once `randomUUID()` maps to the dialect's generator
/// (`generateUUIDv4()` / `uuid()`), the rendered CTE text no longer spells
/// `randomuuid` — the detector's tokens must follow the mapping or the
/// #1495 refusal silently loses randomUUID coverage (the cross-PR trap on
/// both branches' reviews).
#[test]
fn a_drawn_uuid_joined_back_across_two_reads_is_refused() {
    let err = translate_bound_plan(
        "MATCH (a:User) WITH a, randomUUID() AS u \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND u < 'x' \
         RETURN count(*), count(b)",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("randomUUID()")
            && err.contains("WITH with_w1")
            && err.contains("is a join key of its reads"),
        "{err}"
    );
    // The drawn-filter shape refuses by its rows too.
    let err = translate_bound_plan(
        "MATCH (a:User) WHERE randomUUID() < 'x' \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id \
         RETURN count(*), count(b)",
        &social(),
        &ReadOptions::default(),
    )
    .unwrap_err();
    assert!(
        err.contains("selects different rows on every read"),
        "{err}"
    );
    // Databricks: the same, through the Spark spelling.
    let err = databricks_sql(
        "MATCH (a:User) WITH a, randomUUID() AS u \
         OPTIONAL MATCH (b:User) WHERE b.user_id = a.user_id AND u < 'x' \
         RETURN count(*), count(b)",
        &social(),
    )
    .unwrap_err();
    assert!(err.contains("is a join key of its reads"), "{err}");
}

/// #1515: the repro schema — its edge table is named `f`, the BFS search's
/// fixed frontier alias.
fn f_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r"
name: lower_default_f
graph_schema:
  nodes:
    - label: U
      database: db
      table: u
      node_id: uid
      property_mappings: { uid: uid, name: name }
      property_types: { uid: integer, name: string }
  edges:
    - type: F
      database: db
      table: f
      from_id: from_id
      to_id: to_id
      from_node: U
      to_node: U
      property_mappings: {}
",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// #1515: the BFS search's own aliases are not spellings a query's tables
/// can shadow. The issue's repro: a shortestPath over an edge table named
/// `f`, where the search's fixed frontier alias `f` collides with the
/// table's name and ClickHouse refuses (`f.node` cannot be resolved); the
/// frontier is the search's own namespaced name instead.
#[test]
fn an_edge_table_named_f_does_not_shadow_the_bfs_frontier() {
    let schema = f_schema();
    let q =
        "MATCH p = shortestPath((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) RETURN length(p) AS l";
    let got = squash(
        &translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql,
    );
    assert!(got.contains("vlp_v1_bfs AS vlp_v1_frontier"), "{got}");
    assert!(
        got.contains(" JOIN db.f AS vlp_v1_rel ON vlp_v1_rel.from_id = vlp_v1_frontier.node"),
        "{got}"
    );
    assert!(!got.contains("vlp_v1_bfs AS f"), "{got}");
    // A path carried (its parents kept): the frontier rides the same name,
    // and the step keeps its `min(frontier.node)` GROUP BY.
    let q = "MATCH p = shortestPath((x:U)-[:F*1..5]->(y:U)) RETURN p";
    let got = squash(
        &translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql,
    );
    assert!(got.contains("FROM vlp_v1_bfs AS vlp_v1_frontier"), "{got}");
    assert!(
        got.contains(" GROUP BY vlp_v1_frontier.start_id, "),
        "{got}"
    );
    assert!(!got.contains("vlp_v1_bfs AS f"), "{got}");
    // ... and on Databricks, whose search steps cannot group the same way.
    let got = squash(&databricks_sql(q, &schema).unwrap());
    assert!(got.contains("vlp_v1_bfs AS vlp_v1_frontier"), "{got}");
    assert!(!got.contains("vlp_v1_bfs AS f"), "{got}");
    let q =
        "MATCH p = shortestPath((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) RETURN length(p) AS l";
    let got = squash(&databricks_sql(q, &schema).unwrap());
    assert!(got.contains("vlp_v1_bfs AS vlp_v1_frontier"), "{got}");
    assert!(!got.contains("vlp_v1_bfs AS f"), "{got}");
    // The counted sibling (paths carried into the search): the step sums
    // and groups by the frontier's own name too.
    let q = "MATCH p = allShortestPaths((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) \
             RETURN count(*) AS c";
    let got = squash(
        &translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql,
    );
    assert!(got.contains("sum(vlp_v1_frontier.paths)"), "{got}");
    assert!(got.contains("GROUP BY vlp_v1_frontier.start_id, "), "{got}");
    assert!(
        !got.contains(" AS f ") && !got.contains("vlp_v1_bfs AS f"),
        "{got}"
    );
}

/// #1515: the seed and the kept-steps' subqueries of a search whose paths
/// its own step spells row-wise are the search's own names too — never the
/// fixed `s` / `reached` a table could shadow.
#[test]
fn a_rowwise_bfs_names_its_seed_and_kept_steps() {
    let q = "MATCH p = shortestPath((x:U)-[:F*1..5]->(y:U)) RETURN p";
    let got = squash(&databricks_sql(q, &f_schema()).unwrap());
    assert!(got.contains(") AS vlp_v1_seed UNION ALL"), "{got}");
    assert!(got.contains(" AS vlp_v1_reached)"), "{got}");
    assert!(
        !got.contains(" AS s ") && !got.contains(" AS reached"),
        "{got}"
    );
}

/// #1542: the repro schema — its node table is named `rel`, the search's
/// baked relationship alias.
fn rel_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r"
name: lower_default_rel
graph_schema:
  nodes:
    - label: U
      database: db
      table: rel
      node_id: uid
      property_mappings: { uid: uid, name: name }
  edges:
    - type: F
      database: db
      table: f
      from_id: from_id
      to_id: to_id
      from_node: U
      to_node: U
      property_mappings: {}
",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// #1542: a search over a node table named `rel` — the #1515 mechanism
/// reversed. The baked aliases (`start_node` / `end_node` / `rel`) take the
/// namespaced fate at `Search` construction (`vlp_{var}_start` /
/// `_end` / `_rel`), and every conjunct and value reads through them: the
/// edge join no longer spells the node table's own name into the step's
/// scope, so ClickHouse cannot bind `rel.` reads to `db.rel`.
#[test]
fn a_search_over_a_node_table_named_rel_1542() {
    let schema = rel_schema();
    let q =
        "MATCH p = shortestPath((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) RETURN length(p) AS l";
    let got = squash(
        &translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql,
    );
    assert!(got.contains("FROM db.rel AS vlp_v1_start"), "{got}");
    assert!(
        got.contains(" JOIN db.f AS vlp_v1_rel ON vlp_v1_rel.from_id = vlp_v1_frontier.node"),
        "{got}"
    );
    assert!(
        got.contains(" JOIN db.rel AS vlp_v1_end ON vlp_v1_end.uid = vlp_v1_rel.to_id"),
        "{got}"
    );
    // The start conjunct reads through the namespaced alias too.
    assert!(got.contains("vlp_v1_start.uid = 1"), "{got}");
    assert!(!got.contains("AS start_node"), "{got}");
    assert!(!got.contains("AS end_node"), "{got}");
    assert!(!got.contains("AS rel ON"), "{got}");
    // Carried path: the walk back's edge subquery, its node join, the
    // first-node tie-back and the parallel-edge pick agree with the
    // namespaced aliases.
    let q = "MATCH p = shortestPath((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) RETURN p";
    let got = squash(
        &translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql,
    );
    assert!(
        got.contains(" JOIN db.rel AS vlp_v1_end ON vlp_v1_end.uid = w.node"),
        "{got}"
    );
    assert!(
        got.contains(" AS vlp_v1_rel ON vlp_v1_rel.from_id = lv.parent"),
        "{got}"
    );
    assert!(
        got.contains(" JOIN db.rel AS vlp_v1_start ON vlp_v1_start.uid = w.start_id"),
        "{got}"
    );
    assert!(
        got.contains("toString(tuple(vlp_v1_rel.from_id, vlp_v1_rel.to_id))"),
        "{got}"
    );
    assert!(!got.contains("AS start_node"), "{got}");
    assert!(!got.contains("AS end_node"), "{got}");
    assert!(!got.contains("AS rel ON"), "{got}");
    assert!(!got.contains(" rel.from_id"), "{got}");
    assert!(!got.contains(" rel.to_id"), "{got}");
    // Databricks twin: the row-wise step carries the same names.
    for q in [
        "MATCH p = shortestPath((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) RETURN length(p) AS l",
        "MATCH p = shortestPath((x:U {uid: 1})-[:F*1..5]->(y:U {uid: 2})) RETURN p",
    ] {
        let got = squash(&databricks_sql(q, &schema).unwrap());
        assert!(
            got.contains(" AS vlp_v1_rel ON vlp_v1_rel.from_id ="),
            "{q}: {got}"
        );
        assert!(
            got.contains(" JOIN db.rel AS vlp_v1_end ON vlp_v1_end.uid = vlp_v1_rel.to_id"),
            "{q}: {got}"
        );
        assert!(!got.contains("AS start_node"), "{q}: {got}");
        assert!(!got.contains("AS end_node"), "{q}: {got}");
        assert!(!got.contains("AS rel ON"), "{q}: {got}");
    }
}

/// #1418 review: non-ASCII text split by an empty delimiter slices code
/// points, not bytes (`substringUTF8`, not `substring`).
#[test]
fn split_of_non_ascii_text_by_empty_delimiter_is_code_points() {
    let got = sql("RETURN split('héllo', '')");
    assert!(got.contains("substringUTF8('héllo', i, 1)"), "{got}");
    // An empty string splits to a single empty string, as Neo4j has it.
    let got = sql("RETURN split('', '')");
    assert!(got.contains("['']"), "{got}");
}

/// #1491: ClickHouse reads `[1, 'a']` of literals as one constant array and
/// finds no common type for it (Code 386), on 26.7 as on 25.8, whatever
/// `use_variant_as_common_type` says. A list of literals of no common type is
/// a call of `array`, which does take a `Variant`; one with a common type, or
/// with an element that is not a literal, is as it was.
#[test]
fn a_list_of_literals_of_no_common_type_is_an_array_call_1491() {
    for (q, call) in [
        ("RETURN [1, 'a'] AS l", "array(1, 'a')"),
        (
            "RETURN [1, 'a', true, 2.5] AS l",
            "array(1, 'a', true, 2.5)",
        ),
        ("RETURN [1, [2]] AS l", "array(1, [2])"),
        ("RETURN [[1], ['a']] AS l", "array([1], ['a'])"),
        // Each inner list is a call too; the outer one has no literal left.
        (
            "RETURN [[1, 'a'], ['b', 2]] AS l",
            "[array(1, 'a'), array('b', 2)]",
        ),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains(call), "{q}: {got}");
    }
    for (q, list) in [
        ("RETURN [1, 2.5] AS l", "[1, 2.5]"),
        ("RETURN ['a', 'b'] AS l", "['a', 'b']"),
        ("RETURN [[1], [1.5]] AS l", "[[1], [1.5]]"),
        ("RETURN [null, 'a'] AS l", "[NULL, 'a']"),
        ("RETURN [[], [1]] AS l", "[[], [1]]"),
        ("RETURN [] AS l", "[]"),
        // Not all literals: ClickHouse reads it as a function call already
        // (`-1` is spelled `0 - 1`).
        ("RETURN [1, toString(2)] AS l", "[1, toString(2)]"),
        ("RETURN [-1, 'a'] AS l", "[0 - 1, 'a']"),
        // A `Variant`'s NULL is counted by `count()` and printed `''` by
        // `toString()`: a list holding a NULL is left as it was.
        (
            "RETURN [1, 'a', true, null, 2.5] AS l",
            "[1, 'a', true, NULL, 2.5]",
        ),
        // What compares or tests a list of literals at print time still sees
        // a list: `=` of lists with a NULL is NULL, and `IN` is a set.
        (
            "RETURN [1, 'a', null] = [1, 'a', null] AS e",
            "CAST(null AS Nullable(Bool))",
        ),
        (
            "RETURN [1, 'a'] = [1, null] AS e",
            "CAST(null AS Nullable(Bool))",
        ),
        // #1605: a proved string against each proved-disjoint element is
        // never found, per element.
        (
            "RETURN 'z' IN [1, 'a'] AS e",
            "CAST((false OR false) AS Nullable(Bool))",
        ),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains(list) && !got.contains("array("), "{q}: {got}");
    }
}

/// #1573: `Bool` and a number share a ClickHouse common type, so
/// `[true, 1]` reads back `[true, true]`. A bool-and-number list spells
/// every element `CAST(... AS Dynamic)` (`array(...)`, `Array(Dynamic)`);
/// a list of bools only, or of numbers only, is byte-identical to before.
#[test]
fn bool_number_list_spells_dynamic_1573() {
    let got = squash(&sql("RETURN [true, 1] AS l"));
    assert!(got.contains("CAST(materialize(true) AS Dynamic)"), "{got}");
    assert!(got.contains("CAST(materialize(1) AS Dynamic)"), "{got}");
    for (q, list) in [
        ("RETURN [true, false] AS l", "[true, false]"),
        ("RETURN [1, 2.5] AS l", "[1, 2.5]"),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains(list) && !got.contains("Dynamic"), "{q}: {got}");
    }
}

/// #1573 property form: `[n.flag, n.cnt]` of a declared boolean beside a
/// declared number spells every element a `Dynamic`; unproved, it is as
/// before.
#[test]
fn bool_number_property_list_spells_dynamic_1573() {
    let schema = |typed: bool| {
        let types = match typed {
            true => {
                "      property_types: { flag: boolean, cnt: integer }\n      \
                      column_types: { flag: Bool, cnt: UInt64 }\n"
            }
            false => "",
        };
        GraphSchemaConfig::from_yaml_str(&format!(
            "name: boolnum\n\
             graph_schema:\n  \
             nodes:\n    - label: P\n      database: db\n      table: p\n      \
             node_id: id\n      property_mappings: {{ id: id, flag: flag, cnt: cnt }}\n\
             {types}  edges: []\n"
        ))
        .unwrap()
        .to_graph_schema()
        .unwrap()
    };
    let lowered = |typed: bool, q: &str| {
        squash(
            &translate_bound_plan(q, &schema(typed), &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        )
    };
    let got = lowered(true, "MATCH (n:P) RETURN [n.flag, n.cnt] AS l");
    assert!(
        got.contains("CAST(materialize(CAST(v0.flag AS Nullable(Bool))) AS Dynamic)"),
        "{got}"
    );
    assert!(
        got.contains("CAST(materialize(v0.cnt) AS Dynamic)"),
        "{got}"
    );
    let got = lowered(false, "MATCH (n:P) RETURN [n.flag, n.cnt] AS l");
    assert!(!got.contains("Dynamic"), "{got}");
    // The other dialect spells the same cast `VARIANT` (mapper hook, no
    // call-site branch).
    use crate::server::query_context::{set_current_schema, with_query_context_sync, QueryContext};
    let got = with_query_context_sync(
        QueryContext {
            dialect: crate::sql_generator::SqlDialect::Databricks,
            ..QueryContext::default()
        },
        || {
            set_current_schema(std::sync::Arc::new(schema(true)));
            squash(
                &translate_bound_plan(
                    "MATCH (n:P) RETURN [n.flag, n.cnt] AS l",
                    &schema(true),
                    &ReadOptions::default(),
                )
                .unwrap()
                .sql,
            )
        },
    );
    assert!(got.contains("AS VARIANT"), "{got}");
    assert!(!got.contains("AS Dynamic"), "{got}");
}

/// Beside a list whose element types are not known, a bool-and-number literal
/// keeps the plain spelling: the other side is not `Dynamic`, and a `Dynamic`
/// equals only a value of its own type.
#[test]
fn bool_number_literal_beside_an_unproved_list_stays_plain_1573() {
    for q in [
        "MATCH (u:User) RETURN [u.is_active, u.user_id] = [true, 1] AS e",
        "MATCH (u:User) RETURN [true, 1] <> [u.is_active, u.user_id] AS e",
        "MATCH (u:User) WITH u, [u.is_active, u.user_id] AS l RETURN l = [true, 1] AS e",
    ] {
        let got = squash(&sql(q));
        assert!(!got.contains("Dynamic"), "{q}: {got}");
        assert!(got.contains("[true, 1]"), "{q}: {got}");
    }
    not_lowered(
        "RETURN [true, 1] = [1, 1] AS e",
        "a list of booleans compared with a list of other values",
    );
    // Two of them, where one holds a column, compare by key: the column's
    // `Int64` is no `UInt8` in an array.
    let schema = GraphSchemaConfig::from_yaml_str(
        "name: flags\ngraph_schema:\n  nodes:\n    - label: F\n      database: db\n      \
         table: f\n      node_id: id\n      property_mappings: {id: id, flag: flag, cnt: cnt}\n      \
         column_types: {id: UInt64, flag: Bool, cnt: Int64}\n  edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "MATCH (f:F) RETURN [f.flag, f.cnt] = [true, 1] AS e",
        "MATCH (f:F) WITH [f.flag, f.cnt] AS l RETURN l = [true, 1] AS e",
        "MATCH (f:F) RETURN [f.flag, f.cnt] IN [[true, 1], [false, 2]] AS e",
    ] {
        let got = squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap()
                .sql,
        );
        assert!(got.contains("dynamicType("), "{q}: {got}");
    }
    // A flag stored as `UInt8`: a boolean to the graph, a number to ClickHouse.
    let schema = GraphSchemaConfig::from_yaml_str(
        "name: flags\ngraph_schema:\n  nodes:\n    - label: F\n      database: db\n      \
         table: f\n      node_id: id\n      property_mappings: {id: id, flag: flag, cnt: cnt}\n      \
         column_types: {id: UInt64, flag: UInt8, cnt: UInt64}\n  edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let q = "MATCH (f:F) RETURN [f.flag, f.cnt] = [true, 1] AS e";
    let got = squash(
        &translate_bound_plan(q, &schema, &ReadOptions::default())
            .unwrap()
            .sql,
    );
    assert!(got.contains("[v0.flag, v0.cnt] = [true, 1]"), "{got}");
}

/// #1573 review: a filter equality/`IN` over an unwound bool-and-number
/// element must not become a join on the `Dynamic` key (no rows on
/// ClickHouse 25.8, Code 44 on 26.7): guarded `ifNull(…, false)` in
/// filter position (the #1623 `join_key_guard` pattern), plain in
/// projection.
#[test]
fn bool_number_join_key_guarded_1573() {
    for q in [
        "UNWIND [1, 2, false] AS x MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "UNWIND [1, 2, false] AS x MATCH (u:User) WHERE u.user_id IN [x] RETURN u.name",
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("ifNull("), "{q}: {got}");
    }
    let got = squash(&sql("UNWIND [1, 2, false] AS x RETURN x = 1 AS e"));
    assert!(!got.contains("ifNull("), "{got}");
}

/// #1573 review round 2: a `$list` parameter keeps main's spelling (it
/// is not classified a bool-and-number list: no `Dynamic` cast-back, no
/// `dynamicType` guard, which ClickHouse refuses on a non-`Dynamic`
/// value, Code 43); a carried join (`WITH DISTINCT`, a renamed `WITH`)
/// and an inline map pattern are guarded like a direct join; `count`
/// of a possibly-NULL unwound bool-and-number element counts
/// present-only (#1624 spellings).
#[test]
fn bool_number_round2_pins_1573() {
    for q in [
        "UNWIND $ids AS x MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "MATCH (u:User) WHERE u.user_id = $ids[0] RETURN u.name",
        "UNWIND $ids AS x OPTIONAL MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE a.user_id = $ids[0] RETURN b.name",
        "WITH $ids AS l RETURN l[0] AS v",
        "UNWIND $p AS l RETURN l[0] AS v",
        "UNWIND $xs AS x MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "UNWIND $bs AS x MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "MATCH (u:User) WHERE u.user_id = $ns[0] RETURN u.name",
    ] {
        let got = squash(&sql(q));
        assert!(!got.contains("dynamicType"), "{q}: {got}");
        assert!(!got.contains("AS Dynamic"), "{q}: {got}");
    }
    for q in [
        "UNWIND [true, 1] AS x WITH DISTINCT x MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "UNWIND [true, 1] AS x WITH x AS y MATCH (u:User) WHERE u.user_id = y RETURN u.name",
        "UNWIND [true, 1] AS x MATCH (u:User {user_id: x}) RETURN u.name",
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("ifNull("), "{q}: {got}");
    }
    let got = squash(&sql("UNWIND [true, null, 1] AS x RETURN count(x) AS c"));
    assert!(got.contains("countIf(NOT isNull("), "{got}");
    // With a proved-number partner (a typed column) the pre-fix
    // classification emitted the `dynamicType` exclusion (Code 43
    // live); on a typed schema no parameter shape may spell it.
    let typed_users = GraphSchemaConfig::from_yaml_str(
        "name: boolnum_param\n\
         graph_schema:\n  \
         nodes:\n    - label: User\n      database: db\n      table: u\n      \
          node_id: user_id\n      property_mappings: {user_id: user_id, name: name}\n      \
          column_types: {user_id: UInt64, name: String}\n  \
         edges:\n    - type: FOLLOWS\n      database: db\n      table: f\n      \
          from_id: from_id\n      to_id: to_id\n      from_node: User\n      to_node: User\n      \
          property_mappings: {}\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "UNWIND $ids AS x MATCH (u:User) WHERE u.user_id = x RETURN u.name",
        "MATCH (u:User) WHERE u.user_id = $ids[0] RETURN u.name",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE a.user_id = $ids[0] RETURN b.name",
    ] {
        let got = squash(
            &translate_bound_plan(q, &typed_users, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        );
        assert!(!got.contains("dynamicType($"), "{q}: {got}");
        assert!(!got.contains("dynamicType(w"), "{q}: {got}");
    }
    // The carried literal join on the typed schema does guard, with
    // the cross-kind exclusion (the partner is a proved number).
    let got = squash(
        &translate_bound_plan(
            "UNWIND [true, 1] AS x WITH x AS y MATCH (u:User) WHERE u.user_id = y RETURN u.name",
            &typed_users,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(got.contains("dynamicType("), "{got}");
    assert!(got.contains("ifNull("), "{got}");
}

/// #1573 review: a subscript read off a bool-and-number list whose
/// element type is known casts back to that type, so `sum`/`AND`/a
/// filter consume a native value (`sum` of a `Dynamic` is Code 43);
/// an unproved index keeps the `Dynamic` read.
#[test]
fn bool_number_subscript_cast_back_1573() {
    let got = squash(&sql("WITH [true, 1] AS l RETURN sum(l[1]) AS s"));
    assert!(got.contains("AS Nullable(Int64))"), "{got}");
    let got = squash(&sql("WITH [true, 1] AS l RETURN l[0] AND true AS e"));
    assert!(got.contains("AS Nullable(Bool))"), "{got}");
    let got = squash(&sql("WITH [true, 1] AS l UNWIND [1] AS i RETURN l[i] AS c"));
    assert!(!got.contains("AS Nullable(Int64))"), "{got}");
    let schema = GraphSchemaConfig::from_yaml_str(
        "name: boolnum\n\
         graph_schema:\n  \
         nodes:\n    - label: P\n      database: db\n      table: p\n      \
         node_id: id\n      property_mappings: {id: id, flag: flag, cnt: cnt}\n      \
         property_types: {flag: boolean, cnt: integer}\n      \
         column_types: {flag: Bool, cnt: UInt64}\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let lowered = |q: &str| {
        squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        )
    };
    let got = lowered("MATCH (n:P) WITH [n.flag, n.cnt] AS l RETURN l[1] AS c");
    assert!(got.contains("AS Nullable(Int64))"), "{got}");
    let got = lowered("MATCH (n:P) WITH [n.flag, n.cnt] AS l RETURN l[0] AS f");
    assert!(got.contains("AS Nullable(Bool))"), "{got}");
}

/// #1573 review: a `NULL` element and a nested bool list recurse the
/// `Dynamic` spelling; `materialize` keeps two `Dynamic` columns of
/// constants from sharing a type tag.
#[test]
fn bool_number_null_nested_materialize_1573() {
    for (q, parts) in [
        (
            "RETURN [true, null, 1] AS l",
            [
                "CAST(materialize(true) AS Dynamic)",
                "CAST(materialize(NULL) AS Dynamic)",
                "CAST(materialize(1) AS Dynamic)",
            ]
            .as_slice(),
        ),
        (
            "RETURN [[true], [1]] AS l",
            [
                "CAST(materialize([true]) AS Dynamic)",
                "CAST(materialize([1]) AS Dynamic)",
            ]
            .as_slice(),
        ),
    ] {
        let got = squash(&sql(q));
        for p in parts {
            assert!(got.contains(p), "{q}: missing `{p}` in {got}");
        }
    }
}

/// #1491: a list of scalars is ordered natively only where its elements are
/// shown to be of one type; otherwise they may be a `Variant`, which
/// ClickHouse refuses in an order key (Code 44), and the element key orders
/// them.
#[test]
fn a_list_of_scalars_of_unproven_type_is_ordered_by_the_element_key_1491() {
    let keyed = |q: &str| squash(&sql(q)).contains("arrayMap(x -> tuple(multiIf(");
    for q in [
        "RETURN [1, 'a'] AS l ORDER BY l",
        "UNWIND [1, 'a', 2.5] AS x RETURN [x, 1] AS l ORDER BY l",
        "UNWIND range(1, 3) AS i RETURN [i, 'x'] AS l ORDER BY l DESC",
        "UNWIND [[1, 'a'], ['b', 2]] AS l RETURN l ORDER BY l",
        "UNWIND [[1, 'a'], ['b', 2]] AS l WITH l, count(*) AS c RETURN l ORDER BY l",
        "UNWIND [1, 'a', 2.5] AS x WITH collect(x) AS xs RETURN xs ORDER BY xs",
        // A boolean orders before a number in Cypher, not as `UInt8`.
        "RETURN [true, 1] AS l ORDER BY l",
    ] {
        assert!(keyed(q), "{q}");
    }
    for q in [
        "RETURN [3, 1, 2] AS l ORDER BY l",
        "RETURN [1, 2.5] AS l ORDER BY l",
        "RETURN ['b', 'a'] AS l ORDER BY l",
        "RETURN [true, false] AS l ORDER BY l",
        "UNWIND [[3, 1], [2, 5]] AS l RETURN l ORDER BY l DESC",
        "UNWIND [['b', 'a'], ['a', 'z']] AS l RETURN l ORDER BY l",
        "UNWIND range(1, 3) AS i WITH collect(i) AS xs RETURN xs ORDER BY xs",
        "UNWIND [1, 2] AS x WITH [x * 3] AS l RETURN l ORDER BY l",
    ] {
        assert!(!keyed(q), "{q}");
    }
}

/// #1491's element key orders a map key's value too: a map holds every value
/// as a `Dynamic`, which ClickHouse refuses in an ORDER BY key (Code 44). A
/// map key a WITH projected as its own typed column orders natively.
#[test]
fn a_map_keys_dynamic_value_is_ordered_by_the_element_key() {
    let lowered = |q: &str| squash(&sql(q));
    let keyed = |q: &str| lowered(q).contains("ORDER BY tuple(multiIf(");
    for q in [
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms RETURN ms[0].a AS a ORDER BY a",
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         WITH ms[0].a AS a RETURN a ORDER BY a",
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         RETURN ms[0].a AS a ORDER BY ms[0].a + 1",
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         RETURN ms[0].a AS a ORDER BY ms[0].a",
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         RETURN ms[0]['a'] AS a ORDER BY ms[0]['a']",
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         RETURN ms[-1].a AS a ORDER BY ms[-1].a",
    ] {
        assert!(keyed(q), "{q}: {}", lowered(q));
    }
    // A map key a WITH projected as its own typed column (a collected map
    // read directly, a map literal) orders natively.
    for q in [
        "MATCH (u:User) WITH collect({a: u.user_id})[0] AS m RETURN m.a AS a ORDER BY a",
        "MATCH (u:User) WITH {n: u.name} AS m RETURN m.n AS n ORDER BY n",
    ] {
        assert!(!keyed(q), "{q}: {}", lowered(q));
    }
}

#[test]
fn a_map_keys_dynamic_value_is_grouped_by_its_key() {
    // ClickHouse groups no `Dynamic` (Code 44); the value is grouped by the
    // same key DISTINCT and UNION use.
    has(
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         WITH ms[0].a AS a, count(*) AS c RETURN a, c",
        &["GROUP BY multiIf(", "any(arrayElementOrNull("],
    );
    has(
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         RETURN DISTINCT ms[0].a AS a",
        &["LIMIT 1 BY multiIf("],
    );
    // Through later WITHs too: the segment that read the key has closed.
    has(
        "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
         WITH ms[0].a AS a WITH a AS b, count(*) AS c RETURN b, c",
        &["GROUP BY multiIf("],
    );
    // A map key a WITH projected as its own typed column groups natively.
    has(
        "MATCH (u:User) WITH collect({a: u.user_id})[0] AS m \
         WITH m.a AS a, count(*) AS c RETURN a, c",
        &["GROUP BY w1.v1__k0"],
    );
}

/// ClickHouse refuses a `Dynamic` in an order or group key, Databricks reads
/// the map value natively: the key must not reach Databricks SQL. (Databricks
/// spells neither `multiIf` nor `arrayElementOrNull`, so their absence proves
/// nothing: without the ClickHouse-only gate the group key is a
/// `schema_of_variant` CASE and the value an `any_value(…)`.)
#[test]
fn a_map_keys_dynamic_value_keeps_databricks_native() {
    let order = "MATCH (u:User) WITH collect({a: u.user_id}) AS ms RETURN ms[0].a AS a ORDER BY a";
    let group = "MATCH (u:User) WITH collect({a: u.user_id}) AS ms \
                 WITH ms[0].a AS a, count(*) AS c RETURN a, c";
    let got = squash(&databricks_sql(order, &social()).unwrap());
    assert!(
        got.contains("ORDER BY try_element_at(w1.v1, 1)['a'] ASC"),
        "{got}"
    );
    let got = squash(&databricks_sql(group, &social()).unwrap());
    assert!(
        got.contains("GROUP BY try_element_at(w1.v1, 1)['a']"),
        "{got}"
    );
    for q in [order, group] {
        let got = squash(&databricks_sql(q, &social()).unwrap());
        assert!(!got.contains("schema_of_variant("), "{q}: {got}");
        assert!(!got.contains("any_value("), "{q}: {got}");
    }
}

#[test]
fn a_correlated_call_is_inlined_on_the_outer_rows() {
    let q = "MATCH (u:User) CALL { WITH u RETURN u.user_id AS id } \
             RETURN u.name AS name, id";
    has(
        q,
        &[
            "WITH with_w1 AS ( SELECT v0.user_id AS \"v1__user_id\", \
             v0.full_name AS \"p2_v1_name\", v0.user_id AS \"p2_v1_user_id\" \
             FROM test_integration.users_test AS v0 )",
            "with_w2 AS ( SELECT w1.p2_v1_user_id AS \"v2\", \
             w1.v1__user_id AS \"v3__user_id\", w1.p2_v1_name AS \"p2_v3_name\" \
             FROM with_w1 AS w1 )",
            "SELECT w2.p2_v3_name AS \"name\", w2.v2 AS \"id\" FROM with_w2 AS w2",
        ],
    );
    // Not a CTE of its own cross joined: the body is part of this plan.
    assert!(!squash(&sql(q)).contains("with_call"), "{}", sql(q));
}

#[test]
fn a_correlated_call_groups_by_the_outer_row() {
    let q = "UNWIND [1, 2] AS x CALL { WITH x RETURN x, count(*) AS c } RETURN x, c";
    // `x` is the body's grouping key: one count per outer row, not one count
    // over both.
    has(
        q,
        &["with_w3 AS ( SELECT w2.v1 AS \"v2\", count(*) AS \"v3\" \
           FROM with_w2 AS w2 GROUP BY w2.v1 )"],
    );
}

#[test]
fn a_call_subquery_with_union_lowers_to_a_union_of_its_arms() {
    let q = "UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y UNION ALL WITH x RETURN x + 10 AS y } \
             RETURN y";
    has(
        q,
        &[
            "with_w7 AS ( SELECT w3.__cg_w3_c0 AS \"__cg_c0\", 0 AS \"__cg_arm\"",
            "UNION ALL",
            "with_call_union_8 AS ( SELECT w7.__cg_c0 AS \"y\"",
            "SELECT call_union_8.y AS \"y\" FROM with_call_union_8 AS call_union_8",
        ],
    );
    // The enclosing plan can aggregate a value: the arms' common type, not
    // a `Dynamic`.
    has(
        "UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y UNION ALL WITH x RETURN x + 10 AS y } \
         RETURN sum(y) AS s",
        &["sum(call_union_"],
    );
    assert!(!squash(&sql(q)).contains("'Dynamic'"), "{}", sql(q));
}

#[test]
fn a_call_subquery_with_union_returns_a_whole_node() {
    has(
        "MATCH (u:User) WITH u LIMIT 1 \
         CALL { WITH u RETURN u UNION ALL WITH u RETURN u } RETURN u.name AS name",
        &["AS \"u.name\"", "FROM with_call_union_"],
    );
}

#[test]
fn a_correlated_call_over_duplicate_rows_lowers_with_a_row_number() {
    // Two identical outer rows are two body evaluations: the row number
    // is materialised once and carried through the body's projections,
    // so its aggregate groups by it (four rows of count 1, not two of 2).
    let q = "UNWIND [1, 1] AS x CALL { WITH x UNWIND [1, 2] AS y \
             RETURN y, count(*) AS c } RETURN x, y, c";
    has(
        q,
        &[
            "row_number() OVER () AS \"v6\"",
            "GROUP BY w5.v9, w5.v7, w5.v8",
        ],
    );
    // A UNION arm's DISTINCT is per outer row the same way.
    has(
        "UNWIND [1, 1] AS x CALL { WITH x RETURN DISTINCT 5 AS c \
         UNION ALL WITH x RETURN 6 AS c } RETURN c",
        &["row_number() OVER ()"],
    );
    // And an ordinary DISTINCT body over several outer rows.
    has(
        "UNWIND [1, 2] AS x CALL { WITH x RETURN DISTINCT x AS y } RETURN x, y",
        &["row_number() OVER ()"],
    );
}

#[test]
fn a_call_subquery_with_union_refuses_what_it_cannot_lower() {
    not_lowered(
        "UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y UNION WITH x RETURN x AS y } RETURN y",
        "UNION (not ALL) over several outer rows",
    );
    // The arms keep their common type (the enclosing plan aggregates it), so
    // ClickHouse's `Bool` supertype would read the number as `true`.
    for q in [
        "UNWIND [1] AS x CALL { WITH x RETURN true AS v UNION ALL WITH x RETURN 5 AS v } RETURN v",
        "UNWIND [1] AS x CALL { WITH x RETURN 5 AS v UNION ALL WITH x RETURN true AS v } RETURN v",
    ] {
        not_lowered(q, "mixes a boolean and a number");
    }
    // Every pair of arms is checked, not only against the first (a NULL
    // first arm let `5` and `true` meet: `true` came back as 1), and inside
    // lists (`[5]` came back as `[true]`).
    for q in [
        "UNWIND [1, 2] AS x CALL { WITH x RETURN null AS v UNION ALL WITH x RETURN 5 AS v \
         UNION ALL WITH x RETURN true AS v } RETURN v",
        "UNWIND [1, 2] AS x CALL { WITH x RETURN 5 AS v UNION ALL WITH x RETURN null AS v \
         UNION ALL WITH x RETURN true AS v } RETURN v",
        "UNWIND [1, 2] AS x CALL { WITH x RETURN [true] AS v UNION ALL WITH x RETURN [5] AS v } \
         RETURN v",
        "UNWIND [1, 2] AS x CALL { WITH x RETURN [[5]] AS v UNION ALL WITH x RETURN [[true]] AS v } \
         RETURN v",
    ] {
        not_lowered(q, "mixes a boolean and a number");
    }
    // A map's values are `Dynamic`: it holds a boolean and a number apart.
    sql("UNWIND [1, 2] AS x CALL { WITH x RETURN {k: [true]} AS v \
         UNION ALL WITH x RETURN {k: [5]} AS v } RETURN v");
    // A boolean beside NULL lowers.
    sql(
        "UNWIND [1, 2] AS x CALL { WITH x RETURN true AS v UNION ALL WITH x RETURN null AS v } \
         RETURN v",
    );
}

#[test]
fn a_comprehension_reads_a_collected_maps_keys() {
    has(
        "WITH collect({letter: 'A', messageCount: 1}) AS results \
         RETURN [r IN results WHERE r.letter = 'A' | r.messageCount][0] AS m",
        &[
            "arrayFilter(v2 -> CAST(v2['letter'] AS Nullable(String)) = 'A', w1.v0)",
            "arrayMap(v1 -> CAST(v1['messageCount'] AS Nullable(Int64)),",
        ],
    );
}

/// The key read is typed as UNWIND's is (#1587), so the value is no
/// `Dynamic`: ClickHouse refuses one in an ORDER BY / GROUP BY key (Code 44).
#[test]
fn a_comprehension_types_a_maps_key() {
    has(
        "WITH [{k: 2}, {k: 1}] AS ms UNWIND [r IN ms | r.k] AS v RETURN v ORDER BY v",
        &["arrayMap(v1 -> CAST(v1['k'] AS Nullable(Int64)),"],
    );
    // Through a WITH alias of an unwound map key, and a `count()` alias.
    has(
        "UNWIND [{letter: 'A'}] AS p WITH p.letter AS l \
         WITH collect({letter: l}) AS ms RETURN [m IN ms | m.letter][0] AS x",
        &["arrayMap(v3 -> CAST(v3['letter'] AS Nullable(String)),"],
    );
    has(
        "WITH count(*) AS c WITH collect({c: c}) AS ms RETURN [m IN ms | m.c][0] AS x",
        &["arrayMap(v2 -> CAST(v2['c'] AS Nullable(Int64)),"],
    );
    // A map a WITH carried keeps its typed keys: the variable is followed
    // to the UNWIND that typed them (#1612 review finding 3).
    has(
        "UNWIND [{letter: 'A'}, {letter: 'B'}] AS p WITH p WHERE p.letter = 'A' \
         WITH collect({letter: p.letter}) AS ms RETURN [m IN ms | m.letter] AS ks",
        &["arrayMap(v3 -> CAST(v3['letter'] AS Nullable(String)),"],
    );
}

/// A key the list does not type reads as main read it (`v['k']`), not
/// refused: only an ORDER BY / GROUP BY / DISTINCT key needs the type
/// (#1612 review finding 2).
#[test]
fn a_comprehension_falls_back_to_an_untyped_maps_key() {
    has(
        "UNWIND [1,2] AS x WITH collect({k: x}) AS ms \
         RETURN [r IN ms | r.k] AS ks",
        &["arrayMap(v2 -> v2['k'],"],
    );
    has(
        "MATCH (u:User) WITH collect({n: toUpper(u.name)}) AS ms \
         RETURN [r IN ms | r.n][0] AS k",
        &["arrayElementOrNull(arrayMap(v2 -> v2['n'],"],
    );
    // One key of no type leaves the other keys typed.
    has(
        "WITH [{a: 1, d: date('2024-01-01')}] AS ms RETURN [r IN ms | r.a] AS ks",
        &["arrayMap(v1 -> CAST(v1['a'] AS Nullable(Int64)),"],
    );
    // An untyped read reaching an order / group / distinct key is keyed by
    // value (#1588), not left a `Dynamic` (Code 44).
    has(
        "WITH [{k: 2}, {k: 'a'}, {k: 2}] AS ms UNWIND [r IN ms | r.k] AS v \
         RETURN v ORDER BY v",
        &["arrayMap(v1 -> v1['k'],", "ORDER BY tuple(multiIf("],
    );
    has(
        "WITH [{k: 2}, {k: 'a'}, {k: 2}] AS ms UNWIND [r IN ms | r.k] AS v \
         RETURN DISTINCT v",
        &["arrayMap(v1 -> v1['k'],", "LIMIT 1 BY multiIf("],
    );
}

/// A `CALL { }` body's UNION column is any arm's value, so its key is not
/// typed as the first arm's (#1612 review finding 1: `[1, 2]` for
/// `[1, 2.5]`). Arms of no one type refuse the UNWIND read, as main does.
#[test]
fn a_comprehension_does_not_type_a_call_unions_key() {
    has(
        "WITH 1 AS z CALL { WITH z RETURN 1 AS x UNION ALL WITH z RETURN 2.5 AS x } \
         WITH collect({k: x}) AS ms RETURN [r IN ms | r.k] AS ks",
        &["arrayMap(v6 -> v6['k'],"],
    );
    not_lowered(
        "WITH 1 AS z CALL { WITH z RETURN 1 AS x UNION ALL WITH z RETURN 'a' AS x } \
         WITH collect({k: x}) AS ms UNWIND ms AS m RETURN m.k AS k",
        "a property of a map",
    );
}

/// A collected map of node properties: typed once the columns' types are
/// known (unit tests supply them via `column_types`; a live schema discovers
/// them), so neither the filter nor the key read is a `Dynamic` (#1587).
#[test]
fn a_comprehension_types_a_collected_node_properties_key() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: t
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name, country: country }
      column_types: { user_id: UInt64, full_name: String, country: String }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let got = squash(&lowered(
        "MATCH (u:User) WITH collect({n: u.name, c: u.country}) AS ms \
         UNWIND [r IN ms WHERE r.c = 'USA' | r.n] AS n RETURN n ORDER BY n",
        &schema,
        &LowerOptions::default(),
    ));
    for part in [
        "arrayFilter(v3 -> CAST(v3['c'] AS Nullable(String)) = 'USA', w1.v1)",
        "arrayMap(v2 -> CAST(v2['n'] AS Nullable(String)),",
    ] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
}

/// #1606: a whole-number float in the [2^63, 2^64) band prints as an
/// integer token ClickHouse types UInt64, so unary-minus lowering
/// (`0 - <literal>`) wraps modulo 2^64. The band spells in scientific
/// form (a Float64 token); outside the band the spelling is unchanged.
#[test]
fn negated_float_literal_in_wrapped_band_1606() {
    let got = squash(&sql("RETURN -1e19"));
    assert!(got.contains("0 - 1e19"), "missing `0 - 1e19` in\n{got}");
    assert!(
        !got.contains("10000000000000000000"),
        "wrapped integer token in\n{got}"
    );
    // Outside the band the bare-literal spelling is unchanged, but a
    // negation is a `Subtraction` operand, so #1625 spells those in
    // float form (scientific) like every arithmetic float operand.
    assert!(squash(&sql("RETURN -1e18")).contains("0 - 1e18"));
    assert!(squash(&sql("RETURN -1e25")).contains("0 - 1e25"));
    assert!(squash(&sql("RETURN -2.0")).contains("0 - 2e0"));
    // A float literal never takes the integer-division arm.
    let div = squash(&sql("RETURN -7.0 / 2"));
    assert!(
        !div.contains("intDiv"),
        "float division became intDiv in\n{div}"
    );
}

/// #1607: a key read off a list element of maps is typed where the list
/// says the key's type, so it is no `Dynamic` join key (which ClickHouse
/// refuses on 26.7 and joins to no rows on 25.8).
#[test]
fn subscript_map_key_reads_cast_typed_1607() {
    for (q, cast) in [
        (
            "WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id = ms[0].id RETURN u.name",
            "['id'] AS Nullable(Int64)",
        ),
        (
            "WITH [{id: 2}] AS ms MATCH (u:User {user_id: ms[0].id}) RETURN u.name",
            "['id'] AS Nullable(Int64)",
        ),
        (
            "WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id IN [ms[0].id] RETURN u.name",
            "['id'] AS Nullable(Int64)",
        ),
        (
            "WITH collect({k: 2}) AS ks MATCH (u:User) WHERE u.user_id = ks[0].k RETURN u.name",
            "['k'] AS Nullable(Int64)",
        ),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("CAST(arrayElementOrNull("), "{q}\n{got}");
        assert!(got.contains(cast), "{q}\nmissing `{cast}` in\n{got}");
        assert!(
            !got.contains("= arrayElementOrNull(w1.v0, 1)['id']")
                && !got.contains("= arrayElementOrNull(w1.v0, 1)['k']"),
            "{q}\nbare Dynamic read in filter position\n{got}"
        );
    }
}

/// #1607 (review settlement): where the list does not prove the key's type
/// the read keeps today's plain read, in projection, order, group and filter
/// positions alike; only a filter equality/`IN` that would become a join on
/// the `Dynamic` key is guarded null-safe, so it answers instead of joining
/// to no rows on ClickHouse 25.8.
#[test]
fn unproved_subscript_map_key_reads_fall_back_1607() {
    // Unproved shapes lower with the plain read (no CAST): mixed key types,
    // a parameter list, an unwound value, a computed collected value, and a
    // list-valued key.
    for (q, read) in [
        (
            "WITH [{id: 1}, {id: 'a'}] AS ms RETURN ms[0].id AS a, ms[1].id AS b",
            "['id']",
        ),
        ("WITH $ms AS ms RETURN ms[0].id AS a", "['id']"),
        (
            "UNWIND [1, 2] AS x WITH collect({k: x}) AS ms RETURN ms[0].k AS k",
            "['k']",
        ),
        (
            "MATCH (u:User) WITH collect({n: toUpper(u.name)}) AS ms RETURN ms[0].n AS n",
            "['n']",
        ),
        ("WITH [{d: [1, 2]}] AS ms RETURN ms[0].d AS d", "['d']"),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("arrayElementOrNull("), "{q}\n{got}");
        assert!(got.contains(read), "{q}\nmissing `{read}` in\n{got}");
        assert!(
            !got.contains(" AS Nullable("),
            "{q}\ntyped cast on unproved read\n{got}"
        );
    }
    // Proved through a comprehension filter: still the typed cast.
    let got = squash(&sql(
        "WITH [{a: 1}, {a: 2}] AS ms RETURN [m IN ms WHERE m.a > 1 | m][0].a AS a",
    ));
    assert!(
        got.contains("['a'] AS Nullable(Int64)"),
        "filtered-list key read not cast\n{got}"
    );
    // The join-key position: guarded null-safe, so the equality stays a
    // filter (right rows on 25.8 and 26.7 alike).
    let got = squash(&sql("UNWIND [1, 2] AS x WITH collect({k: x}) AS ms \
         MATCH (u:User) WHERE u.user_id = ms[1].k RETURN u.name"));
    assert!(
        got.contains("ifNull("),
        "unproved join key not guarded\n{got}"
    );
    assert!(got.contains("false)"), "guard not false-on-NULL\n{got}");
    // The same read as a pattern property: the same guard.
    let got = squash(&sql(
        "WITH [{id: 1}, {id: 'a'}] AS ms MATCH (u:User {user_id: ms[0].id}) RETURN u.name",
    ));
    assert!(
        got.contains("ifNull("),
        "pattern-map join key not guarded\n{got}"
    );
    // A projection equality over the same read keeps today's NULL semantics:
    // no guard.
    let got = squash(&sql(
        "WITH [{id: 1}, {id: 'a'}] AS ms RETURN ms[0].id = 1 AS e",
    ));
    assert!(
        !got.contains("ifNull("),
        "projection equality guarded\n{got}"
    );
    // A proved read in filter position needs no guard.
    let got = squash(&sql(
        "WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id = ms[0].id RETURN u.name",
    ));
    assert!(!got.contains("ifNull("), "proved read guarded\n{got}");
}

/// #1640 review: an index into a list of lists of nodes keeps their kind,
/// so what it gives is returned as nodes (it was the columns' values), NULL
/// out of range; a list of nodes that can be NULL is no element of a list
/// (it would be read back as `[]`).
#[test]
fn an_indexed_list_of_node_lists_is_nodes_1378() {
    for q in [
        "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN [[a, b], [b]][0] AS l",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH [[a, b], [b]] AS n RETURN n[0] AS l",
        "MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a.age AS i, collect([a, b]) AS n \
         RETURN i, n[0] AS l",
        "MATCH p = (a:User)-[:FOLLOWS]->(b:User) RETURN [nodes(p)][0] AS l",
    ] {
        let got = squash(&sql(q));
        assert!(
            got.contains("arrayMap(__cg_e -> "),
            "{q}: not nodes in\n{got}"
        );
        assert!(
            got.contains("CASE WHEN"),
            "{q}: NULL out of range in\n{got}"
        );
    }
    // `IN` of a list that is NULL is NULL, not false; `IS NULL` a boolean.
    has(
        "MATCH (a:User) WITH a, CASE WHEN a.age > 2 THEN [a] END AS l WHERE NOT a IN l \
         RETURN a.name AS n",
        &["CAST(CASE WHEN CASE WHEN v0.age > 2 THEN false ELSE true END THEN NULL WHEN"],
    );
    has(
        "MATCH (a:User) RETURN [a, a][0..a.age] IS NULL AS l",
        &["CAST(v0.age IS NULL AS Nullable(Bool))"],
    );
    // Of a path nothing matches: the empty list, not NULL.
    has(
        "MATCH p = (a:User)-[:FOLLOWS]->(x:Post) RETURN collect(nodes(p)) AS l",
        &["THEN [] ELSE [] END AS \"l\""],
    );
    let nullable = "CASE WHEN a.age > 2 THEN [a] END";
    for list in [
        format!("[[a], {nullable}]"),
        "[[a], [a][null..1]]".to_string(),
        "[[a], [[a]][a.age]]".to_string(),
        format!("[x IN [1, 2] | {nullable}]"),
        "[x IN [[a], [a, a]] | x[null..]]".to_string(),
        "[(a)-[:FOLLOWS]->(b:User) | CASE WHEN b.age > 3 THEN [b] END]".to_string(),
    ] {
        not_lowered(
            &format!("MATCH (a:User) RETURN {list} AS l"),
            "a list of nodes or relationships that may be NULL in a list",
        );
    }
    not_lowered(
        &format!("MATCH (a:User) WITH a, {nullable} AS c RETURN [[a], c] AS l"),
        "a list of nodes or relationships that may be NULL in a list",
    );
}

// ---- #1068 remainder: duration ISO values ----

#[test]
fn duration_literal_renders_iso8601_1068() {
    has(
        "RETURN duration({days: 2, hours: 3}) AS d",
        &["'P2DT3H' AS \"d\""],
    );
    has(
        "RETURN duration({months: 3, days: 5, hours: 2}) AS d",
        &["'P3M5DT2H'"],
    );
    has("RETURN duration({weeks: 2}) AS d", &["'P14D'"]);
    has("RETURN duration({}) AS d", &["'PT0S'"]);
    has(
        "RETURN duration({seconds: 1, milliseconds: 500}) AS d",
        &["'PT1.5S'"],
    );
    has(
        "RETURN duration({years: 1, months: 2, days: 3, hours: 4, minutes: 5, seconds: 6}) AS d",
        &["'P1Y2M3DT4H5M6S'"],
    );
}

/// Point-5 decision (#1068 review Minor): the all-literal fold NORMALIZES
/// overflow (seconds>=60, minutes>=60, hours>=24 roll upward), so literal
/// durations that denote the same span fold to the same string and equality
/// is exact.
#[test]
fn duration_literal_overflow_normalizes_1068() {
    has("RETURN duration({minutes: 60}) AS d", &["'PT1H'"]);
    has("RETURN duration({hours: 1}) AS d", &["'PT1H'"]);
    has("RETURN duration({seconds: 90}) AS d", &["'PT1M30S'"]);
    has("RETURN duration({hours: 26}) AS d", &["'P1DT2H'"]);
    // Both fold to the same literal, so the equality constant-folds to true.
    has(
        "RETURN duration({minutes: 60}) = duration({hours: 1}) AS e",
        &["CAST(true AS Nullable(Bool))"],
    );
}

/// Point-5 decision, expression side (#1068): the `duration_iso8601` builder
/// does NOT normalize expression components (`duration({minutes: x})` at
/// x=60 spells `PT60M`, not `PT1H`). Pinned residual for the bare ISO
/// spelling; equality compares group totals instead (round 2, see
/// `duration_equality_compares_group_totals_1068`).
#[test]
fn duration_expression_components_are_not_normalized_1068() {
    let got = squash(&sql(
        "MATCH (a:User) RETURN duration({minutes: a.user_id}) AS d",
    ));
    assert!(got.contains("concat('P'"), "missing builder in\n{got}");
    assert!(got.contains("'M'"), "missing minutes part in\n{got}");
    assert!(
        !got.contains("intDiv") && !got.contains(" % "),
        "expression components unexpectedly normalized in\n{got}"
    );
}

#[test]
fn duration_expression_components_iso8601_1068() {
    // Expression components spell the dialect `concat` builder (#1068).
    has(
        "MATCH (a:User) RETURN duration({days: a.user_id, hours: 3}) AS d",
        &["concat('P'", "'D'", "'T'"],
    );
    // A literal sub-second component folds into the seconds fragment.
    has(
        "MATCH (a:User) RETURN duration({seconds: a.user_id, milliseconds: 500}) AS d",
        &["+ 0.5"],
    );
    has(
        "MATCH (a:User) RETURN duration({hours: a.user_id, milliseconds: 500}) AS d",
        &["toString(0.5)"],
    );
    // A non-literal sub-second component is loud (named cut).
    not_lowered(
        "MATCH (a:User) RETURN duration({seconds: a.user_id, nanoseconds: a.user_id}) AS d",
        "non-literal sub-second",
    );
    // duration() of a carried map stays refused.
    not_lowered(
        "WITH {days: 5} AS m RETURN duration(m) AS d",
        "duration() of a map",
    );
}

#[test]
fn datetime_plus_duration_stays_interval_1068() {
    // Arithmetic keeps the interval spelling (byte-identical goldens).
    let got = squash(&sql(
        "RETURN datetime('2024-03-15T10:30:00') + duration({days: 1}) AS d",
    ));
    assert!(
        got.contains("toIntervalDay(1)"),
        "missing interval in\n{got}"
    );
    assert!(!got.contains("'P1D'"), "duration spelled ISO in\n{got}");
    has(
        "RETURN datetime('2024-03-15T10:30:00') - duration({days: 1}) AS d",
        &["toIntervalDay(1)"],
    );
}

#[test]
fn duration_component_access_folds_1068() {
    has(
        "RETURN duration({days: 2, hours: 3}).days AS d",
        &["2 AS \"d\""],
    );
    has(
        "RETURN duration({days: 2, hours: 3}).hours AS d",
        &["3 AS \"d\""],
    );
    // A missing component folds to 0.
    has("RETURN duration({days: 2}).minutes AS d", &["0 AS \"d\""]);
    // Sub-second components combine into nanoseconds.
    has(
        "RETURN duration({milliseconds: 500}).nanoseconds AS d",
        &["500000000 AS \"d\""],
    );
    // Component access on a carried variable stays loud (named residual).
    not_lowered(
        "WITH duration({days: 2}) AS d RETURN d.days AS x",
        "a property of a value",
    );
    // F3 (#1068 round 1): weeks fold into days (the bare value spells `P14D`
    // and the interval is 14 days, so `.days` must agree); expression-aware.
    has("RETURN duration({weeks: 2}).days AS d", &["14 AS \"d\""]);
    has(
        "RETURN duration({weeks: 2, days: 1}).days AS d",
        &["15 AS \"d\""],
    );
    has(
        "MATCH (a:User) RETURN duration({weeks: a.user_id}).days AS d",
        &["(v0.user_id * 7)"],
    );
    // Round 2 (#1068 review): components convert within their group by
    // totals — months_total = years*12+months, days_total = weeks*7+days,
    // nanos_total over hours..nanoseconds; an accessor is the total
    // truncated toward zero by its unit (`.months`/`.days`/`.nanoseconds`
    // are the totals themselves). Neo4j examples from the review:
    has("RETURN duration({minutes: 90}).hours AS d", &["1 AS \"d\""]);
    has(
        "RETURN duration({hours: 2}).minutes AS d",
        &["120 AS \"d\""],
    );
    has("RETURN duration({years: 2}).months AS d", &["24 AS \"d\""]);
    has("RETURN duration({months: 14}).years AS d", &["1 AS \"d\""]);
    has(
        "RETURN duration({hours: 1}).seconds AS d",
        &["3600 AS \"d\""],
    );
    has(
        "RETURN duration({seconds: 1, milliseconds: 500}).nanoseconds AS d",
        &["1500000000 AS \"d\""],
    );
    has(
        "RETURN duration({seconds: 1, milliseconds: 500}).milliseconds AS d",
        &["1500 AS \"d\""],
    );
    has("RETURN duration({weeks: 2}).weeks AS d", &["2 AS \"d\""]);
    has(
        "RETURN duration({minutes: 60}).minutes AS d",
        &["60 AS \"d\""],
    );
}

/// Round 2 (#1068 review): a duration not written in place stays an
/// interval inside the query — carried by WITH / UNWIND / a list index /
/// CASE / coalesce, it still adds to a date (never ISO text mid-query).
#[test]
fn duration_carried_arithmetic_stays_interval_1068() {
    for (q, interval) in [
        (
            "WITH duration({days: 2}) AS x RETURN date('2024-01-01') + x AS d",
            "toIntervalDay(2)",
        ),
        (
            "UNWIND [duration({days: 1})] AS x RETURN date('2024-01-01') + x AS d",
            "toIntervalDay(1)",
        ),
        (
            "WITH [duration({days: 1})] AS l RETURN date('2024-01-01') + l[0] AS d",
            "toIntervalDay(1)",
        ),
        (
            "RETURN date('2024-01-01') + CASE WHEN true THEN duration({days: 1}) \
             ELSE duration({days: 2}) END AS d",
            "toIntervalDay(1)",
        ),
        (
            "RETURN date('2024-01-01') + coalesce(null, duration({days: 1})) AS d",
            "toIntervalDay(1)",
        ),
    ] {
        let got = squash(&sql(q));
        assert!(
            got.contains(interval),
            "{q}\nmissing `{interval}` in\n{got}"
        );
        assert!(
            !got.contains("'P1D'") && !got.contains("'P2D'"),
            "{q}\nduration spelled ISO mid-query in\n{got}"
        );
    }
}

/// Round 2 (#1068 review): ISO text only at output boundaries — a bare
/// syntactic `duration({...})` RETURN item (also inside CASE / coalesce /
/// a list) and `toString(duration({...}))`. A carried duration at those
/// boundaries is refused loudly, never returned as an interval number.
#[test]
fn duration_iso_only_at_output_boundaries_1068() {
    has(
        "RETURN toString(duration({days: 2, hours: 3})) AS s",
        &["'P2DT3H'"],
    );
    has(
        "RETURN CASE WHEN true THEN duration({days: 1}) ELSE duration({days: 2}) END AS d",
        &["'P1D'", "'P2D'"],
    );
    has(
        "RETURN coalesce(null, duration({days: 1})) AS d",
        &["'P1D'"],
    );
    has("RETURN [duration({days: 1})] AS l", &["'P1D'"]);
    not_lowered(
        "WITH duration({days: 2}) AS x RETURN x AS d",
        "duration returned other than",
    );
    not_lowered(
        "UNWIND [duration({days: 1})] AS x RETURN x AS d",
        "duration returned other than",
    );
    not_lowered(
        "WITH duration({days: 2}) AS x RETURN toString(x) AS s",
        "toString() of a duration other than",
    );
}

/// Round 2 (#1068 review): duration equality compares the normalized
/// group totals (months / days / nanoseconds), so `{years: 1}` equals
/// `{months: 12}`.
#[test]
fn duration_equality_compares_group_totals_1068() {
    has(
        "RETURN duration({years: 1}) = duration({months: 12}) AS e",
        &["true"],
    );
    has(
        "RETURN duration({years: 1}) <> duration({months: 12}) AS e",
        &["false"],
    );
    has(
        "RETURN duration({minutes: 60}) = duration({hours: 1}) AS e",
        &["true"],
    );
    // `IN` of syntactic durations rides the engine's interval equality
    // (CH normalizes year = 12 months; verified live on 25.8 and 26.7).
    has(
        "RETURN duration({years: 1}) IN [duration({months: 12})] AS e",
        &["toIntervalYear(1)", "toIntervalMonth(12)"],
    );
    // Expression components compare by totals too (years fold to months).
    has(
        "MATCH (a:User) RETURN duration({years: a.user_id}) = duration({months: a.user_id * 12}) AS e",
        &["* 12"],
    );
    // One syntactic side against a carried duration: loud, not a guess.
    not_lowered(
        "WITH duration({months: 12}) AS x RETURN duration({years: 1}) = x AS e",
        "equality of a duration",
    );
}

#[test]
fn duration_plus_duration_refused_1068() {
    // Bare at RETURN, the output boundary refuses first (round 2);
    // nested in temporal arithmetic, the operator refuses.
    not_lowered(
        "RETURN duration({days: 1}) + duration({days: 2}) AS d",
        "duration returned other than",
    );
    not_lowered(
        "RETURN date('2024-01-01') + (duration({days: 1}) + duration({days: 2})) AS d",
        "adding or subtracting two durations",
    );
    not_lowered(
        "RETURN date('2024-01-01') + (duration({days: 1}) - duration({days: 2})) AS d",
        "adding or subtracting two durations",
    );
    // Ordering comparisons over durations are loud (ISO strings do not
    // order like durations).
    not_lowered(
        "RETURN duration({days: 1}) < duration({days: 2}) AS e",
        "ordering comparison over durations",
    );
    // Equality compares the normalized ISO strings (folds to true here).
    has(
        "RETURN duration({days: 1}) = duration({days: 1}) AS e",
        &["CAST(true AS Nullable(Bool))"],
    );
}

/// F1 (#1068 round 1): `*`/`/`/unary-minus of one syntactic `duration()`
/// keep the interval form (main's spelling composed), so
/// `datetime + duration * 2` stays interval arithmetic; two durations are
/// loud.
#[test]
fn duration_product_and_negation_stay_interval_1068() {
    let got = squash(&sql(
        "RETURN datetime('2024-03-15T10:30:00') + duration({days: 1}) * 2 AS d",
    ));
    assert!(
        got.contains("toIntervalDay(1)"),
        "missing interval in\n{got}"
    );
    assert!(!got.contains("'P1D'"), "duration spelled ISO in\n{got}");
    has("RETURN duration({days: 1}) * 2 AS d", &["toIntervalDay(1)"]);
    has("RETURN duration({days: 2}) / 2 AS d", &["toIntervalDay(2)"]);
    has("RETURN 2 * duration({days: 1}) AS d", &["toIntervalDay(1)"]);
    // Unary minus is `0 - duration` at the parser: interval form as well.
    let got = squash(&sql("RETURN -duration({days: 1}) AS d"));
    assert!(
        got.contains("toIntervalDay(1)"),
        "missing interval in\n{got}"
    );
    assert!(!got.contains("'P1D'"), "duration spelled ISO in\n{got}");
    not_lowered(
        "RETURN duration({days: 1}) * duration({days: 2}) AS d",
        "multiplying or dividing two durations",
    );
    not_lowered(
        "RETURN duration({days: 1}) / duration({days: 2}) AS d",
        "multiplying or dividing two durations",
    );
}

/// #1419: an element read off a list `UNWIND` spreads as `Dynamic` is no plain
/// join key (25.8 joins on it and matches nothing): the equality is guarded.
#[test]
fn an_element_of_a_spread_dynamic_list_is_a_guarded_join_key_1419() {
    for q in [
        "UNWIND [[1, 2], [3], null] AS l MATCH (u:User) WHERE u.user_id = l[0] RETURN u.name",
        "UNWIND [[1, 2], [3], null] AS l MATCH (u:User {user_id: l[0]}) RETURN u.name",
        "UNWIND [[1, 2], [3], null] AS l WITH l AS m MATCH (u:User) WHERE u.user_id = m[0] RETURN u.name",
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("ifNull("), "{q}: {got}");
    }
    let q = "UNWIND [[1, 2], [3]] AS l MATCH (u:User) WHERE u.user_id = l[0] RETURN u.name";
    let got = squash(&sql(q));
    assert!(!got.contains("ifNull("), "{q}: {got}");
}

/// #1585 slice 1: `apoc.path.subgraphNodes` on ClickHouse is the bounded
/// variable-length walk from the start scan (undirected `FOLLOWS`, levels
/// 1..=2), seeded at each row's start node.
#[test]
fn subgraph_nodes_lowers_to_a_bounded_walk() {
    let got = squash(&sql("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: 2}) \
         YIELD node RETURN count(DISTINCT node) AS c"));
    for part in ["vlp_v1", "hop_count", "user_follows_test"] {
        assert!(got.contains(part), "missing `{part}` in\n{got}");
    }
    // #1585 review: `minLevel: 1` excludes the start node (v0) from the
    // walk's endpoint (v2), so a cycle back to it yields no row for it.
    assert!(
        got.contains("v2.user_id <> v0.user_id"),
        "minLevel 1 start exclusion in\n{got}"
    );
}

/// #1585 slice 1: the same walk on Databricks, in native Spark spellings
/// through the existing walk machinery (no new dialect branch).
#[test]
fn databricks_subgraph_nodes_walk_spellings() {
    let got = squash(
        &databricks_sql(
            "MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
             {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: 2}) \
             YIELD node RETURN count(DISTINCT node) AS c",
            &social(),
        )
        .unwrap(),
    );
    assert!(
        got.contains("vlp_v1_path"),
        "missing the walk CTE in\n{got}"
    );
    // #1658: the bounded walk is a flat UNION ALL of hops 1..=2, not recursion.
    assert!(got.contains("1 as hop_count"), "hop 1 arm in\n{got}");
    assert!(got.contains("2 as hop_count"), "the bounded step in\n{got}");
    assert!(
        !got.contains("3 as hop_count"),
        "no hop past maxLevel in\n{got}"
    );
    assert!(
        got.contains("CAST(array() AS ARRAY<STRING>)"),
        "Spark empty-list spelling in\n{got}"
    );
    assert!(
        got.contains("NOT (rel.follow_id = rel_2.follow_id)"),
        "flat-walk trail check in\n{got}"
    );
    assert!(
        !got.contains("UInt64"),
        "ClickHouse spelling leaked in\n{got}"
    );
    assert!(
        got.contains("v2.user_id <> v0.user_id"),
        "minLevel 1 start exclusion in\n{got}"
    );
}

/// #1585 slice 2: a host segment generates no SQL — a whole-plan
/// lowering refuses it by name (the segmented executor runs it).
#[test]
fn a_host_segment_is_not_lowered_to_sql() {
    not_lowered(
        "MATCH (a:User) CALL gds.graph.drop('g', false) YIELD graphName RETURN graphName",
        "gds.graph.drop (host segment",
    );
}

/// #1585 slice 1: `apoc.create.uuidBase64()` is a string literal in the
/// SQL (drawn once per binding), never a function call the dialect must
/// resolve.
#[test]
fn uuid_base64_lowers_to_a_literal() {
    let got = squash(&sql("RETURN apoc.create.uuidBase64() AS id"));
    assert!(!got.contains("uuidBase64"), "{got}");
    assert!(got.contains("AS \"id\""), "{got}");
}

/// #1605: a `User` schema whose `user_id` is declared an integer when
/// `typed`, undeclared otherwise.
fn user_schema_1605(typed: bool) -> GraphSchema {
    let types = match typed {
        true => "      property_types: { user_id: integer }\n",
        false => "",
    };
    GraphSchemaConfig::from_yaml_str(&format!(
        r#"
name: operand_class_1605
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: {{ user_id: user_id, name: full_name }}
{types}  edges: []
"#
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// #1605: `int / int` of non-constant operands truncates (`intDiv`), as
/// the constants already do.
#[test]
fn unwound_int_division_is_intdiv_1605() {
    for q in [
        "UNWIND [3] AS x RETURN x / 2 AS d",
        "UNWIND range(1, 4) AS x RETURN x / 2 AS d",
        "UNWIND [-7] AS x RETURN x / 2 AS d",
        "WITH [3, 4] AS l RETURN l[0] / 2 AS d",
        "RETURN size([1, 2, 3]) / 2 AS d",
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("intDiv("), "{q}: no intDiv in\n{got}");
        assert!(!got.contains("/ 2"), "{q}: plain division in\n{got}");
    }
    let schema = user_schema_1605(true);
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) RETURN u.user_id / 2 AS d",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("intDiv("),
        "declared property: no intDiv in\n{got}"
    );
    assert!(
        !got.contains("/ 2"),
        "declared property: plain division in\n{got}"
    );
}

/// #1605: a float operand keeps float division.
#[test]
fn float_division_stays_float_1605() {
    for q in [
        "UNWIND [1.5] AS x RETURN x / 2 AS d",
        "UNWIND [1.5] AS x RETURN x / 2.0 AS d",
        "UNWIND [3] AS x RETURN x / 2.0 AS d",
    ] {
        let got = squash(&sql(q));
        assert!(got.contains("/ 2"), "{q}: no plain division in\n{got}");
        assert!(!got.contains("intDiv("), "{q}: intDiv in\n{got}");
    }
}

/// #1605 (maintainer rework, VALUE_TYPES.md §1): division whose operand
/// types are not known (or not numeric) keeps today's plain `/` exactly:
/// no `intDiv`, no refusal.
#[test]
fn unproved_division_stays_plain_1605() {
    let schema = user_schema_1605(false);
    for (q, s) in [
        ("MATCH (u:User) RETURN u.user_id / 2 AS d", &schema),
        ("RETURN 'a' / 2 AS d", &social()),
    ] {
        let got = squash(
            &translate_bound_plan(q, s, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        );
        assert!(got.contains("/ 2"), "{q}: no plain division in\n{got}");
        assert!(!got.contains("intDiv("), "{q}: intDiv in\n{got}");
    }
}

/// #1605: proved-disjoint classes are never equal (`=` false, `<>` true,
/// ordering NULL), whatever ClickHouse would coerce.
#[test]
fn cross_type_equality_is_false_1605() {
    for (q, value) in [
        ("UNWIND [1] AS x RETURN x = '1' AS e", "false"),
        ("UNWIND [1] AS x RETURN x <> '1' AS e", "true"),
        ("UNWIND [1.5] AS x RETURN x = '1.5' AS e", "false"),
        ("UNWIND [1.5] AS x RETURN x = true AS e", "false"),
        ("UNWIND [0] AS x RETURN x = false AS e", "false"),
        ("UNWIND ['1'] AS s RETURN s = 1 AS e", "false"),
        ("UNWIND [1] AS x RETURN x IN ['1'] AS e", "false"),
    ] {
        let got = squash(&sql(q));
        let want = format!("ELSE {value} END");
        assert!(got.contains(&want), "{q}: missing `{want}` in\n{got}");
        assert!(got.contains("IS NULL"), "{q}: no IS NULL guard in\n{got}");
        assert!(
            !got.contains("= '1'"),
            "{q}: plain cross-type equality in\n{got}"
        );
    }
    let got = squash(&sql("UNWIND [1] AS x RETURN x < 'a' AS e"));
    assert!(
        got.contains("NULL AS \"e\""),
        "ordering: no NULL arm in\n{got}"
    );
    assert!(
        !got.contains("< 'a'"),
        "ordering: plain comparison in\n{got}"
    );
}

/// #1605: a declared-integer property against a string never matches.
#[test]
fn declared_int_property_eq_string_1605() {
    let schema = user_schema_1605(true);
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) WHERE u.user_id = '1' RETURN u.name AS n",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("ELSE false END"),
        "no-rows arm missing in\n{got}"
    );
    assert!(!got.contains("user_id = '1'"), "plain comparison in\n{got}");
}

/// #1605: two operands of unknown (undeclared) type compare plainly --
/// no CASE, no refusal (today's SQL, VALUE_TYPES.md §1).
#[test]
fn both_unknown_equality_stays_plain_1605() {
    let schema = user_schema_1605(false);
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) RETURN u.user_id = u.name AS e",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("v0.user_id = v0.full_name"),
        "unproved comparison not plain in\n{got}"
    );
    assert!(!got.contains("ELSE false"), "unproved CASE in\n{got}");
}

/// #1605: a parameter's type is the caller's; comparing with one stays
/// plain even on a declared column.
#[test]
fn parameter_equality_stays_plain_1605() {
    let schema = user_schema_1605(true);
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) WHERE u.user_id = $id RETURN u.name AS n",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("= $id"),
        "no plain parameter comparison in\n{got}"
    );
    assert!(!got.contains("ELSE false"), "parameter CASE in\n{got}");
}

/// Fix round 1 (F1): a label that maps a property without declaring or
/// discovering its type leaves an unlabeled property unknown, however
/// another label declares it: today's plain SQL on its rows (no intDiv,
/// no false CASE), the declared label alone still typed.
#[test]
fn mapped_untyped_label_leaves_property_unknown_1605() {
    let schema = GraphSchemaConfig::from_yaml_str(
        r#"
name: mapped_untyped_1605
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: id
      property_mappings: { id: id, code: code }
      property_types: { code: integer }
    - label: Post
      database: db
      table: posts
      node_id: id
      property_mappings: { id: id, code: code }
  edges: []
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    for q in [
        "MATCH (n) RETURN n.code / 2 AS d",
        "MATCH (n) WHERE n.code = 'x' RETURN n.id AS i",
    ] {
        let got = squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        );
        assert!(
            !got.contains("intDiv(") && !got.contains("ELSE false"),
            "{q}: typed arm on an unproved property in\n{got}"
        );
    }
    let got = squash(
        &translate_bound_plan(
            "MATCH (n) WHERE n.code = 'x' RETURN n.id AS i",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("= 'x'"),
        "unproved comparison not plain in\n{got}"
    );
    // The declared label alone still classes the property.
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) RETURN u.code / 2 AS d",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("intDiv("),
        "declared label: no intDiv in\n{got}"
    );
}

/// Fix round 1 (F2), maintainer rework: an unproved value against a list
/// of proved element class keeps today's plain `IN` -- no CASE, no refusal.
#[test]
fn undeclared_in_proved_list_stays_plain_1605() {
    let schema = user_schema_1605(false);
    // RETURN: today's three-valued `IN` spelling (`has(...)`).
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) RETURN u.user_id IN range(1, 3) AS e",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("has(range(1,"),
        "typed arm on an unproved value in\n{got}"
    );
    // WHERE: the plain dialect `IN`.
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) WHERE u.user_id IN range(1, 3) RETURN u.name AS n",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("IN range(1,"),
        "typed arm on an unproved value in\n{got}"
    );
}

/// Fix round 1 (F3): a variable unwound from a parameter (or a subscript
/// of one) stays plain against a proved partner, as a parameter does.
#[test]
fn unwound_parameter_equality_stays_plain_1605() {
    let schema = user_schema_1605(true);
    for q in [
        "UNWIND $p AS x RETURN x = 1 AS e",
        "WITH $p AS l RETURN l[0] = 1 AS e",
    ] {
        let got = squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        );
        assert!(
            got.contains("= 1"),
            "{q}: no plain parameter comparison in\n{got}"
        );
        assert!(!got.contains("ELSE false"), "{q}: parameter CASE in\n{got}");
    }
}

/// #1605: a literal NULL operand is exempt from the typed arms and keeps
/// the plain always-NULL comparison.
#[test]
fn null_literal_comparison_stays_null_1605() {
    let got = squash(&sql("UNWIND [1] AS x RETURN x = NULL AS e"));
    assert!(
        got.contains("CAST(null AS Nullable(Bool))"),
        "always-NULL arm changed in\n{got}"
    );
    assert!(!got.contains("ELSE false"), "NULL CASE in\n{got}");
}

/// #1605 review round 2: a `User` schema declaring NO types, with the
/// column types a server discovers at load (`is_active UInt8`,
/// `registration_date Date`, `last_seen DateTime`).
fn discovered_user_schema_1605() -> GraphSchema {
    let config = GraphSchemaConfig::from_yaml_str(
        r#"
name: discovered_1605
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name, is_active: is_active, registration_date: registration_date, last_seen: last_seen }
  edges: []
"#,
    )
    .unwrap();
    let col = |n: &str, t: &str| {
        crate::graph_catalog::column_info::ColumnInfo::new(n.to_string(), t.to_string())
    };
    let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
    columns.insert(
        "db",
        "users",
        vec![
            col("user_id", "UInt64"),
            col("full_name", "String"),
            col("is_active", "UInt8"),
            col("registration_date", "Date"),
            col("last_seen", "DateTime"),
        ],
    );
    config.to_graph_schema_with_columns(&columns).unwrap()
}

/// #1605 review round 2 (maintainer): a discovered `UInt8` does not prove
/// a number rather than a boolean, so against a boolean it is unknown:
/// the plain comparison (today's SQL), in both orders, in a pattern, and
/// under `NOT`. Division keeps treating it as an integer.
#[test]
fn discovered_uint8_flag_vs_boolean_stays_plain_1605() {
    let schema = discovered_user_schema_1605();
    for q in [
        "MATCH (u:User) WHERE u.is_active = true RETURN count(u) AS c",
        "MATCH (u:User) WHERE true = u.is_active RETURN count(u) AS c",
        "MATCH (u:User) WHERE u.is_active = false RETURN count(u) AS c",
        "MATCH (u:User {is_active: true}) RETURN count(u) AS c",
        "MATCH (u:User) WHERE NOT u.is_active = true RETURN count(u) AS c",
        "MATCH (u:User) WHERE u.is_active = 1 RETURN count(u) AS c",
    ] {
        let got = squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        );
        assert!(
            got.contains("is_active"),
            "{q}: no plain flag read in\n{got}"
        );
        assert!(
            !got.contains("ELSE false") && !got.contains("ELSE true"),
            "{q}: proved-disjoint CASE for a discovered UInt8 in\n{got}"
        );
    }
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) WHERE u.is_active = true RETURN count(u) AS c",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("is_active = true"),
        "no plain boolean comparison in\n{got}"
    );
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) RETURN u.is_active / 2 AS d",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("intDiv("),
        "discovered UInt8 division lost intDiv in\n{got}"
    );
}

/// #1605 review round 2: a DECLARED integer is still proof, discovered
/// column or not: against a boolean it answers false.
#[test]
fn declared_int_flag_vs_boolean_stays_false_1605() {
    // The discovered schema with `is_active` declared an integer (the
    // seam is the discovered type, so the declaration must still win).
    let schema = {
        let config = GraphSchemaConfig::from_yaml_str(
            r#"
name: discovered_declared_1605
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: { user_id: user_id, name: full_name, is_active: is_active, registration_date: registration_date, last_seen: last_seen }
      property_types: { is_active: integer }
  edges: []
"#,
        )
        .unwrap();
        let col = |n: &str, t: &str| {
            crate::graph_catalog::column_info::ColumnInfo::new(n.to_string(), t.to_string())
        };
        let mut columns = crate::graph_catalog::column_info::DiscoveredColumns::default();
        columns.insert(
            "db",
            "users",
            vec![
                col("user_id", "UInt64"),
                col("full_name", "String"),
                col("is_active", "UInt8"),
                col("registration_date", "Date"),
                col("last_seen", "DateTime"),
            ],
        );
        config.to_graph_schema_with_columns(&columns).unwrap()
    };
    let got = squash(
        &translate_bound_plan(
            "MATCH (u:User) WHERE u.is_active = true RETURN count(u) AS c",
            &schema,
            &ReadOptions::default(),
        )
        .unwrap()
        .sql,
    );
    assert!(
        got.contains("ELSE false"),
        "declared integer lost its false arm in\n{got}"
    );
}

/// #1605 review round 2 (maintainer): a date or datetime column against
/// a string keeps today's SQL (no refusal, no NULL/false arm).
#[test]
fn discovered_date_vs_string_stays_plain_1605() {
    let schema = discovered_user_schema_1605();
    for (q, plain) in [
        (
            "MATCH (u:User) WHERE u.registration_date >= '2020-01-01' RETURN count(u) AS c",
            "registration_date >= '2020-01-01'",
        ),
        (
            "MATCH (u:User) WHERE u.registration_date = '2021-01-01' RETURN count(u) AS c",
            "registration_date = '2021-01-01'",
        ),
        (
            "MATCH (u:User) WHERE u.last_seen >= '2020-01-01 00:00:00' RETURN count(u) AS c",
            "last_seen >= '2020-01-01 00:00:00'",
        ),
    ] {
        let got = squash(
            &translate_bound_plan(q, &schema, &ReadOptions::default())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .sql,
        );
        assert!(got.contains(plain), "{q}: no plain comparison in\n{got}");
        assert!(
            !got.contains("ELSE false") && !got.contains("ELSE true"),
            "{q}: proved-disjoint CASE for a date against a string in\n{got}"
        );
        assert!(
            !got.contains("NULL AS"),
            "{q}: ordering NULL arm for a date against a string in\n{got}"
        );
    }
}

/// #1625: a whole-number float literal that is an operand of `+`, `-` or
/// `*` spells in float (scientific) form, so ClickHouse does float
/// arithmetic instead of wrapping 64-bit integer arithmetic. A bare
/// projection literal spells float form too, so a WITH/RETURN column
/// keeps its Float64 type. Outside those contexts (comparisons,
/// function arguments, division) the spelling is unchanged: division
/// cannot wrap (CH `/` is float division, and `is_integer_constant`
/// only matches integer literals, so a float operand never takes the
/// `intDiv` arm).
#[test]
fn whole_number_float_arithmetic_1625() {
    for (q, part, absent) in [
        (
            "RETURN 1e18 * 100",
            "1e18 * 100",
            "1000000000000000000 * 100",
        ),
        (
            "RETURN 3e9 * 3e9 * 3",
            "3e9 * 3e9 * 3",
            "3000000000 * 3000000000",
        ),
        (
            "RETURN -5e18 - 5e18",
            "0 - 5e18 - 5e18",
            "5000000000000000000 - 5000000000000000000",
        ),
        (
            "RETURN 1e18 * 100 > 1e19",
            "1e18 * 100 > 1e19",
            "1000000000000000000 * 100",
        ),
        (
            "WITH 1e18 AS x RETURN x * 100",
            "1e18 * 100",
            "1000000000000000000 * 100",
        ),
        (
            "RETURN 1.0 * 9007199254740993",
            "1e0 * 9007199254740993",
            "SELECT 1 * 9007199254740993",
        ),
        ("RETURN 1e18 + 1", "1e18 + 1", "1000000000000000000 + 1"),
        (
            "RETURN 1e18",
            "SELECT 1e18 AS",
            "SELECT 1000000000000000000 AS",
        ),
        ("RETURN 3e9", "SELECT 3e9 AS", "SELECT 3000000000 AS"),
        // A small one stays an integer: `range(0, n)` takes no float.
        ("RETURN 2.0", "SELECT 2 AS", "SELECT 2e0 AS"),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains(part), "{q}\nmissing `{part}` in\n{got}");
        assert!(!got.contains(absent), "{q}\nabsent `{absent}` in\n{got}");
    }
    // The row-losing filter: float operands in the multiplication.
    let got = squash(&sql(
        "MATCH (u:User) WHERE u.user_id * 1e10 * 1e10 > 5e19 RETURN u.user_id",
    ));
    assert!(
        got.contains("* 1e10 * 1e10 >"),
        "filter operands not float form in\n{got}"
    );
    assert!(
        !got.contains("* 10000000000 *"),
        "integer-token operands in\n{got}"
    );
    // Division is excluded (see doc): int spelling stands, no intDiv.
    let got = squash(&sql("RETURN 1e18 / 2"));
    assert!(
        got.contains("1000000000000000000 / 2") && !got.contains("intDiv"),
        "division changed unexpectedly in\n{got}"
    );
    // Non-arithmetic positions are byte-identical (narrow scope).
    let got = squash(&sql("RETURN 1e18 > 0"));
    assert!(
        got.contains("1000000000000000000 > 0"),
        "comparison operand changed in\n{got}"
    );
    let got = squash(&sql("RETURN toString(1e18)"));
    assert!(
        got.contains("toString(1000000000000000000)"),
        "function argument changed in\n{got}"
    );
    // #1660 review: whole-number float bounds spell as integers.
    let got = squash(&sql("RETURN range(1.0, 3.0) AS v"));
    assert!(
        got.contains("range(1, (3) + 1)") && !got.contains("1e0"),
        "range bounds not integer form in\n{got}"
    );
    let got = squash(&sql("RETURN [10, 20, 30][0.0..2.0] AS v"));
    assert!(
        got.contains("arraySlice([10, 20, 30], 0 + 1, greatest(2 - 0, 0))"),
        "slice bounds not integer form in\n{got}"
    );
    // A returned list literal keeps the plain spelling (no Code 386).
    let got = squash(&sql("RETURN [9007199254740993, 1.0] AS v"));
    assert!(
        got.contains("[9007199254740993, 1]"),
        "returned list not plain spelling in\n{got}"
    );
    // Only a list an UNWIND spreads spells float-form elements.
    for (q, part) in [
        (
            "UNWIND [1e18] AS x RETURN x * 100 AS v",
            "ARRAY JOIN [1e18] AS __cg_element",
        ),
        (
            "UNWIND [[1e18]] AS x RETURN x[0] * 100 AS v",
            "ARRAY JOIN [[1e18]] AS __cg_element",
        ),
        (
            "WITH [1e18] AS l UNWIND l AS x RETURN x * 100 AS v",
            "ARRAY JOIN [1e18] AS __cg_element",
        ),
    ] {
        let got = squash(&sql(q));
        assert!(got.contains(part), "{q}\nmissing `{part}` in\n{got}");
    }
    // count(DISTINCT) canonicalizes numeric spellings of one value.
    let got = squash(&sql(
        "UNWIND [1, 1.0, 'a'] AS e RETURN count(DISTINCT e) AS c",
    ));
    assert!(
        got.contains("uniqExactIf(tuple(if(dynamicType(CAST(")
            && got.contains("accurateCastOrNull("),
        "distinct key not canonical in\n{got}"
    );
    assert!(
        got.contains("ARRAY JOIN array(1, 1, 'a') AS __cg_element"),
        "a float beside an integer not in the plain spelling in\n{got}"
    );
    // A `reduce()` body keeps the type of its integer accumulator (Code 53).
    let got = squash(&sql("RETURN reduce(s = 0, x IN [1, 2] | s + x * 2.0) AS v"));
    assert!(!got.contains("2e0"), "{got}");
    let got = squash(&sql(
        "RETURN reduce(s = 0.0, x IN [1, 2] | s + x * 1e18) AS v",
    ));
    assert!(got.contains("1e18"), "{got}");
}
