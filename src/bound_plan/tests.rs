//! Binder tests. Every accepted / rejected case was checked against Neo4j
//! 5.26 (the error texts follow Neo4j's).

use std::collections::BTreeSet;

use crate::graph_catalog::config::GraphSchemaConfig;
use crate::graph_catalog::graph_schema::GraphSchema;
use crate::open_cypher_parser::clause_list::parse_clause_statement;
use crate::query_planner::logical_expr::{LogicalExpr, TableAlias};

use super::*;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(include_str!("../../schemas/test/social_integration.yaml"))
        .unwrap()
        .to_graph_schema()
        .unwrap()
}

fn bind(q: &str) -> Result<BoundStatement, BindError> {
    let (_, stmt) = parse_clause_statement(q).unwrap_or_else(|e| panic!("parse {q}: {e:?}"));
    bind_statement(&stmt, &schema())
}

fn ok(q: &str) -> BoundStatement {
    bind(q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// All bindings with this user name, in creation order.
fn named(s: &BoundStatement, name: &str) -> Vec<Binding> {
    s.bindings
        .iter()
        .filter(|b| b.name.as_deref() == Some(name))
        .cloned()
        .collect()
}

fn labels(s: &BoundStatement, name: &str) -> BTreeSet<String> {
    match &named(s, name)[0].kind {
        BindingKind::Node { labels } => labels.clone(),
        k => panic!("{name} is {k:?}"),
    }
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// The MATCH operators of a plan, outermost last.
fn matches(op: &BoundOp) -> Vec<&BoundOp> {
    let mut out = Vec::new();
    let mut cur = op;
    loop {
        match cur {
            BoundOp::Unit => break,
            BoundOp::Match { input, .. } => {
                out.push(cur);
                cur = input;
            }
            BoundOp::Unwind { input, .. }
            | BoundOp::Project { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. }
            | BoundOp::Call { input, .. }
            | BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::RowId { input, .. }
            | BoundOp::Search { input, .. }
            | BoundOp::Dijkstra { input, .. } => cur = input,
            BoundOp::Input { .. } | BoundOp::Union { .. } => break,
        }
    }
    out.reverse();
    out
}

// ------------------------------------------------------------------ scope

#[test]
fn a_call_subquery_returns_its_values_to_the_outer_scope() {
    let s = ok("CALL { RETURN 1 AS x } RETURN x");
    let all = named(&s, "x");
    assert_eq!(all.len(), 2, "the subquery's x and the outer RETURN's x");
    let BoundOp::Project { input, .. } = &s.plan else {
        panic!("{:?}", s.plan)
    };
    let BoundOp::Call { plan, outputs, .. } = &**input else {
        panic!("{input:?}")
    };
    assert_eq!(outputs, &[("x".to_string(), all[0].id)]);
    assert!(matches!(&**plan, BoundOp::Project { .. }), "{plan:?}");
}

#[test]
fn a_call_subquery_cannot_return_an_outer_name() {
    assert_eq!(
        bind("MATCH (n:User) CALL { RETURN 1 AS n } RETURN n"),
        Err(BindError::AlreadyDeclared("n".to_string()))
    );
}

#[test]
fn a_call_subquery_may_return_values_only() {
    assert!(matches!(
        bind("CALL { MATCH (p:Post) RETURN p AS p } RETURN p"),
        Err(BindError::Unsupported(_))
    ));
}

#[test]
fn an_importing_with_correlates_the_call_body() {
    let s = ok("MATCH (n:User) CALL { WITH n RETURN n.user_id AS id } RETURN id");
    let BoundOp::Project { input, .. } = &s.plan else {
        panic!("{:?}", s.plan)
    };
    // The body's RETURN is a carrying WITH in the enclosing plan, not a
    // BoundOp::Call with a CTE of its own.
    assert!(matches!(&**input, BoundOp::Project { .. }), "{input:?}");
    assert!(!has_call(&s.plan), "{:?}", s.plan);
}

/// Whether a CALL operator is anywhere in the plan.
fn has_call(op: &BoundOp) -> bool {
    match op {
        BoundOp::Call { .. } => true,
        BoundOp::Match { input, .. }
        | BoundOp::Unwind { input, .. }
        | BoundOp::Project { input, .. }
        | BoundOp::Sort { input, .. }
        | BoundOp::Filter { input, .. }
        | BoundOp::Skip { input, .. }
        | BoundOp::Limit { input, .. }
        | BoundOp::ProjectGraph { input, .. }
        | BoundOp::DropGraph { input, .. }
        | BoundOp::RowId { input, .. }
        | BoundOp::Search { input, .. }
        | BoundOp::Dijkstra { input, .. } => has_call(input),
        BoundOp::Union { arms, .. } => arms.iter().any(has_call),
        BoundOp::Unit | BoundOp::Input { .. } => false,
    }
}

#[test]
fn a_correlated_call_returns_a_whole_node() {
    // bi-16's shape: the body returns `person1`, which the outer WITH reads.
    let s = ok("MATCH (n:User) CALL { WITH n RETURN n } RETURN n.name AS name");
    let last = named(&s, "n").pop().expect("n");
    assert!(
        matches!(last.kind, BindingKind::Node { .. }),
        "{:?}",
        last.kind
    );
}

#[test]
fn a_correlated_call_returns_map_keys() {
    ok("MATCH (n:User) CALL { WITH n RETURN {id: n.user_id} AS m } RETURN m.id AS id");
}

#[test]
fn a_correlated_call_keeps_the_outer_names_after_it() {
    // The body does not return `y`, but the outer scope keeps it.
    ok("UNWIND [1, 2] AS x WITH x, 1 AS y \
        CALL { WITH x RETURN x, count(*) AS c } RETURN x, y, c");
}

/// Whether a `RowId` operator is anywhere in the plan.
fn has_rowid(op: &BoundOp) -> bool {
    match op {
        BoundOp::RowId { .. } => true,
        BoundOp::Match { input, .. }
        | BoundOp::Unwind { input, .. }
        | BoundOp::Project { input, .. }
        | BoundOp::Sort { input, .. }
        | BoundOp::Filter { input, .. }
        | BoundOp::Skip { input, .. }
        | BoundOp::Limit { input, .. }
        | BoundOp::ProjectGraph { input, .. }
        | BoundOp::DropGraph { input, .. }
        | BoundOp::Search { input, .. }
        | BoundOp::Dijkstra { input, .. } => has_rowid(input),
        BoundOp::Call { input, plan, .. } => has_rowid(input) || has_rowid(plan),
        BoundOp::Union { arms, .. } => arms.iter().any(has_rowid),
        BoundOp::Unit | BoundOp::Input { .. } => false,
    }
}

#[test]
fn a_correlated_call_over_duplicate_outer_rows_carries_a_row_number() {
    // Neo4j evaluates the body once per row: two `x` rows are two groups of
    // `y`, four rows. Grouping by `x` alone would fold them into two, so
    // the body is rebound over a synthetic per-row number (dropped after).
    let s = ok("UNWIND [1, 1] AS x CALL { WITH x UNWIND [1, 2] AS y \
         RETURN y, count(*) AS c } RETURN x, y, c");
    assert!(has_rowid(&s.plan), "{:?}", s.plan);
    // The row number is not in the outer scope after the CALL.
    assert_eq!(
        bind(
            "UNWIND [1, 1] AS x CALL { WITH x UNWIND [1, 2] AS y \
             RETURN y, count(*) AS c } RETURN __cg_call_row"
        ),
        Err(BindError::UndefinedVariable("__cg_call_row".to_string()))
    );
}

#[test]
fn a_correlated_call_distinct_over_several_rows_carries_a_row_number() {
    let s = ok("UNWIND [1, 2] AS x CALL { WITH x RETURN DISTINCT x AS y } RETURN x, y");
    assert!(has_rowid(&s.plan), "{:?}", s.plan);
}

#[test]
fn a_correlated_call_refuses_an_aggregate_with_no_grouping_key() {
    // An empty group is one row in Neo4j (count 0); the inlined body has none.
    unsupported(
        "UNWIND [1] AS x CALL { WITH x MATCH (u:User) WHERE u.user_id > 99 \
         RETURN count(u) AS c } RETURN x, c",
    );
}

#[test]
fn a_correlated_call_refuses_a_per_row_limit_over_several_rows() {
    unsupported("UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y ORDER BY y LIMIT 1 } RETURN y");
}

#[test]
fn a_correlated_call_allows_distinct_literal_outer_rows() {
    // bi-16's outer side: two written-out maps, distinct on the carried
    // names, so inlining the aggregate is exact.
    ok(
        "UNWIND [{letter: 'A', c: 'USA'}, {letter: 'B', c: 'UK'}] AS p \
        WITH p.letter AS l, p.c AS c \
        CALL { WITH c MATCH (u:User) WHERE u.country = c RETURN u, count(*) AS k } \
        RETURN l, u.name AS n, k",
    );
}

#[test]
fn a_correlated_call_after_a_limited_outer_query_binds() {
    // The LIMIT is the outer query's, applied once; the body is not limited.
    ok("MATCH (u:User) WITH u LIMIT 2 \
         CALL { WITH u RETURN u.name AS n } RETURN n");
}

#[test]
fn a_call_subquery_with_union_binds_each_arm_on_the_outer_rows() {
    let s = ok(
        "UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y UNION ALL WITH x RETURN x + 10 AS y } \
         RETURN y",
    );
    let BoundOp::Project { input, .. } = &s.plan else {
        panic!("{:?}", s.plan)
    };
    let BoundOp::Union {
        arms,
        arm_columns,
        all,
    } = &**input
    else {
        panic!("{input:?}")
    };
    assert!(*all);
    assert_eq!(arms.len(), 2);
    assert_eq!(arm_columns.len(), 2);
    // The UNION's column is the first arm's `y`, which the outer RETURN reads.
    let y = named(&s, "y");
    assert_eq!(y.len(), 3, "one y per arm and the outer RETURN's");
    assert_eq!(arm_columns[0], vec![y[0].id]);
}

#[test]
fn a_call_subquery_with_union_matches_columns_by_name() {
    ok("UNWIND [1] AS x CALL { WITH x RETURN x AS y, x + 1 AS z \
        UNION ALL WITH x RETURN x + 2 AS z, x AS y } RETURN y, z");
    assert!(matches!(
        bind(
            "UNWIND [1] AS x CALL { WITH x RETURN x AS y UNION ALL WITH x RETURN x AS z } \
             RETURN y"
        ),
        Err(BindError::Invalid(m)) if m.contains("same return column names")
    ));
    assert_eq!(
        bind(
            "UNWIND [1] AS x CALL { WITH x RETURN x AS y UNION ALL WITH x RETURN x AS y \
             UNION WITH x RETURN x AS y } RETURN y"
        ),
        Err(BindError::Invalid(
            "Invalid combination of UNION and UNION ALL".to_string()
        ))
    );
}

#[test]
fn a_call_subquery_with_union_replaces_the_outer_scope() {
    // Narrower than Neo4j: after the CALL only the UNION's columns are in
    // scope, so an outer name must be returned by every arm.
    assert_eq!(
        bind(
            "UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y UNION ALL WITH x RETURN x AS y } \
             RETURN x"
        ),
        Err(BindError::UndefinedVariable("x".to_string()))
    );
}

#[test]
fn a_call_subquery_with_union_imports_outer_names() {
    // An uncorrelated UNION body binds fresh (bi-15's dijkstra arm and
    // its -1 arm, #1585 slice 2): its columns join the outer scope.
    let s = ok("UNWIND [1] AS x CALL { RETURN 1 AS y UNION ALL RETURN 2 AS y } RETURN y");
    assert!(has_call(&s.plan), "{:?}", s.plan);
}

#[test]
fn a_call_subquery_with_union_aggregates_per_outer_row() {
    // One outer row (a `collect`): the arm may aggregate without returning
    // an outer name.
    ok("UNWIND [1, 2] AS x WITH collect(x) AS xs \
        CALL { WITH xs UNWIND xs AS x RETURN count(*) AS c UNION ALL WITH xs RETURN 0 AS c } \
        RETURN c");
    // Several: such an arm would fold them together, so it is rebound with
    // a per-row number carried by every arm, which it groups by instead,
    // wherever in the arm the aggregate is.
    for arm in [
        "RETURN y, count(*) AS c",
        "RETURN x AS y, count(*) AS c",
        "WITH y, count(*) AS c RETURN y, c",
        "WITH x, y, count(*) AS c RETURN y, c",
    ] {
        let s = ok(&format!(
            "UNWIND [1, 2] AS x CALL {{ WITH x UNWIND [1, 2] AS y {arm} \
             UNION ALL WITH x RETURN 0 AS y, 0 AS c }} RETURN y, c"
        ));
        assert!(has_rowid(&s.plan), "{arm}: {:?}", s.plan);
    }
    // With no grouping key an outer row that matches nothing is still one
    // row (count 0), which grouping by the row number has none of.
    for arm in ["RETURN count(*) AS c", "WITH count(*) AS c RETURN c"] {
        unsupported(&format!(
            "UNWIND [1, 9] AS x CALL {{ WITH x MATCH (u:User) WHERE u.user_id = x {arm} \
             UNION ALL WITH x RETURN 0 AS c }} RETURN c"
        ));
    }
}

#[test]
fn a_call_subquery_with_union_distinct_needs_one_outer_row() {
    // UNION (not ALL) de-duplicates across the rows of every outer row's
    // evaluation, which this lowering cannot do.
    assert!(matches!(
        bind(
            "UNWIND [1, 2] AS x CALL { WITH x RETURN x AS y UNION WITH x RETURN x AS y } \
             RETURN y"
        ),
        Err(BindError::Unsupported(m)) if m.contains("UNION (not ALL) over several outer rows")
    ));
    // One outer row: no rows to de-duplicate across.
    ok("UNWIND [1, 2] AS x WITH collect(x) AS xs \
        CALL { WITH xs UNWIND xs AS x RETURN x AS y UNION WITH xs UNWIND xs AS x RETURN x AS y } \
        RETURN y");
}

#[test]
fn a_call_subquery_with_union_arm_paging_needs_one_outer_row() {
    // A carried row number makes an arm's `DISTINCT` per outer row (the
    // retry in the CALL arm); `SKIP` and `LIMIT` still see all the outer
    // rows at once, not one row's rows, and stay refused.
    let s = ok(
        "UNWIND [1, 1] AS x CALL { WITH x RETURN DISTINCT 5 AS c UNION ALL WITH x RETURN 6 AS c } \
         RETURN c",
    );
    assert!(has_rowid(&s.plan), "{:?}", s.plan);
    for q in [
        "UNWIND [1, 2, 3] AS x \
         CALL { WITH x RETURN x AS y ORDER BY y DESC LIMIT 1 UNION ALL WITH x RETURN 0 AS y } \
         RETURN y",
        "UNWIND [1, 2, 3] AS x \
         CALL { WITH x RETURN x AS y SKIP 1 UNION ALL WITH x RETURN 0 AS y } RETURN y",
    ] {
        assert!(
            matches!(bind(q), Err(BindError::Unsupported(m)) if m.contains("with UNION whose arm")),
            "{q}"
        );
    }
    // One outer row: its evaluation is one, so the arm's own rows may be
    // de-duplicated and paged.
    ok("UNWIND [1, 2] AS x WITH collect(x) AS xs \
         CALL { WITH xs UNWIND xs AS x RETURN DISTINCT x AS y \
         UNION ALL WITH xs UNWIND xs AS x RETURN x + 10 AS y } RETURN y");
}

#[test]
fn a_call_subquery_with_union_after_random_rows_is_refused() {
    // Each arm is bound on its own copy of the prefix: it would draw again.
    for f in ["rand()", "randomUUID()"] {
        let q = format!(
            "UNWIND range(1, 3) AS i WITH i, {f} AS r \
             CALL {{ WITH r RETURN r AS v UNION ALL WITH r RETURN r AS v }} \
             RETURN count(DISTINCT v) AS d"
        );
        assert!(
            matches!(bind(&q), Err(BindError::Unsupported(m)) if m.contains("each arm would evaluate it again")),
            "{q}"
        );
    }
    // A deterministic prefix is fine (it is still emitted once per arm).
    ok("UNWIND range(1, 3) AS i WITH i, i + 1 AS r \
         CALL { WITH r RETURN r AS v UNION ALL WITH r RETURN r AS v } \
         RETURN count(DISTINCT v) AS d");
}

#[test]
fn a_call_subquery_is_uncorrelated() {
    assert_eq!(
        bind(
            "MATCH (n:User) CALL { MATCH (m:Post) WHERE m.title = n.name \
             RETURN m.title AS t } RETURN t"
        ),
        Err(BindError::UndefinedVariable("n".to_string()))
    );
}

#[test]
fn a_name_rebound_after_with_is_a_new_variable() {
    // #1304's shape: the second `a` is not the first.
    let s = ok("MATCH (a:User)-[:FOLLOWS]->(c:User) WITH c MATCH (c)-[:FOLLOWS]->(a:User) RETURN a.user_id");
    let a = named(&s, "a");
    assert_eq!(a.len(), 2, "the first MATCH's a and the second MATCH's a");
    assert_ne!(a[0].id, a[1].id);
    let ms = matches(&s.plan);
    let BoundOp::Match {
        pattern,
        introduces,
        ..
    } = ms[1]
    else {
        unreachable!()
    };
    let c = &pattern.parts[0].nodes[0];
    assert!(c.bound_before, "c is carried through WITH");
    assert!(!introduces.contains(&c.var));
    assert!(introduces.contains(&a[1].id));
    // the carried c is the WITH's output binding, not the first MATCH's c
    let c_bindings = named(&s, "c");
    assert_eq!(c.var, c_bindings[1].id);
}

#[test]
fn a_with_scalar_reusing_a_node_name_is_a_value() {
    // #1263's shape
    let s = ok("MATCH (a:User) WITH a.user_id AS a RETURN a");
    let a = named(&s, "a");
    assert!(matches!(a[0].kind, BindingKind::Node { .. }));
    assert_eq!(a[1].kind, BindingKind::Value);
}

#[test]
fn undefined_variables_are_errors() {
    assert_eq!(
        bind("MATCH (a:User)-->(b) WITH a RETURN b").unwrap_err(),
        BindError::UndefinedVariable("b".into())
    );
    assert_eq!(
        bind("UNWIND [3,1] AS x WITH x AS y LIMIT 2 ORDER BY x RETURN y").unwrap_err(),
        BindError::UndefinedVariable("x".into()),
        "a free-standing ORDER BY sees only the previous clause's output"
    );
}

#[test]
fn redeclarations_and_type_conflicts_are_errors() {
    assert_eq!(
        bind("MATCH (a:User) UNWIND [1] AS a RETURN a").unwrap_err(),
        BindError::AlreadyDeclared("a".into())
    );
    assert!(matches!(
        bind("MATCH (a:User)-[a]->() RETURN a").unwrap_err(),
        BindError::TypeMismatch { .. }
    ));
    assert_eq!(
        bind("MATCH p = (a:User)-[:FOLLOWS]->(b) WITH p MATCH p = (c)-->(d) RETURN 1").unwrap_err(),
        BindError::AlreadyDeclared("p".into())
    );
    assert_eq!(
        bind("MATCH (a:User) WITH a.name RETURN 1").unwrap_err(),
        BindError::MissingAlias("WITH")
    );
    assert_eq!(
        bind("RETURN 1 AS x, 2 AS x").unwrap_err(),
        BindError::DuplicateColumn("x".into())
    );
}

#[test]
fn order_by_and_where_visibility_after_with() {
    ok("MATCH (u:User) WITH u.name AS n ORDER BY u.age RETURN n");
    ok("MATCH (u:User) WITH u.name AS n ORDER BY n, u.age RETURN n");
    ok("MATCH (u:User) WITH u.name AS n WHERE u.age > 1 RETURN n");
    ok("MATCH (u:User) WITH u.age AS a, count(*) AS c WHERE u.age > 1 RETURN a, c");
    // DISTINCT: a pre-projection reference must be a projected expression
    let s = ok("MATCH (u:User) WITH DISTINCT u.name AS n ORDER BY u.name RETURN n");
    let BoundOp::Project { input, .. } = &s.plan else {
        unreachable!()
    };
    let BoundOp::Project { projection, .. } = &**input else {
        unreachable!()
    };
    let n = projection.items[0].var;
    assert_eq!(
        projection.order_by[0].expr,
        crate::query_planner::logical_expr::LogicalExpr::TableAlias(
            crate::query_planner::logical_expr::TableAlias(n.name())
        ),
        "rewritten to the projected item"
    );
    assert!(matches!(
        bind("MATCH (u:User) WITH DISTINCT u.name AS n ORDER BY u.age RETURN n").unwrap_err(),
        BindError::Invalid(m) if m.contains("DISTINCT or an aggregation")
    ));
}

#[test]
fn implicit_grouping_rules() {
    ok("MATCH (u:User) RETURN u.age, u.age + count(*)");
    ok("MATCH (a:User) RETURN count(a.age + 1) AS c, a.age + 1 AS k");
    assert!(matches!(
        bind("MATCH (u:User) RETURN u.name, u.age + count(*)").unwrap_err(),
        BindError::Invalid(m) if m.contains("implicit grouping")
    ));
    // Neo4j 5.26: a key buried in CASE needs a projected grouping key.
    ok("MATCH (a)-[r]-(b) RETURN a.name AS k, CASE WHEN count(r) > 5 THEN a.name ELSE 'x' END AS m");
    assert!(matches!(
        bind("MATCH (a)-[r]-(b) RETURN CASE WHEN count(r) > 5 THEN a.name ELSE 'x' END AS m")
            .unwrap_err(),
        BindError::Invalid(m) if m.contains("implicit grouping")
    ));
}

#[test]
fn comprehension_variables_shadow_outer_ones() {
    let s = ok("MATCH (x:User) RETURN [x IN [1,2] | x + 1] AS l, x.name");
    let xs = named(&s, "x");
    assert!(xs
        .iter()
        .any(|b| matches!(b.kind, BindingKind::Node { .. })));
    assert!(xs.iter().any(|b| b.source == BindingSource::Local));
}

#[test]
fn star_expands_the_scope() {
    let s = ok("MATCH (a:User) WITH *, 1 AS one RETURN a.name, one");
    assert_eq!(named(&s, "one").len(), 2);
    ok("WITH 1 AS x RETURN *");
}

#[test]
fn optional_match_bindings_are_nullable() {
    let s = ok("MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS]->(b) RETURN b");
    assert!(!named(&s, "a")[0].nullable);
    assert!(named(&s, "b")[0].nullable);
    assert!(named(&s, "b")[1].nullable, "carried through RETURN");
}

#[test]
fn bound_relationship_is_reused() {
    let s = ok("MATCH ()-[r:FOLLOWS]->() WITH r MATCH (a)-[r]-(b) RETURN count(*)");
    let ms = matches(&s.plan);
    let BoundOp::Match { pattern, .. } = ms[1] else {
        unreachable!()
    };
    assert!(pattern.parts[0].rels[0].bound_before);
}

#[test]
fn variable_length_relationships_bind_lists() {
    let s = ok("MATCH (a:User)-[r:FOLLOWS*1]->(b) RETURN size(r)");
    assert!(matches!(
        named(&s, "r")[0].kind,
        BindingKind::Rel {
            length: Some((1, Some(1))),
            ..
        }
    ));
}

#[test]
fn anonymous_nodes_shared_between_steps_are_one_variable() {
    let s = ok("MATCH (a:User)-[:FOLLOWS]->()-[:FOLLOWS]->(c:User) RETURN count(*)");
    let ms = matches(&s.plan);
    let BoundOp::Match { pattern, .. } = ms[0] else {
        unreachable!()
    };
    let nodes = &pattern.parts[0].nodes;
    assert_eq!(nodes.len(), 3);
    assert_ne!(nodes[0].var, nodes[1].var);
    assert_ne!(nodes[1].var, nodes[2].var);
}

#[test]
fn unions() {
    ok("RETURN 1 AS a, 2 AS b UNION RETURN 2 AS b, 1 AS a");
    assert!(matches!(
        bind("RETURN 1 AS a UNION RETURN 2 AS b").unwrap_err(),
        BindError::Invalid(m) if m.contains("same return column names")
    ));
    assert!(matches!(
        bind("RETURN 1 AS a UNION ALL RETURN 2 AS a UNION RETURN 3 AS a").unwrap_err(),
        BindError::Invalid(m) if m.contains("UNION and UNION ALL")
    ));
    let s = ok("MATCH (a:User) RETURN a.name AS n UNION MATCH (a:Post) RETURN a.title AS n");
    let a = named(&s, "a");
    assert_ne!(a[0].id, a[1].id, "each arm binds its own `a`");
}

#[test]
fn statements_that_are_not_reads_are_left_to_their_entry_points() {
    for q in [
        "CALL db.labels()",
        "MATCH (a:User) SET a.name = 'x' RETURN a",
    ] {
        match bind(q) {
            Err(BindError::NotARead(_)) => {}
            other => panic!("{q}: expected NotARead, got {other:?}"),
        }
    }
}

// ----------------------------------------------------------------- labels

#[test]
fn labels_are_inferred_from_relationship_types() {
    let s = ok("MATCH (a)-[:LIKED]->(b) RETURN count(*)");
    assert_eq!(labels(&s, "a"), set(&["User"]));
    assert_eq!(labels(&s, "b"), set(&["Post"]));
    let s = ok("MATCH (a:User)-[:AUTHORED]->(p) RETURN p");
    assert_eq!(labels(&s, "p"), set(&["Post"]));
    let s = ok("MATCH (a:Post)-[:AUTHORED]-(b) RETURN b");
    assert_eq!(labels(&s, "b"), set(&["User"]), "undirected");
}

#[test]
fn impossible_patterns_match_nothing_without_an_error() {
    // Neo4j answers count 0 for both; the legacy planner refuses them.
    let s = ok("MATCH (p:Post)-[:LIKED]->(u) RETURN count(*)");
    assert!(labels(&s, "p").is_empty());
    let s = ok("MATCH (n:NonExistent) RETURN count(*)");
    assert!(labels(&s, "n").is_empty());
}

#[test]
fn variable_length_label_inference() {
    let s = ok("MATCH (a:User)-[:FOLLOWS*1..2]->(b) RETURN b");
    assert_eq!(labels(&s, "b"), set(&["User"]));
    // zero hops: the end may be the start
    let s = ok("MATCH (p:Post)-[:FOLLOWS*0..2]->(b) RETURN b");
    assert_eq!(labels(&s, "b"), set(&["Post"]));
    let s = ok("MATCH (u:User)-[:FOLLOWS|AUTHORED*1..2]->(x) RETURN x");
    assert_eq!(labels(&s, "x"), set(&["Post", "User"]));
}

#[test]
fn a_bound_variable_is_not_narrowed_by_a_later_optional_match() {
    let s = ok("MATCH (n) OPTIONAL MATCH (n:Post)-[:FOLLOWS]->(m) RETURN n");
    assert_eq!(labels(&s, "n"), set(&["Post", "User"]));
}

#[test]
fn a_closed_pattern_needs_one_label_at_both_ends() {
    // One node is both ends: only FOLLOWS (User->User) can close the loop.
    // Assigning each end's set to the shared slot in turn never converged.
    let s = ok("MATCH (a)-[r]->(a) RETURN count(*)");
    assert_eq!(labels(&s, "a"), set(&["User"]));
    let s = ok("MATCH (a)-[:AUTHORED]->(a) RETURN count(*)");
    assert!(labels(&s, "a").is_empty());
    let s = ok("MATCH (a)-[:FOLLOWS|AUTHORED*2..3]->(a) RETURN count(*)");
    assert_eq!(labels(&s, "a"), set(&["User"]));
}

#[test]
fn huge_hop_bounds_infer_without_stepping_every_hop() {
    let s = ok("MATCH (a:User)-[:FOLLOWS*100000000..200000000]->(b) RETURN b");
    assert_eq!(labels(&s, "b"), set(&["User"]));
    let s = ok("MATCH (a:User)-[:FOLLOWS|AUTHORED*4000000000..]->(b) RETURN b");
    // FOLLOWS hops, then optionally one AUTHORED hop last.
    assert_eq!(labels(&s, "b"), set(&["Post", "User"]));
    let s = ok("MATCH (a:User)-[:AUTHORED*4000000000..]->(b) RETURN b");
    assert!(labels(&s, "b").is_empty(), "AUTHORED never chains");
}

// ------------------------------------------------- review findings (Neo4j 5.26)

fn final_projection(s: &BoundStatement) -> &Projection {
    let BoundOp::Project { projection, .. } = &s.plan else {
        panic!("not a projection: {:?}", s.plan)
    };
    projection
}

fn invalid(q: &str, needle: &str) {
    match bind(q) {
        Err(BindError::Invalid(m)) if m.contains(needle) => {}
        other => panic!("{q}: expected Invalid containing {needle:?}, got {other:?}"),
    }
}

fn unsupported(q: &str) {
    match bind(q) {
        Err(e) if e.is_unsupported() => {}
        other => panic!("{q}: expected Unsupported, got {other:?}"),
    }
}

#[test]
fn a_variable_length_list_and_a_relationship_do_not_mix() {
    // Neo4j: "r defined with conflicting type List<Relationship> (expected
    // Relationship)", and the reverse.
    assert!(matches!(
        bind("MATCH (a)-[r*]->(b) MATCH (c)-[r]->(d) RETURN r").unwrap_err(),
        BindError::TypeMismatch {
            bound: "List<Relationship>",
            used: "Relationship",
            ..
        }
    ));
    assert!(matches!(
        bind("MATCH (a)-[r]->(b) MATCH (c)-[r*]->(d) RETURN count(*)").unwrap_err(),
        BindError::TypeMismatch {
            bound: "Relationship",
            used: "List<Relationship>",
            ..
        }
    ));
    // Neo4j accepts re-matching a list (7484 rows); not bound yet.
    unsupported("MATCH (a)-[r*]->(b) MATCH (c)-[r*]->(d) RETURN count(*)");
}

#[test]
fn order_by_prefers_a_projected_expression_over_a_shadowing_alias() {
    // Neo4j sorts by the projected a.age.
    let s = ok("MATCH (a:User) RETURN a.age AS a, count(*) AS c ORDER BY a.age DESC");
    let p = final_projection(&s);
    assert_eq!(
        p.order_by[0].expr,
        LogicalExpr::TableAlias(TableAlias(p.items[0].var.name()))
    );
    let s = ok("MATCH (a:User) WITH a.age AS a ORDER BY a.age RETURN a");
    let BoundOp::Project { input, .. } = &s.plan else {
        unreachable!()
    };
    let BoundOp::Project { projection, .. } = &**input else {
        unreachable!()
    };
    assert_eq!(
        projection.order_by[0].expr,
        LogicalExpr::TableAlias(TableAlias(projection.items[0].var.name()))
    );
    // Not where the expression is not projected: `a` is the string item.
    let s = ok("MATCH (a:User) RETURN a.name AS a ORDER BY a.age");
    let p = final_projection(&s);
    let LogicalExpr::PropertyAccessExp(pa) = &p.order_by[0].expr else {
        panic!("{:?}", p.order_by[0].expr)
    };
    assert_eq!(pa.table_alias.0, p.items[0].var.name());
}

#[test]
fn star_columns_are_in_name_order_before_explicit_items() {
    let cols = |q: &str| -> Vec<String> { ok(q).columns.iter().map(|(n, _)| n.clone()).collect() };
    assert_eq!(cols("MATCH (b:User), (a:Post) RETURN *"), ["a", "b"]);
    assert_eq!(
        cols("MATCH (b:User), (a:Post) RETURN *, 1 AS a0"),
        ["a", "b", "a0"]
    );
    assert_eq!(cols("MATCH (b:User), (a:Post) RETURN *, a"), ["b", "a"]);
    assert_eq!(
        cols("MATCH (b:User), (a:Post) RETURN *, b.name AS a"),
        ["b", "a"]
    );
    assert_eq!(cols("MATCH (b:User), (a:Post) WITH * RETURN *"), ["a", "b"]);
    invalid("MATCH (b:User) RETURN 1 AS z, *", "must be the first");
}

#[test]
fn aggregates_only_where_neo4j_allows_them() {
    let misplaced = "Aggregations should not be used like this";
    invalid("MATCH (a:User) WHERE count(*) > 1 RETURN a", misplaced);
    invalid(
        "MATCH (a:User) WITH a WHERE count(*) > 1 RETURN a",
        misplaced,
    );
    invalid("MATCH (a:User {age: count(*)}) RETURN a", misplaced);
    invalid(
        "MATCH (a:User) WITH a ORDER BY count(*) RETURN a",
        "no aggregate expressions",
    );
    invalid(
        "MATCH (a:User) RETURN a.name AS n ORDER BY count(*)",
        "no aggregate expressions",
    );
    invalid(
        "MATCH (a:User) WITH a ORDER BY count(*) LIMIT 1 RETURN a",
        "no aggregate expressions",
    );
    invalid(
        "MATCH (a:User) WITH a, count(*) AS c ORDER BY sum(a.age) RETURN a",
        "Illegal aggregation",
    );
    invalid("UNWIND [count(*)] AS x RETURN x", "executing over lists");
    // Equal to a projected aggregate: allowed (Neo4j: 30 and "Alice", 1).
    ok("MATCH (a:User) WITH a, count(*) AS c WHERE count(*) > 0 RETURN count(*)");
    ok("MATCH (a:User) RETURN a.name AS n, count(*) AS c ORDER BY count(*) DESC");
}

#[test]
fn free_standing_order_by_rejects_aggregates() {
    invalid(
        "MATCH (a:User) WITH a LIMIT 5 ORDER BY count(*) RETURN a",
        "no aggregate expressions",
    );
}

#[test]
fn comprehension_locals_are_not_outer_variables() {
    // Neo4j: 90; a list; accepted.
    ok("MATCH (a:User) RETURN count(*) * reduce(s = 0, x IN [1, 2] | s + x) AS r");
    ok("MATCH (a:User) RETURN [x IN collect(a.age) | x] AS l");
    ok("MATCH (a:User) RETURN DISTINCT a.name AS n ORDER BY size([x IN [1, 2] | x])");
    // An outer variable inside the comprehension still counts.
    invalid(
        "MATCH (a:User) RETURN count(*) * reduce(s = 0, x IN [a.age] | s + x) AS r",
        "implicit grouping",
    );
    // Neo4j: "Variable `x` already declared".
    assert!(matches!(
        bind("RETURN reduce(x = 0, x IN [1] | x) AS r").unwrap_err(),
        BindError::AlreadyDeclared(n) if n == "x"
    ));
    // As ClickHouse: a lambda's parameters are distinct (S11n review).
    assert!(matches!(
        bind("RETURN ch.arrayMap((x, x) -> x, [1], [2]) AS r").unwrap_err(),
        BindError::AlreadyDeclared(n) if n == "x"
    ));
}

#[test]
fn properties_of_a_grouping_key_variable() {
    // Neo4j accepts both; `RETURN a.name, count(*) + a.age` stays an error.
    ok("MATCH (a:User) RETURN a, count(*) + a.age AS c");
    let s = ok("MATCH (a:User) RETURN a AS b, count(*) AS c ORDER BY a.age");
    let p = final_projection(&s);
    let LogicalExpr::PropertyAccessExp(pa) = &p.order_by[0].expr else {
        panic!("{:?}", p.order_by[0].expr)
    };
    assert_eq!(pa.table_alias.0, p.items[0].var.name(), "rewritten to b");
    invalid(
        "MATCH (a:User) RETURN a.name, count(*) + a.age AS c",
        "implicit grouping",
    );
}

#[test]
fn value_variables_used_as_graph_elements_fall_back() {
    // Neo4j accepts all of these (types are checked at runtime). A value as
    // a node binds (S11o3): the clause's node there, tied to the value.
    for q in [
        "MATCH (a:User) WITH collect(a) AS ns UNWIND ns AS n MATCH (n)-->(m) RETURN m",
        "MATCH (a:User) WITH coalesce(a, a) AS c MATCH (c)-->(m) RETURN m",
    ] {
        let s = bind(q).unwrap_or_else(|e| panic!("{q}: {e:?}"));
        let BoundOp::Project { input, .. } = &s.plan else {
            panic!("{q}: {:?}", s.plan)
        };
        let BoundOp::Match {
            predicate: Some(_), ..
        } = &**input
        else {
            panic!("{q}: no tie: {input:?}")
        };
    }
    unsupported("MATCH ()-[rs*]->() UNWIND rs AS r MATCH ()-[r]->() RETURN count(*)");
    unsupported("MATCH ()-[r]->() WITH collect(r) AS rs MATCH ()-[rs*]->() RETURN count(*)");
    // A path is never a node.
    assert!(matches!(
        bind("MATCH p = (a)-->(b) MATCH (p)-->(c) RETURN c").unwrap_err(),
        BindError::TypeMismatch { .. }
    ));
}

#[test]
fn the_same_relationship_twice_in_one_match_falls_back() {
    // Neo4j: 0 rows (OPTIONAL MATCH: one null row).
    unsupported("MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN count(*)");
    unsupported("OPTIONAL MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN count(*)");
}

#[test]
fn zero_hop_segment_with_no_feasible_type_keeps_its_endpoints() {
    // Neo4j: 30 rows, all zero-hop. The endpoint keeps its labels; the empty
    // type set means only the zero-hop match.
    let s = ok("MATCH (a:User)-[r:NOPE*0..]->(b) RETURN b");
    assert_eq!(labels(&s, "b"), set(&["User"]));
    let BindingKind::Rel { types, length } = &named(&s, "r")[0].kind else {
        unreachable!()
    };
    assert!(types.is_empty());
    assert_eq!(*length, Some((0, None)));
}

#[test]
fn order_by_star_is_not_a_sort_key() {
    assert!(bind("MATCH (a:User) RETURN a ORDER BY *").is_err());
}

#[test]
fn a_reused_relationship_brings_its_type_to_inference() {
    // `r` is a FOLLOWS (User -> User); its new endpoints are Users. Inference
    // used the written type set (none: every type) and left them unlabeled.
    let s = ok("MATCH (a:User)-[r:FOLLOWS]->(b) MATCH (c)-[r]->(d) RETURN c.name");
    assert_eq!(labels(&s, "c"), set(&["User"]));
    assert_eq!(labels(&s, "d"), set(&["User"]));
    // A label written on a bound variable narrows this clause's inference
    // (here: m), never the variable itself.
    let s = ok("MATCH (n) OPTIONAL MATCH (n:Post)-[:FOLLOWS]->(m) RETURN n");
    assert_eq!(labels(&s, "n"), set(&["Post", "User"]));
    assert!(labels(&s, "m").is_empty(), "Posts follow no one");
}

// ------------------------------------------------------------- S9 subqueries

/// The subqueries of a statement, by kind.
fn subquery_kinds(s: &BoundStatement) -> Vec<&SubqueryKind> {
    s.subqueries.iter().map(|q| &q.kind).collect()
}

#[test]
fn subquery_expressions_are_matches_over_the_scope() {
    let s = ok("MATCH (a:User) WHERE EXISTS { (a)-[:FOLLOWS]->(b) WHERE b.age > a.age } RETURN a");
    assert_eq!(subquery_kinds(&s), vec![&SubqueryKind::Exists]);
    let a = named(&s, "a")[0].id;
    let sq = &s.subqueries[0];
    // `a` is the subquery's correlation, bound before it; `b` is its own.
    assert_eq!(sq.correlation, vec![a]);
    let BoundOp::Match {
        pattern,
        introduces,
        ..
    } = &sq.plan
    else {
        panic!("{:?}", sq.plan);
    };
    assert!(pattern.parts[0].nodes[0].bound_before);
    let b = named(&s, "b")[0].id;
    assert!(introduces.contains(&b));
    // The WHERE reads the subquery through its placeholder, whose arguments
    // are its binding and correlation.
    let BoundOp::Project { input, .. } = &s.plan else {
        panic!()
    };
    let BoundOp::Match {
        predicate: Some(p), ..
    } = &**input
    else {
        panic!()
    };
    let LogicalExpr::ScalarFnCall(f) = p else {
        panic!("{p:?}")
    };
    assert_eq!(f.name, super::expr::SUBQUERY_FN);
    assert_eq!(f.args[1], LogicalExpr::TableAlias(TableAlias(a.name())));
    // `size(pattern)`, `exists(pattern)` and pattern comprehensions.
    let s = ok(
        "MATCH (a:User) RETURN size((a)-[:FOLLOWS]->()) AS c, exists((a)-->()) AS e, \
                [(a)-[:FOLLOWS]->(b) | b.name] AS l, size([(a)-->(b) | b]) AS n",
    );
    let kinds = subquery_kinds(&s);
    assert_eq!(kinds[0], &SubqueryKind::Count);
    assert_eq!(kinds[1], &SubqueryKind::Exists);
    assert!(matches!(kinds[2], SubqueryKind::Collect(_)));
    assert_eq!(kinds[3], &SubqueryKind::Count);
}

#[test]
fn subquery_scoping_rules() {
    // Neo4j: a pattern predicate may not introduce a variable; EXISTS may.
    assert_eq!(
        bind("MATCH (a:User) WHERE (a)-[:FOLLOWS]->(x) RETURN a"),
        Err(BindError::Invalid(
            "PatternExpressions are not allowed to introduce new variables: 'x'.".to_string()
        ))
    );
    ok("MATCH (a:User) WHERE EXISTS { (a)-[:FOLLOWS]->(x) } RETURN a");
    // A subquery's variables are its own.
    assert_eq!(
        bind("MATCH (a:User) WHERE EXISTS { (a)-[:FOLLOWS]->(x) } RETURN x"),
        Err(BindError::UndefinedVariable("x".to_string()))
    );
    // A nested subquery reads the outermost scope: the outer one's
    // correlation includes what it reads.
    let s = ok(
        "MATCH (a:User), (z:User) WHERE EXISTS { (a)-[:FOLLOWS]->(b) WHERE \
                EXISTS { (b)-[:FOLLOWS]->(c) WHERE c <> z } } RETURN a",
    );
    let (a, z) = (named(&s, "a")[0].id, named(&s, "z")[0].id);
    let outer = s
        .subqueries
        .iter()
        .find(|q| q.correlation.contains(&a))
        .unwrap();
    assert_eq!(outer.correlation, vec![a, z]);
    // A WITH's WHERE reading a subquery and only projected names: a filter
    // after the projection.
    let s = ok("MATCH (a:User) WITH a LIMIT 2 WHERE EXISTS { (a)-[:FOLLOWS]->() } RETURN a");
    let BoundOp::Project { input, .. } = &s.plan else {
        panic!()
    };
    assert!(matches!(&**input, BoundOp::Filter { .. }), "{input:?}");
    // In a comprehension, a pattern predicate of its element: the nodes in
    // the element's place, looked for from its list's (S11o9).
    let s = ok("MATCH (a:User) RETURN [x IN [a] WHERE (x)-[:FOLLOWS]->()] AS l");
    let a = named(&s, "a")[0].id;
    let [Subquery {
        kind: SubqueryKind::Members { of: Some(of), .. },
        correlation,
        ..
    }] = s.subqueries.as_slice()
    else {
        panic!("{:?}", s.subqueries)
    };
    assert_eq!(
        of,
        &LogicalExpr::List(vec![LogicalExpr::TableAlias(TableAlias(a.name()))])
    );
    assert_eq!(correlation, &vec![a]);
    // Not bound yet: reading the element otherwise, in a property map.
    assert!(bind(
        "MATCH (a:User) RETURN [x IN [a] WHERE EXISTS { (x)-->(y) WHERE y.age > x.age }] AS l"
    )
    .is_err_and(|e| e.is_unsupported()));
    assert!(bind("MATCH (a:User {age: size((:User)-->())}) RETURN a")
        .is_err_and(|e| e.is_unsupported()));
}

#[test]
fn a_correlated_call_proves_outer_rows_distinct_as_cypher_compares_them() {
    // Each pair is one value to Cypher and to the inlined GROUP BY, which
    // would fold the two outer rows (Neo4j: four rows of count 1; folded:
    // two of count 2). Distinctness is no longer needed to prove the
    // inlining exact: such a body is rebound over a per-row number.
    // (ClickHouse also holds a boolean and a number in one column as one
    // value, #1573, at any depth: the same folding, the same retry.)
    for outer in [
        "[1, 1.0]",
        "[{a: 1, b: 2}, {b: 2, a: 1}]",
        "[[1, 2], [1, 2.0]]",
        "[{a: 1}, {a: 1.0}]",
        "[true, 1]",
        "[true, 2]",
        "[[true], [2]]",
        "[{a: true}, {a: 2}]",
    ] {
        let s = ok(&format!(
            "UNWIND {outer} AS x CALL {{ WITH x UNWIND [1, 2] AS y \
             RETURN y, count(*) AS c }} RETURN y, c"
        ));
        assert!(has_rowid(&s.plan), "{outer}: {:?}", s.plan);
    }
    // Distinct values stay proven (a boolean and a number under different
    // keys included) and bind on the first attempt, with no row number.
    for outer in [
        "[1, 2.5]",
        "['1', '2']",
        "[{a: true, b: 1}, {a: false, b: 2}]",
        "[{a: 1, b: 2}, {a: 2, b: 1}]",
    ] {
        let s = ok(&format!(
            "UNWIND {outer} AS x CALL {{ WITH x UNWIND [1, 2] AS y \
             RETURN y, count(*) AS c }} RETURN y, c"
        ));
        assert!(!has_rowid(&s.plan), "{outer}: {:?}", s.plan);
    }
}

#[test]
fn a_correlated_call_refuses_an_order_by_over_several_rows() {
    // Neo4j sorts within each outer row and keeps the outer order (2, 20,
    // 1, 10); the inlined body sorts all of them (1, 2, 10, 20), and a later
    // LIMIT reads that order.
    unsupported(
        "UNWIND [2, 1] AS x CALL { WITH x UNWIND [x * 10, x] AS y \
         RETURN y ORDER BY y } RETURN y LIMIT 2",
    );
    unsupported(
        "UNWIND [2, 1] AS x CALL { WITH x UNWIND [x * 10, x] AS y \
         WITH y ORDER BY y RETURN y } RETURN collect(y) AS ys",
    );
    // One outer row: the body's sort is that row's.
    ok("WITH 1 AS one CALL { WITH one MATCH (u:User) \
        RETURN u.name AS n ORDER BY n } RETURN n LIMIT 2");
    // An ORDER BY before the CALL is the outer query's.
    ok("MATCH (u:User) WITH u ORDER BY u.name \
        CALL { WITH u RETURN u.user_id AS id } RETURN id");
}

// ------------------------------------------------ procedure CALL (#1585 slice 1)

/// The variable-length relationship of the first MATCH with one (the walk a
/// `subgraphNodes` CALL desugars to).
fn walk_rel(s: &BoundStatement) -> PatRel {
    for m in matches(&s.plan) {
        if let BoundOp::Match { pattern, .. } = m {
            for part in &pattern.parts {
                if !part.rels.is_empty() {
                    return part.rels[0].clone();
                }
            }
        }
    }
    panic!("no walk in {:?}", s.plan)
}

#[test]
fn subgraph_nodes_binds_a_bounded_walk_from_the_start_scan() {
    let s = ok("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: 2}) \
         YIELD node RETURN node.user_id AS id");
    let node = named(&s, "node");
    assert_eq!(node.len(), 2, "the walk's node and the RETURN's");
    assert!(
        matches!(node[0].kind, BindingKind::Node { .. }),
        "{:?}",
        node[0].kind
    );
    let rel = walk_rel(&s);
    assert_eq!(rel.types, vec!["FOLLOWS".to_string()]);
    assert_eq!(rel.direction, RelDirection::Either, "no arrow: undirected");
    assert_eq!(rel.length, Some((1, Some(2))));
}

#[test]
fn subgraph_nodes_filter_directions_and_constant_levels() {
    let cases = [
        ("FOLLOWS>", RelDirection::Right),
        ("<FOLLOWS", RelDirection::Left),
        ("<FOLLOWS>", RelDirection::Either),
        ("FOLLOWS", RelDirection::Either),
    ];
    for (filter, direction) in cases {
        let s = ok(&format!(
            "MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
             {{relationshipFilter: \"{filter}\", minLevel: 0, maxLevel: 1 + 2}}) \
             YIELD node RETURN count(node) AS c"
        ));
        let rel = walk_rel(&s);
        assert_eq!(rel.direction, direction, "{filter}");
        assert_eq!(
            rel.length,
            Some((0, Some(3))),
            "1 + 2 folds at bind: {filter}"
        );
    }
    // Several types, one direction.
    let s = ok("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS>|LIKED>\", minLevel: 1, maxLevel: 3}) \
         YIELD node RETURN count(node) AS c");
    let rel = walk_rel(&s);
    assert_eq!(rel.types, vec!["FOLLOWS".to_string(), "LIKED".to_string()]);
    assert_eq!(rel.direction, RelDirection::Right);
}

#[test]
fn subgraph_nodes_refuses_what_it_cannot_bind() {
    // A parameter level cannot seed the walk's literal range (slice 1).
    match bind(
        "MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: $n}) \
         YIELD node RETURN node",
    ) {
        Err(BindError::Unsupported(m)) if m.contains("apoc.path.subgraphNodes") => {}
        other => panic!("expected named Unsupported, got {other:?}"),
    }
    // Mixed directions per type have no one walk direction.
    match bind(
        "MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS>|LIKED\", minLevel: 1, maxLevel: 2}) \
         YIELD node RETURN node",
    ) {
        Err(BindError::Unsupported(m)) if m.contains("apoc.path.subgraphNodes") => {}
        other => panic!("expected named Unsupported, got {other:?}"),
    }
    // An unknown config key is refused, never silently ignored.
    match bind(
        "MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: 2, labelFilter: \"User\"}) \
         YIELD node RETURN node",
    ) {
        Err(BindError::Unsupported(m))
            if m.contains("apoc.path.subgraphNodes") && m.contains("labelFilter") => {}
        other => panic!("expected named Unsupported, got {other:?}"),
    }
    // An undefined start is the binder's usual error.
    assert_eq!(
        bind(
            "CALL apoc.path.subgraphNodes(nope, {minLevel: 1, maxLevel: 2}) \
             YIELD node RETURN node"
        ),
        Err(BindError::UndefinedVariable("nope".to_string()))
    );
}

#[test]
fn gds_and_unnamed_in_query_procedures_are_refused_by_name() {
    // Unnamed in-query procedures stay loud `Unsupported` by name.
    match bind("MATCH (n:User) CALL com.example.foo(n) YIELD x RETURN x") {
        Err(BindError::Unsupported(m)) if m.contains("com.example.foo") => {}
        other => panic!("expected Unsupported naming com.example.foo, got {other:?}"),
    }
}

/// Every host op in a plan, outermost last.
fn host_ops(op: &BoundOp) -> Vec<&BoundOp> {
    let mut out = Vec::new();
    let mut cur = op;
    loop {
        match cur {
            BoundOp::Unit => break,
            BoundOp::Match { input, .. }
            | BoundOp::Unwind { input, .. }
            | BoundOp::Project { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. }
            | BoundOp::Call { input, .. }
            | BoundOp::Search { input, .. }
            | BoundOp::RowId { input, .. } => cur = input,
            BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::Dijkstra { input, .. } => {
                out.push(cur);
                cur = input;
            }
            BoundOp::Input { .. } | BoundOp::Union { .. } => break,
        }
    }
    out.reverse();
    out
}

const GDS_PROJECT: &str = "CALL gds.graph.project.cypher('g', \
    'MATCH (p:User) RETURN id(p) AS id', \
    'MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN id(a) AS source, id(b) AS target, 1.0 AS weight') \
    YIELD graphName";

#[test]
fn gds_project_drop_and_dijkstra_bind_as_host_segments() {
    // The complex-14 order: names/ids flow through YIELDed values.
    let s = ok(&format!(
        "MATCH (a:User), (b:User) {GDS_PROJECT} \
         CALL gds.shortestPath.dijkstra.stream(graphName, \
           {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
         YIELD index, sourceNode, targetNode, totalCost, nodeIds, costs, path \
         WITH totalCost, path, graphName \
         CALL gds.graph.drop(graphName, false) YIELD graphName AS removed \
         RETURN totalCost AS c"
    ));
    let ops = host_ops(&s.plan);
    assert_eq!(ops.len(), 3, "{:?}", s.plan);
    assert!(
        matches!(ops[0], BoundOp::ProjectGraph { .. }),
        "{:?}",
        ops[0]
    );
    assert!(matches!(ops[1], BoundOp::Dijkstra { .. }), "{:?}", ops[1]);
    assert!(matches!(ops[2], BoundOp::DropGraph { .. }), "{:?}", ops[2]);
    // Declared typed outputs: totalCost is a DOUBLE at the segment.
    let BoundOp::Dijkstra { outputs, .. } = ops[1] else {
        panic!("{:?}", ops[1])
    };
    let declared: Vec<(&str, SegType)> = outputs
        .iter()
        .map(|(n, _, _, t)| (n.as_str(), t.clone()))
        .collect();
    assert_eq!(
        declared,
        [
            ("index", SegType::Int),
            ("sourceNode", SegType::Int),
            ("targetNode", SegType::Int),
            ("totalCost", SegType::Float),
            ("nodeIds", SegType::List(Box::new(SegType::Int))),
            ("costs", SegType::List(Box::new(SegType::Float))),
            ("path", SegType::List(Box::new(SegType::Int))),
        ]
    );
    for name in ["graphName", "totalCost", "path", "removed"] {
        assert!(!named(&s, name).is_empty(), "no binding named {name}");
    }
    // An aliased YIELD keeps the canonical output name beside the bound
    // one: the executor fills rows by `totalCost`, downstream reads `cost`.
    let s2 = ok(&format!(
        "MATCH (a:User), (b:User) {GDS_PROJECT} \
         CALL gds.shortestPath.dijkstra.stream(graphName, \
           {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
         YIELD totalCost AS cost, path AS p RETURN cost AS c"
    ));
    let ops = host_ops(&s2.plan);
    let BoundOp::Dijkstra { outputs, .. } = ops[1] else {
        panic!("{:?}", ops[1])
    };
    let pairs: Vec<(&str, &str)> = outputs
        .iter()
        .map(|(canonical, bound, _, _)| (canonical.as_str(), bound.as_str()))
        .collect();
    assert_eq!(pairs, [("totalCost", "cost"), ("path", "p")]);
    assert!(!named(&s2, "cost").is_empty(), "no binding named cost");
    // A drop first (bi-15 opens with one): statement segments bind from
    // the empty input too; `false` + missing is a no-op row there.
    ok(&format!(
        "CALL gds.graph.drop('g', false) YIELD graphName \
         WITH count(*) AS dummy {GDS_PROJECT} RETURN graphName"
    ));
}

#[test]
fn gds_host_segments_refuse_loudly_by_name() {
    // Unknown graph: a statement-scoped projection never registered (the
    // bi-19/bi-20 pre-projected shape is out of scope and loud).
    match bind(
        "MATCH (a:User) CALL gds.shortestPath.dijkstra.stream('bi19', \
         {sourceNode: a, targetNode: a}) YIELD totalCost RETURN totalCost",
    ) {
        Err(BindError::Invalid(m))
            if m.contains("gds.shortestPath.dijkstra.stream") && m.contains("bi19") => {}
        other => panic!("expected Invalid naming graph, got {other:?}"),
    }
    // Referencing it through a value no project yielded is just as loud.
    match bind(
        "MATCH (a:User) CALL gds.shortestPath.dijkstra.stream(a, \
         {sourceNode: a, targetNode: a}) YIELD totalCost RETURN totalCost",
    ) {
        Err(BindError::Invalid(m)) if m.contains("gds.shortestPath.dijkstra.stream") => {}
        other => panic!("expected Invalid naming graph, got {other:?}"),
    }
    // A weight property the projection does not declare.
    match bind(
        "MATCH (a:User) CALL gds.graph.project.cypher('g', \
         'MATCH (p:User) RETURN id(p) AS id', \
         'MATCH (x:User)-[:FOLLOWS]->(y:User) RETURN id(x) AS source, id(y) AS target') \
         YIELD graphName \
         CALL gds.shortestPath.dijkstra.stream('g', \
           {sourceNode: a, targetNode: a, relationshipWeightProperty: 'weight'}) \
         YIELD totalCost RETURN totalCost",
    ) {
        Err(BindError::Invalid(m))
            if m.contains("gds.shortestPath.dijkstra.stream") && m.contains("weight") => {}
        other => panic!("expected Invalid naming weight, got {other:?}"),
    }
    // Drop of a missing graph when one is required.
    match bind("MATCH (a:User) CALL gds.graph.drop('nope', true) YIELD graphName RETURN graphName")
    {
        Err(BindError::Invalid(m)) if m.contains("gds.graph.drop") && m.contains("nope") => {}
        other => panic!("expected Invalid naming drop, got {other:?}"),
    }
    // A dynamic projection query cannot be bound against the schema.
    match bind(
        "MATCH (a:User) CALL gds.graph.project.cypher('g', \
         'MATCH (p:User) RETURN id(p) AS id', 'MATCH (x:User) RETURN id(x) AS source, id(x) AS target' + 'x') \
         YIELD graphName RETURN graphName",
    ) {
        Err(BindError::Unsupported(m)) if m.contains("gds.graph.project.cypher") => {}
        other => panic!("expected Unsupported naming project, got {other:?}"),
    }
    // A YIELD the procedure does not produce.
    match bind(&format!(
        "MATCH (a:User) {GDS_PROJECT} \
         CALL gds.shortestPath.dijkstra.stream('g', {{sourceNode: a, targetNode: a}}) \
         YIELD bogus RETURN bogus"
    )) {
        Err(BindError::Invalid(m))
            if m.contains("gds.shortestPath.dijkstra.stream") && m.contains("bogus") => {}
        other => panic!("expected Invalid naming output, got {other:?}"),
    }
}

#[test]
fn a_free_standing_where_after_a_call_filters() {
    // bi-20's shape: `CALL … YIELD … WHERE …`.
    let s = ok(
        "MATCH (a:User) CALL apoc.path.subgraphNodes(a, {minLevel: 1, maxLevel: 1}) \
         YIELD node WHERE a.user_id <> 1 RETURN node.user_id AS id",
    );
    let mut found = false;
    let mut cur = &s.plan;
    loop {
        match cur {
            BoundOp::Filter { .. } => {
                found = true;
                break;
            }
            BoundOp::Project { input, .. } => cur = input,
            _ => break,
        }
    }
    assert!(found, "{:?}", s.plan);
}

#[test]
fn subgraph_nodes_empty_range_binds_the_walk_of_none() {
    // Levels 1..=0 (bi-10's substituted first call): no node is yielded,
    // and the endpoint still binds as a node for the collect after it.
    let s = ok("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: 1 - 1}) \
         YIELD node WITH collect(DISTINCT node) AS nodes RETURN size(nodes) AS c");
    assert_eq!(walk_rel(&s).length, Some((0, Some(0))));
    let ms = matches(&s.plan);
    assert!(
        ms.iter().any(|m| matches!(
            m,
            BoundOp::Match {
                predicate: Some(_),
                ..
            }
        )),
        "{:?}",
        s.plan
    );
}

#[test]
fn subgraph_nodes_min_level_apoc_semantics_1585_review() {
    use crate::query_planner::logical_expr::{Operator, OperatorApplication};
    // APOC 5.26: omitted `minLevel` defaults to 0, so the start node
    // (distance 0) is included.
    let s = ok("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", maxLevel: 2}) \
         YIELD node RETURN count(node) AS c");
    assert_eq!(walk_rel(&s).length, Some((0, Some(2))), "omitted minLevel");
    // `minLevel: 1`: a cycle (or backtrack) back to the start at distance
    // >= 1 must never yield the start node again (APOC visited it at 0).
    let s = ok("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 1, maxLevel: 2}) \
         YIELD node RETURN count(node) AS c");
    assert_eq!(walk_rel(&s).length, Some((1, Some(2))));
    let start = named(&s, "a")[0].id;
    let node = named(&s, "node")[0].id;
    let pred = matches(&s.plan).iter().find_map(|m| match m {
        BoundOp::Match {
            pattern, predicate, ..
        } if !pattern.parts[0].rels.is_empty() => Some(predicate.clone()),
        _ => None,
    });
    assert_eq!(
        pred,
        Some(Some(LogicalExpr::OperatorApplicationExp(
            OperatorApplication {
                operator: Operator::NotEqual,
                operands: vec![
                    LogicalExpr::TableAlias(TableAlias(node.name())),
                    LogicalExpr::TableAlias(TableAlias(start.name())),
                ],
            }
        ))),
        "minLevel 1 excludes the start node: {:?}",
        s.plan
    );
    // `minLevel: 0` carries no exclusion (the start is yielded at 0).
    let s = ok("MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
         {relationshipFilter: \"FOLLOWS\", minLevel: 0, maxLevel: 2}) \
         YIELD node RETURN count(node) AS c");
    let pred0 = matches(&s.plan).iter().find_map(|m| match m {
        BoundOp::Match {
            pattern, predicate, ..
        } if !pattern.parts[0].rels.is_empty() => Some(predicate.clone()),
        _ => None,
    });
    assert_eq!(pred0, Some(None), "minLevel 0 excludes nothing");
    // APOC allows only 0 or 1: anything else (2, a folded 2, negative, a
    // non-integer) is a loud refusal naming the procedure and the key.
    for lvl in ["2", "3", "1 + 1", "-1", "0 - 1", "1.5"] {
        let q = format!(
            "MATCH (a:User) CALL apoc.path.subgraphNodes(a, \
             {{relationshipFilter: \"FOLLOWS\", minLevel: {lvl}, maxLevel: 3}}) \
             YIELD node RETURN node"
        );
        match bind(&q) {
            Err(BindError::Unsupported(m))
                if m.contains("apoc.path.subgraphNodes") && m.contains("minLevel") => {}
            other => panic!("minLevel {lvl}: expected named Unsupported, got {other:?}"),
        }
    }
}

/// A schema with a vector and a full-text index over `Article`, both
/// labels and the `HAS_TAG` relationship carrying a `hidden` filter.
fn search_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        r#"
name: search_bind
graph_schema:
  nodes:
    - label: Article
      database: db
      table: article
      node_id: id
      filter: "hidden = 0"
      property_mappings: { id: id, title: title, hidden: hidden, embedding: embedding }
    - label: Tag
      database: db
      table: tag
      node_id: id
      filter: "hidden = 0"
      property_mappings: { id: id, name: name, hidden: hidden }
  edges:
    - type: HAS_TAG
      database: db
      table: article_has_tag
      from_id: article_id
      to_id: tag_id
      from_node: Article
      to_node: Tag
      filter: "rel_hidden = 0"
      property_mappings: {}
  vector_indexes:
    - name: article-emb
      label: Article
      property: embedding
      dimensions: 2
      similarity: cosine
  fulltext_indexes:
    - name: article-text
      label: Article
      properties: [title]
      analyzer: standard
"#,
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn bind_search(q: &str) -> Result<BoundStatement, BindError> {
    let (_, stmt) = parse_clause_statement(q).unwrap_or_else(|e| panic!("parse {q}: {e:?}"));
    bind_statement(&stmt, &search_schema())
}

fn ok_search(q: &str) -> BoundStatement {
    bind_search(q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// #1678 rework: an in-query vector search `CALL` yields a real node
/// binding (expandable by a following MATCH) and a float `score`.
#[test]
fn in_query_vector_search_yields_a_node_and_a_score() {
    let s = ok_search(
        "CALL db.index.vector.queryNodes('article-emb', 2, [1.0, 0.0]) \
         YIELD node, score MATCH (node)-[:HAS_TAG]->(t:Tag) \
         RETURN node.title AS title, t.name AS tag, score AS score",
    );
    let node = named(&s, "node");
    assert!(
        matches!(&node[0].kind, BindingKind::Node { labels } if labels.contains("Article")),
        "search node binding: {:?}",
        node[0].kind
    );
    // The following MATCH's relationship is in the plan.
    let rel = walk_rel(&s);
    assert_eq!(rel.types, vec!["HAS_TAG".to_string()]);
    // `score` is a plain value binding the RETURN reads.
    assert!(!named(&s, "score").is_empty());
}

/// The full-text search takes the same route, and a second search CALL
/// after a WITH (the combined-score pattern) binds over those rows.
#[test]
fn in_query_fulltext_search_and_combined_scores_bind() {
    let s = ok_search(
        "CALL db.index.vector.queryNodes('article-emb', 5, [1.0, 0.0]) \
         YIELD node, score AS vscore \
         MATCH (node)-[:HAS_TAG]->(t:Tag) \
         WITH node, vscore, collect(t.name) AS tags \
         CALL db.index.fulltext.queryNodes('article-text', 'graph database') \
         YIELD node AS tnode, score AS tscore \
         WITH node, vscore, tags, tnode, tscore WHERE id(node) = id(tnode) \
         RETURN node.title AS title, vscore + tscore AS combined, tags AS tags",
    );
    assert!(matches!(
        &named(&s, "tnode")[0].kind,
        BindingKind::Node { labels } if labels.contains("Article")
    ));
    assert!(!named(&s, "vscore").is_empty());
    assert!(!named(&s, "tscore").is_empty());
}

#[test]
fn in_query_search_refusals_name_the_procedure() {
    for (q, needle) in [
        (
            "CALL db.index.vector.queryNodes('nope', 2, [1.0, 0.0]) \
             YIELD node, score RETURN node",
            "nope",
        ),
        (
            "CALL db.index.vector.queryNodes('article-emb', 0, [1.0, 0.0]) \
             YIELD node, score RETURN node",
            "db.index.vector.queryNodes",
        ),
        (
            "CALL db.index.vector.queryNodes('article-emb', 2, [1.0]) \
             YIELD node, score RETURN node",
            "db.index.vector.queryNodes",
        ),
        (
            "CALL db.index.vector.queryNodes('article-emb', 2, [1.0, 0.0]) \
             YIELD bogus RETURN bogus",
            "db.index.vector.queryNodes",
        ),
        (
            "CALL db.index.fulltext.queryNodes('nope', 'graph') \
             YIELD node, score RETURN node",
            "nope",
        ),
    ] {
        match bind_search(q) {
            Err(BindError::Unsupported(m)) | Err(BindError::Invalid(m)) => {
                assert!(m.contains(needle), "{q}: {m}");
            }
            other => panic!("{q}: expected named refusal, got {other:?}"),
        }
    }
}

/// #1678 rework (review ask 4): every search argument may be a
/// `$parameter`, resolved at bind from the request's parameters —
/// the forms the standalone procedures accept since #1692.
#[test]
fn in_query_search_arguments_may_be_parameters() {
    let (_, stmt) = parse_clause_statement(
        "CALL db.index.vector.queryNodes($idx, $k, $embedding) \
         YIELD node, score RETURN node.title AS title, score AS score",
    )
    .unwrap();
    let params: std::collections::HashMap<String, serde_json::Value> = serde_json::json!({
        "idx": "article-emb", "k": 2, "embedding": [1.0, 0.0]
    })
    .as_object()
    .unwrap()
    .iter()
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();
    let s = bind_statement_with_parameters(&stmt, &search_schema(), &params)
        .unwrap_or_else(|e| panic!("parameterized vector search: {e}"));
    assert!(
        matches!(
            &named(&s, "node")[0].kind,
            BindingKind::Node { labels } if labels.contains("Article")
        ),
        "parameterized search node: {:?}",
        named(&s, "node")[0].kind
    );

    let (_, stmt) = parse_clause_statement(
        "CALL db.index.fulltext.queryNodes($idx, $text, $limit) \
         YIELD node, score RETURN node.title AS title",
    )
    .unwrap();
    let params: std::collections::HashMap<String, serde_json::Value> = serde_json::json!({
        "idx": "article-text", "text": "graph", "limit": 7
    })
    .as_object()
    .unwrap()
    .iter()
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();
    bind_statement_with_parameters(&stmt, &search_schema(), &params)
        .unwrap_or_else(|e| panic!("parameterized fulltext search: {e}"));

    // A parameter the request did not supply is a loud refusal, never a
    // silent default — and with no parameters bound at all, a `$param`
    // search refuses the same way.
    for (q, needle) in [
        (
            "CALL db.index.vector.queryNodes('article-emb', 2, $missing) \
             YIELD node, score RETURN node",
            "$missing",
        ),
        (
            "CALL db.index.vector.queryNodes($idx, 2, [1.0, 0.0]) \
             YIELD node, score RETURN node",
            "$idx",
        ),
    ] {
        match bind_search(q) {
            Err(BindError::Unsupported(m)) | Err(BindError::Invalid(m)) => {
                assert!(m.contains(needle), "{q}: {m}");
            }
            other => panic!("{q}: expected named refusal, got {other:?}"),
        }
    }
}

/// #1678 rework (review ask 2/4): an argument reading a variable of the
/// incoming rows would need a per-row top-k the index_usable SQL cannot
/// express — it is refused loudly, never silently global.
#[test]
fn in_query_search_row_varying_arguments_are_refused() {
    for q in [
        "UNWIND [[1.0, 0.0]] AS v \
         CALL db.index.vector.queryNodes('article-emb', 2, v) \
         YIELD node, score RETURN node",
        "UNWIND [2] AS k \
         CALL db.index.vector.queryNodes('article-emb', k, [1.0, 0.0]) \
         YIELD node, score RETURN node",
        "UNWIND ['article-emb'] AS idx \
         CALL db.index.vector.queryNodes(idx, 2, [1.0, 0.0]) \
         YIELD node, score RETURN node",
        "WITH 'graph' AS text \
         CALL db.index.fulltext.queryNodes('article-text', text) \
         YIELD node, score RETURN node",
        "WITH 'article-text' AS idx \
         CALL db.index.fulltext.queryNodes(idx, 'graph') \
         YIELD node, score RETURN node",
    ] {
        match bind_search(q) {
            Err(BindError::Unsupported(m)) | Err(BindError::Invalid(m)) => {
                assert!(
                    m.contains("db.index."),
                    "{q}: refusal must name the procedure: {m}"
                );
            }
            other => panic!("{q}: expected named refusal, got {other:?}"),
        }
    }
}

#[test]
fn uuid_base64_binds_as_a_string_literal() {
    // Evaluated once when the expression binds, never per row (#1585).
    let s = ok("RETURN apoc.create.uuidBase64() AS id");
    let BoundOp::Project { projection, .. } = &s.plan else {
        panic!("{:?}", s.plan)
    };
    match &projection.items[0].expr {
        LogicalExpr::Literal(crate::query_planner::logical_expr::Literal::String(v)) => {
            assert_eq!(v.len(), 24, "base64 of a UUID's 16 bytes: {v}");
            assert!(v
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/' || c == '='));
        }
        other => panic!("expected a string literal, got {other:?}"),
    }
    // A second binding draws a second value.
    let s2 = ok("RETURN apoc.create.uuidBase64() AS id");
    let BoundOp::Project { projection: p2, .. } = &s2.plan else {
        panic!("{:?}", s2.plan)
    };
    assert_ne!(projection.items[0].expr, p2.items[0].expr);
}
