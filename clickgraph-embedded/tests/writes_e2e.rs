//! End-to-end tests for embedded-mode Cypher writes (Phase 3).
//!
//! Exercises the full pipeline:
//!
//!   the executor gate (chdb only) → `bound_plan::write::plan_write`
//!     → write_to_sql → chdb execution → read-back verification
//!
//! Unlike `chdb_e2e.rs`, these tests use a *writable* schema (no `source:`
//! field) so the data_loader emits `CREATE TABLE` instead of `CREATE VIEW`.
//!
//! **Gating**: Skipped by default. Set `CLICKGRAPH_CHDB_TESTS=1` to run.
//! Requires the `embedded` feature (uses `Database::new` which loads chdb).
//! chdb supports only one session per process, so these run in their own
//! integration-test binary (separate from `chdb_e2e.rs`).

#![cfg(feature = "embedded")]

use std::sync::LazyLock;

use clickgraph_embedded::{Connection, Database, SystemConfig};

fn chdb_tests_enabled() -> bool {
    std::env::var("CLICKGRAPH_CHDB_TESTS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

struct WritesFixture {
    _dir: tempfile::TempDir,
    db: Database,
}

static FIXTURE: LazyLock<&'static WritesFixture> = LazyLock::new(|| {
    let dir = tempfile::tempdir().expect("temp dir");

    // Writable schema — no `source:` fields, so the data_loader emits
    // CREATE TABLE with the lightweight-UPDATE block-tracking SETTINGS.
    let schema_yaml = r#"name: writes_e2e
graph_schema:
  nodes:
    - label: Person
      database: default
      table: persons
      node_id: person_id
      type: string
      property_mappings:
        person_id: person_id
        name: full_name
        age: age
        score: score
        h: h
        hm: hm
        f1: f1
        f2: f2
        f3: f3
        b1: b1
        n1: n1
        born: born
        l1: l1
      property_types:
        born: date
  edges:
    - type: KNOWS
      database: default
      table: knows
      from_node: Person
      to_node: Person
      from_id: from_person_id
      to_id: to_person_id
      property_mappings:
        since: since_year
"#;

    let schema_path = dir.path().join("schema.yaml");
    std::fs::write(&schema_path, schema_yaml).expect("write schema.yaml");

    let db = Database::new(&schema_path, SystemConfig::default()).expect("open chdb database");
    Box::leak(Box::new(WritesFixture { _dir: dir, db }))
});

fn conn() -> Option<Connection<'static>> {
    if !chdb_tests_enabled() {
        eprintln!("  [skipped] set CLICKGRAPH_CHDB_TESTS=1 to run write e2e tests");
        return None;
    }
    Some(Connection::new(&FIXTURE.db).unwrap())
}

#[test]
fn create_node_then_match_back() {
    let Some(conn) = conn() else { return };

    let mut counters = conn
        .query("CREATE (a:Person {person_id: 'u1', name: 'Alice', age: 30})")
        .expect("CREATE");
    let row = counters.next().unwrap();
    assert_eq!(row.get("nodes_created").unwrap().as_i64(), Some(1));

    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'u1' RETURN a.name, a.age")
        .expect("MATCH back");
    let row = result.next().unwrap();
    assert_eq!(row.get("a.name").unwrap().as_str(), Some("Alice"));
    assert_eq!(row.get("a.age").unwrap().as_i64(), Some(30));
}

#[test]
fn set_property_changes_value() {
    let Some(conn) = conn() else { return };

    conn.query("CREATE (a:Person {person_id: 'u2', name: 'Bob', age: 25})")
        .expect("CREATE");
    conn.query("MATCH (a:Person) WHERE a.person_id = 'u2' SET a.age = 26")
        .expect("SET");

    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'u2' RETURN a.age")
        .expect("MATCH back");
    let row = result.next().unwrap();
    assert_eq!(row.get("a.age").unwrap().as_i64(), Some(26));
}

#[test]
fn delete_removes_node() {
    let Some(conn) = conn() else { return };

    conn.query("CREATE (a:Person {person_id: 'u3', name: 'Charlie'})")
        .expect("CREATE");
    conn.query("MATCH (a:Person) WHERE a.person_id = 'u3' DELETE a")
        .expect("DELETE");

    let result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'u3' RETURN count(a) AS cnt")
        .expect("count back");
    let row = result.into_iter().next().unwrap();
    assert_eq!(row.get("cnt").unwrap().as_i64(), Some(0));
}

#[test]
fn remove_property_sets_null() {
    let Some(conn) = conn() else { return };

    conn.query("CREATE (a:Person {person_id: 'u4', name: 'Diana', age: 28})")
        .expect("CREATE");
    conn.query("MATCH (a:Person) WHERE a.person_id = 'u4' REMOVE a.age")
        .expect("REMOVE");

    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'u4' RETURN a.age")
        .expect("MATCH back");
    let row = result.next().unwrap();
    // After REMOVE, `a.age` should be NULL.
    assert!(row.get("a.age").unwrap().is_null());
}

// ---- S13a: a write of several statements works on a snapshot of the
// MATCH's records (review of PR #1437) ----

/// An integer read back (an Int64 reads back as a string: #1436).
fn int(row: &clickgraph_embedded::Row, column: &str) -> i64 {
    let v = row.get(column).expect("column");
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("{column} is not an integer: {v:?}"))
}

fn count(conn: &Connection<'_>, cypher: &str) -> i64 {
    let mut result = conn.query(cypher).expect("count query");
    int(&result.next().expect("a row"), "c")
}

fn person(conn: &Connection<'_>, id: &str, age: i64) {
    conn.query(&format!(
        "CREATE (a:Person {{person_id: '{id}', name: '{id}', age: {age}}})"
    ))
    .expect("CREATE");
}

fn knows(conn: &Connection<'_>, from: &str, to: &str) {
    conn.create_edge("KNOWS", from, to, Default::default())
        .expect("create_edge");
}

/// DETACH DELETE of the nodes a pattern matches: every one, with all its
/// relationships, though deleting the first relationships unmatches them.
#[test]
fn detach_delete_of_matched_nodes_uses_one_snapshot() {
    let Some(conn) = conn() else { return };
    for id in ["sa1", "sa2", "sa3", "sa4"] {
        person(&conn, id, 40);
    }
    knows(&conn, "sa2", "sa1");
    knows(&conn, "sa3", "sa1");
    knows(&conn, "sa4", "sa2");
    knows(&conn, "sa2", "sa3");
    let mut counters = conn
        .query("MATCH (u:Person)-[:KNOWS]->(t:Person) WHERE t.person_id = 'sa1' DETACH DELETE u")
        .expect("DETACH DELETE");
    let row = counters.next().unwrap();
    assert_eq!(int(&row, "nodes_deleted"), 2);
    assert_eq!(int(&row, "relationships_deleted"), 4);
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['sa2', 'sa3'] RETURN count(a) AS c"
        ),
        0
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['sa1', 'sa4'] RETURN count(a) AS c"
        ),
        2
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.person_id STARTS WITH 'sa' \
             RETURN count(*) AS c"
        ),
        0
    );
}

#[test]
fn set_then_delete_deletes() {
    let Some(conn) = conn() else { return };
    person(&conn, "sb1", 40);
    conn.query("MATCH (a:Person) WHERE a.person_id = 'sb1' SET a.age = 1 DELETE a")
        .expect("SET … DELETE");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'sb1' RETURN count(a) AS c"
        ),
        0
    );
}

#[test]
fn detach_delete_of_two_matched_nodes() {
    let Some(conn) = conn() else { return };
    person(&conn, "sc1", 40);
    person(&conn, "sc2", 40);
    knows(&conn, "sc1", "sc2");
    let mut counters = conn
        .query(
            "MATCH (a:Person {person_id: 'sc1'})-[:KNOWS]->(b:Person {person_id: 'sc2'}) \
             DETACH DELETE a, b",
        )
        .expect("DETACH DELETE a, b");
    let row = counters.next().unwrap();
    assert_eq!(int(&row, "nodes_deleted"), 2);
    // Their one relationship, counted once.
    assert_eq!(int(&row, "relationships_deleted"), 1);
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['sc1', 'sc2'] RETURN count(a) AS c"
        ),
        0
    );
}

/// A SET clause reads what the clause before it wrote. (Before
/// #1436's first-value types this set `a.age` from `a.name`'s string;
/// `age` is now an integer column once an integer sets it, so the
/// second SET reads the first's integer instead.)
#[test]
fn set_clauses_apply_in_order() {
    let Some(conn) = conn() else { return };
    person(&conn, "sd1", 30);
    conn.query("MATCH (a:Person) WHERE a.person_id = 'sd1' SET a.age = 31 SET a.age = a.age + 1")
        .expect("two SET clauses");
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'sd1' RETURN a.age AS v")
        .expect("read back");
    assert_eq!(result.next().unwrap().get("v").unwrap().as_i64(), Some(32));
}

/// #1436: an integer first value makes `age` an integer column, so
/// a later string write to it — by Cypher or by `create_node` — is
/// an error and writes nothing; the integer value is still there.
#[test]
fn mismatched_property_type_writes_nothing() {
    let Some(conn) = conn() else { return };
    person(&conn, "tv1", 30);
    let err = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'tv1' SET a.age = 'old'")
        .expect_err("a string into the integer age column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    // The direct API goes through the same check.
    let mut props = std::collections::HashMap::new();
    props.insert(
        "person_id".to_string(),
        clickgraph_embedded::Value::String("tv2".to_string()),
    );
    props.insert(
        "age".to_string(),
        clickgraph_embedded::Value::String("old".to_string()),
    );
    let err = conn
        .create_node("Person", props)
        .expect_err("create_node mismatch");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['tv1', 'tv2'] RETURN count(a) AS c"
        ),
        1,
        "tv1 kept, tv2 never written"
    );
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'tv1' RETURN a.age")
        .expect("read back");
    assert_eq!(
        result.next().unwrap().get("a.age").unwrap().as_i64(),
        Some(30)
    );
}

/// #1665: a computed SET value is typed before writing — a string
/// column into the integer `age`, or the float `score` into it, is
/// an error and writes nothing; a computed integer into `age` is
/// fine, and into the float `score` it widens. (`score`'s first
/// value, in-thread below, is the float 1.5 that sets its type;
/// no other test writes `score`.)
#[test]
fn computed_set_values_are_type_checked() {
    let Some(conn) = conn() else { return };
    person(&conn, "ct1", 30);
    conn.query("CREATE (a:Person {person_id: 'ct2', name: 'ct2', age: 40, score: 1.5})")
        .expect("CREATE with a float score");

    let err = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'ct1' SET a.age = a.name")
        .expect_err("a computed string into the integer age column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert!(err.to_string().contains("has string"), "{err}");

    let err = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'ct2' SET a.age = a.score")
        .expect_err("a computed float into the integer age column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert!(err.to_string().contains("has float"), "{err}");

    // The refused computed writes changed nothing.
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'ct1' AND a.age = 30 RETURN count(a) AS c"
        ),
        1
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'ct2' AND a.age = 40 RETURN count(a) AS c"
        ),
        1
    );

    conn.query("MATCH (a:Person) WHERE a.person_id = 'ct1' SET a.age = a.age + 1")
        .expect("a computed integer into the integer age column");
    conn.query("MATCH (a:Person) WHERE a.person_id = 'ct2' SET a.score = a.age + 1")
        .expect("a computed integer widens into the float score column");

    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'ct1' RETURN a.age AS v")
        .expect("read back age");
    assert_eq!(result.next().unwrap().get("v").unwrap().as_i64(), Some(31));
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'ct2' RETURN a.score AS v")
        .expect("read back score");
    let score = result.next().unwrap().get("v").unwrap().clone();
    let score = score
        .as_f64()
        .or_else(|| score.as_i64().map(|v| v as f64))
        .expect("score is numeric");
    assert_eq!(score, 41.0);
}

/// A CREATE in a statement that reads rows takes what the same CREATE of
/// literals takes (#1681): text that spells a date into a date column,
/// text that does not is an error, and a list into an undeclared column is
/// its text and sets no type.
#[test]
fn create_from_rows_takes_date_text_and_lists_as_literals_are_taken() {
    let Some(conn) = conn() else { return };
    let read = |id: &str, property: &str| {
        let q = format!("MATCH (a:Person) WHERE a.person_id = '{id}' RETURN a.{property} AS v");
        let mut result = conn.query(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
        format!("{:?}", result.next().expect("one row").get("v").unwrap())
    };
    conn.query("CREATE (:Person {person_id: 'rowdate0', born: '2024-03-15', l1: [1, 2]})")
        .expect("literals");
    for (id, rows, value) in [
        ("rowdate1", "UNWIND ['2024-03-15'] AS s", "s"),
        ("rowdate2", "UNWIND [1] AS x", "'2024-03-15'"),
        ("rowdate3", "UNWIND ['2024-03-15'] AS s", "date(s)"),
    ] {
        let create = format!("{rows} CREATE (:Person {{person_id: '{id}', born: {value}}})");
        conn.query(&create)
            .unwrap_or_else(|e| panic!("{create}: {e}"));
        assert_eq!(read(id, "born"), read("rowdate0", "born"), "{create}");
    }
    conn.query("UNWIND [1] AS x CREATE (:Person {person_id: 'rowdate4', l1: [x, 2]})")
        .expect("a list into an undeclared column");
    assert_eq!(read("rowdate4", "l1"), read("rowdate0", "l1"));
    let err = conn
        .query(
            "UNWIND ['2024-03-15', 'soon'] AS s CREATE (:Person {person_id: 'rowdate_' + s, born: s})",
        )
        .expect_err("text that is no date into a date column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id STARTS WITH 'rowdate_' RETURN count(a) AS c"
        ),
        0,
        "nothing written"
    );
}

/// #1665b: CREATE values sourced from a variable or a column are typed
/// before writing, per record, with whole-statement atomicity (the
/// statement validates before any INSERT runs, as every other write):
/// a string unwound or read off another node into the integer `age`
/// is an error and writes nothing; integers unwound into the
/// undeclared `h` set its type on the first row (read back as
/// integers, a later string mismatches by the existing rule); a
/// mixed unwound list into the undeclared `hm` errors on the later
/// row with nothing written; NULL stays allowed; a same-type
/// cross-node CREATE runs. (`h`/`hm` are written only here.)
#[test]
fn create_values_from_variables_and_columns_are_type_checked() {
    let Some(conn) = conn() else { return };
    person(&conn, "cv1", 30);

    // Row 1: UNWIND strings into the integer age.
    let err = conn
        .query("UNWIND ['a', 'b'] AS s CREATE (:Person {person_id: 'cv_r1_' + s, age: s})")
        .expect_err("a string unwound into the integer age column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert!(err.to_string().contains("has string"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id STARTS WITH 'cv_r1_' RETURN count(a) AS c"
        ),
        0,
        "nothing written"
    );

    // Row 2: a cross-node string into the integer age.
    let err = conn
        .query(
            "MATCH (p:Person) WHERE p.person_id = 'cv1' \
             CREATE (:Person {person_id: 'cv2', age: p.name})",
        )
        .expect_err("a computed string into the integer age column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'cv2' RETURN count(a) AS c"
        ),
        0,
        "nothing written"
    );

    // Same-type cross-node CREATE runs.
    conn.query(
        "MATCH (p:Person) WHERE p.person_id = 'cv1' \
         CREATE (:Person {person_id: 'cv3', age: p.age})",
    )
    .expect("an integer read off a node into the integer age column");
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'cv3' RETURN a.age AS v")
        .expect("read back");
    assert_eq!(result.next().unwrap().get("v").unwrap().as_i64(), Some(30));

    // NULL read off a node into the integer age stays allowed.
    conn.query("CREATE (a:Person {person_id: 'cv_null', name: 'cv_null'})")
        .expect("CREATE with no age");
    conn.query(
        "MATCH (p:Person) WHERE p.person_id = 'cv_null' \
         CREATE (:Person {person_id: 'cv_n1', age: p.age})",
    )
    .expect("NULL into the integer age column");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'cv_n1' RETURN count(a) AS c"
        ),
        1
    );

    // Row 3: unwound integers set the undeclared `h` on the first row.
    conn.query("UNWIND [3, 4] AS i CREATE (:Person {person_id: 'cv_u' + toString(i), h: i})")
        .expect("integers unwound into the undeclared h");
    let mut result = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id IN ['cv_u3', 'cv_u4'] \
             RETURN a.h AS v ORDER BY a.person_id",
        )
        .expect("read back h");
    assert_eq!(result.next().unwrap().get("v").unwrap().as_i64(), Some(3));
    assert_eq!(result.next().unwrap().get("v").unwrap().as_i64(), Some(4));
    // A later string into the now-integer h mismatches (existing rule).
    let err = conn
        .query("CREATE (a:Person {person_id: 'cv_u9', h: 'x'})")
        .expect_err("a string into the integer h column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");

    // Mixed unwound list into the undeclared `hm`: the later string
    // errors, and the whole statement writes nothing.
    let err = conn
        .query("UNWIND [5, 'x'] AS i CREATE (:Person {person_id: 'cv_m' + toString(i), hm: i})")
        .expect_err("a mixed list into an undeclared column");
    assert!(err.to_string().contains("property type mismatch"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id STARTS WITH 'cv_m' RETURN count(a) AS c"
        ),
        0,
        "nothing written (whole statement)"
    );
}

/// #1681 review rows: CREATE…SELECT values are typed by
/// `DESCRIBE TABLE (<select>)`, never by reading the rows back as
/// JSON (which turned `30.0` into an integer, `inf` into NULL and a
/// Bool into 0/1, and cost seconds per large write). Each row uses
/// its own undeclared column (`f1`/`f2`/`f3`/`b1`/`n1`), written
/// only here. The 200k row asserts completion under a loose 60 s
/// bound (the INSERT…SELECT itself is sub-second on the review
/// machine; this bound only catches a read-back regression, it is
/// not a perf gate) plus the exact row count.
#[test]
fn create_select_values_take_describe_types() {
    let Some(conn) = conn() else { return };
    let numeric = |v: &clickgraph_embedded::Value| -> f64 {
        v.as_f64()
            .or_else(|| v.as_i64().map(|i| i as f64))
            .unwrap_or_else(|| panic!("{v:?} is not numeric"))
    };

    // UNWIND [1.0, 2.5] into the undeclared f1: DESCRIBE says
    // Float64, so both are stored (a JSON-read first value 1 would
    // have set an integer column and refused the 2.5).
    conn.query(
        "UNWIND [1.0, 2.5] AS f CREATE (:Person {person_id: 'dt_f1_' + toString(f), f1: f})",
    )
    .expect("floats unwound into undeclared f1");
    let mut result = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id IN ['dt_f1_1', 'dt_f1_2.5'] \
             RETURN a.f1 AS v ORDER BY a.person_id",
        )
        .expect("read back f1");
    assert_eq!(numeric(result.next().unwrap().get("v").unwrap()), 1.0);
    assert_eq!(numeric(result.next().unwrap().get("v").unwrap()), 2.5);

    // A source score of 30.0 copied into the undeclared f2: DESCRIBE
    // of the select is Float64 (the column's type), so f2 becomes a
    // float column even though the value spells `30` in JSON — and
    // a later literal 2.5 is stored, not refused. The source is
    // seeded by an unwound float computation (30.5 - 0.5), not a
    // bare `score: 30.0` literal: a whole-number float literal's
    // first-value classification follows its SQL spelling (`30` →
    // integer, the pre-existing literal path), which would race
    // `computed_set_values_are_type_checked`'s 1.5 for which type
    // `score` takes. Either order now sets/checks Float64, and the
    // stored value is exactly 30.0.
    conn.query(
        "UNWIND [30.5] AS s \
         CREATE (:Person {person_id: 'dt_src', name: 'dt_src', age: 30, score: s - 0.5})",
    )
    .expect("source node with a whole-number float score");
    conn.query(
        "MATCH (p:Person) WHERE p.person_id = 'dt_src' \
         CREATE (:Person {person_id: 'dt_copy', f2: p.score})",
    )
    .expect("30.0 copied into undeclared f2");
    conn.query("CREATE (a:Person {person_id: 'dt_half', f2: 2.5})")
        .expect("2.5 into the float f2 column");
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'dt_half' RETURN a.f2 AS v")
        .expect("read back f2");
    assert_eq!(numeric(result.next().unwrap().get("v").unwrap()), 2.5);

    // p.score / 0.0 stored into the undeclared f3 is inf, not NULL:
    // the value never crosses JSON on the way in.
    conn.query(
        "MATCH (p:Person) WHERE p.person_id = 'dt_src' \
         CREATE (:Person {person_id: 'dt_inf', f3: p.score / 0.0})",
    )
    .expect("inf into undeclared f3");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'dt_inf' AND a.f3 > 1e307 RETURN count(a) AS c"
        ),
        1,
        "f3 holds a huge non-NULL value"
    );
    // Read back through toString: a bare float read-back crosses
    // the executor's JSONEachRow read path, which spells inf as
    // Null for every read (pre-existing, unrelated to this write
    // path — the predicate above already proves the stored value).
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'dt_inf' RETURN toString(a.f3) AS v")
        .expect("read back f3");
    let inf = result.next().unwrap().get("v").unwrap().clone();
    assert!(
        matches!(inf.as_str(), Some("inf" | "Infinity" | "+inf")),
        "f3 read back as inf, got {inf:?}"
    );

    // p.age > 7 into the undeclared b1: DESCRIBE says Nullable(Bool),
    // so the column is Bool and the values read back true/false,
    // not 0/1.
    conn.query("CREATE (a:Person {person_id: 'dt_young', name: 'dt_young', age: 5})")
        .expect("young source node");
    conn.query(
        "MATCH (p:Person) WHERE p.person_id = 'dt_src' \
         CREATE (:Person {person_id: 'dt_b1', b1: p.age > 7})",
    )
    .expect("true into undeclared b1");
    conn.query(
        "MATCH (p:Person) WHERE p.person_id = 'dt_young' \
         CREATE (:Person {person_id: 'dt_b0', b1: p.age > 7})",
    )
    .expect("false into undeclared b1");
    let bool_of = |id: &str| -> bool {
        let mut result = conn
            .query(&format!(
                "MATCH (a:Person) WHERE a.person_id = '{id}' RETURN a.b1 AS v"
            ))
            .expect("read back b1");
        let v = result.next().unwrap().get("v").unwrap().clone();
        v.as_bool()
            .or_else(|| match v.as_str() {
                Some("true") => Some(true),
                Some("false") => Some(false),
                _ => None,
            })
            .unwrap_or_else(|| panic!("b1 read back neither Bool nor bool text: {v:?}"))
    };
    assert!(bool_of("dt_b1"), "age 30 > 7 reads back true");
    assert!(!bool_of("dt_b0"), "age 5 > 7 reads back false");

    // 200,000 unwound rows in one CREATE…SELECT: completes (bound
    // above) with every row inserted; no row is materialized in Rust.
    let start = std::time::Instant::now();
    conn.query(
        "UNWIND range(0, 199999) AS i \
         CREATE (:Person {person_id: 'dt_p_' + toString(i), n1: i})",
    )
    .expect("200k unwound CREATE");
    let elapsed = start.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(60),
        "200k CREATE…SELECT took {elapsed:?}"
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id STARTS WITH 'dt_p_' RETURN count(a) AS c"
        ),
        200_000
    );
}

/// A node with relationships is not deleted without DETACH (Neo4j's rule):
/// the statement fails and nothing changes.
#[test]
fn delete_of_a_connected_node_is_refused() {
    let Some(conn) = conn() else { return };
    person(&conn, "se1", 40);
    person(&conn, "se2", 40);
    knows(&conn, "se1", "se2");
    let err = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'se2' DELETE a")
        .expect_err("a connected node");
    assert!(err.to_string().contains("still has relationships"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'se2' RETURN count(a) AS c"
        ),
        1
    );
}

/// DETACH DELETE of one node and DELETE of another in one statement: the
/// second's only relationship is the first's, which the statement deletes
/// (Neo4j checks at commit: it succeeds); with another relationship it
/// fails, and nothing changes.
#[test]
fn detach_and_delete_in_one_statement() {
    let Some(conn) = conn() else { return };
    person(&conn, "sf1", 40);
    person(&conn, "sf2", 40);
    knows(&conn, "sf1", "sf2");
    conn.query(
        "MATCH (a:Person {person_id: 'sf1'})-[:KNOWS]->(b:Person {person_id: 'sf2'}) \
         DETACH DELETE a DELETE b",
    )
    .expect("b's only relationship is a's");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['sf1', 'sf2'] RETURN count(a) AS c"
        ),
        0
    );
    person(&conn, "sg1", 40);
    person(&conn, "sg2", 40);
    person(&conn, "sg3", 40);
    knows(&conn, "sg1", "sg2");
    knows(&conn, "sg3", "sg2");
    let err = conn
        .query(
            "MATCH (a:Person {person_id: 'sg1'})-[:KNOWS]->(b:Person {person_id: 'sg2'}) \
             DETACH DELETE a DELETE b",
        )
        .expect_err("b also has sg3's relationship");
    assert!(err.to_string().contains("still has relationships"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['sg1', 'sg2'] RETURN count(a) AS c"
        ),
        2
    );
}

/// Cypher sets a value once per record: a SET reading the node's own
/// property of a node in several records is refused (one UPDATE would set
/// it once); a constant one is the same either way.
#[test]
fn set_of_a_node_in_several_records() {
    let Some(conn) = conn() else { return };
    for id in ["sh0", "sh1", "sh2"] {
        person(&conn, id, 40);
    }
    knows(&conn, "sh1", "sh0");
    knows(&conn, "sh2", "sh0");
    let err = conn
        .query(
            "MATCH (u:Person)-[:KNOWS]->(t:Person) WHERE t.person_id = 'sh0' \
             SET t.name = t.name + 'x'",
        )
        .expect_err("t is in two records");
    assert!(
        err.to_string().contains("several of the MATCH's records"),
        "{err}"
    );
    conn.query(
        "MATCH (u:Person)-[:KNOWS]->(t:Person) WHERE t.person_id = 'sh0' SET t.name = 'same'",
    )
    .expect("a constant");
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'sh0' RETURN a.name AS n")
        .expect("read back");
    assert_eq!(
        result.next().unwrap().get("n").unwrap().as_str(),
        Some("same")
    );
    // A list comprehension's variable is the value's own.
    conn.query(
        "MATCH (a:Person) WHERE a.person_id = 'sh1' \
         SET a.name = toString(size([x IN [1, 2, 3] WHERE x > 1]))",
    )
    .expect("a comprehension");
}

// ---- S13b: CREATE on the bound plan ----

/// `MATCH … CREATE`: one node per record, its values read in the record.
#[test]
fn match_create_creates_one_node_per_record() {
    let Some(conn) = conn() else { return };
    person(&conn, "ca1", 40);
    person(&conn, "ca2", 41);
    let mut counters = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id IN ['ca1', 'ca2'] \
             CREATE (c:Person {person_id: a.person_id + '_copy', name: a.name})",
        )
        .expect("MATCH … CREATE");
    assert_eq!(int(&counters.next().unwrap(), "nodes_created"), 2);
    let mut result = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id IN ['ca1_copy', 'ca2_copy'] \
             RETURN a.person_id AS id, a.name AS n ORDER BY id",
        )
        .expect("read back");
    let first = result.next().unwrap();
    assert_eq!(first.get("id").unwrap().as_str(), Some("ca1_copy"));
    assert_eq!(first.get("n").unwrap().as_str(), Some("ca1"));
    let second = result.next().unwrap();
    assert_eq!(second.get("id").unwrap().as_str(), Some("ca2_copy"));
    // No record: no node.
    let mut counters = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id = 'nobody' CREATE (:Person {person_id: 'never'})",
        )
        .expect("no record");
    assert_eq!(int(&counters.next().unwrap(), "nodes_created"), 0);
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'never' RETURN count(a) AS c"
        ),
        0
    );
}

/// Several nodes in one CREATE clause.
#[test]
fn create_of_several_nodes() {
    let Some(conn) = conn() else { return };
    let mut counters = conn
        .query("CREATE (:Person {person_id: 'cb1', name: 'x'}), (:Person {person_id: 'cb2', name: 'y'})")
        .expect("CREATE of two");
    assert_eq!(int(&counters.next().unwrap(), "nodes_created"), 2);
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['cb1', 'cb2'] RETURN count(a) AS c"
        ),
        2
    );
}

/// A CREATE value reading a node an earlier SET of the statement changed
/// is refused before anything is written (the records are a snapshot: it
/// would read the old value; Neo4j reads the new one).
#[test]
fn create_reading_a_changed_node_is_refused() {
    let Some(conn) = conn() else { return };
    person(&conn, "cc1", 50);
    let err = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id = 'cc1' SET a.name = 'changed' \
             CREATE (:Person {person_id: 'cc2', name: a.name})",
        )
        .expect_err("reads a changed node");
    assert!(err.to_string().contains("an earlier SET"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'cc2' RETURN count(a) AS c"
        ),
        0
    );
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'cc1' RETURN a.name AS n")
        .expect("read back");
    assert_eq!(
        result.next().unwrap().get("n").unwrap().as_str(),
        Some("cc1")
    );
}

// ---- S13c: SET / REMOVE … RETURN on the bound plan ----

/// RETURN after SET reads the matched records with their new values.
#[test]
fn set_then_return_reads_the_new_values() {
    let Some(conn) = conn() else { return };
    person(&conn, "ra1", 40);
    person(&conn, "ra2", 40);
    let mut result = conn
        .query(
            "MATCH (a:Person) WHERE a.person_id IN ['ra1', 'ra2'] SET a.name = 'renamed' \
             RETURN a.person_id AS id, a.name AS n ORDER BY id",
        )
        .expect("SET … RETURN");
    let counters = result.get_write_counters().cloned().expect("counters");
    assert_eq!(counters.get("properties_set"), Some(&2));
    let first = result.next().unwrap();
    assert_eq!(first.get("id").unwrap().as_str(), Some("ra1"));
    assert_eq!(first.get("n").unwrap().as_str(), Some("renamed"));
    let second = result.next().unwrap();
    assert_eq!(second.get("n").unwrap().as_str(), Some("renamed"));
    assert!(result.next().is_none());
}

/// A SET of a property the MATCH reads, then RETURN: refused before any
/// write (re-reading would match other records; Neo4j returns the same
/// ones).
#[test]
fn set_of_a_matched_property_then_return_is_refused() {
    let Some(conn) = conn() else { return };
    person(&conn, "rb1", 40);
    let err = conn
        .query("MATCH (a:Person) WHERE a.name = 'rb1' SET a.name = 'other' RETURN a.person_id")
        .expect_err("re-read would miss it");
    assert!(err.to_string().contains("which the MATCH reads"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.name = 'rb1' RETURN count(a) AS c"
        ),
        1
    );
}

/// Two CREATE clauses; a SET whose read part needs a CTE (a WITH) — its
/// ids read first (chdb's UPDATE resolves no CTE in its subquery).
#[test]
fn create_clauses_and_set_after_with() {
    let Some(conn) = conn() else { return };
    let mut counters = conn
        .query("CREATE (:Person {person_id: 'rc1', name: 'x'}) CREATE (:Person {person_id: 'rc2', name: 'y'})")
        .expect("two CREATE clauses");
    assert_eq!(int(&counters.next().unwrap(), "nodes_created"), 2);
    conn.query(
        "MATCH (a:Person) WHERE a.person_id IN ['rc1', 'rc2'] WITH a WHERE a.name = 'x' \
         SET a.name = 'after_with'",
    )
    .expect("SET after a WITH");
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'rc1' RETURN a.name AS n")
        .expect("read back");
    assert_eq!(
        result.next().unwrap().get("n").unwrap().as_str(),
        Some("after_with")
    );
}

// ---- S13d: DELETE … RETURN as Neo4j ----

/// RETURN after DELETE reads the records as they were: `count(n)` the
/// deleted nodes.
#[test]
fn delete_return_counts_the_deleted() {
    let Some(conn) = conn() else { return };
    person(&conn, "da1", 40);
    person(&conn, "da2", 40);
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id IN ['da1', 'da2'] DELETE a RETURN count(a) AS c")
        .expect("DELETE … RETURN count");
    assert_eq!(int(&result.next().unwrap(), "c"), 2);
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id IN ['da1', 'da2'] RETURN count(a) AS c"
        ),
        0
    );
}

/// A deleted node's properties read by the RETURN: Neo4j's error, before
/// anything is deleted; returned whole: no properties; a NULL of an
/// OPTIONAL MATCH: NULL.
#[test]
fn delete_return_of_the_deleted_node() {
    let Some(conn) = conn() else { return };
    person(&conn, "db1", 40);
    let err = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'db1' DELETE a RETURN a.name")
        .expect_err("reads a deleted node");
    assert!(
        err.to_string().contains("deleted in this transaction"),
        "{err}"
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'db1' RETURN count(a) AS c"
        ),
        1
    );
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'db1' DELETE a RETURN a")
        .expect("returned whole");
    let row = result.next().expect("one row");
    for column in result.get_column_names().to_vec() {
        let v = row.get(&column).expect("a column");
        assert!(v.is_null(), "{column} = {v:?}");
    }
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'db1' RETURN count(a) AS c"
        ),
        0
    );
    let mut result = conn
        .query("OPTIONAL MATCH (a:Person {person_id: 'nobody'}) DELETE a RETURN a.name AS n")
        .expect("a NULL record");
    assert!(result.next().unwrap().get("n").unwrap().is_null());
}

/// A node of another variable read by the RETURN after a DELETE: Neo4j's
/// error when it is a deleted one (the same node, or one another record
/// deletes), before anything is deleted; a node that is not: read.
#[test]
fn delete_return_of_another_variable() {
    let Some(conn) = conn() else { return };
    for id in ["dc1", "dc2", "dc3"] {
        person(&conn, id, 40);
    }
    // dc1 -> dc2 -> dc3: the second record's `b` is the first's `a`.
    knows(&conn, "dc1", "dc2");
    knows(&conn, "dc2", "dc3");
    let err = conn
        .query(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.person_id IN ['dc1', 'dc2'] \
             DETACH DELETE a RETURN b.name AS n",
        )
        .expect_err("dc2 is deleted by the second record");
    assert!(
        err.to_string().contains("deleted in this transaction"),
        "{err}"
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id STARTS WITH 'dc' RETURN count(a) AS c"
        ),
        3
    );
    let mut result = conn
        .query(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.person_id = 'dc1' \
             DETACH DELETE a RETURN b.name AS n",
        )
        .expect("dc2 is not deleted");
    assert_eq!(
        result.next().unwrap().get("n").unwrap().as_str(),
        Some("dc2")
    );
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id STARTS WITH 'dc' RETURN count(a) AS c"
        ),
        2
    );
    // In a list: refused, nothing deleted.
    let err = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'dc2' DETACH DELETE a RETURN collect(a) AS l")
        .expect_err("a list of a deleted node");
    assert!(err.to_string().contains("not supported"), "{err}");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'dc2' RETURN count(a) AS c"
        ),
        1
    );
}

/// #1447: a write in a later UNION arm reaches the write planner, which
/// refuses it before anything runs (dispatch read only the first arm, and
/// the read path answered "ClickGraph is read-only"). The `CYPHER` prelude
/// is read and dropped on the write path too.
#[test]
fn a_write_in_a_later_union_arm_is_refused_by_the_write_planner() {
    let Some(conn) = conn() else { return };
    person(&conn, "un1", 40);
    let err = conn
        .query(
            "MATCH (x:Person) RETURN x.name AS n UNION MATCH (y:Person) WHERE \
             y.person_id = 'un1' SET y.name = 'w' RETURN y.name AS n",
        )
        .expect_err("an update in a UNION");
    assert!(
        err.to_string().contains("an updating clause in a UNION"),
        "{err}"
    );
    let mut result = conn
        .query("MATCH (a:Person) WHERE a.person_id = 'un1' RETURN a.name AS n")
        .expect("read back");
    assert_eq!(
        result.next().unwrap().get("n").unwrap().as_str(),
        Some("un1")
    );
    conn.query(
        "CYPHER replan=force MATCH (a:Person) WHERE a.person_id = 'un1' SET a.name = 'un1b'",
    )
    .expect("a prelude before a write");
    assert_eq!(
        count(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'un1' AND a.name = 'un1b' RETURN count(a) AS c"
        ),
        1
    );
}

/// #1373: a long statement is parsed and translated on a thread with the
/// servers' stack, and its SQL runs on chdb from there; a statement of more
/// than 1000 clauses is refused.
#[test]
fn a_long_statement_runs_on_chdb() {
    let Some(conn) = conn() else { return };
    person(&conn, "ls1", 20);
    let chain = |n: usize| {
        format!(
            "MATCH (a:Person) WHERE a.person_id = 'ls1' {}RETURN count(a) AS c",
            "WITH a LIMIT 1000 ".repeat(n)
        )
    };
    // 60 WITHs: 120 clause keywords, past the inline limit; ClickHouse
    // runs at most 100 nested subqueries (`max_subquery_depth`).
    assert_eq!(count(&conn, &chain(60)), 1);
    let err = conn.query(&chain(1200)).expect_err("too many clauses");
    assert!(err.to_string().contains("(at most 1000)"), "{err}");
}
