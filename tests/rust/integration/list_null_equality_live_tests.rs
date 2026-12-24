//! #1478: list `=`/`<>`/`IN` with NULL elements run on a live ClickHouse.
//!
//! The unit tests only see the SQL text; this tier runs the generated
//! `arrayZip` CASE (and its recursion) and asserts Cypher's three-valued
//! answers: NULL where a pair is NULL and none differs.
//!
//! Skipped without `CLICKHOUSE_URL`, like the distinct-key live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::translate::{translate_bound_plan, ReadOptions};

fn schema() -> clickgraph::graph_catalog::graph_schema::GraphSchema {
    // The queries below read no table (`system.one` only): any one-node
    // schema gives the pipeline a graph to translate against.
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: live\n      \
         table: users\n      node_id: id\n      property_mappings:\n        id: id\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// Runs `sql` on the live ClickHouse and returns its (JSON) response text.
async fn run(sql: String, what: &str) -> String {
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let response = reqwest::Client::new()
        .post(format!("{url}/?default_format=JSON"))
        .query(&[
            ("user", std::env::var("CLICKHOUSE_USER").unwrap_or_default()),
            (
                "password",
                std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default(),
            ),
        ])
        .body(sql)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{what}: {text}");
    text
}

/// The rows of `cypher`'s generated SQL, as ClickHouse's JSON.
async fn rows(cypher: &str) -> Vec<Value> {
    let sql = translate_bound_plan(cypher, &schema(), &ReadOptions::default())
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .sql;
    let json: Value = serde_json::from_str(&run(sql, cypher).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

/// #1478: the issue repro answers NULL four times, as Neo4j does (today:
/// `true, false, false, false`).
#[tokio::test]
async fn list_equality_with_null_elements_is_null_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let q = "UNWIND [1] AS u WITH [y IN [1,null] | y] AS a, [y IN [1,2] | y] AS b \
             RETURN a = [y IN [1,null] | y] AS e1, a = b AS e2, a IN [b] AS e3, \
             [1,3] IN [y IN [[1,2],[1,null]] | y] AS e6";
    let got = rows(q).await;
    assert_eq!(got.len(), 1, "{q}: {got:?}");
    for col in ["e1", "e2", "e3", "e6"] {
        assert_eq!(got[0][col], Value::Null, "{q} {col}: {:?}", got[0]);
    }
}

/// #1478: without NULL elements the CASE answers as plain equality would.
#[tokio::test]
async fn list_equality_without_null_elements_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let q = "UNWIND [[1, 2]] AS a RETURN a = [1, 2] AS t, a = [1, 3] AS f, \
             a <> [1, 3] AS n, a IN [[1, 2]] AS i, a NOT IN [[1, 3]] AS ni";
    let got = rows(q).await;
    assert_eq!(got.len(), 1, "{q}: {got:?}");
    for (col, want) in [
        ("t", Value::Bool(true)),
        ("f", Value::Bool(false)),
        ("n", Value::Bool(true)),
        ("i", Value::Bool(true)),
        ("ni", Value::Bool(true)),
    ] {
        assert_eq!(got[0][col], want, "{q} {col}: {:?}", got[0]);
    }
    // Literal lists too (the print-time fold, untouched).
    let q = "RETURN [1, 2] = [1, 2] AS t, [1, 2] = [1, 3] AS f, \
             [1, 2] <> [1, 3] AS n, [1, 2] IN [[1, 2]] AS i, [1, null] <> [1, 2] AS z";
    let got = rows(q).await;
    assert_eq!(got.len(), 1, "{q}: {got:?}");
    for (col, want) in [
        ("t", Value::Bool(true)),
        ("f", Value::Bool(false)),
        ("n", Value::Bool(true)),
        ("i", Value::Bool(true)),
        ("z", Value::Null),
    ] {
        assert_eq!(got[0][col], want, "{q} {col}: {:?}", got[0]);
    }
}

/// #1478: NULL elements through a variable, a self-comparison, a nested
/// list and a whole-list NULL (held as `[]`).
#[tokio::test]
async fn list_equality_null_elements_in_variables_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for (q, col, want) in [
        (
            "UNWIND [[1, null]] AS a RETURN a = [1, null] AS e",
            "e",
            Value::Null,
        ),
        (
            "UNWIND [[1, null]] AS a RETURN a = a AS e",
            "e",
            Value::Null,
        ),
        (
            "WITH [y IN [1,null] | y] AS a RETURN a <> [1,2] AS e",
            "e",
            Value::Null,
        ),
        (
            "UNWIND [[[1, null]]] AS a RETURN a = [[1, 2]] AS e",
            "e",
            Value::Null,
        ),
        (
            "UNWIND [[[1, 2]]] AS a RETURN a = [[1, 2]] AS e",
            "e",
            Value::Bool(true),
        ),
        (
            "UNWIND [[1, null]] AS a RETURN a IN [[1, 2]] AS e",
            "e",
            Value::Null,
        ),
    ] {
        let got = rows(q).await;
        assert_eq!(got.len(), 1, "{q}: {got:?}");
        assert_eq!(got[0][col], want, "{q}: {:?}", got[0]);
    }
    // A NULL list held as `[]`: NULL by its source condition. (As a
    // RETURN operand directly: a WITH's raw CASE column is a pre-existing
    // live failure on 25.8, unrelated here.)
    let q = "UNWIND [1, 2] AS x RETURN CASE WHEN x > 1 THEN [x] END = [2] AS e";
    let got = rows(q).await;
    assert_eq!(got.len(), 2, "{q}: {got:?}");
    assert_eq!(got[0]["e"], Value::Null, "{q}: {:?}", got[0]);
    assert_eq!(got[1]["e"], Value::Bool(true), "{q}: {:?}", got[1]);
}
