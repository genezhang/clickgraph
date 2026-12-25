//! #1478: list `=`/`<>`/`IN` with NULL elements run on a live ClickHouse.
//!
//! The unit tests only see the SQL text; this tier runs the generated
//! `arrayZipUnaligned` CASE (and its recursion) and asserts Cypher's
//! three-valued answers: NULL where a pair is NULL and none differs.
//! Two deeply nested shapes are loud (a ClickHouse error) rather than
//! answered; there the pin is correct-or-loud, never silent-wrong.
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
    rows_with(cypher, &schema()).await
}

/// As [`rows`], over `schema`.
async fn rows_with(
    cypher: &str,
    schema: &clickgraph::graph_catalog::graph_schema::GraphSchema,
) -> Vec<Value> {
    match rows_result(cypher, schema).await {
        Ok(rows) => rows,
        Err(e) => panic!("{cypher}: {e}"),
    }
}

/// [`rows_with`] failing as `Err` instead: a shape ClickHouse refuses
/// (loud) rather than answers wrongly.
async fn rows_result(
    cypher: &str,
    schema: &clickgraph::graph_catalog::graph_schema::GraphSchema,
) -> Result<Vec<Value>, String> {
    let sql = translate_bound_plan(cypher, schema, &ReadOptions::default())
        .map_err(|e| format!("{cypher}: {e}"))?
        .sql;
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
        .map_err(|e| e.to_string())?;
    let ok = response.status().is_success();
    let text = response.text().await.map_err(|e| e.to_string())?;
    if !ok {
        return Err(text);
    }
    let json: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
    Ok(json["data"].as_array().unwrap().clone())
}

/// The live ClickHouse's version (`25.8.…` / `26.7.…`).
async fn version() -> String {
    let text = run("SELECT version()".to_string(), "version").await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"][0]["version()"]
        .as_str()
        .unwrap_or_default()
        .to_string()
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

/// #1478 review: lists of different lengths answer by the length arm
/// (previously Code 190 from `arrayZip` on a mismatch).
#[tokio::test]
async fn list_equality_different_lengths_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for (q, want) in [
        (
            "RETURN [y IN [1, 2] | y] = [1] AS e, [y IN [1, 2] | y] <> [1] AS f",
            // (e, f)
            (Value::Bool(false), Value::Bool(true)),
        ),
        (
            "UNWIND [[1, 2]] AS a RETURN a = [1] AS e, a <> [1] AS f, a = [1, 2, 3] AS g",
            (Value::Bool(false), Value::Bool(true)),
        ),
        (
            "RETURN range(1, 3) = [1, 2, 3] AS e, range(1, 3) <> [1, 2] AS f",
            (Value::Bool(true), Value::Bool(true)),
        ),
        (
            // Above the last level (the resized zip).
            "UNWIND [[[1, 2]]] AS a RETURN a = [[1]] AS e",
            (Value::Bool(false), Value::Bool(true)),
        ),
    ] {
        let got = rows(q).await;
        assert_eq!(got.len(), 1, "{q}: {got:?}");
        assert_eq!(got[0]["e"], want.0, "{q}: {:?}", got[0]);
        if got[0].get("f").is_some() {
            assert_eq!(got[0]["f"], want.1, "{q}: {:?}", got[0]);
        }
    }
    let q = "UNWIND [[1, 2]] AS a RETURN a <> [1, 2, 3] AS e";
    let got = rows(q).await;
    assert_eq!(got[0]["e"], Value::Bool(true), "{q}: {:?}", got[0]);
}

/// #1478 review: `[]` against a list, both ways and in a WHERE
/// (previously Code 48 on 25.8 from zipping an empty side).
#[tokio::test]
async fn list_equality_empty_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for (q, col, want) in [
        (
            "UNWIND [[]] AS a RETURN a = [] AS e",
            "e",
            Value::Bool(true),
        ),
        (
            "UNWIND [[]] AS a RETURN a <> [] AS e",
            "e",
            Value::Bool(false),
        ),
        (
            "UNWIND [[1]] AS a RETURN a = [] AS e",
            "e",
            Value::Bool(false),
        ),
        (
            "UNWIND [1, 2] AS x WITH collect(x) AS l RETURN l <> [] AS e",
            "e",
            Value::Bool(true),
        ),
        (
            "UNWIND [1, 2] AS x WITH collect(x) AS l RETURN l = [] AS e",
            "e",
            Value::Bool(false),
        ),
    ] {
        let got = rows(q).await;
        assert_eq!(got.len(), 1, "{q}: {got:?}");
        assert_eq!(got[0][col], want, "{q}: {:?}", got[0]);
    }
    // In a WHERE (a filter keeps only the empty list's row).
    let q = "UNWIND [[1], []] AS a WITH a WHERE a = [] RETURN a AS e";
    let got = rows(q).await;
    assert_eq!(got.len(), 1, "{q}: {got:?}");
    assert_eq!(got[0]["e"], Value::Array(vec![]), "{q}: {:?}", got[0]);

    // The maintainer's shape: an `Array` property against `[]`.
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS ln1478r",
        "DROP TABLE IF EXISTS ln1478r.tags",
        "CREATE TABLE ln1478r.tags (id UInt64, tags Array(String)) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO ln1478r.tags VALUES (1, []), (2, ['a'])",
    ] {
        run(ddl.to_string(), ddl).await;
    }
    let tag_schema = GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Tag\n      database: ln1478r\n      \
         table: tags\n      node_id: id\n      property_mappings: {id: id, tags: tags}\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let q = "MATCH (t:Tag) WHERE t.tags = [] RETURN t.id AS id";
    let got = rows_with(q, &tag_schema).await;
    assert_eq!(got.len(), 1, "{q}: {got:?}");
    assert_eq!(got[0]["id"], Value::from(1), "{q}: {:?}", got[0]);
    run("DROP TABLE IF EXISTS ln1478r.tags".to_string(), "cleanup").await;
}

/// #1478 review: a NULL element of a list of lists, and a nested list
/// against `[]`: correct, or loud — never a silent wrong answer. The
/// NULL-pair query is correct (NULL) where ClickHouse answers it and
/// loud (Code 43) on 25.8; the nested-vs-`[]` query may be loud on both.
#[tokio::test]
async fn nested_null_pair_and_nested_empty_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let v = version().await;
    let q = "WITH [[1], null] AS a RETURN a = [[1], [2]] AS e";
    match rows_result(q, &schema()).await {
        Ok(got) => {
            println!("{q} on {v}: answered {got:?}");
            assert_eq!(
                got[0]["e"],
                Value::Null,
                "{q} on {v} must be NULL, never true/false: {got:?}"
            );
        }
        Err(e) => {
            println!("{q} on {v} refused loudly: {e}");
            assert!(
                v.starts_with("25."),
                "{q} loud on {v} (only 25.8 may refuse it): {e}"
            );
        }
    }
    let q = "UNWIND [[[1]]] AS a RETURN a = [] AS e";
    match rows_result(q, &schema()).await {
        Ok(got) => assert_eq!(
            got[0]["e"],
            Value::Bool(false),
            "{q} on {v} must be false if answered: {got:?}"
        ),
        Err(e) => println!("{q} refused loudly on {v}: {e}"),
    }
}

/// #1478 review: past the depth cap (4) the comparison is loud on live
/// ClickHouse (Code 43, both versions, with and without a NULL at depth
/// 5) rather than answered with the dialect's plain `<>` at the deepest
/// level — the named residual: refused loudly, never silent-wrong.
#[tokio::test]
async fn list_equality_beyond_depth_cap_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for q in [
        "UNWIND [[[[[1, null]]]]] AS a RETURN a = [[[[[1, 2]]]]] AS e",
        "UNWIND [[[[[1, 2]]]]] AS a RETURN a = [[[[[1, 2]]]]] AS e",
    ] {
        match rows_result(q, &schema()).await {
            Ok(got) => panic!("{q}: depth-5 answered {got:?}; expected the loud cap residual"),
            Err(e) => println!("{q} refused loudly past the cap: {e}"),
        }
    }
}
