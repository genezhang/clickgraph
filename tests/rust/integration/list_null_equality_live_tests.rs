//! #1478: list `=`/`<>`/`IN` with NULL elements run on a live ClickHouse.
//!
//! The unit tests only see the SQL text; this tier runs the generated
//! `arrayZip` CASE (and its recursion) and asserts Cypher's
//! three-valued answers: NULL where a pair is NULL and none differs.
//!
//! Skipped without `CLICKHOUSE_URL`, like the distinct-key live tier.

use std::collections::HashMap;

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;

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
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema)
        .map_err(|e| format!("{cypher}: {e}"))?;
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
        // The session every executor runs the SQL in.
        .query(&clickgraph::sql_generator::session_settings())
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

/// #1478 review: shapes the zips refused and main answered: a nested or a
/// mixed list against `[]`, mixed values, a NULL list beside others, and
/// lists nested deeper than the CASE recurses.
#[tokio::test]
async fn list_shapes_main_answered_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let (t, f, null) = (Value::Bool(true), Value::Bool(false), Value::Null);
    for (list, other, want) in [
        ("[[1]]", "[]", &f),
        ("[[]]", "[[1]]", &f),
        ("[[1, 2], [3]]", "[[1, 2], []]", &f),
        ("[[[[[1, 2]]]]]", "[[[[[1, 2]]]]]", &t),
        ("[[[[[1, 2]]]]]", "[[[[[1, 3]]]]]", &f),
    ] {
        let q = format!("UNWIND [{list}] AS a RETURN a = {other} AS e");
        assert_eq!(&rows(&q).await[0]["e"], want, "{q}");
    }
    for (list, other, want) in [
        ("[[1], null]", "[[1], [2]]", &null),
        ("[[1], null]", "[[2], [2]]", &f),
        ("[x IN [1, 'a'] | x]", "[1, 'a']", &t),
        ("[x IN [1, 'a'] | x]", "[1, 'b']", &f),
        ("CASE WHEN 1 > 2 THEN [1] END", "[]", &null),
        ("[x IN [] | x]", "[1]", &f),
        ("[x IN [] WHERE x > 1]", "[]", &t),
    ] {
        let q = format!("WITH {list} AS a RETURN a = {other} AS e");
        let got = rows(&q).await;
        assert_eq!(&got[0]["e"], want, "{q}");
    }
    for (q, want) in [
        ("WITH [1, 2] AS a RETURN a IN [[1, 2], null] AS e", &t),
        (
            "UNWIND [1] AS u RETURN [[u], ['a']] = [[1], ['a']] AS e",
            &t,
        ),
        ("UNWIND [['a', 1]] AS a WITH a RETURN a = ['a', 1] AS e", &t),
        (
            "UNWIND [1] AS u WITH collect({t: [u]}) AS ms \
             RETURN size([m IN ms WHERE m.t = [1]]) = 1 AS e",
            &t,
        ),
        (
            "UNWIND [1] AS u RETURN reduce(s = false, x IN [u, 2] | s OR [x] = [1]) AS e",
            &t,
        ),
    ] {
        let got = rows(q).await;
        assert_eq!(&got[0]["e"], want, "{q}");
    }
}

/// #1664: one bound value as the server's substitution spells it, for the
/// shapes these rows use (numbers, strings, NULL, lists thereof).
fn bind_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(bind_value).collect::<Vec<_>>().join(", ")
        ),
        other => panic!("unsupported live-test parameter: {other}"),
    }
}

/// The rows of `cypher` translated with `params` bound (#1664: the kinds
/// travel with the translation, the values substitute into the SQL, as
/// HTTP `/query` and Bolt do), run on the live ClickHouse.
async fn rows_with_params(
    cypher: &str,
    schema: &clickgraph::graph_catalog::graph_schema::GraphSchema,
    params: &[(&str, Value)],
) -> Vec<Value> {
    let params: HashMap<String, Value> = params
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let (_, stmt) = clickgraph::open_cypher_parser::parse_cypher_statement(cypher).unwrap();
    let sql = clickgraph::translate::translate_read(
        stmt,
        schema,
        clickgraph::translate::ReadOptions {
            cypher: cypher.to_string(),
            parameter_kinds: clickgraph::bound_plan::lower::param_kinds_of(&params),
            ..Default::default()
        },
    )
    .unwrap()
    .sql;
    // Longest names first, so `$l` never eats the head of `$long`.
    let mut names: Vec<&String> = params.keys().collect();
    names.sort_by_key(|k| std::cmp::Reverse(k.len()));
    let mut sql = sql;
    for name in names {
        sql = sql.replace(&format!("${name}"), &bind_value(&params[name]));
    }
    let text = run(sql, cypher).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

/// #1664: the issue's table on a live ClickHouse: a NULL inside a list
/// parameter answers NULL (not false) under `=`, `<>` and `NOT`, and a
/// null-valued parameter element inside a literal list does the same;
/// an empty list parameter keeps the plain comparison (no Code 48).
#[tokio::test]
async fn list_parameter_null_elements_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS ln1664",
        "DROP TABLE IF EXISTS ln1664.tags",
        "CREATE TABLE ln1664.tags (id UInt64, nums Array(Int64)) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO ln1664.tags VALUES (1, [1, 2])",
        "DROP TABLE IF EXISTS ln1664.users",
        "CREATE TABLE ln1664.users (user_id Int64) ENGINE = MergeTree ORDER BY user_id",
        "INSERT INTO ln1664.users VALUES (7)",
    ] {
        run(ddl.to_string(), ddl).await;
    }
    let schema = GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    \
         - label: Tag\n      database: ln1664\n      table: tags\n      node_id: id\n      \
         column_types: {id: UInt64, nums: 'Array(Int64)'}\n      \
         property_mappings: {id: id, nums: nums}\n    \
         - label: User\n      database: ln1664\n      table: users\n      node_id: user_id\n      \
         column_types: {user_id: Int64}\n      property_mappings: {user_id: user_id}\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap();
    let (t, f, null) = (Value::Bool(true), Value::Bool(false), Value::Null);
    // `t.nums = $l`, `l = [1, null]` against `[1, 2]`: NULL, and under
    // `<>` / `NOT` alike. In `[$l]` (`IN` of a list) the same.
    let q = "MATCH (t:Tag) RETURN t.nums = $l AS e, t.nums <> $l AS ne, \
             NOT (t.nums = $l) AS no, t.nums IN [$l] AS i";
    let got = rows_with_params(q, &schema, &[("l", serde_json::json!([1, null]))]).await;
    assert_eq!(got.len(), 1, "{q}: {got:?}");
    for col in ["e", "ne", "no", "i"] {
        assert_eq!(got[0][col], null, "{q} {col}: {:?}", got[0]);
    }
    // `$l = $m`: a NULL pair answers NULL; a differing pair answers first.
    let q = "RETURN $l = $m AS e, $l <> $m AS ne";
    let got = rows_with_params(
        q,
        &schema,
        &[
            ("l", serde_json::json!([1, null])),
            ("m", serde_json::json!([1, 2])),
        ],
    )
    .await;
    assert_eq!(got[0]["e"], null, "{q}: {:?}", got[0]);
    assert_eq!(got[0]["ne"], null, "{q}: {:?}", got[0]);
    let got = rows_with_params(
        q,
        &schema,
        &[
            ("l", serde_json::json!([1, null])),
            ("m", serde_json::json!([9, 2])),
        ],
    )
    .await;
    assert_eq!(got[0]["e"], f, "{q}: {:?}", got[0]);
    assert_eq!(got[0]["ne"], t, "{q}: {:?}", got[0]);
    // Strings pair the same way.
    let got = rows_with_params(
        q,
        &schema,
        &[
            ("l", serde_json::json!(["a", null])),
            ("m", serde_json::json!(["a", "b"])),
        ],
    )
    .await;
    assert_eq!(got[0]["e"], null, "{q}: {:?}", got[0]);
    // `[u.user_id] = [$i]`: NULL for a null `i`, the plain answer else.
    let q = "MATCH (u:User) RETURN [u.user_id] = [$i] AS e";
    for (i, want) in [
        (serde_json::json!(null), &null),
        (serde_json::json!(7), &t),
        (serde_json::json!(8), &f),
    ] {
        let got = rows_with_params(q, &schema, &[("i", i)]).await;
        assert_eq!(&got[0]["e"], want, "{q}: {:?}", got[0]);
    }
    // An empty list parameter is unproved: the plain comparison answers
    // false (the zip would be Code 48 on 25.8).
    let q = "MATCH (t:Tag) RETURN t.nums = $l AS e";
    let got = rows_with_params(q, &schema, &[("l", serde_json::json!([]))]).await;
    assert_eq!(got[0]["e"], f, "{q}: {:?}", got[0]);
    run("DROP TABLE IF EXISTS ln1664.tags".to_string(), "cleanup").await;
    run("DROP TABLE IF EXISTS ln1664.users".to_string(), "cleanup").await;
}
