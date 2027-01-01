//! #1574: a NULL in a mixed-type list is a `Variant` NULL, which `count`
//! counts and `toString` prints as `''`. The element is exported plain;
//! `count`/`count(DISTINCT)`/`collect`/`toString` of it spell
//! present-only, and every other consumer (`coalesce`, `IN`, DISTINCT,
//! ORDER BY, `min`) reads the plain `Variant` as before — this tier is
//! that per-check proof, on the NV fixture of the issue, against a live
//! ClickHouse (25.8 and 26.7).
//!
//! The literal facet (`UNWIND [1, 'a', null]`) must be correct on 25.8;
//! on 26.7 a loud Code 386 stays acceptable (no silent wrong answer on
//! either version is the bar).
//!
//! Skipped without `CLICKHOUSE_URL`, like the distinct-key live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: NV\n      database: live1574\n      \
         table: nv\n      node_id: id\n      property_mappings: {id: id, s: s, n: n}\n    \
         - label: NV2\n      database: live1574\n      table: nv2\n      node_id: id\n      \
         property_mappings: {id: id, v: v}\n      \
         column_types: {id: UInt32, v: 'Array(Variant(Int64, String))'}\n    \
         - label: NC\n      database: live1574\n      table: nc\n      node_id: id\n      \
         property_mappings: {id: id, cnt: cnt, f: f}\n      \
         column_types: {id: UInt32, cnt: 'Nullable(Int64)', f: 'Nullable(Float64)'}\n  edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

/// Runs `sql` on the live ClickHouse. `Err(text)`: it refused the query.
async fn run(sql: &str) -> Result<String, String> {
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
        // The session every executor runs the SQL in (`join_use_nulls`,
        // `use_variant_as_common_type`).
        .query(&clickgraph::sql_generator::session_settings())
        .body(sql.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    match status.is_success() {
        true => Ok(text),
        false => Err(text),
    }
}

async fn run_ok(sql: &str) -> String {
    run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The rows of `cypher`'s generated SQL, as ClickHouse's JSON.
async fn rows(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let text = run_ok(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup() {
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS live1574",
        "DROP TABLE IF EXISTS live1574.nv",
        "CREATE TABLE live1574.nv (id UInt32, s Nullable(String), n Nullable(Int64)) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO live1574.nv VALUES (1, 'a', 10), (2, NULL, NULL), (3, 'c', NULL)",
        "DROP TABLE IF EXISTS live1574.nv2",
        "CREATE TABLE live1574.nv2 (id UInt32, v Array(Variant(Int64, String))) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO live1574.nv2 VALUES \
         (1, [CAST(toInt64(1) AS Variant(Int64, String)), CAST('a' AS Variant(Int64, String)), \
             CAST(NULL AS Variant(Int64, String))]), \
         (2, [CAST('b' AS Variant(Int64, String)), CAST(NULL AS Variant(Int64, String))])",
        "DROP TABLE IF EXISTS live1574.nc",
        "CREATE TABLE live1574.nc (id UInt32, cnt Nullable(Int64), f Nullable(Float64)) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO live1574.nc VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 5, 0.5)",
    ] {
        run_ok(ddl).await;
    }
}

/// One value of a JSON row as text (`10` and `'10'` are one item here).
fn text(v: &Value) -> String {
    match v {
        Value::Null => "\0NULL".to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn sorted_texts(rows: &[Value], col: &str) -> Vec<String> {
    let mut got: Vec<String> = rows.iter().map(|r| text(&r[col])).collect();
    got.sort();
    got
}

#[tokio::test]
async fn unwound_variant_null_reads_as_null_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;

    // The rows themselves: a, 10, NULL, NULL, c, NULL.
    let got = sorted_texts(
        &rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN e").await,
        "e",
    );
    assert_eq!(
        got,
        ["\0NULL", "\0NULL", "\0NULL", "10", "a", "c"],
        "RETURN e"
    );

    // count(e) ignores the NULLs; count(*) counts the rows.
    let got = rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN count(e) AS c, count(*) AS t").await;
    assert_eq!(got.len(), 1, "count row: {got:?}");
    assert_eq!(got[0]["c"], 3, "count(e): {got:?}");
    assert_eq!(got[0]["t"], 6, "count(*): {got:?}");

    // count(DISTINCT e) ignores NULL too.
    let got = rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN count(DISTINCT e) AS c").await;
    assert_eq!(got[0]["c"], 3, "count(DISTINCT e): {got:?}");

    // collect(e) excludes NULLs.
    let got = rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN collect(e) AS c").await;
    let mut collected: Vec<String> = got[0]["c"]
        .as_array()
        .unwrap_or_else(|| panic!("collect(e) not a list: {got:?}"))
        .iter()
        .map(text)
        .collect();
    collected.sort();
    assert_eq!(collected, ["10", "a", "c"], "collect(e): {got:?}");

    // toString(e) is NULL on the NULL rows.
    let got = sorted_texts(
        &rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN toString(e) AS t").await,
        "t",
    );
    assert_eq!(
        got,
        ["\0NULL", "\0NULL", "\0NULL", "10", "a", "c"],
        "toString(e)"
    );

    // coalesce(e, 'x') sees the NULL where ClickHouse builds it (26.7);
    // on 25.8 a Variant and a String have no supertype there — loud
    // Code 386, the accepted trade-off of dropping the Dynamic cast
    // (review), never a silent wrong answer.
    let cypher = "MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN coalesce(e, 'x') AS c";
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    match run(&sql).await {
        Ok(text) => {
            println!("coalesce correct: {cypher}");
            let json: Value = serde_json::from_str(&text).unwrap();
            let data = json["data"].as_array().unwrap().clone();
            let got = sorted_texts(&data, "c");
            assert_eq!(got, ["10", "a", "c", "x", "x", "x"], "coalesce(e, 'x')");
        }
        Err(e) => {
            println!("coalesce loud: {cypher}: Code 386 branch");
            assert!(
                e.contains("386") || e.contains("no supertype"),
                "coalesce refusal must be Code 386, got: {e}"
            );
        }
    }

    // DISTINCT keys the NULL once.
    let got = rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e RETURN DISTINCT e").await;
    let got = sorted_texts(&got, "e");
    assert_eq!(got, ["\0NULL", "10", "a", "c"], "RETURN DISTINCT e");

    // Through a WITH rename the consumers still spell it apart.
    let got = rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e WITH e AS f RETURN count(f) AS c").await;
    assert_eq!(got[0]["c"], 3, "count(f) after WITH rename: {got:?}");
    let got = sorted_texts(
        &rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e WITH e AS f RETURN toString(f) AS t").await,
        "t",
    );
    assert_eq!(
        got,
        ["\0NULL", "\0NULL", "\0NULL", "10", "a", "c"],
        "toString(f) after WITH rename"
    );

    // Directly unwound `Array(Variant(...))` column.
    let got = rows("MATCH (x:NV2) UNWIND x.v AS e RETURN count(e) AS c, count(*) AS t").await;
    assert_eq!(got[0]["c"], 3, "count of Array(Variant) column: {got:?}");
    assert_eq!(got[0]["t"], 5, "count(*) of Array(Variant) column: {got:?}");
    let got = rows("MATCH (x:NV2) UNWIND x.v AS e RETURN toString(e) AS t").await;
    let got = sorted_texts(&got, "t");
    assert_eq!(
        got,
        ["\0NULL", "\0NULL", "1", "a", "b"],
        "toString of Array(Variant) column"
    );

    // Review regression shapes (the Dynamic cast broke these on the plain
    // Variant they must keep working): `IN` over the unwound element,
    // and a one-type list unwound (`RETURN v, count(*)`, `min(v)`).
    let got = sorted_texts(
        &rows("MATCH (x:NV) UNWIND [x.s, x.n] AS e WITH e WHERE e IN ['a', 'c'] RETURN e").await,
        "e",
    );
    assert_eq!(got, ["a", "c"], "e IN ['a','c'] after NV unwind");
    let got = rows("MATCH (x:NV) UNWIND [x.s] AS v RETURN count(v) AS c, count(*) AS t").await;
    assert_eq!(got[0]["c"], 2, "count(v) of one-type list: {got:?}");
    assert_eq!(got[0]["t"], 3, "count(*) of one-type list: {got:?}");
    let got = rows("MATCH (x:NV) UNWIND [x.s] AS v RETURN min(v) AS m").await;
    assert_eq!(got[0]["m"], "a", "min(v) of one-type list: {got:?}");
    let got = sorted_texts(
        &rows("MATCH (x:NV) UNWIND [x.s] AS v RETURN v ORDER BY v").await,
        "v",
    );
    assert_eq!(got, ["\0NULL", "a", "c"], "RETURN v ORDER BY v");

    // The literal facet: correct where ClickHouse builds the list at all
    // (25.8), loud Code 386 at worst (26.7) — never a silent wrong answer.
    for cypher in [
        "UNWIND [1, 'a', null] AS x RETURN x",
        "UNWIND [1, 'a', null] AS x RETURN count(x) AS c, count(*) AS t",
    ] {
        let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
        match run(&sql).await {
            Ok(text) => {
                println!("literal facet correct: {cypher}");
                let json: Value = serde_json::from_str(&text).unwrap();
                let data = json["data"].as_array().unwrap().clone();
                if cypher.contains("count(") {
                    assert_eq!(data[0]["c"], 2, "{cypher}: {data:?}");
                    assert_eq!(data[0]["t"], 3, "{cypher}: {data:?}");
                } else {
                    let got = sorted_texts(&data, "x");
                    assert_eq!(got, ["\0NULL", "1", "a"], "{cypher}");
                }
            }
            Err(e) => {
                println!("literal facet loud: {cypher}: Code 386 branch");
                assert!(
                    e.contains("386") || e.contains("No supertype"),
                    "{cypher}: loud refusal must be Code 386, got: {e}"
                );
            }
        }
    }
}

/// #1696: `[n.cnt, n.f, null]` over Int64/Float64 columns has no exact
/// common type, so ClickHouse spells it `Array(Variant(Float64, Int64))`
/// (live-proved both versions): the property-sourced element enters the
/// same present-only tracking as a literal mixed list's. Counted through
/// `coalesce` present-only too. `e <> 'a'`: NULL where the element is
/// (on 25.8 the plain comparison read the Variant NULL as a value; on
/// 26.7 it is refused loudly either way — no silent wrong answer).
#[tokio::test]
async fn unwound_property_numeric_mixed_present_only_live() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;

    // Row 1: 3 rows x 2 present (the literal null per row is not counted).
    let got =
        rows("MATCH (n:NC) UNWIND [n.cnt, n.f, null] AS e RETURN count(e) AS c, count(*) AS t")
            .await;
    assert_eq!(got[0]["c"], 6, "count(e) of [cnt, f, null]: {got:?}");
    assert_eq!(got[0]["t"], 9, "count(*) of [cnt, f, null]: {got:?}");

    let got =
        rows("MATCH (n:NC) UNWIND [n.cnt, n.f, null] AS e RETURN count(DISTINCT e) AS c").await;
    assert_eq!(
        got[0]["c"], 6,
        "count(DISTINCT e) of [cnt, f, null]: {got:?}"
    );

    let got = rows("MATCH (n:NC) UNWIND [n.cnt, n.f, null] AS e RETURN collect(e) AS c").await;
    let mut collected: Vec<String> = got[0]["c"]
        .as_array()
        .unwrap_or_else(|| panic!("collect(e) not a list: {got:?}"))
        .iter()
        .map(text)
        .collect();
    collected.sort();
    assert_eq!(
        collected,
        ["0.5", "1.5", "10", "2.5", "20", "5"],
        "collect(e) present-only: {got:?}"
    );

    // Row 2: through coalesce.
    let got =
        rows("MATCH (n:NC) UNWIND [n.cnt, n.f, null] AS e RETURN count(coalesce(e, null)) AS c")
            .await;
    assert_eq!(got[0]["c"], 6, "count(coalesce(e, null)): {got:?}");

    // Row 3, numeric list: proved-disjoint; present rows only.
    let got = rows(
        "MATCH (n:NC) UNWIND [n.cnt, n.f, null] AS e WITH e WHERE e <> 'a' RETURN count(*) AS c",
    )
    .await;
    assert_eq!(
        got[0]["c"], 6,
        "numeric e <> 'a' keeps present rows: {got:?}"
    );

    // Row 3, string+int variant list: correct on 25.8 (NULL rows dropped,
    // the 'a' row false); a loud refusal on 26.7 remains acceptable —
    // never a silent wrong answer.
    let cypher = "MATCH (x:NV) UNWIND [x.s, x.n] AS e WITH e WHERE e <> 'a' RETURN count(*) AS c";
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    match run(&sql).await {
        Ok(text) => {
            println!("variant <> 'a' correct: {cypher}");
            let json: Value = serde_json::from_str(&text).unwrap();
            let data = json["data"].as_array().unwrap().clone();
            assert_eq!(data[0]["c"], 2, "{cypher}: {data:?}");
        }
        Err(e) => {
            println!("variant <> 'a' loud: {cypher}");
            assert!(
                e.contains("53") || e.contains("386") || e.contains("TYPE_MISMATCH"),
                "{cypher}: loud refusal expected, got: {e}"
            );
        }
    }

    // Proved-type pin: an all-Int list with a NULL keeps plain counting
    // (Nullable element; `count` skips its NULLs as before).
    let got =
        rows("MATCH (n:NC) UNWIND [n.cnt, n.cnt, null] AS e RETURN count(e) AS c, count(*) AS t")
            .await;
    assert_eq!(got[0]["c"], 6, "count(e) of [cnt, cnt, null]: {got:?}");
    assert_eq!(got[0]["t"], 9, "count(*) of [cnt, cnt, null]: {got:?}");
    let got = rows("UNWIND [1, null] AS x RETURN count(x) AS c, count(*) AS t").await;
    assert_eq!(got[0]["c"], 1, "count(x) of [1, null]: {got:?}");
    assert_eq!(got[0]["t"], 2, "count(*) of [1, null]: {got:?}");
}
