//! #1573: a bool-and-number list keeps every element's type on a live
//! ClickHouse (`array(CAST(... AS Dynamic))`; the plain spelling reads
//! `[true, 1]` back as `[true, true]`).
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    schema_for("bn_props")
}

fn schema_for(table: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        "name: bool_number\n\
         graph_schema:\n  \
         nodes:\n    - label: P\n      database: live_boolnum\n      table: {table}\n      \
         node_id: id\n      property_mappings: {{id: id, flag: flag, cnt: cnt}}\n      \
         property_types: {{flag: boolean, cnt: integer}}\n      \
         column_types: {{flag: Bool, cnt: UInt64}}\n  \
         edges: []\n"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn join_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "name: bool_number_join\n\
         graph_schema:\n  \
         nodes:\n    - label: P\n      database: live_boolnum\n      table: bn_props_join\n      \
         node_id: id\n      property_mappings: {id: id, flag: flag, cnt: cnt}\n      \
         property_types: {flag: boolean, cnt: integer}\n      \
         column_types: {flag: Bool, cnt: UInt64}\n    \
         - label: User\n      database: live_boolnum\n      table: bn_users\n      \
         node_id: user_id\n      property_mappings: {user_id: user_id, name: name}\n      \
         column_types: {user_id: UInt64, name: String}\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

fn user_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "name: bool_number_users\n\
         graph_schema:\n  \
         nodes:\n    - label: User\n      database: live_boolnum\n      table: bn_users\n      \
         node_id: user_id\n      property_mappings: {user_id: user_id, name: name}\n      \
         column_types: {user_id: UInt64, name: String}\n  \
         edges: []\n",
    )
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn post(sql: &str) -> String {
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
        .query(&clickgraph::sql_generator::session_settings())
        .body(sql.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{sql}: {text}");
    text
}

async fn rows(cypher: &str) -> Vec<Value> {
    rows_with(cypher, &schema()).await
}

async fn rows_with(cypher: &str, schema: &GraphSchema) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn raw_rows(sql: &str) -> Vec<Value> {
    let json: Value = serde_json::from_str(&post(sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

/// The tests share tables: one at a time.
static TABLES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn live() -> Option<tokio::sync::MutexGuard<'static, ()>> {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return None;
    }
    Some(TABLES.lock().await)
}

/// The issue repros (elementwise) and the `Array(Dynamic)` consumer
/// checks of spec §#1573.
#[tokio::test]
async fn bool_number_lists_keep_element_types_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    let got = rows("RETURN [true, 1] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([true, 1]), "{got:?}");
    let got = rows("RETURN [1, true] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([1, true]), "{got:?}");
    let got = rows("RETURN [true, 1.5] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([true, 1.5]), "{got:?}");
    // Two subscript reads in one row (#1573 review): cast back to the
    // elements' types, so no two `Dynamic` columns share a type tag.
    let got = rows("RETURN [true, 1][0] AS first, [true, 1][1] AS second").await;
    assert_eq!(got[0]["first"], serde_json::json!(true), "{got:?}");
    assert_eq!(got[0]["second"], serde_json::json!(1), "{got:?}");
    // A `NULL` element and a nested bool list recurse the spelling
    // (#1573 review).
    let got = rows("RETURN [true, null, 1] AS l").await;
    assert_eq!(
        got[0]["l"],
        serde_json::json!([true, Value::Null, 1]),
        "{got:?}"
    );
    // The SQL-only/parameter spelling of the same list (the formatter
    // is pinned in `parameter_substitution` unit tests; this executes
    // its output): `$l = [true, null, 1]` reads back as written.
    let got = raw_rows(
        "SELECT array(CAST(materialize(true) AS Dynamic), \
         CAST(materialize(NULL) AS Dynamic), CAST(materialize(1) AS Dynamic)) AS l",
    )
    .await;
    assert_eq!(
        got[0]["l"],
        serde_json::json!([true, Value::Null, 1]),
        "{got:?}"
    );
    let got = rows("RETURN [[true], [1]] AS l").await;
    assert_eq!(got[0]["l"], serde_json::json!([[true], [1]]), "{got:?}");
    // Two bool-and-number list columns in one row keep their own
    // elements (`materialize`, #1573 review).
    let got = rows("RETURN [true, 1] AS a, [1, true] AS b").await;
    assert_eq!(got[0]["a"], serde_json::json!([true, 1]), "{got:?}");
    assert_eq!(got[0]["b"], serde_json::json!([1, true]), "{got:?}");
    let got = rows("UNWIND [true, 1] AS x RETURN x").await;
    let xs: Vec<Value> = got.iter().map(|r| r["x"].clone()).collect();
    assert_eq!(
        xs,
        [serde_json::json!(true), serde_json::json!(1)],
        "{got:?}"
    );

    let got = rows("RETURN [true, 1] = [true, 1] AS e").await;
    assert_eq!(got[0]["e"], serde_json::json!(true), "{got:?}");
    // The reversed Cypher form is refused by the pre-existing
    // bool/number list comparison refusal (#1470, `lists_apart`); the
    // `Array(Dynamic)` equality itself keeps the elements apart, which
    // the raw form proves (the consumer check of spec §#1573).
    let got = raw_rows(
        "SELECT array(CAST(true AS Dynamic), CAST(1 AS Dynamic)) = \
         array(CAST(1 AS Dynamic), CAST(true AS Dynamic)) AS e",
    )
    .await;
    // Raw ClickHouse `=` is a `UInt8` (`0`/`1`), not a JSON boolean.
    assert_eq!(got[0]["e"], serde_json::json!(0), "{got:?}");

    let got = rows(
        "RETURN true IN [true, 1] AS a, 1 IN [true, 1] AS b, \
         2 IN [true, 1] AS c, 1 IN [true] AS d",
    )
    .await;
    assert_eq!(
        got[0],
        serde_json::json!({"a": true, "b": true, "c": false, "d": false}),
        "{got:?}"
    );
}

/// `ORDER BY` and `RETURN DISTINCT` keep `[true, 1]` and `[1, true]`
/// apart (two rows).
#[tokio::test]
async fn bool_number_lists_stay_apart_in_order_and_distinct_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    for q in [
        "UNWIND [[true, 1], [1, true]] AS l RETURN DISTINCT l",
        "UNWIND [[true, 1], [1, true]] AS l RETURN l ORDER BY l",
    ] {
        let got = rows(q).await;
        let mut lists: Vec<String> = got.iter().map(|r| r["l"].to_string()).collect::<Vec<_>>();
        lists.sort();
        // JSON spellings: `[1,true]` sorts before `[true,1]`.
        assert_eq!(
            lists,
            [
                serde_json::json!([1, true]).to_string(),
                serde_json::json!([true, 1]).to_string()
            ],
            "{q}: {got:?}"
        );
    }
}

/// The property form (`[n.flag, n.cnt]`, spec step 5): typed boolean and
/// numeric properties in one list keep their types.
#[tokio::test]
async fn bool_number_property_lists_keep_element_types_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_boolnum",
        "DROP TABLE IF EXISTS live_boolnum.bn_props",
        "CREATE TABLE live_boolnum.bn_props (id UInt64, flag Bool, cnt UInt64) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO live_boolnum.bn_props VALUES (1, true, 1), (2, true, 2), (3, false, 1)",
    ] {
        post(sql).await;
    }
    let got = rows("MATCH (n:P) RETURN [n.flag, n.cnt] AS l ORDER BY n.id").await;
    let lists: Vec<Value> = got.iter().map(|r| r["l"].clone()).collect();
    assert_eq!(
        lists,
        [
            serde_json::json!([true, 1]),
            serde_json::json!([true, 2]),
            serde_json::json!([false, 1])
        ],
        "{got:?}"
    );
    let got = rows("MATCH (n:P) RETURN [n.cnt, n.flag] AS l ORDER BY n.id").await;
    let lists: Vec<Value> = got.iter().map(|r| r["l"].clone()).collect();
    assert_eq!(
        lists,
        [
            serde_json::json!([1, true]),
            serde_json::json!([2, true]),
            serde_json::json!([1, false])
        ],
        "{got:?}"
    );
}

/// #1573 review: a `Dynamic` bool-and-number element in a filter
/// equality/`IN` must not become a join key (Alice + Bob, not no rows
/// on 25.8 / Code 44 on 26.7), and a subscript read of known element
/// type works in `sum`/`AND`/a filter (not Codes 43/59).
#[tokio::test]
async fn bool_number_join_and_reads_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_boolnum",
        "DROP TABLE IF EXISTS live_boolnum.bn_users",
        "CREATE TABLE live_boolnum.bn_users (user_id UInt64, name String) \
         ENGINE = MergeTree ORDER BY user_id",
        "INSERT INTO live_boolnum.bn_users VALUES \
         (1, 'Alice Smith'), (2, 'Bob Johnson'), (3, 'Carol')",
        "DROP TABLE IF EXISTS live_boolnum.bn_props_join",
        "CREATE TABLE live_boolnum.bn_props_join (id UInt64, flag Bool, cnt UInt64) \
         ENGINE = MergeTree ORDER BY id",
        "INSERT INTO live_boolnum.bn_props_join VALUES (1, true, 1), (2, true, 2), (3, false, 1)",
    ] {
        post(sql).await;
    }
    let users = user_schema();
    let names = |got: &Vec<Value>| {
        got.iter()
            .map(|r| r["u.name"].as_str().expect("name").to_string())
            .collect::<Vec<_>>()
    };
    let alice_bob = vec!["Alice Smith".to_string(), "Bob Johnson".to_string()];
    let got = rows_with(
        "UNWIND [1, 2, false] AS x MATCH (u:User) WHERE u.user_id = x \
         RETURN u.name ORDER BY u.name",
        &users,
    )
    .await;
    assert_eq!(names(&got), alice_bob, "{got:?}");
    let got = rows_with(
        "UNWIND [1, 2, false] AS x MATCH (u:User) WHERE u.user_id IN [x] \
         RETURN u.name ORDER BY u.name",
        &users,
    )
    .await;
    assert_eq!(names(&got), alice_bob, "{got:?}");
    // A cast-back subscript read joins as a typed value.
    let got = rows_with(
        "WITH [true, 1] AS l MATCH (u:User) WHERE u.user_id = l[1] RETURN u.name",
        &users,
    )
    .await;
    assert_eq!(names(&got), ["Alice Smith"], "{got:?}");
    // Property-list elements unwound and joined, and read back.
    let props = schema_for("bn_props_join");
    let got = rows_with(
        "MATCH (n:P) WITH [n.flag, n.cnt] AS ys UNWIND ys AS y \
         MATCH (u:User) WHERE u.user_id = y RETURN u.name ORDER BY u.name",
        &join_schema(),
    )
    .await;
    assert_eq!(
        names(&got),
        ["Alice Smith", "Alice Smith", "Bob Johnson"],
        "{got:?}"
    );
    let got = rows_with(
        "MATCH (n:P) WITH [n.flag, n.cnt] AS l RETURN sum(l[1]) AS s",
        &props,
    )
    .await;
    assert_eq!(got[0]["s"], serde_json::json!(4), "{got:?}");
    let got = rows_with(
        "MATCH (n:P) WITH n, [n.flag, n.cnt] AS l WHERE l[0] RETURN n.id ORDER BY n.id",
        &props,
    )
    .await;
    let ids: Vec<Value> = got.iter().map(|r| r["n.id"].clone()).collect();
    assert_eq!(ids, [serde_json::json!(1), serde_json::json!(2)], "{got:?}");
    // Literal-list reads the same way.
    let got = rows("WITH [true, 1] AS l RETURN sum(l[1]) AS s").await;
    assert_eq!(got[0]["s"], serde_json::json!(1), "{got:?}");
    let got = rows("WITH [true, 1] AS l RETURN l[0] AND true AS e").await;
    assert_eq!(got[0]["e"], serde_json::json!(true), "{got:?}");
}

/// Translate with `$param` placeholders, then substitute the literal
/// text main's parameter substitution writes for the value (the
/// substitution module itself is pinned in its unit tests).
async fn param_rows_with(cypher: &str, schema: &GraphSchema, subs: &[(&str, &str)]) -> Vec<Value> {
    let mut sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    for (token, literal) in subs {
        sql = sql.replace(token, literal);
    }
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn make_users() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_boolnum",
        "DROP TABLE IF EXISTS live_boolnum.bn_users",
        "CREATE TABLE live_boolnum.bn_users (user_id UInt64, name String) \
         ENGINE = MergeTree ORDER BY user_id",
        "INSERT INTO live_boolnum.bn_users VALUES \
         (1, 'Alice Smith'), (2, 'Bob Johnson'), (3, 'Carol')",
    ] {
        post(sql).await;
    }
}

fn names_of(got: &[Value]) -> Vec<String> {
    got.iter()
        .map(|r| r["u.name"].as_str().expect("name").to_string())
        .collect()
}

/// #1573 review round 2, item 1: a plain `[1, 2]` list parameter (and
/// float/bool/null/nested parameters) behave as on main — no
/// `dynamicType` on a non-`Dynamic` value (Code 43).
#[tokio::test]
async fn bool_number_list_parameters_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    make_users().await;
    let users = user_schema();
    let alice_bob = vec!["Alice Smith".to_string(), "Bob Johnson".to_string()];
    let got = param_rows_with(
        "UNWIND $ids AS x MATCH (u:User) WHERE u.user_id = x \
         RETURN u.name ORDER BY u.name",
        &users,
        &[("$ids", "[1, 2]")],
    )
    .await;
    assert_eq!(names_of(&got), alice_bob, "{got:?}");
    let got = param_rows_with(
        "MATCH (u:User) WHERE u.user_id = $ids[0] RETURN u.name",
        &users,
        &[("$ids", "[1, 2]")],
    )
    .await;
    assert_eq!(names_of(&got), ["Alice Smith"], "{got:?}");
    let got = param_rows_with(
        "UNWIND $ids AS x OPTIONAL MATCH (u:User) WHERE u.user_id = x \
         RETURN x, u.name ORDER BY x",
        &users,
        &[("$ids", "[1, 2]")],
    )
    .await;
    let xs: Vec<Value> = got.iter().map(|r| r["x"].clone()).collect();
    assert_eq!(xs, [serde_json::json!(1), serde_json::json!(2)], "{got:?}");
    assert_eq!(names_of(&got), alice_bob, "{got:?}");
    // Float list parameter.
    let got = param_rows_with(
        "UNWIND $xs AS x RETURN x ORDER BY x",
        &users,
        &[("$xs", "[1.5, 2.5]")],
    )
    .await;
    let xs: Vec<Value> = got.iter().map(|r| r["x"].clone()).collect();
    assert_eq!(
        xs,
        [serde_json::json!(1.5), serde_json::json!(2.5)],
        "{got:?}"
    );
    // Boolean list parameter subscripted in a join (main spells the
    // parameter `[1, 0]`).
    let got = param_rows_with(
        "MATCH (u:User) WHERE u.user_id = $bs[0] RETURN u.name",
        &users,
        &[("$bs", "[1, 0]")],
    )
    .await;
    assert_eq!(names_of(&got), ["Alice Smith"], "{got:?}");
    // Null-bearing list parameter subscripted in a join.
    let got = param_rows_with(
        "MATCH (u:User) WHERE u.user_id = $ns[0] RETURN u.name",
        &users,
        &[("$ns", "[1, NULL]")],
    )
    .await;
    assert_eq!(names_of(&got), ["Alice Smith"], "{got:?}");
    // Nested list parameter.
    let got = param_rows_with(
        "UNWIND $p AS l RETURN l[0] AS v ORDER BY v",
        &users,
        &[("$p", "[[1, 2], [3]]")],
    )
    .await;
    let vs: Vec<Value> = got.iter().map(|r| r["v"].clone()).collect();
    assert_eq!(vs, [serde_json::json!(1), serde_json::json!(3)], "{got:?}");
}

/// #1573 review round 2, item 2: the join guard follows `WITH`
/// carryings (`DISTINCT`, a rename) and inline map patterns; the
/// `true` element never equals the number `1`.
#[tokio::test]
async fn bool_number_carried_and_inline_joins_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    make_users().await;
    let users = user_schema();
    for q in [
        "UNWIND [true, 1] AS x WITH DISTINCT x MATCH (u:User) \
         WHERE u.user_id = x RETURN u.name",
        "UNWIND [true, 1] AS x WITH x AS y MATCH (u:User) \
         WHERE u.user_id = y RETURN u.name",
        "UNWIND [true, 1] AS x MATCH (u:User {user_id: x}) RETURN u.name",
    ] {
        let got = rows_with(q, &users).await;
        assert_eq!(names_of(&got), ["Alice Smith"], "{q}: {got:?}");
    }
}

/// #1573 review round 2, item 3: `count(x)` of an unwound
/// `[true, null, 1]` is 2 (the `NULL` is not counted), and
/// `toString(x)` of the `NULL` element is `NULL`.
#[tokio::test]
async fn bool_number_unwind_null_count_and_tostring_on_live_clickhouse() {
    let Some(_tables) = live().await else {
        return;
    };
    let got = rows("UNWIND [true, null, 1] AS x RETURN count(x) AS c, count(*) AS t").await;
    assert_eq!(got[0], serde_json::json!({"c": 2, "t": 3}), "{got:?}");
    let got = rows("UNWIND [true, null, 1] AS x RETURN count(DISTINCT x) AS c").await;
    assert_eq!(got[0]["c"], serde_json::json!(2), "{got:?}");
    let got = rows("UNWIND [true, null, 1] AS x RETURN collect(x) AS c").await;
    assert_eq!(got[0]["c"], serde_json::json!([true, 1]), "{got:?}");
    let got = rows("UNWIND [true, null, 1] AS x RETURN toString(x) AS s").await;
    let mut ss: Vec<String> = got
        .iter()
        .map(|r| match &r["s"] {
            Value::Null => "NULL".to_string(),
            v => v.as_str().expect("string").to_string(),
        })
        .collect();
    ss.sort();
    assert_eq!(ss, ["1", "NULL", "true"], "{got:?}");
}
