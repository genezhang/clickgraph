//! S15a/S15b live rows (#1380, #1378): mixed-label node lists return
//! graph values, and pattern comprehensions / CASE / index / slice /
//! DISTINCT of node lists answer as Neo4j does (the #1378 table:
//! counts 5 / 2 / 0), on a real ClickHouse. `min`/`max`/`reverse` of a
//! node list and a map holding one (#1378b) answer at the end, with
//! hand-computed rows. Skipped without `CLICKHOUSE_URL`.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: Person\n      database: live_node_lists\n      \
         table: person\n      node_id: id\n      property_mappings: {id: id, name: name, age: age}\n    \
         - label: Post\n      database: live_node_lists\n      table: post\n      node_id: id\n      \
         property_mappings: {id: id, title: title}\n  edges:\n    - type: KNOWS\n      \
         database: live_node_lists\n      table: knows\n      from_id: from_id\n      to_id: to_id\n      \
         from_node: Person\n      to_node: Person\n      property_mappings: {}\n    - type: LIKED\n      \
         database: live_node_lists\n      table: liked\n      from_id: from_id\n      to_id: to_id\n      \
         from_node: Person\n      to_node: Post\n      property_mappings: {}\n",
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
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let json: Value = serde_json::from_str(&post(&sql).await).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_node_lists",
        "DROP TABLE IF EXISTS live_node_lists.person",
        "DROP TABLE IF EXISTS live_node_lists.post",
        "DROP TABLE IF EXISTS live_node_lists.knows",
        "DROP TABLE IF EXISTS live_node_lists.liked",
        "CREATE TABLE live_node_lists.person (id UInt64, name String, age UInt64) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE live_node_lists.post (id UInt64, title String) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE live_node_lists.knows (from_id UInt64, to_id UInt64) ENGINE = MergeTree ORDER BY (from_id, to_id)",
        "CREATE TABLE live_node_lists.liked (from_id UInt64, to_id UInt64) ENGINE = MergeTree ORDER BY (from_id, to_id)",
        "INSERT INTO live_node_lists.person VALUES (1, 'Ann', 30), (2, 'Bob', 28), (3, 'Cat', 20), (4, 'Dan', 25), (5, 'Eve', 22)",
        "INSERT INTO live_node_lists.post VALUES (10, 'Hello'), (11, 'World')",
        "INSERT INTO live_node_lists.knows VALUES (1, 2), (1, 3), (2, 3), (3, 4), (4, 5)",
        "INSERT INTO live_node_lists.liked VALUES (1, 10), (2, 11)",
    ] {
        post(sql).await;
    }
}

async fn cleanup() {
    for sql in [
        "DROP TABLE IF EXISTS live_node_lists.person",
        "DROP TABLE IF EXISTS live_node_lists.post",
        "DROP TABLE IF EXISTS live_node_lists.knows",
        "DROP TABLE IF EXISTS live_node_lists.liked",
        "DROP DATABASE IF EXISTS live_node_lists",
    ] {
        post(sql).await;
    }
}

/// A returned node's elementId and labels, as Neo4j's value spells them.
fn element_ids(list: &Value) -> Vec<String> {
    list.as_array()
        .unwrap()
        .iter()
        .map(|n| n["elementId"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn node_list_shapes_on_live_clickhouse_1380_1378() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    // `[a, x]` of two labels: their maps, each by its own label.
    let got = rows("MATCH (a:Person)-[:LIKED]->(x:Post) WHERE a.id = 1 RETURN [a, x] AS l").await;
    assert_eq!(
        element_ids(&got[0]["l"]),
        ["Person:1-", "Post:10-"],
        "{got:?}"
    );
    assert_eq!(
        got[0]["l"][0]["labels"],
        serde_json::json!(["Person"]),
        "{got:?}"
    );
    assert_eq!(got[0]["l"][0]["properties"]["name"], "Ann", "{got:?}");
    assert_eq!(got[0]["l"][1]["properties"]["title"], "Hello", "{got:?}");
    // The same list through a WITH.
    let got =
        rows("MATCH (a:Person)-[:LIKED]->(x:Post) WHERE a.id = 1 WITH [a, x] AS l RETURN l").await;
    assert_eq!(
        element_ids(&got[0]["l"]),
        ["Person:1-", "Post:10-"],
        "{got:?}"
    );
    // `collect(nodes(p))` of a mixed path: lists of the path's values.
    let got = rows(
        "MATCH p = (a:Person)-[:LIKED]->(x:Post) WHERE a.id = 1 \
         RETURN collect(nodes(p)) AS nss",
    )
    .await;
    assert_eq!(got[0]["nss"].as_array().unwrap().len(), 1, "{got:?}");
    assert_eq!(
        element_ids(&got[0]["nss"][0]),
        ["Person:1-", "Post:10-"],
        "{got:?}"
    );
    let got = rows(
        "MATCH p = (a:Person)-[:LIKED]->(x:Post) WHERE a.id = 1 \
         WITH collect(nodes(p)) AS nss RETURN nss",
    )
    .await;
    assert_eq!(
        element_ids(&got[0]["nss"][0]),
        ["Person:1-", "Post:10-"],
        "{got:?}"
    );
    // ---- #1378 shapes (same fixture) ----
    // Pattern comprehension: 5 KNOWS edges in all.
    let got = rows("MATCH (a:Person) RETURN count([(a)-[:KNOWS]->(b:Person) | b]) AS c").await;
    assert_eq!(got[0]["c"], 5, "{got:?}");
    let got =
        rows("MATCH (a:Person) WHERE a.id = 1 RETURN [(a)-[:KNOWS]->(b:Person) | b] AS l").await;
    let mut ids = element_ids(&got[0]["l"]);
    ids.sort();
    assert_eq!(ids, ["Person:2-", "Person:3-"], "{got:?}");
    // CASE of a node list: counted where it is not NULL (ages 30, 28).
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN count(CASE WHEN a.age > 26 THEN bs END) AS c",
    )
    .await;
    assert_eq!(got[0]["c"], 2, "{got:?}");
    // Returned, the CASE is NULL where no branch holds.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN a.id AS id, CASE WHEN a.age > 26 THEN bs END AS l ORDER BY id",
    )
    .await;
    assert_eq!(got[0]["l"].as_array().unwrap().len(), 2, "{got:?}");
    assert_eq!(got[2]["l"], Value::Null, "{got:?}");
    assert_eq!(got[3]["l"], Value::Null, "{got:?}");
    // Index and slices: a NULL bound counts 0, as does an out-of-range
    // bound (`ages[5]`); a real slice counts its rows.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs, collect(b.age) AS ages \
         RETURN a.id AS id, count(bs[null..1]) AS c, count(bs[ages[5]..]) AS d, \
         count(bs[0..1]) AS e ORDER BY id",
    )
    .await;
    for row in &got {
        assert_eq!(row["c"], 0, "{got:?}");
        assert_eq!(row["d"], 0, "{got:?}");
        assert_eq!(row["e"], 1, "{got:?}");
    }
    // An indexed element and its property.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN a.id AS id, bs[0].name AS n ORDER BY id",
    )
    .await;
    assert_eq!(got.len(), 4, "{got:?}");
    assert!(
        ["Bob", "Cat"].contains(&got[0]["n"].as_str().unwrap()),
        "{got:?}"
    );
    assert_eq!(got[1]["n"], "Cat", "{got:?}");
    assert_eq!(got[2]["n"], "Dan", "{got:?}");
    assert_eq!(got[3]["n"], "Eve", "{got:?}");
    // Out of range: NULL element, NULL property.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN bs[99] AS x, bs[99].name AS n",
    )
    .await;
    for row in &got {
        assert_eq!(row["x"], Value::Null, "{got:?}");
        assert_eq!(row["n"], Value::Null, "{got:?}");
    }
    // DISTINCT collects and counts: four distinct lists.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN collect(DISTINCT bs) AS l, count(DISTINCT bs) AS c",
    )
    .await;
    assert_eq!(got[0]["c"], 4, "{got:?}");
    let mut sizes: Vec<usize> = got[0]["l"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_array().unwrap().len())
        .collect();
    sizes.sort();
    assert_eq!(sizes, [1, 1, 1, 2], "{got:?}");
    // ---- #1378 residual shapes ----
    // Expected values hand-computed from the fixture above: KNOWS is
    // 1->2, 1->3, 2->3, 3->4, 4->5, so `bs = collect(b)` per `a` is
    // [2, 3], [3], [4], [5] (its order unspecified: asserted as a set
    // wherever more than one element is read).
    // `head` / `last` / `tail` of a node list.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN a.id AS id, head(bs) AS h, last(bs) AS l, tail(bs) AS t ORDER BY id",
    )
    .await;
    assert_eq!(got[1]["h"]["elementId"], "Person:3-", "{got:?}");
    assert_eq!(got[1]["l"]["elementId"], "Person:3-", "{got:?}");
    assert_eq!(got[2]["h"]["properties"]["name"], "Dan", "{got:?}");
    assert_eq!(got[3]["h"]["elementId"], "Person:5-", "{got:?}");
    assert_eq!(got[1]["t"], serde_json::json!([]), "{got:?}");
    let mut hl = vec![
        got[0]["h"]["elementId"].as_str().unwrap().to_string(),
        got[0]["l"]["elementId"].as_str().unwrap().to_string(),
    ];
    hl.sort();
    assert_eq!(hl, ["Person:2-", "Person:3-"], "{got:?}");
    assert_eq!(got[0]["t"].as_array().unwrap().len(), 1, "{got:?}");
    assert_eq!(
        got[0]["t"][0]["elementId"], got[0]["l"]["elementId"],
        "{got:?}"
    );
    // A property of the head, and of `last`.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN a.id AS id, last(bs).name AS n ORDER BY id",
    )
    .await;
    assert_eq!(got[1]["n"], "Cat", "{got:?}");
    assert_eq!(got[3]["n"], "Eve", "{got:?}");
    assert!(
        ["Bob", "Cat"].contains(&got[0]["n"].as_str().unwrap()),
        "{got:?}"
    );
    // `head` / `last` / `tail` of a path's nodes: the first is `a` itself.
    let got = rows(
        "MATCH p = (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 \
         RETURN head(nodes(p)) AS h, last(nodes(p)) AS l, tail(nodes(p)) AS t",
    )
    .await;
    assert_eq!(got[0]["h"]["elementId"], "Person:1-", "{got:?}");
    assert!(
        ["Person:2-", "Person:3-"].contains(&got[0]["l"]["elementId"].as_str().unwrap()),
        "{got:?}"
    );
    assert_eq!(got[0]["t"].as_array().unwrap().len(), 1, "{got:?}");
    assert_eq!(got[0]["t"][0], got[0]["l"], "{got:?}");
    // `head` / `tail` of a list of node lists (`collect(nodes(p))`):
    // a=1: [[1,2],[1,3]], a=2: [[2,3]], a=3: [[3,4]], a=4: [[4,5]].
    let got = rows(
        "MATCH p = (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(nodes(p)) AS nss \
         RETURN a.id AS id, head(nss) AS h, tail(nss) AS t ORDER BY id",
    )
    .await;
    assert_eq!(
        element_ids(&got[1]["h"]),
        ["Person:2-", "Person:3-"],
        "{got:?}"
    );
    assert_eq!(
        element_ids(&got[2]["h"]),
        ["Person:3-", "Person:4-"],
        "{got:?}"
    );
    assert_eq!(
        element_ids(&got[3]["h"]),
        ["Person:4-", "Person:5-"],
        "{got:?}"
    );
    assert_eq!(got[1]["t"], serde_json::json!([]), "{got:?}");
    assert_eq!(got[0]["h"].as_array().unwrap().len(), 2, "{got:?}");
    assert_eq!(got[0]["h"][0]["elementId"], "Person:1-", "{got:?}");
    assert_eq!(got[0]["t"].as_array().unwrap().len(), 1, "{got:?}");
    // `head` of a list of node lists that is NULL (older ages) is NULL,
    // not `[]`.
    let got = rows(
        "MATCH (a:Person) WITH a, CASE WHEN a.age > 26 THEN [[a]] END AS nss \
         RETURN a.id AS id, head(nss) AS h ORDER BY id",
    )
    .await;
    assert_eq!(element_ids(&got[0]["h"]), ["Person:1-"], "{got:?}");
    assert_eq!(element_ids(&got[1]["h"]), ["Person:2-"], "{got:?}");
    assert_eq!(got[2]["h"], Value::Null, "{got:?}");
    assert_eq!(got[4]["h"], Value::Null, "{got:?}");
    // Three levels: `count` / `count(DISTINCT)` count rows (5 persons),
    // never per-row sizes.
    let got = rows("MATCH (a:Person) RETURN count([[[a]]]) AS c").await;
    assert_eq!(got[0]["c"], 5, "{got:?}");
    let got = rows("MATCH (a:Person) RETURN count(DISTINCT [[[a]]]) AS c").await;
    assert_eq!(got[0]["c"], 5, "{got:?}");
    // Collecting a collected list in the NEXT pipe stage works (the
    // outer collect aggregates the carried lists); nesting the two
    // collects in one RETURN is a nested aggregate and refuses loudly
    // (it previously inlined into aggregate-in-aggregate SQL, Code 184).
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         WITH collect(bs) AS x RETURN x",
    )
    .await;
    let mut lists: Vec<Vec<String>> = got[0]["x"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| {
            let mut ids = element_ids(l);
            ids.sort();
            ids
        })
        .collect();
    lists.sort();
    assert_eq!(
        lists,
        [
            vec!["Person:2-".to_string(), "Person:3-".to_string()],
            vec!["Person:3-".to_string()],
            vec!["Person:4-".to_string()],
            vec!["Person:5-".to_string()],
        ],
        "{got:?}"
    );
    let err = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN collect(collect(bs)) AS x",
        &schema(),
    )
    .unwrap_err();
    assert!(err.contains("nested aggregate"), "{err}");
    // A returned three-level list nests its nodes' values.
    let got = rows("MATCH (a:Person) WHERE a.id = 1 RETURN [[[a]]] AS x").await;
    assert_eq!(got[0]["x"][0][0][0]["elementId"], "Person:1-", "{got:?}");
    assert_eq!(got[0]["x"][0][0][0]["properties"]["name"], "Ann", "{got:?}");
    // ---- #1378b: `min`/`max` of node lists ----
    // Ordering (repo oracle, `EXPLICIT_SCOPE.md` S15b): Neo4j orders lists
    // lexicographically by their elements' elementIds. The fixture ids
    // are single-digit, so elementId text order and numeric order agree.
    // With `b` ordered, `bs` per `a` is [2, 3], [3], [4], [5]: the least
    // list starts at 2, the greatest at 5.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, b ORDER BY b.id \
         WITH a, collect(b) AS bs RETURN min(bs) AS mn, max(bs) AS mx",
    )
    .await;
    assert_eq!(
        element_ids(&got[0]["mn"]),
        ["Person:2-", "Person:3-"],
        "{got:?}"
    );
    assert_eq!(got[0]["mn"][0]["properties"]["name"], "Bob", "{got:?}");
    assert_eq!(element_ids(&got[0]["mx"]), ["Person:5-"], "{got:?}");
    // An empty list is present and smallest: over every person (a=5
    // collects none), `min` is `[]`, `max` still [5].
    let got = rows(
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) \
         WITH a, collect(b) AS bs RETURN min(bs) AS mn, max(bs) AS mx",
    )
    .await;
    assert_eq!(got[0]["mn"], serde_json::json!([]), "{got:?}");
    assert_eq!(element_ids(&got[0]["mx"]), ["Person:5-"], "{got:?}");
    // NULL lists are present-only (the `count()` precedent): rows 1-2
    // give [1], [2]; the rest NULL. Least/greatest are those two.
    let got = rows(
        "MATCH (a:Person) WITH CASE WHEN a.id <= 2 THEN [a] END AS l \
         RETURN min(l) AS mn, max(l) AS mx",
    )
    .await;
    assert_eq!(element_ids(&got[0]["mn"]), ["Person:1-"], "{got:?}");
    assert_eq!(element_ids(&got[0]["mx"]), ["Person:2-"], "{got:?}");
    // No rows at all: `min`/`max` are NULL, not `[]`.
    let got =
        rows("MATCH (a:Person) WHERE a.id > 99 WITH [a] AS l RETURN min(l) AS mn, max(l) AS mx")
            .await;
    assert_eq!(got[0]["mn"], Value::Null, "{got:?}");
    assert_eq!(got[0]["mx"], Value::Null, "{got:?}");
    // Through a WITH, the minimum is carried as a node list.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, b ORDER BY b.id \
         WITH a, collect(b) AS bs WITH min(bs) AS m RETURN m AS l",
    )
    .await;
    assert_eq!(
        element_ids(&got[0]["l"]),
        ["Person:2-", "Person:3-"],
        "{got:?}"
    );
    // ---- #1378b: `reverse()` of a node list ----
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, b ORDER BY b.id \
         WITH a, collect(b) AS bs RETURN a.id AS id, reverse(bs) AS r ORDER BY id",
    )
    .await;
    assert_eq!(
        element_ids(&got[0]["r"]),
        ["Person:3-", "Person:2-"],
        "{got:?}"
    );
    assert_eq!(element_ids(&got[1]["r"]), ["Person:3-"], "{got:?}");
    assert_eq!(element_ids(&got[3]["r"]), ["Person:5-"], "{got:?}");
    // ---- #1378b: a map holding a node list ----
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 AND b.id = 2 \
         RETURN {bs: [a, b]} AS m",
    )
    .await;
    assert_eq!(
        element_ids(&got[0]["m"]["bs"]),
        ["Person:1-", "Person:2-"],
        "{got:?}"
    );
    assert_eq!(got[0]["m"]["bs"][0]["properties"]["name"], "Ann", "{got:?}");
    assert_eq!(
        got[0]["m"]["bs"][1]["labels"],
        serde_json::json!(["Person"]),
        "{got:?}"
    );
    // Read back through a WITH: `m.bs` is the node list, `m` whole too.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 AND b.id = 2 \
         WITH {bs: [a, b]} AS m RETURN m.bs AS l, m AS whole, m.bs[0].name AS n",
    )
    .await;
    assert_eq!(
        element_ids(&got[0]["l"]),
        ["Person:1-", "Person:2-"],
        "{got:?}"
    );
    assert_eq!(
        element_ids(&got[0]["whole"]["bs"]),
        ["Person:1-", "Person:2-"],
        "{got:?}"
    );
    assert_eq!(got[0]["n"], "Ann", "{got:?}");
    // A collected list in a map, per group.
    let got = rows(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN a.id AS id, {bs: bs} AS m ORDER BY id",
    )
    .await;
    assert_eq!(element_ids(&got[1]["m"]["bs"]), ["Person:3-"], "{got:?}");
    assert_eq!(element_ids(&got[2]["m"]["bs"]), ["Person:4-"], "{got:?}");
    let mut ids = element_ids(&got[0]["m"]["bs"]);
    ids.sort();
    assert_eq!(ids, ["Person:2-", "Person:3-"], "{got:?}");
    cleanup().await;
}
