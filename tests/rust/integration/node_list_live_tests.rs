//! S15a/S15b live rows (#1380, #1378): mixed-label node lists return
//! graph values, and pattern comprehensions / CASE / index / slice /
//! DISTINCT of node lists answer as Neo4j does (the #1378 table:
//! counts 5 / 2 / 0), on a real ClickHouse. `min()` of a node list
//! stays refused by name. Skipped without `CLICKHOUSE_URL`.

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
    // `min()` of a node list stays refused by name (no SQL to run).
    let err = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, collect(b) AS bs \
         RETURN min(bs) AS m",
        &schema(),
    )
    .unwrap_err();
    assert!(
        err.contains("min() of lists of nodes or relationships"),
        "{err}"
    );
    cleanup().await;
}
