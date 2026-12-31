//! #1099 (Wave 6 §3): a finite-range variable-length walk expands to flat
//! join chains (`UNION ALL` of fixed-length arms, no `WITH RECURSIVE`) and
//! returns the same trails as the recursive walk — on a small cyclic graph
//! the trail-uniqueness rule (no relationship twice, nodes may repeat) is
//! what the flat pairwise-distinctness conjuncts must preserve. Expected
//! counts below are enumerated from the fixture's edges by hand (an
//! independent trail enumeration), the values a Neo4j oracle gives.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers. Tables are
//! dropped and recreated per test (one pair per test, so the tests may run
//! together), and dropped again at the end.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema(suffix: &str) -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: User\n      database: w6flat\n      \
         table: users_{suffix}\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        name: name\n  edges:\n    - type: FOLLOWS\n      \
         database: w6flat\n      table: follows_{suffix}\n      from_id: follower_id\n      \
         to_id: followed_id\n      edge_id: follow_id\n      from_node: User\n      \
         to_node: User\n      property_mappings:\n        follow_date: follow_date\n"
    ))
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

fn lowered(cypher: &str, suffix: &str) -> String {
    clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema(suffix)).unwrap()
}

async fn rows(cypher: &str, suffix: &str) -> Vec<Value> {
    let text = post(&lowered(cypher, suffix)).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup(suffix: &str) {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS w6flat".to_string(),
        format!("DROP TABLE IF EXISTS w6flat.follows_{suffix}"),
        format!("DROP TABLE IF EXISTS w6flat.users_{suffix}"),
        format!("CREATE TABLE w6flat.users_{suffix} (user_id UInt64, name String) ENGINE = MergeTree ORDER BY user_id"),
        format!("CREATE TABLE w6flat.follows_{suffix} (follow_id UInt64, follower_id UInt64, followed_id UInt64, follow_date Date) ENGINE = MergeTree ORDER BY (follower_id, followed_id)"),
        format!("INSERT INTO w6flat.users_{suffix} VALUES (1, 'u1'), (2, 'u2'), (3, 'u3'), (4, 'u4'), (5, 'u5'), (6, 'u6')"),
        // A cycle 1 -> 2 -> 3 -> 1, so trails revisit nodes but not edges.
        format!("INSERT INTO w6flat.follows_{suffix} VALUES \
         (1, 1, 2, '2023-01-01'), (2, 2, 3, '2023-01-01'), (3, 3, 1, '2023-01-01'), \
         (4, 2, 4, '2023-01-01'), (5, 4, 5, '2023-01-01'), (6, 1, 5, '2023-01-01'), \
         (7, 5, 6, '2023-01-01'), (8, 3, 4, '2023-01-01')"),
    ] {
        post(&sql).await;
    }
}

async fn teardown(suffix: &str) {
    for sql in [
        format!("DROP TABLE IF EXISTS w6flat.follows_{suffix}"),
        format!("DROP TABLE IF EXISTS w6flat.users_{suffix}"),
    ] {
        post(&sql).await;
    }
}

fn skip() -> bool {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return true;
    }
    false
}

#[tokio::test]
async fn a_finite_range_expands_to_flat_chains_on_live_clickhouse() {
    if skip() {
        return;
    }
    setup("a").await;
    // *1..2: 8 one-hop trails + 10 two-hop trails, as (start, end) pairs
    // (duplicates are distinct trails: (2, 4) direct and via 3, (3, 5) via
    // 1->5 and via 4).
    let cypher = "MATCH (a:User)-[:FOLLOWS*1..2]->(b:User) \
                  RETURN a.user_id AS x, b.user_id AS y ORDER BY x, y";
    let sql = lowered(cypher, "a");
    assert!(
        !sql.contains("WITH RECURSIVE") && !sql.contains("vlp_v1_path_inner"),
        "{sql}"
    );
    let got = rows(cypher, "a").await;
    let pairs: Vec<(i64, i64)> = got
        .iter()
        .map(|r| (r["x"].as_i64().unwrap(), r["y"].as_i64().unwrap()))
        .collect();
    assert_eq!(
        pairs,
        [
            (1, 2),
            (1, 3),
            (1, 4),
            (1, 5),
            (1, 6),
            (2, 1),
            (2, 3),
            (2, 4),
            (2, 4),
            (2, 5),
            (3, 1),
            (3, 2),
            (3, 4),
            (3, 5),
            (3, 5),
            (4, 5),
            (4, 6),
            (5, 6),
        ],
        "{got:?}"
    );
    // *0..2 by length: the zero arm is each node itself.
    let got = rows(
        "MATCH p=(a:User)-[:FOLLOWS*0..2]->(b:User) \
         RETURN length(p) AS l, count(*) AS c ORDER BY l",
        "a",
    )
    .await;
    let by_len: Vec<(i64, i64)> = got
        .iter()
        .map(|r| (r["l"].as_i64().unwrap(), r["c"].as_i64().unwrap()))
        .collect();
    assert_eq!(by_len, [(0, 6), (1, 8), (2, 10)], "{got:?}");
    // Exact *3 and *1..3 are beyond the two-hop flat bound (#1099, #1658
    // review): they stay recursive and return the same trails (11 exact,
    // 29 in the *1..3 value arm in all).
    for cypher in [
        "MATCH (a:User)-[:FOLLOWS*3]->(b:User) RETURN count(*) AS c",
        "MATCH p=(a:User)-[:FOLLOWS*1..3]->(b:User) RETURN p",
    ] {
        assert!(
            lowered(cypher, "a").contains("WITH RECURSIVE"),
            "{cypher}: {}",
            lowered(cypher, "a")
        );
    }
    let got = rows(
        "MATCH (a:User)-[:FOLLOWS*3]->(b:User) RETURN count(*) AS c",
        "a",
    )
    .await;
    assert_eq!(got[0]["c"].as_i64().unwrap(), 11, "{got:?}");
    let got = rows("MATCH p=(a:User)-[:FOLLOWS*1..3]->(b:User) RETURN p", "a").await;
    assert_eq!(got.len(), 29, "RETURN p rows");
    // Undirected (each edge both ways) and backward.
    let got = rows(
        "MATCH (a:User)-[:FOLLOWS*1..2]-(b:User) RETURN count(*) AS c",
        "a",
    )
    .await;
    assert_eq!(got[0]["c"].as_i64().unwrap(), 46, "{got:?}");
    let got = rows(
        "MATCH (a:User)<-[:FOLLOWS*1..2]-(b:User) RETURN count(*) AS c",
        "a",
    )
    .await;
    assert_eq!(got[0]["c"].as_i64().unwrap(), 18, "{got:?}");
    teardown("a").await;
}

#[tokio::test]
async fn carve_out_ranges_stay_recursive_on_live_clickhouse() {
    if skip() {
        return;
    }
    setup("b").await;
    // Unbounded stays recursive (and still terminates on the finite trails).
    let cypher = "MATCH (a:User)-[:FOLLOWS*1..]->(b:User) RETURN count(*) AS c";
    assert!(
        lowered(cypher, "b").contains("WITH RECURSIVE"),
        "{}",
        lowered(cypher, "b")
    );
    let got = rows(cypher, "b").await;
    assert_eq!(got[0]["c"].as_i64().unwrap(), 44, "{got:?}");
    // OPTIONAL (#603) stays recursive and matches the same 18 trails, plus
    // one NULL row for user 6, who follows no one.
    let cypher = "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS*1..2]->(b:User) \
                  RETURN count(*) AS c";
    assert!(
        lowered(cypher, "b").contains("WITH RECURSIVE"),
        "{}",
        lowered(cypher, "b")
    );
    let got = rows(cypher, "b").await;
    assert_eq!(got[0]["c"].as_i64().unwrap(), 19, "{got:?}");
    teardown("b").await;
}
