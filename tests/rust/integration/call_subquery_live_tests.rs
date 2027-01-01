//! #1585 item 1: `CALL { <query> }` subqueries execute end-to-end on a live
//! ClickHouse — the bi-16 shape (scalar imports, an inner OPTIONAL MATCH and
//! aggregate, then an outer `collect` of maps and a comprehension over the
//! carried maps), the bi-4 shape (a list import and a `UNION ALL` body), and
//! the fan-out / drop semantics (an inner query with no rows drops the outer
//! row; N inner rows multiply it).
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers. Tables are
//! the standard schema's (`social_integration`), seeded here with a small
//! hand-checked fixture.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn social() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(include_str!(
        "../../../schemas/test/social_integration.yaml"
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
            (
                "user",
                std::env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string()),
            ),
            (
                "password",
                std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "test_pass".to_string()),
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

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS test_integration",
        "DROP TABLE IF EXISTS test_integration.users_test",
        "CREATE TABLE test_integration.users_test (user_id UInt32, full_name String, email_address String, age UInt8, registration_date Date, is_active UInt8, country String, city String) ENGINE = Memory",
        "DROP TABLE IF EXISTS test_integration.posts_test",
        "CREATE TABLE test_integration.posts_test (post_id UInt32, post_title String, post_content String, post_date Date, author_id UInt32) ENGINE = Memory",
        "DROP TABLE IF EXISTS test_integration.user_follows_test",
        "CREATE TABLE test_integration.user_follows_test (follow_id UInt32, follower_id UInt32, followed_id UInt32, follow_date Date) ENGINE = Memory",
        "DROP TABLE IF EXISTS test_integration.post_likes_test",
        "CREATE TABLE test_integration.post_likes_test (like_id UInt32, user_id UInt32, post_id UInt32, like_date Date) ENGINE = Memory",
        // Users: 1 Alice (USA, posts 10,11), 2 Bob (USA, post 12),
        // 3 Carol (UK, posts 13,14,15), 4 Dave (UK, no posts).
        "INSERT INTO test_integration.users_test VALUES (1, 'Alice', 'a@x', 28, '2020-01-15', 1, 'USA', 'NYC'), (2, 'Bob', 'b@x', 32, '2019-05-20', 1, 'USA', 'LA'), (3, 'Carol', 'c@x', 25, '2021-03-10', 1, 'UK', 'London'), (4, 'Dave', 'd@x', 35, '2018-11-25', 1, 'UK', 'Manchester')",
        "INSERT INTO test_integration.posts_test VALUES (10, 'P10', 'x', '2023-01-01', 1), (11, 'P11', 'x', '2023-01-02', 1), (12, 'P12', 'x', '2023-01-03', 2), (13, 'P13', 'x', '2023-01-04', 3), (14, 'P14', 'x', '2023-01-05', 3), (15, 'P15', 'x', '2023-01-06', 3)",
        // FOLLOWS: 1->2, 1->3, 2->1, 3->1 (follower -> followed).
        "INSERT INTO test_integration.user_follows_test VALUES (1, 1, 2, '2023-01-01'), (2, 1, 3, '2023-01-02'), (3, 2, 1, '2023-01-03'), (4, 3, 1, '2023-01-04')",
    ] {
        post(sql).await;
    }
}

async fn run(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &social())
        .unwrap_or_else(|e| panic!("translate {cypher}: {e}"));
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

#[tokio::test]
async fn call_subquery_bi16_shape_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    // bi-16 shape: scalar imports (paramMinAge, as bi-16's tag/date), inner
    // MATCH + OPTIONAL MATCH + aggregating WITH, outer collect of maps + a
    // comprehension over the carried maps. A (age >= 28): Alice cm=2, Bob
    // cm=1 (Dave has no posts). B (age >= 25): Alice 2, Bob 1, Carol 3.
    // Outer keeps users with both letters: Alice (2,2), Bob (1,1); Carol has
    // no A row, so size(results)=1 for her -> filtered out.
    let rows = run(
        "UNWIND [{letter: 'A', minAge: 28}, {letter: 'B', minAge: 25}] AS p \
         WITH p.letter AS paramLetter, p.minAge AS paramMinAge \
         CALL { \
           WITH paramMinAge \
           MATCH (u:User)-[:AUTHORED]->(post:Post) \
           WHERE u.age >= paramMinAge \
           OPTIONAL MATCH (u)-[:FOLLOWS]-(v:User) \
           WITH u, count(DISTINCT post) AS cm, count(DISTINCT v) AS cp2 \
           WHERE cp2 <= 10 \
           RETURN u, cm \
         } \
         WITH u, collect({letter: paramLetter, messageCount: cm}) AS results \
         WHERE size(results) = 2 \
         RETURN u.user_id AS id, \
           [r IN results WHERE r.letter = 'A' | r.messageCount][0] AS a, \
           [r IN results WHERE r.letter = 'B' | r.messageCount][0] AS b \
         ORDER BY a + b DESC, id ASC",
    )
    .await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["id"].as_u64(), Some(1), "{rows:?}");
    assert_eq!(rows[0]["a"].as_u64(), Some(2), "{rows:?}");
    assert_eq!(rows[0]["b"].as_u64(), Some(2), "{rows:?}");
    assert_eq!(rows[1]["id"].as_u64(), Some(2), "{rows:?}");
    assert_eq!(rows[1]["a"].as_u64(), Some(1), "{rows:?}");
    assert_eq!(rows[1]["b"].as_u64(), Some(1), "{rows:?}");
}

#[tokio::test]
async fn call_subquery_bi4_shape_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    // bi-4 shape: a list import (topUsers, a collect of nodes) and a
    // UNION ALL body whose arms return a freshly matched person, as the
    // official query does. topUsers = users 1..3 (user_id < 4).
    // Arm 1 (t follows person, person authored post), grouped by person as
    // bi-4's is: Bob 1, Carol 3, Alice 2. Arm 2 (person followed by a top
    // user gets 0): persons 2,3,1,1. Outer sums: Carol 3, Alice 2, Bob 1.
    let rows = run("MATCH (u:User) WHERE u.user_id < 4 \
         WITH collect(u) AS topUsers \
         CALL { \
           WITH topUsers \
           UNWIND topUsers AS t \
           MATCH (t)-[:FOLLOWS]->(person:User)-[:AUTHORED]->(post:Post) \
           WITH person, post \
           RETURN person, count(DISTINCT post) AS messageCount \
         UNION ALL \
           WITH topUsers \
           UNWIND topUsers AS t \
           MATCH (person:User)<-[:FOLLOWS]-(t) \
           RETURN person, 0 AS messageCount \
         } \
         RETURN person.user_id AS pid, sum(messageCount) AS mc \
         ORDER BY mc DESC, pid ASC")
    .await;
    let got: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| (r["pid"].as_u64().unwrap(), r["mc"].as_u64().unwrap()))
        .collect();
    assert_eq!(got, vec![(3, 3), (1, 2), (2, 1)], "{rows:?}");
}

#[tokio::test]
async fn call_subquery_over_duplicate_outer_rows_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    // Duplicate outer rows are two body evaluations: the aggregate counts
    // per outer row (4 rows of c=1), not per distinct x (2 rows of c=2).
    let rows = run(
        "UNWIND [1, 1] AS x CALL { WITH x UNWIND [1, 2] AS y RETURN y, count(*) AS c } \
         RETURN x, y, c ORDER BY y ASC, x ASC",
    )
    .await;
    let got: Vec<(u64, u64, u64)> = rows
        .iter()
        .map(|r| {
            (
                r["x"].as_u64().unwrap(),
                r["y"].as_u64().unwrap(),
                r["c"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![(1, 1, 1), (1, 1, 1), (1, 2, 1), (1, 2, 1)],
        "{rows:?}"
    );
    // A DISTINCT body is per outer row too: two (1,1) rows, not one.
    let rows =
        run("UNWIND [1, 1] AS x CALL { WITH x RETURN DISTINCT x AS y } RETURN x, y ORDER BY y ASC")
            .await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|r| r["y"].as_u64() == Some(1)), "{rows:?}");
    // A UNION arm's DISTINCT likewise: each outer row's arm1 gives one 5.
    let rows = run("UNWIND [1, 1] AS x CALL { WITH x RETURN DISTINCT 5 AS c \
         UNION ALL WITH x RETURN 6 AS c } RETURN c")
    .await;
    let mut got: Vec<u64> = rows.iter().map(|r| r["c"].as_u64().unwrap()).collect();
    got.sort_unstable();
    assert_eq!(got, vec![5, 5, 6, 6], "{rows:?}");
    // So is an aggregate in the middle of an arm: the users above 1 by
    // country are UK 2 and USA 1, above 2 UK 2.
    let rows = run("UNWIND [1, 1, 2] AS x \
         CALL { WITH x MATCH (u:User) WHERE u.user_id > x \
                WITH u.country AS k, count(*) AS c RETURN k, c \
                UNION ALL WITH x RETURN 'x' AS k, x AS c } \
         RETURN k, c ORDER BY k ASC, c ASC")
    .await;
    let got: Vec<(&str, u64)> = rows
        .iter()
        .map(|r| (r["k"].as_str().unwrap(), r["c"].as_u64().unwrap()))
        .collect();
    assert_eq!(
        got,
        [
            ("UK", 2),
            ("UK", 2),
            ("UK", 2),
            ("USA", 1),
            ("USA", 1),
            ("x", 1),
            ("x", 1),
            ("x", 2)
        ],
        "{rows:?}"
    );
}

#[tokio::test]
async fn call_subquery_fans_out_and_drops_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    // Drop: x=99 matches no user inside, so its outer row is gone.
    let rows = run("UNWIND [1, 99] AS x \
         CALL { WITH x MATCH (u:User) WHERE u.user_id = x RETURN u.user_id AS id } \
         RETURN x, id ORDER BY x ASC")
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["x"].as_u64(), Some(1), "{rows:?}");
    assert_eq!(rows[0]["id"].as_u64(), Some(1), "{rows:?}");
    // Fan-out: one outer row x 4 users inside = 4 rows.
    let rows = run("UNWIND [7] AS x \
         CALL { WITH x MATCH (u:User) RETURN u.user_id AS id } \
         RETURN x, id ORDER BY id ASC")
    .await;
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert!(rows.iter().all(|r| r["x"].as_u64() == Some(7)), "{rows:?}");
}

#[tokio::test]
async fn call_subquery_residual_shapes_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    // Empty group: x=99 matches no user, so count(u) is 0 on that outer
    // row (not a dropped row, not a global count).
    let rows = run(
        "UNWIND [1, 99] AS x CALL { WITH x MATCH (u:User) WHERE u.user_id = x \
         RETURN count(u) AS c } RETURN x, c ORDER BY x ASC",
    )
    .await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["c"].as_u64(), Some(1), "{rows:?}");
    assert_eq!(rows[1]["c"].as_u64(), Some(0), "{rows:?}");
    // count(*) over the empty group is 0 too.
    let rows = run(
        "UNWIND [99] AS x CALL { WITH x MATCH (u:User) WHERE u.user_id = x \
         RETURN count(*) AS c } RETURN x, c",
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["c"].as_u64(), Some(0), "{rows:?}");
    // Per-row ORDER BY + LIMIT: x=1 sees {10,1,2} -> 10,2; x=2 sees
    // {20,2,3} -> 20,3.
    let rows = run(
        "UNWIND [1, 2] AS x CALL { WITH x UNWIND [x * 10, x, x + 1] AS y \
         RETURN y ORDER BY y DESC LIMIT 2 } RETURN x, y ORDER BY x ASC, y DESC",
    )
    .await;
    let got: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| (r["x"].as_u64().unwrap(), r["y"].as_u64().unwrap()))
        .collect();
    assert_eq!(got, vec![(1, 10), (1, 2), (2, 20), (2, 3)], "{rows:?}");
    // Per-row SKIP + LIMIT.
    let rows = run(
        "UNWIND [1, 2] AS x CALL { WITH x UNWIND [x * 10, x, x + 1] AS y \
         RETURN y ORDER BY y DESC SKIP 1 LIMIT 1 } RETURN x, y ORDER BY x ASC",
    )
    .await;
    let got: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| (r["x"].as_u64().unwrap(), r["y"].as_u64().unwrap()))
        .collect();
    assert_eq!(got, vec![(1, 2), (2, 3)], "{rows:?}");
    // A UNION arm's per-row LIMIT.
    let rows = run(
        "UNWIND [1, 2, 3] AS x CALL { WITH x RETURN x AS y ORDER BY y DESC LIMIT 1 \
         UNION ALL WITH x RETURN 0 AS y } RETURN y",
    )
    .await;
    let mut got: Vec<u64> = rows.iter().map(|r| r["y"].as_u64().unwrap()).collect();
    got.sort_unstable();
    assert_eq!(got, vec![0, 0, 0, 1, 2, 3], "{rows:?}");
    // Plain UNION dedups per outer row: each of the two x=1 rows gives
    // {1, 2}; the arms returning the same x dedup to one row per outer row.
    let rows = run(
        "UNWIND [1, 1] AS x CALL { WITH x RETURN x AS y UNION WITH x RETURN x + 1 AS y } \
         RETURN y",
    )
    .await;
    let mut got: Vec<u64> = rows.iter().map(|r| r["y"].as_u64().unwrap()).collect();
    got.sort_unstable();
    assert_eq!(got, vec![1, 1, 2, 2], "{rows:?}");
    let rows = run(
        "UNWIND [1, 1] AS x CALL { WITH x RETURN x AS y UNION WITH x RETURN x AS y } \
         RETURN y",
    )
    .await;
    let mut got: Vec<u64> = rows.iter().map(|r| r["y"].as_u64().unwrap()).collect();
    got.sort_unstable();
    assert_eq!(got, vec![1, 1], "{rows:?}");
}

#[tokio::test]
async fn call_subquery_residual_refusals_stay_loud_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    // Bool/number UNION column: the CALL body's arms keep their common
    // type (the enclosing plan may aggregate it); ClickHouse's common
    // type of Bool and a number is Bool, which would read 5 as true.
    let err = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "UNWIND [1] AS x CALL { WITH x RETURN true AS v UNION ALL WITH x RETURN 5 AS v } \
         RETURN v",
        &social(),
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("mixes a boolean and a number"), "{err}");
    // A non-deterministic prefix is drawn once per arm, not once per query.
    let err = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "UNWIND range(1, 3) AS i WITH i, rand() AS r \
         CALL { WITH r RETURN r AS v UNION ALL WITH r RETURN r AS v } \
         RETURN count(DISTINCT v) AS d",
        &social(),
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("each arm would evaluate it again"), "{err}");
}

#[tokio::test]
async fn call_subquery_residual_edge_shapes_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    // sum over the empty group is 0; a tied second MATCH fans the
    // null-extended row out to nothing (count(v): Alice follows 2).
    let rows = run(
        "UNWIND [1, 99] AS x CALL { WITH x MATCH (u:User) WHERE u.user_id = x \
         RETURN sum(u.age) AS s } RETURN x, s ORDER BY x ASC",
    )
    .await;
    assert_eq!(rows[0]["s"].as_u64(), Some(28), "{rows:?}");
    assert_eq!(rows[1]["s"].as_u64(), Some(0), "{rows:?}");
    let rows = run(
        "UNWIND [1, 99] AS x CALL { WITH x MATCH (u:User) WHERE u.user_id = x \
         MATCH (u)-[:FOLLOWS]->(v:User) RETURN count(v) AS c } \
         RETURN x, c ORDER BY x ASC",
    )
    .await;
    assert_eq!(rows[0]["c"].as_u64(), Some(2), "{rows:?}");
    assert_eq!(rows[1]["c"].as_u64(), Some(0), "{rows:?}");
    // An already-optional MATCH (nothing to flip) and a plain WITH
    // between the MATCH and the aggregate.
    let rows = run(
        "UNWIND [99] AS x CALL { WITH x OPTIONAL MATCH (u:User) WHERE u.user_id = x \
         RETURN count(u) AS c } RETURN x, c",
    )
    .await;
    assert_eq!(rows[0]["c"].as_u64(), Some(0), "{rows:?}");
    let rows = run(
        "UNWIND [99] AS x CALL { WITH x MATCH (u:User) WHERE u.user_id = x \
         WITH u RETURN count(u) AS c } RETURN x, c",
    )
    .await;
    assert_eq!(rows[0]["c"].as_u64(), Some(0), "{rows:?}");
    // A mid-body WITH's limit is per outer row.
    let rows = run("UNWIND [1, 2] AS x CALL { WITH x UNWIND [x * 10, x] AS y \
         WITH y ORDER BY y DESC LIMIT 1 RETURN y } RETURN x, y ORDER BY x ASC")
    .await;
    let got: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| (r["x"].as_u64().unwrap(), r["y"].as_u64().unwrap()))
        .collect();
    assert_eq!(got, vec![(1, 10), (2, 20)], "{rows:?}");
    // The outer query's own LIMIT stays global.
    let rows = run(
        "UNWIND [1, 2, 3] AS x CALL { WITH x RETURN x AS y ORDER BY y LIMIT 1 } \
         RETURN y LIMIT 2",
    )
    .await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    // Plain UNION over MATCH outer rows: one row per user, not two.
    let rows = run("MATCH (u:User) CALL { WITH u RETURN u.user_id AS y \
         UNION WITH u RETURN u.user_id AS y } RETURN y ORDER BY y ASC")
    .await;
    let got: Vec<u64> = rows.iter().map(|r| r["y"].as_u64().unwrap()).collect();
    assert_eq!(got, vec![1, 2, 3, 4], "{rows:?}");
}
