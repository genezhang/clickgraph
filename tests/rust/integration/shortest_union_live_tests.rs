//! #1445: a union shortest path with a length condition returns the count
//! on a live ClickHouse (`c = 28` on the standard dataset, as the issue
//! records). The unit pin only sees the Databricks SQL text; only a real
//! ClickHouse shows the ClickHouse dialect's trails complete and count.
//!
//! Equivalence basis: the generated ClickHouse SQL is byte-identical to
//! main's shape for this query (corpus golden
//! `wave3_1445_union_shortest_length.clickhouse.sql`; the #1445 slice does
//! not change the ClickHouse shape), and #1445 records ClickHouse returning
//! `c = 28` on main. This test re-asserts that count on the generated SQL
//! when run against a real ClickHouse; it is an owner/CI-run row — a local
//! Docker VM (7.7 GiB) OOM-kills enumerating the exhaustive trails, so the
//! row must not be claimed as run where it OOM'd.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers. The seeded
//! tables are the standard schema's (`social_integration`), with the same
//! rows the Python integration suite loads (`conftest.py`).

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

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS test_integration",
        "DROP TABLE IF EXISTS test_integration.users_test",
        "CREATE TABLE test_integration.users_test (user_id UInt32, full_name String,          email_address String, age UInt8, registration_date Date, is_active UInt8,          country String, city String) ENGINE = Memory",
        "DROP TABLE IF EXISTS test_integration.posts_test",
        "CREATE TABLE test_integration.posts_test (post_id UInt32, post_title String,          post_content String, post_date Date, author_id UInt32) ENGINE = Memory",
        "DROP TABLE IF EXISTS test_integration.user_follows_test",
        "CREATE TABLE test_integration.user_follows_test (follow_id UInt32,          follower_id UInt32, followed_id UInt32, follow_date Date) ENGINE = Memory",
        "DROP TABLE IF EXISTS test_integration.post_likes_test",
        "CREATE TABLE test_integration.post_likes_test (like_id UInt32, user_id UInt32,          post_id UInt32, like_date Date) ENGINE = Memory",
        "INSERT INTO test_integration.users_test VALUES (1, 'Alice Johnson', 'alice@example.com', 28, '2020-01-15', 1, 'USA', 'New York'), (2, 'Bob Smith', 'bob@example.com', 32, '2019-05-20', 1, 'UK', 'London'), (3, 'Carol White', 'carol@example.com', 25, '2021-03-10', 1, 'Canada', 'Toronto'), (4, 'David Brown', 'david@example.com', 35, '2018-11-25', 1, 'Australia', 'Sydney'), (5, 'Eve Davis', 'eve@example.com', 29, '2020-07-08', 1, 'USA', 'San Francisco'), (6, 'Frank Miller', 'frank@example.com', 31, '2019-09-14', 1, 'Germany', 'Berlin'), (7, 'Grace Lee', 'grace@example.com', 27, '2020-12-01', 1, 'South Korea', 'Seoul'), (8, 'Henry Wilson', 'henry@example.com', 33, '2019-02-18', 1, 'USA', 'Chicago'), (9, 'Iris Martinez', 'iris@example.com', 26, '2021-06-22', 1, 'Spain', 'Madrid'), (10, 'Jack Taylor', 'jack@example.com', 30, '2020-04-11', 1, 'USA', 'Boston'), (11, 'Kate Anderson', 'kate@example.com', 28, '2020-08-19', 1, 'UK', 'Manchester'), (12, 'Liam Thomas', 'liam@example.com', 34, '2018-10-05', 1, 'Ireland', 'Dublin'), (13, 'Mia Jackson', 'mia@example.com', 24, '2021-01-30', 1, 'USA', 'Austin'), (14, 'Noah Harris', 'noah@example.com', 36, '2017-12-12', 1, 'Canada', 'Vancouver'), (15, 'Olivia Clark', 'olivia@example.com', 29, '2020-05-25', 1, 'Australia', 'Melbourne'), (16, 'Paul Lewis', 'paul@example.com', 31, '2019-07-14', 1, 'USA', 'Seattle'), (17, 'Quinn Walker', 'quinn@example.com', 27, '2020-11-08', 1, 'UK', 'Edinburgh'), (18, 'Rachel Hall', 'rachel@example.com', 25, '2021-02-16', 1, 'USA', 'Portland'), (19, 'Sam Allen', 'sam@example.com', 32, '2019-04-22', 1, 'Canada', 'Montreal'), (20, 'Tina Young', 'tina@example.com', 28, '2020-09-03', 1, 'USA', 'Denver'), (21, 'Uma King', 'uma@example.com', 26, '2021-05-17', 1, 'India', 'Mumbai'), (22, 'Victor Wright', 'victor@example.com', 35, '2018-08-29', 1, 'USA', 'Miami'), (23, 'Wendy Lopez', 'wendy@example.com', 30, '2020-03-12', 1, 'Mexico', 'Mexico City'), (24, 'Xavier Hill', 'xavier@example.com', 33, '2019-06-05', 1, 'USA', 'Dallas'), (25, 'Yara Scott', 'yara@example.com', 27, '2020-10-20', 1, 'UAE', 'Dubai'), (26, 'Zack Green', 'zack@example.com', 29, '2020-02-14', 1, 'USA', 'Phoenix'), (27, 'Amy Adams', 'amy@example.com', 31, '2019-11-30', 1, 'UK', 'Bristol'), (28, 'Ben Baker', 'ben@example.com', 28, '2020-07-25', 1, 'USA', 'Atlanta'), (29, 'Chloe Carter', 'chloe@example.com', 26, '2021-04-08', 1, 'Canada', 'Calgary'), (30, 'Dan Foster', 'dan@example.com', 34, '2018-09-16', 0, 'USA', 'Detroit')",
        "INSERT INTO test_integration.posts_test VALUES (1, 'Introduction', 'Hello everyone!', '2023-01-01', 1), (2, 'First Post', 'My first post here', '2023-01-02', 2), (3, 'Tech News', 'Latest in technology', '2023-01-03', 3), (4, 'Travel Blog', 'My trip to Europe', '2023-01-04', 4), (5, 'Cooking Tips', 'Best pasta recipe', '2023-01-05', 5), (6, 'Music Review', 'New album review', '2023-01-06', 6), (7, 'Book Club', 'This months book', '2023-01-07', 7), (8, 'Fitness Journey', 'Week 1 progress', '2023-01-08', 8), (9, 'Photography', 'Sunset shots', '2023-01-09', 9), (10, 'Gaming News', 'New game release', '2023-01-10', 10), (11, 'Movie Review', 'Latest blockbuster', '2023-01-11', 1), (12, 'DIY Projects', 'Home improvement', '2023-01-12', 2), (13, 'Pet Stories', 'My dogs adventure', '2023-01-13', 3), (14, 'Fashion Trends', 'Spring collection', '2023-01-14', 4), (15, 'Career Advice', 'Job hunting tips', '2023-01-15', 5), (16, 'Investment Tips', 'Stock market basics', '2023-01-16', 6), (17, 'Gardening', 'Growing tomatoes', '2023-01-17', 7), (18, 'Art Exhibition', 'Local art show', '2023-01-18', 8), (19, 'Science Facts', 'Space discoveries', '2023-01-19', 9), (20, 'History Lesson', 'Ancient Rome', '2023-01-20', 10)",
        "INSERT INTO test_integration.user_follows_test VALUES (1, 1, 2, '2023-01-01'), (2, 1, 3, '2023-01-02'), (3, 1, 5, '2023-01-03'), (4, 2, 1, '2023-01-04'), (5, 2, 4, '2023-01-05'), (6, 2, 6, '2023-01-06'), (7, 3, 1, '2023-01-07'), (8, 3, 7, '2023-01-08'), (9, 3, 8, '2023-01-09'), (10, 4, 2, '2023-01-10'), (11, 4, 9, '2023-01-11'), (12, 4, 10, '2023-01-12'), (13, 5, 1, '2023-01-13'), (14, 5, 11, '2023-01-14'), (15, 5, 12, '2023-01-15'), (16, 6, 2, '2023-01-16'), (17, 6, 13, '2023-01-17'), (18, 6, 14, '2023-01-18'), (19, 7, 3, '2023-01-19'), (20, 7, 15, '2023-01-20')",
        "INSERT INTO test_integration.post_likes_test VALUES (1, 1, 2, '2023-01-02'), (2, 1, 3, '2023-01-03'), (3, 1, 5, '2023-01-05'), (4, 2, 1, '2023-01-01'), (5, 2, 3, '2023-01-03'), (6, 2, 6, '2023-01-06'), (7, 3, 1, '2023-01-01'), (8, 3, 7, '2023-01-07'), (9, 3, 8, '2023-01-08'), (10, 4, 2, '2023-01-02'), (11, 4, 9, '2023-01-09'), (12, 4, 10, '2023-01-10'), (13, 5, 1, '2023-01-01'), (14, 5, 11, '2023-01-11'), (15, 5, 12, '2023-01-12'), (16, 6, 2, '2023-01-02'), (17, 6, 13, '2023-01-13'), (18, 6, 14, '2023-01-14'), (19, 7, 3, '2023-01-03'), (20, 7, 15, '2023-01-15')",
    ] {
        post(sql).await;
    }
}

#[tokio::test]
async fn a_union_shortest_path_with_a_length_condition_counts_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = super::STANDARD_LIVE_LOCK.lock().await;
    setup().await;
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "MATCH p = shortestPath((a:User)-[:FOLLOWS|LIKED*]-(b)) \
         WHERE a.user_id = 4 AND length(p) > 2 RETURN count(*) AS c",
        &social(),
    )
    .unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    let data = json["data"].as_array().unwrap();
    assert_eq!(data.len(), 1, "{data:?}");
    assert_eq!(data[0]["c"].as_u64(), Some(28), "{data:?}");
}
