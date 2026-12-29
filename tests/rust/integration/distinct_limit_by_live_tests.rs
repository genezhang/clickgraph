//! #1335: a plain DISTINCT of a path value is `LIMIT 1 BY` its key.
//!
//! The unit tests see only the SQL text; this tier runs that SQL on a
//! live ClickHouse over a small cyclic fixture and checks the rows:
//! each DISTINCT form returns exactly the plain form's rows (every
//! path in the fixture is distinct, so the multisets must match),
//! and an OPTIONAL MATCH yields its one unmatched category. Counts
//! were verified against Neo4j 5.26 on the same fixture (15 paths).
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;

fn schema() -> clickgraph::graph_catalog::graph_schema::GraphSchema {
    GraphSchemaConfig::from_yaml_str(
        "graph_schema:\n  nodes:\n    - label: User\n      database: w6x1335\n      \
         table: users\n      node_id: user_id\n      property_mappings: {user_id: user_id, name: full_name}\n  \
         edges:\n    - type: FOLLOWS\n      database: w6x1335\n      table: follows\n      \
         from_id: follower_id\n      to_id: followed_id\n      from_node: User\n      to_node: User\n      \
         property_mappings: {follow_date: follow_date}\n",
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

/// The rows of `cypher`'s generated SQL, each row serialized sorted.
async fn rows(
    cypher: &str,
    schema: &clickgraph::graph_catalog::graph_schema::GraphSchema,
) -> Vec<String> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema)
        .unwrap_or_else(|e| panic!("{cypher}: {e}"));
    let json: Value = serde_json::from_str(&run(sql, cypher).await).unwrap();
    let mut rows: Vec<String> = json["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.to_string())
        .collect();
    rows.sort();
    rows
}

const PATH: &str = "(a:User)-[:FOLLOWS*1..2]->(b:User)";

#[tokio::test]
async fn distinct_path_values_limit_by_their_key_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let schema = schema();
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS w6x1335",
        "DROP TABLE IF EXISTS w6x1335.users",
        "DROP TABLE IF EXISTS w6x1335.follows",
        "CREATE TABLE w6x1335.users (user_id UInt32, full_name String) \
         ENGINE = MergeTree ORDER BY user_id",
        "CREATE TABLE w6x1335.follows (follower_id UInt32, followed_id UInt32, follow_date Date) \
         ENGINE = MergeTree ORDER BY (follower_id, followed_id)",
        "INSERT INTO w6x1335.users VALUES (1,'u1'),(2,'u2'),(3,'u3'),(4,'u4'),(5,'u5'),(6,'u6')",
        // A cycle (1->2->3->1) so trail uniqueness is exercised; user 6
        // has no outgoing edge (the OPTIONAL case below).
        "INSERT INTO w6x1335.follows VALUES (1,2,'2020-01-01'),(2,3,'2020-01-01'),\
         (3,1,'2020-01-01'),(2,4,'2020-01-01'),(4,5,'2020-01-01'),(1,5,'2020-01-01'),\
         (5,6,'2020-01-01')",
    ] {
        run(ddl.to_string(), ddl).await;
    }

    // 15 paths *1..2 (Neo4j-verified), all distinct as values, nodes and
    // relationships alike: DISTINCT must return the plain rows.
    for (distinct, plain) in [
        (
            format!("MATCH p={PATH} RETURN DISTINCT p"),
            format!("MATCH p={PATH} RETURN p"),
        ),
        (
            format!("MATCH p={PATH} RETURN DISTINCT nodes(p)"),
            format!("MATCH p={PATH} RETURN nodes(p)"),
        ),
        (
            format!("MATCH p={PATH} RETURN DISTINCT relationships(p)"),
            format!("MATCH p={PATH} RETURN relationships(p)"),
        ),
        (
            format!("MATCH p={PATH} WITH DISTINCT p RETURN p"),
            format!("MATCH p={PATH} RETURN p"),
        ),
    ] {
        let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(&distinct, &schema)
            .unwrap_or_else(|e| panic!("{distinct}: {e}"));
        assert!(sql.contains("LIMIT 1 BY"), "{distinct}\n{sql}");
        let got = rows(&distinct, &schema).await;
        let want = rows(&plain, &schema).await;
        assert_eq!(got.len(), 15, "{distinct}");
        assert_eq!(got, want, "{distinct}");
    }

    // OPTIONAL: user 6 matches no path. The DISTINCT keeps exactly the
    // plain rows plus that one unmatched category: for a scalar read
    // one NULL row; for the path value the bound plan's unmatched
    // category (the start node alone), unchanged from GROUP BY.
    let plain_opt = rows(
        "MATCH (a:User) OPTIONAL MATCH p=(a)-[:FOLLOWS*1..2]->(b:User) RETURN p",
        &schema,
    )
    .await;
    let distinct_opt = rows(
        "MATCH (a:User) OPTIONAL MATCH p=(a)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p",
        &schema,
    )
    .await;
    assert_eq!(distinct_opt.len(), 16);
    assert_eq!(distinct_opt, plain_opt);
    let singletons = distinct_opt
        .iter()
        .filter(|r| r.matches("User:").count() == 1)
        .count();
    assert_eq!(singletons, 1, "{distinct_opt:?}");

    let scalars = rows(
        "MATCH (a:User) OPTIONAL MATCH (a)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT b.user_id",
        &schema,
    )
    .await;
    // The unmatched row reads as the column default (no user 0 exists).
    let nulls = scalars.iter().filter(|r| *r == "{\"b.user_id\":0}").count();
    assert_eq!(scalars.len(), 7, "{scalars:?}");
    assert_eq!(nulls, 1, "{scalars:?}");
}
