//! #1397: a `collect()` after an UNWIND collects each source row's list
//! first and flattens once, on a live ClickHouse: the flattened lists
//! keep each row's elements together in list order, NULL and empty
//! elements drop as before, and the 3M-row benchmark shapes complete
//! under `max_memory_usage = 4 GB` (pre-change: Code 241 / OOM-killed).
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema(db_table: &str, with_tags: bool) -> GraphSchema {
    let (db, table) = db_table.split_once('.').unwrap();
    let tags = if with_tags {
        "        tags: tags\n"
    } else {
        ""
    };
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n    - label: User\n      database: {db}\n      \
         table: {table}\n      node_id: user_id\n      property_mappings:\n        \
         user_id: user_id\n        grp: grp\n{tags}  edges: []\n"
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn post(sql: &str) -> String {
    post_params(sql, &[]).await
}

async fn post_params(sql: &str, extra: &[(&str, &str)]) -> String {
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let mut req = reqwest::Client::new()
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
        .body(sql.to_string());
    for (k, v) in extra {
        req = req.query(&[(k, v)]);
    }
    let response = req.send().await.unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{sql}: {text}");
    text
}

async fn rows(cypher: &str, schema: &GraphSchema) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, schema).unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

fn gated() -> bool {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return false;
    }
    true
}

/// Small graph: each source row's elements stay together, in list order;
/// NULL elements and empty lists contribute nothing, as before.
#[tokio::test]
async fn per_row_lists_keep_their_elements_together_on_live_clickhouse() {
    if !gated() {
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS w6bench",
        "DROP TABLE IF EXISTS w6bench.users_small",
        "CREATE TABLE w6bench.users_small (user_id UInt32, grp UInt32, tags Array(UInt64)) ENGINE = MergeTree ORDER BY user_id",
        "INSERT INTO w6bench.users_small VALUES (1, 0, [3, 1, 2]), (2, 0, [3, 1, 2]), (3, 1, []), (4, 1, [3, 1, 2])",
    ] {
        post(sql).await;
    }
    let schema = schema("w6bench.users_small", true);
    let got = rows(
        "MATCH (n:User) UNWIND [3, 1, 2] AS x WITH n.grp AS g, collect(x) AS c RETURN g, c ORDER BY g",
        &schema,
    )
    .await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(
        got[0]["c"],
        serde_json::json!([3, 1, 2, 3, 1, 2]),
        "{got:?}"
    );
    assert_eq!(
        got[1]["c"],
        serde_json::json!([3, 1, 2, 3, 1, 2]),
        "{got:?}"
    );
    // A NULL element is skipped; an empty source list flattens away.
    let got = rows(
        "MATCH (n:User) UNWIND n.tags AS x WITH n.grp AS g, collect(x) AS c RETURN g, c ORDER BY g",
        &schema,
    )
    .await;
    assert_eq!(
        got[0]["c"],
        serde_json::json!([3, 1, 2, 3, 1, 2]),
        "{got:?}"
    );
    assert_eq!(got[1]["c"], serde_json::json!([3, 1, 2]), "{got:?}");
    let got = rows(
        "MATCH (n:User) WHERE n.user_id = 1 UNWIND [1, null, 2] AS x RETURN collect(x) AS c",
        &schema,
    )
    .await;
    assert_eq!(got[0]["c"], serde_json::json!([1, 2]), "{got:?}");
}

/// The #1397 benchmark scale: 3M rows × `range(1, 20)` = 60M elements in
/// 1000 groups. Both shapes complete under a 4 GB cap, with the
/// pre-change result fingerprint (1000 groups, 60M elements summing to
/// 630M, first element 1 and last 20 in every row's list).
#[tokio::test]
async fn the_benchmark_shapes_complete_under_four_gb_on_live_clickhouse() {
    if !gated() {
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS w6bench",
        "DROP TABLE IF EXISTS w6bench.users",
        "CREATE TABLE w6bench.users (user_id UInt32, grp UInt32) ENGINE = Memory",
        "INSERT INTO w6bench.users SELECT number, intDiv(number, 3000) FROM numbers(3000000)",
    ] {
        post(sql).await;
    }
    let schema = schema("w6bench.users", false);
    async fn capped(sql: String, qid: &str) -> String {
        post_params(
            &sql,
            &[
                ("query_id", qid),
                ("max_memory_usage", "4000000000"),
                ("collect_hash_table_stats_during_joins", "0"),
            ],
        )
        .await
    }
    // Grouped.
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "MATCH (n:User) UNWIND range(1, 20) AS x WITH n.grp AS g, collect(x) AS c RETURN g, c",
        &schema,
    )
    .unwrap();
    let wrapped = format!(
        "SELECT count() AS groups, sum(length(c)) AS elems, sum(arraySum(c)) AS total, \
         sum(c[1]) AS firsts, sum(c[20]) AS lasts FROM ({sql}) FORMAT JSON"
    );
    let text = capped(wrapped, "w6-1397-live-grouped").await;
    let json: Value = serde_json::from_str(&text).unwrap();
    let row = &json["data"][0];
    assert_eq!(row["groups"], serde_json::json!(1000), "{row}");
    assert_eq!(row["elems"], serde_json::json!(60000000), "{row}");
    assert_eq!(row["total"], serde_json::json!(630000000), "{row}");
    assert_eq!(row["firsts"], serde_json::json!(1000), "{row}");
    assert_eq!(row["lasts"], serde_json::json!(20000), "{row}");
    // Ungrouped: one 60M-element list, computed under the cap.
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(
        "MATCH (n:User) UNWIND range(1, 20) AS x RETURN collect(x) AS c",
        &schema,
    )
    .unwrap();
    let wrapped = format!(
        "SELECT length(c) AS elems, arraySum(c) AS total, c[1] AS first, c[60000000] AS last \
         FROM ({sql}) FORMAT JSON"
    );
    let text = capped(wrapped, "w6-1397-live-ungrouped").await;
    let json: Value = serde_json::from_str(&text).unwrap();
    let row = &json["data"][0];
    assert_eq!(row["elems"], serde_json::json!(60000000), "{row}");
    assert_eq!(row["total"], serde_json::json!(630000000), "{row}");
    assert_eq!(row["first"], serde_json::json!(1), "{row}");
    assert_eq!(row["last"], serde_json::json!(20), "{row}");
}
