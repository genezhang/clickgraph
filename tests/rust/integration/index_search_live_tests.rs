//! #1683: the vector and full-text searches return only rows a `MATCH` of the
//! index's label shows, on a live ClickHouse.
//!
//! The unit tests see only the SQL. Over a real vector index the obvious SQL
//! (the filter, and the distance as the order) finds nothing when the nearest
//! rows are hidden.
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;
use clickgraph::procedures::fulltext_search::{
    build_fulltext_search_sql, resolve_fulltext_index, FulltextSearchArgs,
};
use clickgraph::procedures::vector_search::{
    build_vector_search_sql, resolve_vector_index, VectorSearchArgs,
};

/// `Article` and `Note` share a table; 150 of each, the nearest to `[1, 0]`,
/// are hidden. That is more than one granule (128 rows): ClickHouse reads the
/// whole granule of each row the index picks, so visible rows in the same one
/// would be found.
fn schema() -> GraphSchema {
    let node = |label: &str| {
        format!(
            "    - {{label: {label}, database: live_index_search, table: docs, node_id: id, \
             label_column: kind, label_value: {label}, filter: 'hidden = 0', \
             property_mappings: {{id: id, title: title, emb: emb}}}}\n"
        )
    };
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n{}{}  edges: []\n  vector_indexes:\n    \
         - {{name: cosine, label: Article, property: emb, dimensions: 2, similarity: cosine}}\n    \
         - {{name: euclidean, label: Article, property: emb, similarity: euclidean}}\n  \
         fulltext_indexes:\n    \
         - {{name: standard, label: Article, properties: [title], analyzer: standard}}\n    \
         - {{name: ngram, label: Article, properties: [title], analyzer: ngram}}\n    \
         - {{name: exact, label: Article, properties: [title], analyzer: exact}}\n",
        node("Article"),
        node("Note"),
    ))
    .unwrap()
    .to_graph_schema()
    .unwrap()
}

async fn rows(sql: &str) -> Vec<Value> {
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let env = |name: &str| std::env::var(name).unwrap_or_default();
    let response = reqwest::Client::new()
        .post(format!("{url}/?default_format=JSONEachRow"))
        .query(&[
            ("user", env("CLICKHOUSE_USER")),
            ("password", env("CLICKHOUSE_PASSWORD")),
        ])
        .query(&clickgraph::sql_generator::session_settings())
        .body(sql.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{sql}: {text}");
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn ids(rows: &[Value]) -> Vec<u64> {
    rows.iter().map(|r| r["id"].as_u64().unwrap()).collect()
}

#[tokio::test]
async fn index_searches_return_only_rows_the_schema_shows() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live_index_search",
        "DROP TABLE IF EXISTS live_index_search.docs SYNC",
        "CREATE TABLE live_index_search.docs (id UInt32, kind String, title String, \
         emb Array(Float32), hidden UInt8, \
         INDEX near emb TYPE vector_similarity('hnsw', 'cosineDistance', 2)) \
         ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128",
        // Ever further from [1, 0]; ids alternate between the labels.
        "INSERT INTO live_index_search.docs SELECT number, \
         if(number % 2 = 0, 'Article', 'Note'), if(number < 320, 'graph database', 'other'), \
         [cos(number / 20000), sin(number / 20000)], number < 300 FROM numbers(20000)",
    ] {
        rows(sql).await;
    }
    let schema = schema();
    let visible = "SELECT count() AS id FROM live_index_search.docs AS __cg_node \
                   WHERE (((__cg_node.hidden = 0) AND __cg_node.kind = 'Article'))";
    assert_eq!(ids(&rows(visible).await), [9850]);

    for index in ["cosine", "euclidean"] {
        let args = VectorSearchArgs {
            index_name: index.to_string(),
            top_k: 5,
            // Not whole numbers: those print as integers, which ClickHouse
            // has no index lookup for.
            query_vector: vec![0.999, 0.001],
        };
        let sql =
            build_vector_search_sql(&args, resolve_vector_index(&schema, index).unwrap()).unwrap();
        assert_eq!(ids(&rows(&sql).await), [300, 302, 304, 306, 308], "{sql}");
    }

    for index in ["standard", "ngram", "exact"] {
        let args = FulltextSearchArgs {
            index_name: index.to_string(),
            query_text: "graph database".to_string(),
            limit: 100,
        };
        let sql = build_fulltext_search_sql(&args, resolve_fulltext_index(&schema, index).unwrap())
            .unwrap();
        let mut found = ids(&rows(&sql).await);
        found.sort_unstable();
        // `ngram` also scores the other titles; the ten it must find are among them.
        found.retain(|id| *id < 320);
        assert_eq!(
            found,
            [300, 302, 304, 306, 308, 310, 312, 314, 316, 318],
            "{sql}"
        );
    }
    rows("DROP DATABASE live_index_search").await;
}
