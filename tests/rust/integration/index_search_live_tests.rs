//! #1683: the vector and full-text searches return only rows a `MATCH` of the
//! index's label shows, on a live ClickHouse.
//!
//! The unit tests see only the SQL. Over a real vector index the obvious SQL
//! (the filter, and the distance as the order) finds nothing when the nearest
//! rows are hidden, and can make later queries with the same filter lose rows.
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

/// `Article` and `Note` share a table. `rank` is a row's place by distance from
/// the searched vector, and has nothing to do with where it is stored. The
/// nearest 300 are hidden, and the nearest 12,000 from `Note`: more than the
/// search takes from the index. The id of `Note` has two columns. `Far` is the
/// same table with one condition.
fn schema() -> GraphSchema {
    let node = |label: &str, id: &str, filter: &str| {
        format!(
            "    - {{label: {label}, database: live_index_search, table: docs, node_id: {id}, \
             label_column: kind, label_value: {label}, filter: '{filter}', \
             property_mappings: {{id: id, kind: kind, title: title, emb: emb}}}}\n"
        )
    };
    GraphSchemaConfig::from_yaml_str(&format!(
        "graph_schema:\n  nodes:\n{}{}    \
         - {{label: Far, database: live_index_search, table: docs, node_id: id, \
         filter: 'far = 0', property_mappings: {{id: id, emb: emb}}}}\n  edges: []\n  vector_indexes:\n    \
         - {{name: cosine, label: Article, property: emb, dimensions: 2, similarity: cosine}}\n    \
         - {{name: euclidean, label: Article, property: emb, similarity: euclidean}}\n    \
         - {{name: notes, label: Note, property: emb, similarity: cosine}}\n    \
         - {{name: far, label: Far, property: emb, similarity: cosine}}\n  \
         fulltext_indexes:\n    \
         - {{name: standard, label: Article, properties: [title], analyzer: standard}}\n    \
         - {{name: ngram, label: Article, properties: [title], analyzer: ngram}}\n    \
         - {{name: exact, label: Article, properties: [title], analyzer: exact}}\n",
        node("Article", "id", "hidden = 0"),
        node("Note", "[id, kind]", "hidden = 0 AND far = 0"),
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

fn ranks(rows: &[Value]) -> Vec<u64> {
    rows.iter().map(|r| r["rank"].as_u64().unwrap()).collect()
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
        "CREATE TABLE live_index_search.docs (id UInt32, rank UInt32, kind String, title String, \
         emb Array(Float32), hidden UInt8, far UInt8, \
         INDEX near emb TYPE vector_similarity('hnsw', 'cosineDistance', 2)) \
         ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128",
        "INSERT INTO live_index_search.docs SELECT number, number * 7919 % 20000 AS r, \
         if(r % 2 = 0, 'Article', 'Note'), if(r < 320, 'graph database', 'other'), \
         [cos(r / 20000), sin(r / 20000)], r < 300, r < 12000 FROM numbers(20000)",
    ] {
        rows(sql).await;
    }
    let schema = schema();
    for (index, nearest, visible) in [
        ("cosine", [300, 302, 304, 306, 308], 9850),
        ("euclidean", [300, 302, 304, 306, 308], 9850),
        ("notes", [12001, 12003, 12005, 12007, 12009], 4000),
        ("far", [12000, 12001, 12002, 12003, 12004], 8000),
    ] {
        let args = VectorSearchArgs {
            index_name: index.to_string(),
            top_k: 5,
            // Not whole numbers: those print as integers, which ClickHouse
            // has no index lookup for.
            query_vector: vec![0.999, 0.001],
        };
        let sql =
            build_vector_search_sql(&args, resolve_vector_index(&schema, index).unwrap()).unwrap();
        assert_eq!(ranks(&rows(&sql).await), nearest, "{sql}");
        // And later queries with its filter still find every row: for a filter
        // of one condition ClickHouse 26.7 would answer 0 (its query condition
        // cache, which the search turns off).
        let filter = sql.split(" WHERE ").nth(1).unwrap();
        let filter = filter.split(" ORDER BY ").next().unwrap();
        let count = format!(
            "SELECT count() AS rank FROM live_index_search.docs AS __cg_node WHERE {filter}"
        );
        assert_eq!(ranks(&rows(&count).await), [visible], "{count} after {sql}");
    }

    for index in ["standard", "ngram", "exact"] {
        let args = FulltextSearchArgs {
            index_name: index.to_string(),
            query_text: "graph database".to_string(),
            limit: 100,
        };
        let sql = build_fulltext_search_sql(&args, resolve_fulltext_index(&schema, index).unwrap())
            .unwrap();
        let mut found = ranks(&rows(&sql).await);
        found.sort_unstable();
        // `ngram` also scores the other titles; the ten it must find are among them.
        found.retain(|rank| *rank < 320);
        assert_eq!(
            found,
            [300, 302, 304, 306, 308, 310, 312, 314, 316, 318],
            "{sql}"
        );
    }
    rows("DROP DATABASE live_index_search").await;
}
