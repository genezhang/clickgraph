//! #1678 rework: the existing search procedures inside a query.
//!
//! `CALL db.index.vector.queryNodes(...) YIELD node, score MATCH ...`
//! and the full-text twin lower end-to-end (no `db.hybrid.queryNodes`),
//! respecting every schema `filter:` — the hidden article that tops
//! both rankings must not appear, and the following MATCH hides its
//! own hidden tag and hidden relationship.
//!
//! Two tiers:
//! - Stub executor over real HTTP (`POST /query`): the in-query CALL
//!   falls through the handler's standalone intercept and the captured
//!   SQL carries both searches and their filters. No ClickHouse needed.
//! - Live ClickHouse (skipped without `CLICKHOUSE_URL`): generated SQL
//!   executed against a hand-computable fixture. The full-text index
//!   uses the exact analyzer (text score 1.0), so the fused score is
//!   `cosine + 1.0`.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use clickgraph::config::ServerConfig;
use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;
use clickgraph::server::{build_router, AppState, GLOBAL_SCHEMAS};
use clickgraph::translate::{translate_bound_plan, ReadOptions};

const SEARCH_YAML: &str = r#"
name: search_live
graph_schema:
  nodes:
    - label: Article
      database: cgsearch
      table: article
      node_id: id
      filter: "hidden = 0"
      property_mappings: {id: id, title: title, hidden: hidden, embedding: embedding}
    - label: Tag
      database: cgsearch
      table: tag
      node_id: id
      filter: "hidden = 0"
      property_mappings: {id: id, name: name, hidden: hidden}
  edges:
    - type: HAS_TAG
      database: cgsearch
      table: article_has_tag
      from_id: article_id
      to_id: tag_id
      from_node: Article
      to_node: Tag
      filter: "rel_hidden = 0"
      property_mappings: {}
  vector_indexes:
    - name: article-emb
      label: Article
      property: embedding
      dimensions: 2
      similarity: cosine
  fulltext_indexes:
    - name: article-text
      label: Article
      properties: [title]
      analyzer: exact
"#;

fn search_schema() -> GraphSchema {
    GraphSchemaConfig::from_yaml_str(SEARCH_YAML)
        .unwrap()
        .to_graph_schema()
        .unwrap()
}

/// The combined vector+text pattern with scores fused in plain Cypher.
const COMBINED: &str = "CALL db.index.vector.queryNodes('article-emb', 3, [1.0, 0.0]) \
    YIELD node, score AS vscore \
    MATCH (node)-[:HAS_TAG]->(t:Tag) \
    WITH node, vscore, collect(t.name) AS tags \
    CALL db.index.fulltext.queryNodes('article-text', 'graph') \
    YIELD node AS tnode, score AS tscore \
    WITH node, vscore, tags, tnode, tscore WHERE id(node) = id(tnode) \
    RETURN node.title AS title, vscore + tscore AS combined, tags AS tags \
    ORDER BY combined DESC";

// ── Stub-executor HTTP tier ─────────────────────────────────────────────

struct StubExecutor {
    captured: Arc<Mutex<String>>,
}

#[async_trait]
impl QueryExecutor for StubExecutor {
    async fn execute_json(
        &self,
        sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        *self.captured.lock().unwrap() = sql.to_string();
        Ok(vec![
            json!({"title": "graph guide", "combined": 2.0, "tags": ["db"]}),
        ])
    }
    async fn execute_text(
        &self,
        sql: &str,
        _format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        *self.captured.lock().unwrap() = sql.to_string();
        Ok(String::new())
    }
}

async fn ensure_search_schema() {
    let _ = GLOBAL_SCHEMAS.set(tokio::sync::RwLock::new(std::collections::HashMap::new()));
    let mut map = GLOBAL_SCHEMAS
        .get()
        .expect("GLOBAL_SCHEMAS set above")
        .write()
        .await;
    map.insert("search_stub".to_string(), search_schema());
}

#[tokio::test]
async fn in_query_search_over_http_lowers_both_searches() {
    ensure_search_schema().await;
    let captured = Arc::new(Mutex::new(String::new()));
    let state = AppState {
        executor: Arc::new(StubExecutor {
            captured: Arc::clone(&captured),
        }),
        clickhouse_client: None,
        config: ServerConfig::default(),
        query_semaphore: None,
        pool: None,
        schema_store: Arc::new(clickgraph::server::schema_registry::SchemaStore::Off),
        schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
        schema_restore: Arc::new(clickgraph::server::schema_registry::SchemaRestoreProgress::new()),
        security: Arc::new(clickgraph::server::security::SecurityServices::env_default()),
    };
    let app = build_router(state, &ServerConfig::default());

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/query")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "query": COMBINED, "schema_name": "search_stub" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sql = captured.lock().unwrap().clone();
    assert!(
        sql.contains("cosineDistance("),
        "vector search in SQL: {sql}"
    );
    assert!(sql.contains("hasToken("), "text search in SQL: {sql}");
    assert!(sql.contains("hidden = 0"), "node schema filters: {sql}");
    assert!(sql.contains("rel_hidden = 0"), "relationship filter: {sql}");
}

// ── Live ClickHouse tier ────────────────────────────────────────────────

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
        "DROP DATABASE IF EXISTS cgsearch",
        "CREATE DATABASE cgsearch",
        "CREATE TABLE cgsearch.article (id UInt64, title String, hidden UInt8, embedding Array(Float32)) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE cgsearch.tag (id UInt64, name String, hidden UInt8) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE cgsearch.article_has_tag (article_id UInt64, tag_id UInt64, rel_hidden UInt8) ENGINE = MergeTree ORDER BY tuple()",
        // Query vector [1, 0]; cosine: id1 = 1, id5 = 1, id3 = 1/sqrt(2),
        // id2 = 0. id4 is hidden despite a perfect match on both indexes.
        "INSERT INTO cgsearch.article VALUES \
            (1,'graph guide',0,[1,0]),(2,'graph intro',0,[0,1]),\
            (3,'graph advanced',0,[1,1]),(4,'graph secret',1,[1,0]),\
            (5,'graph basics',0,[1,0])",
        "INSERT INTO cgsearch.tag VALUES \
            (10,'db',0),(11,'search',0),(12,'ml',0),(13,'intro',1),(14,'secret-tag',0)",
        // (1,11) hidden relationship; (5,13) hidden tag; (4,10) hidden article.
        "INSERT INTO cgsearch.article_has_tag VALUES \
            (1,10,0),(1,11,1),(2,10,0),(3,12,0),(3,14,0),(5,13,0),(4,10,0)",
    ] {
        post(sql).await;
    }
}

fn rows(text: &str) -> Vec<Value> {
    let json: Value = serde_json::from_str(text).unwrap();
    json["data"].as_array().unwrap().clone()
}

fn lowered(cypher: &str, schema: &GraphSchema) -> String {
    translate_bound_plan(cypher, schema, &ReadOptions::default())
        .unwrap_or_else(|e| panic!("{cypher}: {e}"))
        .sql
}

#[tokio::test]
async fn in_query_searches_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    let schema = search_schema();

    // The review's pattern, end to end: top-2 vector seeds are the
    // visible {1, 5} (id 4 hidden out); article 5's only tag is hidden,
    // article 1's second edge is a hidden relationship — one row stands.
    let cypher = "CALL db.index.vector.queryNodes('article-emb', 2, [1.0, 0.0]) \
        YIELD node, score MATCH (node)-[:HAS_TAG]->(t:Tag) \
        RETURN node.title AS title, t.name AS tag, score AS score";
    let got = rows(&post(&lowered(cypher, &schema)).await);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0]["title"], json!("graph guide"), "{got:?}");
    assert_eq!(got[0]["tag"], json!("db"), "{got:?}");
    assert!(
        (got[0]["score"].as_f64().unwrap() - 1.0).abs() < 1e-6,
        "{got:?}"
    );

    // Combined vector + text: visible top-3 vector seeds {1, 5, 3} fused
    // with the exact text score 1.0; article 5 drops at the hidden tag,
    // article 3 keeps both visible tags. Combined: 2.0, then 1+1/sqrt(2).
    let got = rows(&post(&lowered(COMBINED, &schema)).await);
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0]["title"], json!("graph guide"), "{got:?}");
    assert!(
        (got[0]["combined"].as_f64().unwrap() - 2.0).abs() < 1e-6,
        "{got:?}"
    );
    assert_eq!(got[0]["tags"], json!(["db"]), "{got:?}");
    assert_eq!(got[1]["title"], json!("graph advanced"), "{got:?}");
    let want = 1.0 + 1.0 / (2.0f64).sqrt();
    assert!(
        (got[1]["combined"].as_f64().unwrap() - want).abs() < 1e-6,
        "{got:?}"
    );
    let mut tags: Vec<&str> = got[1]["tags"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    tags.sort_unstable();
    assert_eq!(tags, vec!["ml", "secret-tag"], "{got:?}");
    assert!(
        got.iter().all(|r| r["title"] != "graph secret"),
        "hidden article leaked: {got:?}"
    );

    // Scalar cosine over a column and over literals; euclidean too.
    let got = rows(
        &post(&lowered(
            "MATCH (a:Article) WHERE a.id = 1 \
             RETURN gds.similarity.cosine(a.embedding, [1.0, 0.0]) AS s",
            &schema,
        ))
        .await,
    );
    assert!(
        (got[0]["s"].as_f64().unwrap() - 1.0).abs() < 1e-6,
        "{got:?}"
    );
    let got = rows(
        &post(&lowered(
            "RETURN gds.similarity.cosine([1.0, 0.0], [0.0, 1.0]) AS s, \
             gds.similarity.euclidean([0.0, 0.0], [3.0, 4.0]) AS e",
            &schema,
        ))
        .await,
    );
    assert!((got[0]["s"].as_f64().unwrap()).abs() < 1e-6, "{got:?}");
    assert!(
        (got[0]["e"].as_f64().unwrap() - 1.0 / 6.0).abs() < 1e-6,
        "{got:?}"
    );

    // The standalone procedures respect the same filter (#1678 rework).
    let vec_cfg =
        clickgraph::procedures::vector_search::resolve_vector_index(&schema, "article-emb")
            .unwrap();
    let vec_args = clickgraph::procedures::vector_search::VectorSearchArgs {
        index_name: "article-emb".to_string(),
        top_k: 3,
        query_vector: vec![1.0, 0.0],
    };
    let filter = clickgraph::procedures::search_schema_filter(&schema, &vec_cfg.label).unwrap();
    let sql = clickgraph::procedures::vector_search::build_vector_search_sql_filtered(
        &vec_args,
        vec_cfg,
        Some(&filter),
    )
    .unwrap();
    let got = rows(&post(&sql).await);
    let mut ids: Vec<u64> = got.iter().map(|r| r["id"].as_u64().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 3, 5], "hidden id 4 must not surface: {got:?}");

    let ft_cfg =
        clickgraph::procedures::fulltext_search::resolve_fulltext_index(&schema, "article-text")
            .unwrap();
    let ft_args = clickgraph::procedures::fulltext_search::FulltextSearchArgs {
        index_name: "article-text".to_string(),
        query_text: "graph".to_string(),
        limit: 100,
    };
    let sql = clickgraph::procedures::fulltext_search::build_fulltext_search_sql_filtered(
        &ft_args,
        ft_cfg,
        Some(&filter),
    )
    .unwrap();
    let got = rows(&post(&sql).await);
    let mut ids: Vec<u64> = got.iter().map(|r| r["id"].as_u64().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![1, 2, 3, 5],
        "hidden id 4 must not surface: {got:?}"
    );
}
