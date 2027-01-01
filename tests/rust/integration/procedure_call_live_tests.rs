//! #1585 slice 2: the GDS host segment (`project.cypher` / `drop` /
//! `dijkstra.stream`) executes end-to-end through the `QueryExecutor`
//! trait on a live ClickHouse: SQL stages run as SQL, the segment runs
//! in Rust between them, and the official bi-15 / bi-19 / bi-20 /
//! complex-14 shapes return the Neo4j rows for the seeded graph.
//! (bi-19/bi-20 project in-statement here: their official texts read a
//! pre-projected graph, and projections are statement-scoped — a graph
//! no statement projected is refused loudly, pinned in the binder tests.)
//!
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use clickgraph::executor::{ExecutorError, QueryExecutor};
use clickgraph::graph_catalog::graph_schema::GraphSchema;

use crate::corpus_sweep::{load_schema_entry, load_schema_map};

fn schema() -> GraphSchema {
    let map = load_schema_map();
    load_schema_entry(map.get("ldbc_official").expect("ldbc_official fixture"))
}

/// Every (SQL, row count) the recording executor was handed, for the
/// frontier-fetch assertions.
static RECORDED: std::sync::Mutex<Vec<(String, usize)>> = std::sync::Mutex::new(Vec::new());

/// Every per-statement settings list the recording executor was handed.
static RECORDED_SETTINGS: std::sync::Mutex<Vec<Vec<(String, String)>>> =
    std::sync::Mutex::new(Vec::new());

/// The test's `QueryExecutor`: ClickHouse over HTTP, `JSONEachRow` out.
struct HttpExecutor;

impl HttpExecutor {
    async fn run_json(
        &self,
        sql: &str,
        settings: &[(String, String)],
    ) -> Result<Vec<Value>, ExecutorError> {
        let text = post_raw_with(sql, settings)
            .await
            .map_err(ExecutorError::QueryFailed)?;
        let rows: Vec<Value> = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| ExecutorError::QueryFailed(e.to_string())))
            .collect::<Result<Vec<Value>, _>>()?;
        RECORDED.lock().unwrap().push((sql.to_string(), rows.len()));
        Ok(rows)
    }
}

#[async_trait]
impl QueryExecutor for HttpExecutor {
    async fn execute_json(
        &self,
        sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        self.run_json(sql, &[]).await
    }

    async fn execute_json_with_settings(
        &self,
        sql: &str,
        _role: Option<&str>,
        settings: &[(String, String)],
    ) -> Result<Vec<Value>, ExecutorError> {
        RECORDED_SETTINGS.lock().unwrap().push(settings.to_vec());
        self.run_json(sql, settings).await
    }

    async fn execute_text(
        &self,
        sql: &str,
        _format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        post_raw(sql).await.map_err(ExecutorError::QueryFailed)
    }
}

async fn post_raw(sql: &str) -> Result<String, String> {
    post_raw_with(sql, &[]).await
}

async fn post_raw_with(sql: &str, settings: &[(String, String)]) -> Result<String, String> {
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let mut req = reqwest::Client::new().post(format!("{url}/?default_format=JSONEachRow"));
    if let Ok(user) = std::env::var("CLICKHOUSE_USER") {
        req = req.query(&[("user", user)]);
    }
    if let Ok(password) = std::env::var("CLICKHOUSE_PASSWORD") {
        req = req.query(&[("password", password)]);
    }
    for (name, value) in settings {
        req = req.query(&[(name.as_str(), value.as_str())]);
    }
    let response = req
        .query(&clickgraph::sql_generator::session_settings())
        .body(sql.to_string())
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = response.status();
    let text = response.text().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("{sql}: {text}"));
    }
    Ok(text)
}

async fn post(sql: &str) {
    post_raw(sql).await.unwrap();
}

async fn setup() {
    let tables = [
        "Person (id UInt64, firstName String, lastName String, gender String, birthday String, creationDate String, locationIP String, browserUsed String, email String, speaks String)",
        "Place (id UInt64, name String, url String, type String)",
        "Tag (id UInt64, name String, url String)",
        "TagClass (id UInt64, name String, url String)",
        "Post (id UInt64, imageFile String, creationDate String, locationIP String, browserUsed String, language String, content String, length UInt64)",
        "Comment (id UInt64, creationDate String, locationIP String, browserUsed String, content String, length UInt64)",
        // Dates ride as epoch millis, as the LDBC ClickHouse loader stores them.
        "Forum (id UInt64, title String, creationDate Int64)",
        "Organisation (id UInt64, name String, url String, type String)",
        "Person_knows_Person (Person1Id UInt64, Person2Id UInt64, creationDate String)",
        "Person_isLocatedIn_Place (PersonId UInt64, CityId UInt64, creationDate String)",
        "Place_isPartOf_Place (Place1Id UInt64, Place2Id UInt64)",
        "Person_workAt_Organisation (PersonId UInt64, CompanyId UInt64, workFrom String, creationDate String)",
        "Post_hasCreator_Person (PostId UInt64, PersonId UInt64, creationDate String)",
        "Comment_hasCreator_Person (CommentId UInt64, PersonId UInt64, creationDate String)",
        "Comment_replyOf_Post (CommentId UInt64, PostId UInt64, creationDate String)",
        "Comment_replyOf_Comment (Comment1Id UInt64, Comment2Id UInt64, creationDate String)",
        "Forum_containerOf_Post (ForumId UInt64, PostId UInt64, creationDate String)",
        "Post_hasTag_Tag (PostId UInt64, TagId UInt64, creationDate String)",
        "Tag_hasType_TagClass (TagId UInt64, TagClassId UInt64)",
    ];
    let mut stmts = vec!["CREATE DATABASE IF NOT EXISTS ldbc".to_string()];
    for t in tables {
        let name = t.split_whitespace().next().unwrap();
        stmts.push(format!("DROP TABLE IF EXISTS ldbc.{name}"));
        stmts.push(format!(
            "CREATE TABLE ldbc.{t} ENGINE = MergeTree ORDER BY tuple()"
        ));
    }
    // Persons: the 14-15-27 chain (complex-14, bi-19), 14-16 (bi-15), and
    // the Falcon_Air component 67/68-66, 69-67 (bi-20).
    stmts.push(
        "INSERT INTO ldbc.Person VALUES \
         (14,'','','','','','','','',''),(15,'','','','','','','','',''),\
         (16,'','','','','','','','',''),(27,'','','','','','','','',''),\
         (66,'','','','','','','','',''),(67,'','','','','','','','',''),\
         (68,'','','','','','','','',''),(69,'','','','','','','','','')"
            .to_string(),
    );
    stmts.push(
        "INSERT INTO ldbc.Person_knows_Person VALUES \
         (14,15,''),(15,27,''),(14,16,''),(67,66,''),(68,66,''),(69,67,'')"
            .to_string(),
    );
    stmts.push(
        "INSERT INTO ldbc.Place VALUES (669,'CityA','','City'),(648,'CityB','','City')".to_string(),
    );
    stmts.push(
        "INSERT INTO ldbc.Person_isLocatedIn_Place VALUES (14,669,''),(27,648,'')".to_string(),
    );
    stmts.push("INSERT INTO ldbc.Organisation VALUES (900,'Falcon_Air','','Company')".to_string());
    stmts.push(
        "INSERT INTO ldbc.Person_workAt_Organisation VALUES (67,900,'',''),(68,900,'',''),(69,900,'','')"
            .to_string(),
    );
    // complex-14 interactions: 16 reply pairs 14<->15 and 15<->27, so
    // each projected weight is round(40 - sqrt(16)) = 36.
    let mut comments = String::from("INSERT INTO ldbc.Comment VALUES ");
    let mut creators = String::from("INSERT INTO ldbc.Comment_hasCreator_Person VALUES ");
    let mut replies = String::from("INSERT INTO ldbc.Comment_replyOf_Comment VALUES ");
    let mut first = true;
    for i in 1..=16u64 {
        for (id, author) in [(100 + i, 14), (200 + i, 15), (300 + i, 15), (400 + i, 27)] {
            if !first {
                comments.push(',');
                creators.push(',');
            }
            first = false;
            comments.push_str(&format!("({id},'','','','',0)"));
            creators.push_str(&format!("({id},{author},'')"));
        }
        replies.push_str(&format!(
            "({},{},''),({},{},'')",
            100 + i,
            200 + i,
            300 + i,
            400 + i
        ));
        if i < 16 {
            replies.push(',');
        }
    }
    stmts.push(comments);
    stmts.push(creators);
    stmts.push(replies);
    // bi-15 interaction: Comment 500 (by 14) replies to Post 600 (by 16)
    // in Forum 700 (in the November 2010 window): w = 1.0, weight 0.5.
    stmts.push("INSERT INTO ldbc.Comment VALUES (500,'','','','',0)".to_string());
    stmts.push("INSERT INTO ldbc.Post VALUES (600,'','','','','','',0)".to_string());
    stmts.push("INSERT INTO ldbc.Comment_hasCreator_Person VALUES (500,14,'')".to_string());
    stmts.push("INSERT INTO ldbc.Post_hasCreator_Person VALUES (600,16,'')".to_string());
    stmts.push("INSERT INTO ldbc.Comment_replyOf_Post VALUES (500,600,'')".to_string());
    stmts.push("INSERT INTO ldbc.Forum VALUES (700,'',1289779200000)".to_string());
    stmts.push("INSERT INTO ldbc.Forum_containerOf_Post VALUES (700,600,'')".to_string());
    for sql in &stmts {
        post(sql).await;
    }
}

async fn run(cypher: &str) -> Vec<Value> {
    run_result(cypher)
        .await
        .unwrap_or_else(|e| panic!("execute: {e}"))
}

async fn run_result(cypher: &str) -> Result<Vec<Value>, String> {
    let schema = schema();
    let (_, stmt) = clickgraph::open_cypher_parser::clause_list::parse_clause_statement(cypher)
        .map_err(|e| format!("parse: {e:?}"))?;
    let bound =
        clickgraph::bound_plan::bind_statement(&stmt, &schema).map_err(|e| format!("bind: {e}"))?;
    let executor = HttpExecutor;
    let params: HashMap<String, Value> = HashMap::new();
    let ctx = clickgraph::server::query_context::QueryContext::new(None);
    let result = clickgraph::server::query_context::with_query_context(ctx, async {
        clickgraph::server::query_context::set_current_schema(Arc::new(schema.clone()));
        clickgraph::executor::host_segment::execute_statement(
            &bound,
            &schema,
            &executor,
            &params,
            &clickgraph::bound_plan::lower::LowerOptions::default(),
            None,
        )
        .await
    })
    .await?;
    Ok(result.rows)
}

const COMPLEX_14: &str = r#"
MATCH path = shortestPath((person1 {id: 14})-[:KNOWS*]-(person2 {id: 27}))
WITH 42 AS dummy
MATCH (person1:Person {id: 14}), (person2:Person {id: 27})
CALL gds.graph.project.cypher(
  apoc.create.uuidBase64(),
  'MATCH (p:Person) RETURN id(p) AS id',
  'MATCH
      (pA:Person)-[knows:KNOWS]-(pB:Person),
      (pA)<-[:HAS_CREATOR]-(m1:Message)-[r:REPLY_OF]-(m2:Message)-[:HAS_CREATOR]->(pB)
    WITH
      id(pA) AS source,
      id(pB) AS target,
      count(r) AS numInteractions
    RETURN
      source,
      target,
      CASE WHEN round(40-sqrt(numInteractions)) > 1 THEN round(40-sqrt(numInteractions)) ELSE 1 END AS weight'
)
YIELD graphName
WITH person1, person2, graphName
CALL gds.shortestPath.dijkstra.stream(
    graphName, {sourceNode: person1, targetNode: person2, relationshipWeightProperty: 'weight'}
)
YIELD index, sourceNode, targetNode, totalCost, nodeIds, costs, path
WITH path, totalCost, graphName
CALL gds.graph.drop(graphName, false)
YIELD graphName as graphNameremoved
RETURN [person IN nodes(path) | person.id] AS personIdsInPath, totalCost AS pathWeight
LIMIT 1
"#;

const BI_15: &str = r#"
CALL gds.graph.drop('bi15', false)
YIELD graphName
WITH count(*) AS dummy
CALL gds.graph.project.cypher(
  'bi15',
  'MATCH (p:Person) RETURN id(p) AS id',
  'MATCH (pA:Person)-[knows:KNOWS]-(pB:Person)
      OPTIONAL MATCH (pA)<-[:HAS_CREATOR]-(m1:Message)-[r:REPLY_OF]-(m2:Message)-[:HAS_CREATOR]->(pB)
      OPTIONAL MATCH (m1)-[:REPLY_OF*0..]->(:Post)<-[:CONTAINER_OF]-(forum:Forum)
              WHERE forum.creationDate >= datetime({epochmillis: 1288569600000})
                AND forum.creationDate <= datetime({epochmillis: 1291161600000})
      WITH pA, pB,
          sum(CASE forum IS NOT NULL
              WHEN true THEN
                  CASE (m1:Post OR m2:Post) WHEN true THEN 1.0
                  ELSE 0.5 END
              ELSE 0.0 END
          ) AS w
      RETURN
        id(pA) AS source,
        id(pB) AS target,
        1/(w+1) AS weight'
)
YIELD graphName
WITH count(*) AS dummy
CALL {
  MATCH (person1:Person {id: 14}), (person2:Person {id: 16})
  CALL gds.shortestPath.dijkstra.stream('bi15', {
    sourceNode: person1,
    targetNode: person2,
    relationshipWeightProperty: 'weight'
  })
  YIELD index, sourceNode, targetNode, totalCost, nodeIds, costs, path
  RETURN totalCost
  UNION ALL
  RETURN -1.0 AS totalCost
}
RETURN max(totalCost) AS totalCost
"#;

const BI_19_SHAPE: &str = r#"
CALL gds.graph.project.cypher(
  'bi19',
  'MATCH (p:Person) RETURN id(p) AS id',
  'MATCH (a:Person)-[:KNOWS]-(b:Person) RETURN id(a) AS source, id(b) AS target, 1.0 AS weight'
)
YIELD graphName
MATCH
  (person1:Person)-[:IS_LOCATED_IN]->(city1:City {id: 669}),
  (person2:Person)-[:IS_LOCATED_IN]->(city2:City {id: 648})
CALL gds.shortestPath.dijkstra.stream('bi19', {
  sourceNode: person1,
  targetNode: person2,
  relationshipWeightProperty: 'weight'
})
YIELD totalCost
WITH person1.id AS person1Id, person2.id AS person2Id, totalCost AS totalWeight
ORDER BY totalWeight ASC, person1.id ASC, person2.id ASC
WITH collect({person1Id: person1Id, person2Id: person2Id, totalWeight: totalWeight}) AS results
UNWIND results AS result
WITH result.person1Id AS person1Id, result.person2Id AS person2Id, result.totalWeight AS totalWeight
WHERE totalWeight = results[0].totalWeight
RETURN person1Id, person2Id, totalWeight
ORDER BY person1Id, person2Id
"#;

const BI_20_SHAPE: &str = r#"
CALL gds.graph.project.cypher(
  'bi20',
  'MATCH (p:Person) RETURN id(p) AS id',
  'MATCH (a:Person)-[:KNOWS]-(b:Person) RETURN id(a) AS source, id(b) AS target, 1.0 AS weight'
)
YIELD graphName
MATCH
  (company:Company {name: 'Falcon_Air'})<-[:WORK_AT]-(person1:Person),
  (person2:Person {id: 66})
CALL gds.shortestPath.dijkstra.stream('bi20', {
  sourceNode: person1,
  targetNode: person2,
  relationshipWeightProperty: 'weight'
})
YIELD totalCost
WHERE person1.id <> 66
WITH person1.id AS person1Id, totalCost AS totalWeight
ORDER BY totalWeight ASC
WITH collect({person1Id: person1Id, totalWeight: totalWeight}) AS results
UNWIND results AS result
WITH result.person1Id AS person1Id, result.totalWeight AS totalWeight
WHERE totalWeight = results[0].totalWeight
RETURN person1Id, totalWeight
ORDER BY person1Id ASC
LIMIT 20
"#;

#[tokio::test]
async fn gds_host_segment_shapes_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    setup().await;

    // complex-14: 36 + 36 along 14-15-27, ids read back through nodes(path).
    let rows = run(COMPLEX_14).await;
    assert_eq!(rows.len(), 1, "complex-14: {rows:?}");
    assert_eq!(rows[0]["personIdsInPath"], serde_json::json!([14, 15, 27]));
    assert_eq!(rows[0]["pathWeight"].as_f64(), Some(72.0), "{rows:?}");

    // bi-15: the in-window reply interaction, weight 1/(1+1) = 0.5,
    // against the UNION ALL arm's -1.0.
    let rows = run(BI_15).await;
    assert_eq!(rows.len(), 1, "bi-15: {rows:?}");
    assert_eq!(rows[0]["totalCost"].as_f64(), Some(0.5), "{rows:?}");

    // bi-19: two unit hops 14 -> 27, map keys through collect/UNWIND.
    let rows = run(BI_19_SHAPE).await;
    assert_eq!(rows.len(), 1, "bi-19: {rows:?}");
    assert_eq!(rows[0]["person1Id"].as_u64(), Some(14), "{rows:?}");
    assert_eq!(rows[0]["person2Id"].as_u64(), Some(27), "{rows:?}");
    assert_eq!(rows[0]["totalWeight"].as_f64(), Some(2.0), "{rows:?}");

    // Fix round 1 (Finding 1): carried scalars cross a segment at their
    // own types on a real ClickHouse (1.5 stays 1.5, never 2).
    let rows = run(
        "MATCH (a:Person {id: 14}), (b:Person {id: 27}) \
         WITH a, b, 1.5 AS f, true AS bo, 'x' AS s \
         CALL gds.graph.project.cypher('g', \
           'MATCH (p:Person) RETURN id(p) AS id', \
           'MATCH (x:Person)-[:KNOWS]-(y:Person) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
         YIELD graphName \
         CALL gds.shortestPath.dijkstra.stream(graphName, \
           {sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}) \
         YIELD totalCost \
         RETURN f AS f, bo AS bo, s AS s, totalCost AS c",
    )
    .await;
    assert_eq!(rows.len(), 1, "carried scalars: {rows:?}");
    assert_eq!(rows[0]["f"].as_f64(), Some(1.5), "{rows:?}");
    assert_eq!(rows[0]["bo"].as_bool(), Some(true), "{rows:?}");
    assert_eq!(rows[0]["s"].as_str(), Some("x"), "{rows:?}");
    assert_eq!(rows[0]["c"].as_f64(), Some(2.0), "{rows:?}");

    // bi-20: the two employees one hop from 66 keep the minimum weight.
    let rows = run(BI_20_SHAPE).await;
    assert_eq!(rows.len(), 2, "bi-20: {rows:?}");
    assert_eq!(rows[0]["person1Id"].as_u64(), Some(67), "{rows:?}");
    assert_eq!(rows[0]["totalWeight"].as_f64(), Some(1.0), "{rows:?}");
    assert_eq!(rows[1]["person1Id"].as_u64(), Some(68), "{rows:?}");
    assert_eq!(rows[1]["totalWeight"].as_f64(), Some(1.0), "{rows:?}");
}

/// #1585 slice 2 review (rounds): on a graph above the load-once
/// threshold, dijkstra fetches only its frontier's edges — the
/// captured relationship SQL carries the frontier `IN` filter, each
/// fetch returns fewer rows than the whole edge table holds, and the
/// cost is still the graph's shortest.
#[tokio::test]
async fn gds_rounds_fetch_only_frontier_edges_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    setup().await;
    RECORDED.lock().unwrap().clear();

    // Padding persons (ids 20000+) push the projection past the
    // 4096-node load-once threshold; the search itself runs
    // 14 -> middles(2001..2100) -> 27 -> 28, cost 3.
    let mut persons = String::from("INSERT INTO ldbc.Person VALUES ");
    for (i, id) in (2001..2100u64).chain([28]).chain(20000..25000).enumerate() {
        if i > 0 {
            persons.push(',');
        }
        persons.push_str(&format!("({id},'','','','','','','','','')"));
    }
    post(&persons).await;
    let mut knows = String::from("INSERT INTO ldbc.Person_knows_Person VALUES ");
    let mut first = true;
    for m in 2001..2100u64 {
        for (a, b) in [(14, m), (m, 27)] {
            if !first {
                knows.push(',');
            }
            first = false;
            knows.push_str(&format!("({a},{b},'')"));
        }
    }
    knows.push_str(",(27,28,'')");
    post(&knows).await;

    let rows = run(
        "MATCH (a:Person {id: 14}), (b:Person {id: 28}) \
         CALL gds.graph.project.cypher('rounds', \
           'MATCH (p:Person) RETURN id(p) AS id', \
           'MATCH (x:Person)-[:KNOWS]->(y:Person) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
         YIELD graphName \
         CALL gds.shortestPath.dijkstra.stream(graphName, \
           {sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}) \
         YIELD totalCost \
         RETURN totalCost AS c",
    )
    .await;
    assert_eq!(rows.len(), 1, "rounds search: {rows:?}");
    assert_eq!(rows[0]["c"].as_f64(), Some(3.0), "rounds search: {rows:?}");

    let recorded = RECORDED.lock().unwrap().clone();
    let edge_fetches: Vec<&(String, usize)> = recorded
        .iter()
        .filter(|(sql, _)| sql.contains("Person_knows_Person"))
        .collect();
    assert!(
        !edge_fetches.is_empty(),
        "no relationship fetch recorded:\\n{}",
        recorded
            .iter()
            .map(|(s, _)| s.as_str())
            .collect::<Vec<_>>()
            .join("\\n")
    );
    // The whole edge table holds the 6 seeded knows edges plus the
    // 199 inserted above; a frontier fetch never returns them all.
    for (sql, n) in &edge_fetches {
        assert!(
            sql.contains(" IN (") || sql.contains(" = "),
            "unfiltered relationship fetch (no frontier filter):\\n{sql}"
        );
        assert!(
            *n < 205,
            "fetch returned {n} rows (no whole-table fetch):\\n{sql}"
        );
    }
    // A multi-node frontier renders as an IN list or its OR-chain
    // expansion (the lowerer's spelling): some fetch's WHERE pins at
    // least two distinct frontier ids.
    let multi = edge_fetches.iter().any(|(sql, _)| {
        let where_part = sql.split("WHERE").nth(1).unwrap_or_default();
        where_part.matches(".id = '").count() >= 2 || where_part.contains(" IN (")
    });
    assert!(
        multi,
        "no multi-node frontier fetch in:\n{}",
        edge_fetches
            .iter()
            .map(|(s, _)| s.as_str())
            .collect::<Vec<_>>()
            .join("\n\n")
    );
}

/// `YIELD totalCost AS cost`: the alias must be populated with the
/// canonical output's value (previously filled NULL, which the next
/// stage refused as `CAST(NULL AS Float64)`).
#[tokio::test]
async fn gds_aliased_yield_outputs_populate_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    setup().await;
    let rows = run(
        "MATCH (a:Person {id: 14}), (b:Person {id: 27}) \
         CALL gds.graph.project.cypher('aliasg', \
           'MATCH (p:Person) RETURN id(p) AS id', \
           'MATCH (x:Person)-[:KNOWS]->(y:Person) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
         YIELD graphName \
         CALL gds.shortestPath.dijkstra.stream(graphName, \
           {sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}) \
         YIELD totalCost AS cost, sourceNode AS src, targetNode AS dst \
         RETURN cost AS c, src AS s, dst AS d",
    )
    .await;
    assert_eq!(rows.len(), 1, "aliased yield: {rows:?}");
    assert_eq!(rows[0]["c"].as_f64(), Some(2.0), "aliased yield: {rows:?}");
    assert_eq!(rows[0]["s"].as_u64(), Some(14), "aliased yield: {rows:?}");
    assert_eq!(rows[0]["d"].as_u64(), Some(27), "aliased yield: {rows:?}");
}

/// Thousands of start/end pairs in one dijkstra stream: the rows fed
/// back into the stage after the segment are ONE literal (with that
/// statement's own `max_query_size` raised), never a per-row UNION ALL — which failed
/// with the optimizer limit at ~2,900 pairs. Costs on the seeded
/// unit-weight chain are the index distance.
#[tokio::test]
async fn gds_dijkstra_stream_over_thousands_of_pairs_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    setup().await;
    // Two 72-node unit chains (10000..=10071, 20000..=20071) bridged by
    // 10071-20000: the cross pairs are 72*72 = 5,184 ordered pairs
    // (a same-range cross would be symmetry-pruned by the lowerer).
    // Cost(10000+i, 20000+j) = (71-i) + 1 + j.
    let mut persons = String::from("INSERT INTO ldbc.Person VALUES ");
    for (i, id) in (10000..10072u64).chain(20000..20072u64).enumerate() {
        if i > 0 {
            persons.push(',');
        }
        persons.push_str(&format!("({id},'','','','','','','','','')"));
    }
    post(&persons).await;
    let mut knows = String::from("INSERT INTO ldbc.Person_knows_Person VALUES ");
    let mut first = true;
    for id in (10000..10071u64).chain(20000..20071u64).chain([10071]) {
        if !first {
            knows.push(',');
        }
        first = false;
        let next = if id == 10071 { 20000 } else { id + 1 };
        knows.push_str(&format!("({id},{next},'')"));
    }
    post(&knows).await;
    RECORDED.lock().unwrap().clear();
    RECORDED_SETTINGS.lock().unwrap().clear();

    let rows = run(
        "MATCH (a:Person), (b:Person) \
         WITH a, b WHERE a.id >= 10000 AND a.id < 20000 \
           AND b.id >= 20000 AND b.id < 30000 \
         CALL gds.graph.project.cypher('pairs', \
           'MATCH (p:Person) RETURN id(p) AS id', \
           'MATCH (x:Person)-[:KNOWS]->(y:Person) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
         YIELD graphName \
         CALL gds.shortestPath.dijkstra.stream(graphName, \
           {sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}) \
         YIELD totalCost AS cost \
         RETURN a.id AS s, b.id AS t, cost AS c \
         ORDER BY s ASC, t ASC",
    )
    .await;
    assert_eq!(rows.len(), 5184, "pair stream rows: {}", rows.len());
    let cost = |s: u64, t: u64| {
        rows.iter()
            .find(|r| r["s"].as_u64() == Some(s) && r["t"].as_u64() == Some(t))
            .map(|r| r["c"].as_f64())
    };
    assert_eq!(cost(10000, 20071), Some(Some(143.0)));
    assert_eq!(cost(10071, 20000), Some(Some(1.0)));
    assert_eq!(cost(10071, 20071), Some(Some(72.0)));
    assert_eq!(cost(10000, 20000), Some(Some(72.0)));

    let recorded = RECORDED.lock().unwrap().clone();
    let fan_in: Vec<&String> = recorded
        .iter()
        .map(|(sql, _)| sql)
        .filter(|sql| sql.contains("__cg_in"))
        .collect();
    assert!(
        fan_in
            .iter()
            .any(|sql| { sql.contains("arrayJoin(CAST('[(") && !sql.contains("UNION ALL") }),
        "fan-in is not one literal:\n{}",
        fan_in
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join("\n\n")
    );
    // Its `max_query_size` raise rode on that one statement (as a query
    // parameter), sized past ClickHouse's 256KiB default.
    let settings_guard = RECORDED_SETTINGS.lock().unwrap();
    let raised: Vec<&String> = settings_guard
        .iter()
        .flatten()
        .filter(|(name, _)| name == "max_query_size")
        .map(|(_, value)| value)
        .collect();
    assert_eq!(raised.len(), 1, "raised settings: {raised:?}");
    assert!(
        raised[0].parse::<usize>().unwrap_or(0) > 262_144,
        "raised max_query_size: {raised:?}"
    );
}

// ---- #1688: gds.wcc.stream over ClickHouse scratch tables ----

const WCC_SCRATCH_DB: &str = "cg_scratch_test";

/// Point the process at the scratch DB for the WCC runs below (the
/// engine reads it from the environment when no server setting was
/// installed, exactly as embedded mode does). Caller holds the live
/// lock; restore with `clear_wcc_scratch_env`.
fn set_wcc_scratch_env() {
    // SAFETY: callers hold LDBC_LIVE_LOCK, so no other live test reads
    // the environment concurrently.
    unsafe {
        std::env::set_var("CLICKGRAPH_SCRATCH_DATABASE", WCC_SCRATCH_DB);
    }
}

fn clear_wcc_scratch_env() {
    // SAFETY: see set_wcc_scratch_env.
    unsafe {
        std::env::remove_var("CLICKGRAPH_SCRATCH_DATABASE");
    }
}

/// Fresh Person/Place/knows/located tables for the WCC fixtures
/// (under the shared live lock; keeps other tests' rows out).
async fn setup_wcc(persons: &[u64], knows: &[(u64, u64)], places: &[u64], located: &[(u64, u64)]) {
    let mut stmts = vec![
        "CREATE DATABASE IF NOT EXISTS ldbc".to_string(),
        "DROP TABLE IF EXISTS ldbc.Person".to_string(),
        "CREATE TABLE ldbc.Person (id UInt64, firstName String, lastName String, gender String, birthday String, creationDate String, locationIP String, browserUsed String, email String, speaks String) ENGINE = MergeTree ORDER BY tuple()".to_string(),
        "DROP TABLE IF EXISTS ldbc.Place".to_string(),
        "CREATE TABLE ldbc.Place (id UInt64, name String, url String, type String) ENGINE = MergeTree ORDER BY tuple()".to_string(),
        "DROP TABLE IF EXISTS ldbc.Person_knows_Person".to_string(),
        "CREATE TABLE ldbc.Person_knows_Person (Person1Id UInt64, Person2Id UInt64, creationDate String) ENGINE = MergeTree ORDER BY tuple()".to_string(),
        "DROP TABLE IF EXISTS ldbc.Person_isLocatedIn_Place".to_string(),
        "CREATE TABLE ldbc.Person_isLocatedIn_Place (PersonId UInt64, CityId UInt64, creationDate String) ENGINE = MergeTree ORDER BY tuple()".to_string(),
    ];
    let mut insert_rows = |table: &str, cols: &str, rows: Vec<String>| {
        stmts.push(format!(
            "INSERT INTO ldbc.{table} ({cols}) VALUES {}",
            rows.join(",")
        ));
    };
    if !persons.is_empty() {
        insert_rows(
            "Person",
            "id, firstName, lastName, gender, birthday, creationDate, locationIP, browserUsed, email, speaks",
            persons
                .iter()
                .map(|id| format!("({id},'','','','','','','','','')"))
                .collect(),
        );
    }
    if !places.is_empty() {
        insert_rows(
            "Place",
            "id, name, url, type",
            // Place subtypes are selected by `type` ('City' here,
            // as in the seeded setup above).
            places
                .iter()
                .map(|id| format!("({id},'','','City')"))
                .collect(),
        );
    }
    if !knows.is_empty() {
        insert_rows(
            "Person_knows_Person",
            "Person1Id, Person2Id, creationDate",
            knows.iter().map(|(a, b)| format!("({a},{b},'')")).collect(),
        );
    }
    if !located.is_empty() {
        insert_rows(
            "Person_isLocatedIn_Place",
            "PersonId, CityId, creationDate",
            located
                .iter()
                .map(|(a, b)| format!("({a},{b},'')"))
                .collect(),
        );
    }
    for sql in &stmts {
        post(sql).await;
    }
    // The scratch database starts empty for every fixture.
    post(&format!("DROP DATABASE IF EXISTS {WCC_SCRATCH_DB}")).await;
}

async fn assert_scratch_empty() {
    let shown = post_raw(&format!("SHOW TABLES FROM {WCC_SCRATCH_DB}"))
        .await
        .unwrap_or_default();
    assert!(
        shown.trim().is_empty(),
        "scratch tables left behind in {WCC_SCRATCH_DB}:\n{shown}"
    );
}

const WCC_PERSON_PROJECT: &str = "CALL gds.graph.project.cypher('wccg', \
    'MATCH (p:Person) RETURN id(p) AS id', \
    'MATCH (x:Person)-[:KNOWS]->(y:Person) RETURN id(x) AS source, id(y) AS target') \
    YIELD graphName \
    CALL gds.wcc.stream(graphName) YIELD nodeId, componentId \
    RETURN nodeId AS nodeId, componentId AS componentId ORDER BY nodeId";

fn id_pairs(rows: &[Value]) -> Vec<(u64, u64)> {
    rows.iter()
        .map(|r| {
            (
                r["nodeId"].as_u64().expect("nodeId u64"),
                r["componentId"].as_u64().expect("componentId u64"),
            )
        })
        .collect()
}

/// Hand-computed: triangles 9001-9002-9003 and 9004-9005-9006 bridged
/// by 9003-9004 form one component (min 9001); 9007 is isolated.
#[tokio::test]
async fn gds_wcc_components_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    set_wcc_scratch_env();
    setup_wcc(
        &[9001, 9002, 9003, 9004, 9005, 9006, 9007],
        &[
            (9001, 9002),
            (9002, 9003),
            (9001, 9003),
            (9004, 9005),
            (9005, 9006),
            (9004, 9006),
            (9003, 9004),
        ],
        &[],
        &[],
    )
    .await;
    let rows = run(WCC_PERSON_PROJECT).await;
    assert_eq!(
        id_pairs(&rows),
        [
            (9001, 9001),
            (9002, 9001),
            (9003, 9001),
            (9004, 9001),
            (9005, 9001),
            (9006, 9001),
            (9007, 9007),
        ],
        "wcc: {rows:?}"
    );
    assert_scratch_empty().await;

    // Self-loop + parallel edges change nothing.
    setup_wcc(
        &[11, 12],
        &[(11, 11), (11, 12), (11, 12), (12, 11)],
        &[],
        &[],
    )
    .await;
    let rows = run(WCC_PERSON_PROJECT).await;
    assert_eq!(id_pairs(&rows), [(11, 11), (12, 11)], "wcc loops: {rows:?}");
    assert_scratch_empty().await;

    // Empty projection: no rows, no error.
    let rows = run("CALL gds.graph.project.cypher('wccg', \
           'MATCH (p:Person) WHERE p.id < 0 RETURN id(p) AS id', \
           'MATCH (x:Person)-[:KNOWS]->(y:Person) WHERE x.id < 0 \
            RETURN id(x) AS source, id(y) AS target') \
         YIELD graphName \
         CALL gds.wcc.stream(graphName) YIELD nodeId, componentId \
         RETURN nodeId AS nodeId, componentId AS componentId")
    .await;
    assert!(rows.is_empty(), "empty wcc: {rows:?}");
    assert_scratch_empty().await;
    clear_wcc_scratch_env();
}

/// Multi-label: Person and Place ids in one projection (node and
/// relationship queries UNION both labels; both id types UInt64).
/// Cross-label edges make one component whose minimum is the Person
/// id 5001 — pointer jumps must resolve Place labels through the
/// unified label table.
#[tokio::test]
async fn gds_wcc_multi_label_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    set_wcc_scratch_env();
    setup_wcc(
        &[5001, 5002],
        &[(5001, 5002)],
        &[6001, 6002],
        &[(5001, 6001), (5002, 6002)],
    )
    .await;
    // The projection spells raw ids (`p.id`, one per label): a
    // multi-label `id(p)` projection carries element-id numbers
    // instead (#1383), which WCC would round over those numbers.
    let rows = run("CALL gds.graph.project.cypher('wccg', \
           'MATCH (p:Person) RETURN p.id AS id \
            UNION ALL MATCH (p:Place) RETURN p.id AS id', \
           'MATCH (x:Person)-[:KNOWS]->(y:Person) \
              RETURN x.id AS source, y.id AS target \
            UNION ALL MATCH (x:Person)-[:IS_LOCATED_IN]->(y:Place) \
              RETURN x.id AS source, y.id AS target') \
         YIELD graphName \
         CALL gds.wcc.stream(graphName) YIELD nodeId, componentId \
         RETURN nodeId AS nodeId, componentId AS componentId ORDER BY nodeId")
    .await;
    assert_eq!(
        id_pairs(&rows),
        [(5001, 5001), (5002, 5001), (6001, 5001), (6002, 5001)],
        "multi-label wcc: {rows:?}"
    );
    assert_scratch_empty().await;
    clear_wcc_scratch_env();
}

/// A 2000-node chain needs ~2000 min-propagation-only rounds; with
/// pointer jumping it converges in a handful. The recorded SQL
/// counts the rounds actually executed.
#[tokio::test]
async fn gds_wcc_chain_converges_in_few_rounds_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    set_wcc_scratch_env();
    let persons: Vec<u64> = (1..=2000).collect();
    let knows: Vec<(u64, u64)> = (1..2000u64).map(|i| (i, i + 1)).collect();
    setup_wcc(&persons, &knows, &[], &[]).await;
    RECORDED.lock().unwrap().clear();
    let rows = run(WCC_PERSON_PROJECT).await;
    assert_eq!(rows.len(), 2000, "chain rows: {}", rows.len());
    assert!(
        rows.iter().all(|r| r["componentId"].as_u64() == Some(1)),
        "chain components: {:?}…",
        &rows[..rows.len().min(3)]
    );
    let recorded = RECORDED.lock().unwrap().clone();
    let rounds = recorded
        .iter()
        .filter(|(sql, _)| sql.contains("wcc:pointer-jump"))
        .count();
    println!("wcc chain 2000: {rounds} rounds executed (pointer-jump statements)");
    assert!(
        (2..30).contains(&rounds),
        "chain rounds {rounds} outside [2, 30)"
    );
    assert_scratch_empty().await;
    clear_wcc_scratch_env();
}

/// UInt64 ids above 2^63 stay exact end to end (a signed splice
/// would wrap or refuse them).
#[tokio::test]
async fn gds_wcc_uint64_ids_stay_exact_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    set_wcc_scratch_env();
    let big1: u64 = 18_446_744_073_709_551_001;
    let big2: u64 = 18_446_744_073_709_551_002;
    setup_wcc(&[big1, big2, 7], &[(big1, big2)], &[], &[]).await;
    let rows = run(WCC_PERSON_PROJECT).await;
    assert_eq!(
        id_pairs(&rows),
        [(7, 7), (big1, big1), (big2, big1)],
        "uint64 wcc: {rows:?}"
    );
    assert_scratch_empty().await;
    clear_wcc_scratch_env();
}

/// Error path live: a scratch user with CREATE/INSERT/DROP but no
/// TRUNCATE fails at the first round's TRUNCATE — after the tables
/// were created — and the drop-guard must still leave the scratch
/// database empty. Skips (loudly, in output) when the container's
/// default user cannot administer users.
#[tokio::test]
async fn gds_wcc_mid_round_error_drops_scratch_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    set_wcc_scratch_env();
    setup_wcc(&[1, 2, 3], &[(1, 2), (2, 3)], &[], &[]).await;
    let admin = [
        format!("CREATE DATABASE IF NOT EXISTS {WCC_SCRATCH_DB}"),
        "CREATE USER IF NOT EXISTS wcc_test IDENTIFIED WITH plaintext_password BY 'wcc_pass'"
            .to_string(),
        "GRANT SELECT ON ldbc.* TO wcc_test".to_string(),
        format!(
            "GRANT CREATE DATABASE, CREATE TABLE, INSERT, DROP TABLE, SELECT \
             ON {WCC_SCRATCH_DB}.* TO wcc_test"
        ),
    ];
    for sql in &admin {
        if let Err(e) = post_raw(sql).await {
            println!("skipping mid-round error fixture (admin unavailable): {e}");
            clear_wcc_scratch_env();
            return;
        }
    }
    let (orig_user, orig_pass) = (
        std::env::var("CLICKHOUSE_USER").ok(),
        std::env::var("CLICKHOUSE_PASSWORD").ok(),
    );
    // SAFETY: under LDBC_LIVE_LOCK (see set_wcc_scratch_env).
    unsafe {
        std::env::set_var("CLICKHOUSE_USER", "wcc_test");
        std::env::set_var("CLICKHOUSE_PASSWORD", "wcc_pass");
    }
    let result = run_result(WCC_PERSON_PROJECT).await;
    // SAFETY: still under the lock; restore the container's user.
    unsafe {
        match &orig_user {
            Some(v) => std::env::set_var("CLICKHOUSE_USER", v),
            None => std::env::remove_var("CLICKHOUSE_USER"),
        }
        match &orig_pass {
            Some(v) => std::env::set_var("CLICKHOUSE_PASSWORD", v),
            None => std::env::remove_var("CLICKHOUSE_PASSWORD"),
        }
    }
    match &result {
        Err(e) if e.contains("TRUNCATE") => {}
        other => panic!("expected TRUNCATE denial mid-rounds, got {other:?}"),
    }
    assert_scratch_empty().await;
    let _ = post_raw("DROP USER IF EXISTS wcc_test").await;
    clear_wcc_scratch_env();
}
