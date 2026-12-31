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

/// The test's `QueryExecutor`: ClickHouse over HTTP, `JSONEachRow` out.
struct HttpExecutor;

#[async_trait]
impl QueryExecutor for HttpExecutor {
    async fn execute_json(
        &self,
        sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        let text = post_raw(sql).await.map_err(ExecutorError::QueryFailed)?;
        let rows: Vec<Value> = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| ExecutorError::QueryFailed(e.to_string())))
            .collect::<Result<Vec<Value>, _>>()?;
        RECORDED.lock().unwrap().push((sql.to_string(), rows.len()));
        Ok(rows)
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
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let mut req = reqwest::Client::new().post(format!("{url}/?default_format=JSONEachRow"));
    if let Ok(user) = std::env::var("CLICKHOUSE_USER") {
        req = req.query(&[("user", user)]);
    }
    if let Ok(password) = std::env::var("CLICKHOUSE_PASSWORD") {
        req = req.query(&[("password", password)]);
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
    let schema = schema();
    let (_, stmt) = clickgraph::open_cypher_parser::clause_list::parse_clause_statement(cypher)
        .unwrap_or_else(|e| panic!("parse: {e:?}"));
    let bound = clickgraph::bound_plan::bind_statement(&stmt, &schema)
        .unwrap_or_else(|e| panic!("bind: {e}"));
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
    .await
    .unwrap_or_else(|e| panic!("execute: {e}"));
    result.rows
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

/// Minimal two-table fixture for the WCC / label-propagation proof:
/// two triangles (9001-9002-9003, 9004-9005-9006), a bridge (9003-9004)
/// and an isolated node (9007), edges stored once, directed, so the
/// undirected reading is exercised too. Its own setup (under the
/// shared live lock) keeps the seeded LDBC rows out of the projection.
async fn setup_gds_wcc() {
    let stmts = [
        "CREATE DATABASE IF NOT EXISTS ldbc",
        "DROP TABLE IF EXISTS ldbc.Person",
        "CREATE TABLE ldbc.Person (id UInt64, firstName String, lastName String, gender String, birthday String, creationDate String, locationIP String, browserUsed String, email String, speaks String) ENGINE = MergeTree ORDER BY tuple()",
        "DROP TABLE IF EXISTS ldbc.Person_knows_Person",
        "CREATE TABLE ldbc.Person_knows_Person (Person1Id UInt64, Person2Id UInt64, creationDate String) ENGINE = MergeTree ORDER BY tuple()",
        "INSERT INTO ldbc.Person VALUES \
         (9001,'','','','','','','','',''),(9002,'','','','','','','','',''),\
         (9003,'','','','','','','','',''),(9004,'','','','','','','','',''),\
         (9005,'','','','','','','','',''),(9006,'','','','','','','','',''),\
         (9007,'','','','','','','','','')",
        "INSERT INTO ldbc.Person_knows_Person VALUES \
         (9001,9002,''),(9002,9003,''),(9001,9003,''),\
         (9004,9005,''),(9005,9006,''),(9004,9006,''),(9003,9004,'')",
    ];
    for sql in stmts {
        post(sql).await;
    }
}

const GDS_WCC_PROJECT: &str = "CALL gds.graph.project.cypher('wccg', \
    'MATCH (p:Person) RETURN id(p) AS id', \
    'MATCH (x:Person)-[:KNOWS]->(y:Person) RETURN id(x) AS source, id(y) AS target') \
    YIELD graphName";

/// `gds.wcc.stream` / `gds.labelPropagation.stream` end-to-end on a
/// live ClickHouse: the hand-computed components and communities of
/// the triangles+bridge+isolated fixture.
#[tokio::test]
async fn gds_wcc_and_label_propagation_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    setup_gds_wcc().await;

    // WCC: the bridge joins both triangles into one weak component
    // (minimum id 9001); the isolated node is its own component.
    let rows = run(&format!(
        "{GDS_WCC_PROJECT} \
         CALL gds.wcc.stream(graphName) YIELD nodeId, componentId \
         RETURN nodeId AS nodeId, componentId AS componentId \
         ORDER BY nodeId"
    ))
    .await;
    let got: Vec<(u64, u64)> = rows
        .iter()
        .map(|r| {
            (
                r["nodeId"].as_u64().unwrap(),
                r["componentId"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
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

    // LPA (synchronous, lowest label wins ties — hand-computed in the
    // unit pins): the bridge does not merge the triangles; each
    // triangle is a community of 3 named by its minimum id.
    let rows = run(&format!(
        "{GDS_WCC_PROJECT} \
         CALL gds.labelPropagation.stream(graphName, {{maxIterations: 10, tolerance: 0.0001}}) \
         YIELD nodeId, communityId, communitySize \
         RETURN nodeId AS nodeId, communityId AS communityId, communitySize AS communitySize \
         ORDER BY nodeId"
    ))
    .await;
    let got: Vec<(u64, u64, u64)> = rows
        .iter()
        .map(|r| {
            (
                r["nodeId"].as_u64().unwrap(),
                r["communityId"].as_u64().unwrap(),
                r["communitySize"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            (9001, 9001, 3),
            (9002, 9001, 3),
            (9003, 9001, 3),
            (9004, 9004, 3),
            (9005, 9004, 3),
            (9006, 9004, 3),
            (9007, 9007, 1),
        ],
        "lpa: {rows:?}"
    );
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
