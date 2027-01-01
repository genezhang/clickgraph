//! #1585 slice 1: the LDBC bi-10 query runs on a live ClickHouse through
//! two in-query `apoc.path.subgraphNodes` CALLs (levels 1..=2 and 1..=3),
//! the set difference, and the location/message/tag matches after it.
//! (The corpus row's substituted first bound is `1-1`; this live fixture
//! uses the official min/max distances 3/3 so the difference is depth 3.)
//!
//! The corpus golden pins the SQL text; only a real ClickHouse proves the
//! walk seeding/dedup and the downstream joins return the Neo4j rows.
//! The same test then closes a cycle back to the start and pins the APOC
//! `minLevel` rows (#1585 review): omitted/0 includes the start, 1 never
//! yields it, and 2 is refused.
//! Skipped without `CLICKHOUSE_URL`, like the schema-registry live tier.

use serde_json::Value;

use clickgraph::graph_catalog::graph_schema::GraphSchema;

use crate::corpus_sweep::{load_schema_entry, load_schema_map};

fn schema() -> GraphSchema {
    let map = load_schema_map();
    load_schema_entry(map.get("ldbc_official").expect("ldbc_official fixture"))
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
    let tables = [
        "Person (id UInt64, firstName String, lastName String, gender String, birthday String, creationDate String, locationIP String, browserUsed String, email String, speaks String)",
        "Place (id UInt64, name String, url String, type String)",
        "Tag (id UInt64, name String, url String)",
        "TagClass (id UInt64, name String, url String)",
        "Post (id UInt64, imageFile String, creationDate String, locationIP String, browserUsed String, language String, content String, length UInt64)",
        "Comment (id UInt64, creationDate String, locationIP String, browserUsed String, content String, length UInt64)",
        "Person_knows_Person (Person1Id UInt64, Person2Id UInt64, creationDate String)",
        "Person_isLocatedIn_Place (PersonId UInt64, CityId UInt64, creationDate String)",
        "Place_isPartOf_Place (Place1Id UInt64, Place2Id UInt64)",
        "Post_hasCreator_Person (PostId UInt64, PersonId UInt64, creationDate String)",
        "Comment_hasCreator_Person (CommentId UInt64, PersonId UInt64, creationDate String)",
        "Post_hasTag_Tag (PostId UInt64, TagId UInt64, creationDate String)",
        "Comment_hasTag_Tag (CommentId UInt64, TagId UInt64, creationDate String)",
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
    // Person 14 -- 15 -- 16 -- 17 -- 18, plus 14 -- 19 (KNOWS, undirected).
    // The difference of 1..=3 minus 1..=2 is depth 3 only: {17}. 16 and 19
    // also qualify on location/message below but are within min distance;
    // 15 is Paris/France. Only 17 survives every filter.
    stmts.extend([
        "INSERT INTO ldbc.Person VALUES (14,'','','','','','','','',''),(15,'','','','','','','','',''),(16,'','','','','','','','',''),(17,'','','','','','','','',''),(18,'','','','','','','','',''),(19,'','','','','','','','','')".to_string(),
        "INSERT INTO ldbc.Person_knows_Person VALUES (14,15,''),(15,16,''),(16,17,''),(17,18,''),(14,19,'')".to_string(),
        "INSERT INTO ldbc.Place VALUES (100,'Delhi','','City'),(101,'India','','Country'),(102,'Paris','','City'),(103,'France','','Country')".to_string(),
        "INSERT INTO ldbc.Place_isPartOf_Place VALUES (100,101),(102,103)".to_string(),
        "INSERT INTO ldbc.Person_isLocatedIn_Place VALUES (16,100,''),(15,102,''),(19,100,''),(17,100,'')".to_string(),
        "INSERT INTO ldbc.Post VALUES (1000,'','','','','','',0),(1001,'','','','','','',0),(1002,'','','','','','',0)".to_string(),
        "INSERT INTO ldbc.Post_hasCreator_Person VALUES (1000,17,''),(1001,16,''),(1002,19,'')".to_string(),
        "INSERT INTO ldbc.Tag VALUES (2000,'Jazz',''),(2001,'Rock','')".to_string(),
        "INSERT INTO ldbc.TagClass VALUES (3000,'MilitaryPerson',''),(3001,'Person','')".to_string(),
        "INSERT INTO ldbc.Post_hasTag_Tag VALUES (1000,2000,''),(1001,2000,''),(1002,2000,'')".to_string(),
        "INSERT INTO ldbc.Tag_hasType_TagClass VALUES (2000,3000),(2001,3001)".to_string(),
    ]);
    for sql in &stmts {
        post(sql).await;
    }
}

const BI_10: &str = r#"
MATCH (startPerson:Person {id: 14})
CALL apoc.path.subgraphNodes(startPerson, {
    relationshipFilter: "KNOWS",
    minLevel: 1,
    maxLevel: 2
})
YIELD node
WITH startPerson, collect(DISTINCT node) AS nodesCloserThanMinPathDistance
CALL apoc.path.subgraphNodes(startPerson, {
    relationshipFilter: "KNOWS",
    minLevel: 1,
    maxLevel: 3
})
YIELD node
WITH nodesCloserThanMinPathDistance, collect(DISTINCT node) AS nodesCloserThanMaxPathDistance
WITH [n IN nodesCloserThanMaxPathDistance WHERE NOT n IN nodesCloserThanMinPathDistance] AS expertCandidatePersons
UNWIND expertCandidatePersons AS expertCandidatePerson
MATCH
  (expertCandidatePerson)-[:IS_LOCATED_IN]->(:City)-[:IS_PART_OF]->(:Country {name: 'India'}),
  (expertCandidatePerson)<-[:HAS_CREATOR]-(message:Message)-[:HAS_TAG]->(:Tag)-[:HAS_TYPE]->
  (:TagClass {name: 'MilitaryPerson'})
MATCH
  (message)-[:HAS_TAG]->(tag:Tag)
RETURN
  expertCandidatePerson.id,
  tag.name,
  count(DISTINCT message) AS messageCount
ORDER BY
  messageCount DESC,
  tag.name ASC,
  expertCandidatePerson.id ASC
LIMIT 100
"#;

#[tokio::test]
async fn bi_10_subgraph_nodes_difference_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    let _guard = crate::LDBC_LIVE_LOCK.lock().await;
    setup().await;
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(BI_10, &schema()).unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        json["data"],
        serde_json::json!([{
            "expertCandidatePerson.id": 17,
            "tag.name": "Jazz",
            "messageCount": 1,
        }]),
        "{text}"
    );
    // #1585 review (APOC 5.26), same fixture extended: `minLevel: 2` is an
    // error rather than an answer (the refusal is at binding).
    let bad = "MATCH (p:Person {id: 14}) CALL apoc.path.subgraphNodes(p, \
         {relationshipFilter: \"KNOWS\", minLevel: 2, maxLevel: 3}) \
         YIELD node RETURN node.id AS id";
    match clickgraph::clickhouse_query_generator::cypher_to_sql(bad, &schema()) {
        Err(e) => assert!(
            format!("{e:?}").contains("minLevel"),
            "minLevel 2 refusal names minLevel: {e:?}"
        ),
        Ok(sql) => panic!("minLevel 2 answered instead of refusing:\n{sql}"),
    }
    // Close a cycle 14-15-16-14 (undirected KNOWS): the start is reachable
    // again at distance 2 (backtrack) and 3 (around the triangle).
    post("INSERT INTO ldbc.Person_knows_Person VALUES (16,14,'')").await;
    let ids = |config: &str| {
        format!(
            "MATCH (p:Person {{id: 14}}) CALL apoc.path.subgraphNodes(p, \
             {{relationshipFilter: \"KNOWS\"{config}}}) YIELD node \
             RETURN node.id AS id ORDER BY id"
        )
    };
    let run = |config: &'static str| async move {
        let sql =
            clickgraph::clickhouse_query_generator::cypher_to_sql(&ids(config), &schema()).unwrap();
        let text = post(&sql).await;
        let json: Value = serde_json::from_str(&text).unwrap();
        json["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_u64().unwrap())
            .collect::<Vec<_>>()
    };
    // Omitted minLevel is 0: the start node itself is included (17 is at
    // distance 2 via 16, 15/19/16 at distance 1).
    assert_eq!(
        run(", maxLevel: 2").await,
        vec![14, 15, 16, 17, 19],
        "omitted minLevel defaults to 0"
    );
    assert_eq!(
        run(", minLevel: 0, maxLevel: 2").await,
        vec![14, 15, 16, 17, 19],
        "minLevel 0 includes the start"
    );
    // minLevel 1: the start is never returned, even via the cycle.
    assert_eq!(
        run(", minLevel: 1, maxLevel: 3").await,
        vec![15, 16, 17, 18, 19],
        "minLevel 1 excludes the start reached by a cycle"
    );
}
