//! #504: an array-valued embedded end counts its elements on a live
//! ClickHouse (25.8 and 26.7 alike): `count(rip)` is the answer count,
//! an empty `answers` array counts 0 under OPTIONAL MATCH (the LEFT JOIN
//! NULL-extends it) and gives no row under a plain MATCH, and
//! `collect(rip.ip)` flattens.
//!
//! Skipped without `CLICKHOUSE_URL`, like the other live tiers.

use serde_json::Value;

use clickgraph::graph_catalog::config::GraphSchemaConfig;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

fn schema() -> GraphSchema {
    schema_in("live504")
}

fn schema_in(db: &str) -> GraphSchema {
    let yaml = r#"
name: coupled504_live
graph_schema:
  nodes:
    - label: IP
      database: live504
      table: dns
      node_id: id.orig_h
      property_mappings: {}
      from_node_properties: { ip: id.orig_h }
    - label: Domain
      database: live504
      table: dns
      node_id: name
      property_mappings: {}
      from_node_properties: { name: query }
      to_node_properties: { name: query }
    - label: ResolvedIP
      database: live504
      table: dns
      node_id: answers
      property_mappings: {}
      column_types: {answers: "Array(String)"}
      to_node_properties: { ip: answers }
  edges:
    - type: REQUESTED
      database: live504
      table: dns
      from_id: id.orig_h
      to_id: query
      from_node: IP
      to_node: Domain
      edge_id: uid
      property_mappings: { uid: uid }
    - type: RESOLVED_TO
      database: live504
      table: dns
      from_id: query
      to_id: answers
      from_node: Domain
      to_node: ResolvedIP
      edge_id: [uid, answers]
      property_mappings: { uid: uid }
"#;
    GraphSchemaConfig::from_yaml_str(&yaml.replace("live504", db))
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

async fn rows(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema()).unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live504",
        "DROP TABLE IF EXISTS live504.dns",
        "CREATE TABLE live504.dns (uid UInt64, `id.orig_h` String, query String, \
         answers Array(String)) ENGINE = MergeTree ORDER BY uid",
        "INSERT INTO live504.dns VALUES \
         (1, '192.168.1.10', 'cdn.example.com', ['93.184.216.34', '93.184.216.35']), \
         (2, '192.168.1.10', 'example.com', ['93.184.216.34']), \
         (3, '192.168.1.10', 'nx.example', []), \
         (4, '10.0.0.1', 'lonely.example', [])",
    ] {
        post(sql).await;
    }
}

async fn rows1698(cypher: &str) -> Vec<Value> {
    let sql = clickgraph::clickhouse_query_generator::cypher_to_sql(cypher, &schema_in("live1698"))
        .unwrap();
    let text = post(&sql).await;
    let json: Value = serde_json::from_str(&text).unwrap();
    json["data"].as_array().unwrap().clone()
}

async fn setup1698() {
    for sql in [
        "CREATE DATABASE IF NOT EXISTS live1698",
        "DROP TABLE IF EXISTS live1698.dns",
        "CREATE TABLE live1698.dns (uid UInt64, `id.orig_h` String, query String, \
         answers Array(String)) ENGINE = MergeTree ORDER BY uid",
        "INSERT INTO live1698.dns VALUES \
         (1, '192.168.1.10', 'cdn.example.com', ['93.184.216.34', '93.184.216.35']), \
         (2, '192.168.1.10', 'example.com', ['93.184.216.34']), \
         (3, '192.168.1.10', 'nx.example', []), \
         (4, '10.0.0.1', 'lonely.example', [])",
    ] {
        post(sql).await;
    }
}

#[tokio::test]
async fn an_array_valued_coupled_end_counts_elements_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup().await;
    // The issue's query (#504): 2 answers count 2, 1 counts 1, an empty
    // array and a domain with no answering row count 0 (Neo4j's values).
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN a.ip, d.name, count(rip) AS cnt ORDER BY d.name",
    )
    .await;
    let counts: Vec<(String, i64)> = got
        .iter()
        .map(|r| {
            (
                r["d.name"].as_str().unwrap().to_string(),
                r["cnt"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("cdn.example.com".to_string(), 2),
            ("example.com".to_string(), 1),
            ("lonely.example".to_string(), 0),
            ("nx.example".to_string(), 0),
        ],
        "{got:?}"
    );
    // The plain MATCH agrees per domain (the empty rows give no edge row),
    // and collect(rip.ip) is the flat list of IPs, not of arrays.
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN d.name, count(rip) AS cnt ORDER BY d.name",
    )
    .await;
    let counts: Vec<(String, i64)> = got
        .iter()
        .map(|r| {
            (
                r["d.name"].as_str().unwrap().to_string(),
                r["cnt"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        counts,
        [
            ("cdn.example.com".to_string(), 2),
            ("example.com".to_string(), 1)
        ],
        "{got:?}"
    );
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN d.name, collect(rip.ip) AS ips ORDER BY d.name",
    )
    .await;
    let by_name: std::collections::HashMap<String, Vec<String>> = got
        .iter()
        .map(|r| {
            (
                r["d.name"].as_str().unwrap().to_string(),
                r["ips"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_string())
                    .collect(),
            )
        })
        .collect();
    let mut cdn = by_name["cdn.example.com"].clone();
    cdn.sort();
    assert_eq!(cdn, ["93.184.216.34", "93.184.216.35"], "{got:?}");
    assert_eq!(by_name["example.com"], ["93.184.216.34"], "{got:?}");
    assert!(!by_name.contains_key("nx.example"), "{got:?}");
    // Fix round 1: whole-node reads are one node per answer. RETURN rip
    // (OPTIONAL): the two cdn answers, the example answer, and a NULL
    // rip for each of the two answer-less domains.
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN rip",
    )
    .await;
    let mut ips: Vec<String> = got
        .iter()
        .filter_map(|r| r["rip.ip"].as_str().map(str::to_string))
        .collect();
    ips.sort();
    assert_eq!(
        ips,
        ["93.184.216.34", "93.184.216.34", "93.184.216.35"],
        "{got:?}"
    );
    assert_eq!(
        got.iter().filter(|r| r["rip.ip"].is_null()).count(),
        2,
        "{got:?}"
    );
    // Plain RETURN rip: no NULL rows, one per answer.
    let got =
        rows("MATCH (a:IP)-[:REQUESTED]->(d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) RETURN rip")
            .await;
    let mut ips: Vec<String> = got
        .iter()
        .map(|r| r["rip.ip"].as_str().unwrap().to_string())
        .collect();
    ips.sort();
    assert_eq!(
        ips,
        ["93.184.216.34", "93.184.216.34", "93.184.216.35"],
        "{got:?}"
    );
    // collect(rip): one node per answer, none for an empty array.
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN d.name, collect(rip) AS rips ORDER BY d.name",
    )
    .await;
    let by_name: std::collections::HashMap<String, Value> = got
        .iter()
        .map(|r| (r["d.name"].as_str().unwrap().to_string(), r["rips"].clone()))
        .collect();
    let texts = |name: &str| -> Vec<String> {
        by_name[name]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.to_string())
            .collect()
    };
    let mut cdn = texts("cdn.example.com");
    cdn.sort();
    assert_eq!(cdn.len(), 2, "{got:?}");
    assert!(
        cdn[0].contains("93.184.216.34") && cdn[1].contains("93.184.216.35"),
        "{got:?}"
    );
    assert_eq!(texts("example.com").len(), 1, "{got:?}");
    assert_eq!(texts("nx.example").len(), 0, "{got:?}");
    // Mixed RETURN rip, count(rip): grouped by the element node; the
    // NULL group counts 0, the shared answer counts both its rows.
    let got = rows(
        "MATCH (a:IP)-[:REQUESTED]->(d:Domain) OPTIONAL MATCH (d)-[:RESOLVED_TO]->(rip) \
         RETURN rip, count(rip) AS cnt",
    )
    .await;
    let mut by_ip: Vec<(Option<String>, i64)> = got
        .iter()
        .map(|r| {
            (
                r["rip.ip"].as_str().map(str::to_string),
                r["cnt"].as_i64().unwrap(),
            )
        })
        .collect();
    by_ip.sort();
    assert_eq!(
        by_ip,
        [
            (None, 0),
            (Some("93.184.216.34".to_string()), 2),
            (Some("93.184.216.35".to_string()), 1),
        ],
        "{got:?}"
    );
    post("DROP TABLE IF EXISTS live504.dns").await;
}

/// #1698: the coupled array-valued shapes beyond the first match, on a
/// live ClickHouse. Fixture (see `setup`): cdn.example.com answers
/// [.34, .35], example.com [.34], nx/lonely no answers; RESOLVED_TO edges
/// are (cdn, .34), (cdn, .35), (example, .34).
#[tokio::test]
async fn coupled_shared_array_end_shapes_on_live_clickhouse() {
    if std::env::var("CLICKHOUSE_URL").is_err() {
        println!("skipping: CLICKHOUSE_URL not set (offline suite)");
        return;
    }
    setup1698().await;
    let triples = |got: &[Value], a: &str, b: &str, c: &str| -> Vec<(String, String, String)> {
        let mut v: Vec<(String, String, String)> = got
            .iter()
            .map(|r| {
                (
                    r[a].as_str().unwrap_or_default().to_string(),
                    r[b].as_str().unwrap_or_default().to_string(),
                    r[c].as_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        v.sort();
        v
    };
    // Shape 1: two patterns meeting at rip. Distinct relationships into
    // .34 come from cdn and example (both orders); .35 has one edge only.
    let got = rows1698(
        "MATCH (d1:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP), \
         (d2:Domain)-[:RESOLVED_TO]->(rip) RETURN d1.name, d2.name, rip.ip",
    )
    .await;
    assert_eq!(
        triples(&got, "d1.name", "d2.name", "rip.ip"),
        [
            (
                "cdn.example.com".into(),
                "example.com".into(),
                "93.184.216.34".into()
            ),
            (
                "example.com".into(),
                "cdn.example.com".into(),
                "93.184.216.34".into()
            ),
        ],
        "{got:?}"
    );
    let got = rows1698(
        "MATCH (d1:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP)<-[:RESOLVED_TO]-(d2:Domain) \
         RETURN d1.name, d2.name, rip.ip",
    )
    .await;
    assert_eq!(
        triples(&got, "d1.name", "d2.name", "rip.ip"),
        [
            (
                "cdn.example.com".into(),
                "example.com".into(),
                "93.184.216.34".into()
            ),
            (
                "example.com".into(),
                "cdn.example.com".into(),
                "93.184.216.34".into()
            ),
        ],
        "{got:?}"
    );
    // Shape 2: carried through WITH, matched again. First rows keep .34
    // (cdn), .35 (cdn), .34 (example); each joins both domains answering
    // it: .34 rows x2 domains = 4, .35 x1 = 5 total.
    let got = rows1698(
        "MATCH (d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) WITH rip \
         MATCH (d2:Domain)-[:RESOLVED_TO]->(rip) RETURN rip.ip, d2.name",
    )
    .await;
    let pairs: Vec<(String, String)> = {
        let mut v: Vec<(String, String)> = got
            .iter()
            .map(|r| {
                (
                    r["rip.ip"].as_str().unwrap().to_string(),
                    r["d2.name"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        v.sort();
        v
    };
    assert_eq!(
        pairs,
        [
            ("93.184.216.34".into(), "cdn.example.com".into()),
            ("93.184.216.34".into(), "cdn.example.com".into()),
            ("93.184.216.34".into(), "example.com".into()),
            ("93.184.216.34".into(), "example.com".into()),
            ("93.184.216.35".into(), "cdn.example.com".into()),
        ],
        "{got:?}"
    );
    // Shape 3: id() of the bound relationship (and of rip) names the
    // element, in the plain shape and after the WITH rematch.
    let got = rows1698(
        "MATCH (d:Domain)-[r:RESOLVED_TO]->(rip:ResolvedIP) \
         RETURN d.name, rip.ip, id(rip) AS i, id(r) AS j",
    )
    .await;
    assert_eq!(got.len(), 3, "{got:?}");
    for r in &got {
        assert_eq!(r["i"], r["rip.ip"], "{got:?}");
        assert!(
            r["j"]
                .as_str()
                .unwrap()
                .contains(r["rip.ip"].as_str().unwrap()),
            "{got:?}"
        );
        assert!(!r["j"].as_str().unwrap().contains('['), "{got:?}");
    }
    let got = rows1698(
        "MATCH (d:Domain)-[:RESOLVED_TO]->(rip:ResolvedIP) WITH rip \
         MATCH (d2:Domain)-[r2:RESOLVED_TO]->(rip) RETURN rip.ip, d2.name, id(r2) AS j",
    )
    .await;
    assert_eq!(got.len(), 5, "{got:?}");
    for r in &got {
        let j = r["j"].as_str().unwrap();
        assert!(j.contains(r["rip.ip"].as_str().unwrap()), "{got:?}");
        assert!(!j.contains('['), "{got:?}");
    }
    // Shape 4: exact range *1..1 is the one-hop edge, per answer.
    let got =
        rows("MATCH (d:Domain)-[:RESOLVED_TO*1..1]->(rip:ResolvedIP) RETURN d.name, rip.ip").await;
    assert_eq!(
        triples(&got, "d.name", "rip.ip", "d.name")
            .into_iter()
            .map(|(a, b, _)| (a, b))
            .collect::<Vec<_>>(),
        [
            ("cdn.example.com".into(), "93.184.216.34".into()),
            ("cdn.example.com".into(), "93.184.216.35".into()),
            ("example.com".into(), "93.184.216.34".into()),
        ],
        "{got:?}"
    );
    // Shape 5: bare undirected meets both orientations: 3 stored + 3
    // reversed.
    let got = rows1698("MATCH (d)-[:RESOLVED_TO]-(x) RETURN count(*) AS c").await;
    assert_eq!(got[0]["c"], 6, "{got:?}");
    let got = rows1698("MATCH (d:Domain)-[:RESOLVED_TO]-(x:ResolvedIP) RETURN d.name, x.ip").await;
    assert_eq!(got.len(), 3, "{got:?}");
    post("DROP TABLE IF EXISTS live1698.dns").await;
}
