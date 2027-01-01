//! P-4c S3: bind the whole corpus with the clause-list parser + binder.
//!
//! * No corpus query panics the binder.
//! * Every query Neo4j answers (the S1 result goldens' scorecard) binds, or
//!   is reported `Unsupported` (an error: "Not supported"). A semantic
//!   bind error ("Variable `x` not defined", ...) on a query Neo4j accepts
//!   would be a binder bug.
//!
//! Run with `--nocapture` for the coverage summary.

use std::collections::{BTreeMap, HashMap};

use clickgraph::bound_plan::{bind_statement, BindError};
use clickgraph::graph_catalog::graph_schema::GraphSchema;
use clickgraph::open_cypher_parser::clause_list::parse_clause_statement;
use clickgraph::open_cypher_parser::strip_comments;
use clickgraph::server::query_context::{
    set_current_dialect, set_current_schema, with_query_context_sync, QueryContext,
};
use clickgraph::sql_generator::SqlDialect;

use crate::corpus_sweep::{corpus_root, load_schema_entry, load_schema_map};

#[test]
fn the_corpus_binds() {
    let schema_map = load_schema_map();
    let mut schemas: HashMap<String, GraphSchema> = HashMap::new();
    let scorecard: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{}/expected/scorecard.json", corpus_root())).unwrap(),
    )
    .unwrap();
    let neo4j_answers =
        |schema: &str, name: &str| scorecard.get(format!("{schema}/{name}")).is_some();

    let mut outcome: BTreeMap<String, usize> = BTreeMap::new();
    let mut unsupported: BTreeMap<String, usize> = BTreeMap::new();
    let mut failures = Vec::new();
    let corpus = std::fs::read_to_string(format!("{}/queries.jsonl", corpus_root())).unwrap();
    for line in corpus.lines().filter(|l| !l.trim().is_empty()) {
        let entry: serde_json::Value = serde_json::from_str(line).unwrap();
        let (cypher, name, schema_name) = (
            entry["cypher"].as_str().unwrap(),
            entry["name"].as_str().unwrap(),
            entry["schema"].as_str().unwrap(),
        );
        let Some(map_entry) = schema_map.get(schema_name) else {
            continue;
        };
        let schema = schemas
            .entry(schema_name.to_string())
            .or_insert_with(|| load_schema_entry(map_entry));
        let cleaned = strip_comments(cypher);
        let Ok((_, stmt)) = parse_clause_statement(&cleaned) else {
            *outcome.entry("parse error".into()).or_default() += 1;
            if std::env::var("BIND_TRACE").is_ok() {
                println!("parse error {schema_name}/{name}: {cypher}");
            }
            continue;
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            bind_statement(&stmt, schema)
        }));
        match result {
            Err(_) => failures.push(format!("PANIC {schema_name}/{name}: {cypher}")),
            Ok(Ok(_)) => *outcome.entry("bound".into()).or_default() += 1,
            Ok(Err(BindError::Unsupported(why))) => {
                *outcome.entry("unsupported".into()).or_default() += 1;
                if std::env::var("BIND_TRACE").is_ok() {
                    println!("unsupported {schema_name}/{name}: {why}: {cypher}");
                }
                let key = why.split(':').next().unwrap_or(&why).to_string();
                *unsupported.entry(key).or_default() += 1;
            }
            Ok(Err(e)) => {
                *outcome.entry("bind error".into()).or_default() += 1;
                println!("bind error {schema_name}/{name}: {e}: {cypher}");
                if neo4j_answers(schema_name, name) {
                    failures.push(format!(
                        "{schema_name}/{name}: Neo4j answers it, binder says `{e}`: {cypher}"
                    ));
                }
            }
        }
    }
    println!("binder over the corpus: {outcome:?}");
    println!("unsupported by reason: {unsupported:?}");
    assert!(
        outcome.get("bound").copied().unwrap_or(0) > 1000,
        "binder coverage collapsed: {outcome:?}"
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// P-4c S4: lower every corpus query the bound-plan path can lower, through
/// the same seam the server uses. No panic, and every lowered query yields
/// SQL. With `LOWERED_LIST=<path>`, writes `schema/name` of each lowered
/// query (the oracle comparison uses it to score the new path alone); with
/// `LOWER_TRACE=<text>`, prints why each query containing `<text>` is not.
#[test]
fn the_corpus_lowers() {
    locked(SqlDialect::ClickHouse, census(SqlDialect::ClickHouse));
}

/// P-4c S12: as `the_corpus_lowers`, on Databricks. Prints the count and
/// the reasons (`LOWER_TRACE` / `LOWERED_LIST` as there).
#[test]
fn the_corpus_lowers_on_databricks() {
    locked(SqlDialect::Databricks, census(SqlDialect::Databricks));
}

/// How many corpus queries lower, on each dialect (P-4c S14c0): the legacy
/// pipeline's deletion must not change it. A slice that lowers more raises
/// it (with the corpus goldens, `corpus_sweep.rs`). #1413: `COUNT()` (no
/// argument), `test_invalid_aggregation`, is refused as in Neo4j.
/// #1594: `ldbc_official/bi_bi_16` (a correlated CALL); #1595:
/// `ldbc_official/bi_bi_4` (a `UNION` body) and
/// `social_integration/correlated_call_union_all`.
/// #1606: four negated band-float corpus rows. #1335: three
/// `w6_distinct_*` corpus rows (`LIMIT 1 BY` path DISTINCTs).
/// #1443: the two `wave3_1443_*` rows (lowered on both dialects;
/// shapes only change).
/// #1402: sixteen unified edge-constraint corpus rows (four Cypher-only
/// constraint kinds in single-hop, `*1..1`, `*1..2` and union shapes).
/// #504: the two coupled array-end count rows on `zeek_merged_test`
/// (existing rows lower differently post-expansion; none flips).
/// #504 fix round 1: two whole-node coupled rows on `zeek_merged_test`.
/// #1397: three `w6_*collect_after_unwind*` corpus rows.
/// #1445: `wave3_1445_union_shortest_length` (the row did not exist at
/// its base, so the count rises by the row itself).
/// #1542: a shortestPath over a node table named `rel` (edge table `f`).
/// #1380/#1378 (S15a/S15b): five node-list corpus rows (the `min` row is
/// refused by design).
/// #1425: `collect_plus_grouped_node`.
/// #1381: two `reduce()` empty-accumulator corpus rows.
/// #1383: three UNION-of-`id()` rows and four `reduce`-element rows.
/// #1606: four negated band-float corpus rows (+4 → 1483).
/// #1478: three `list_equality_null_elements_*` rows (+3 → 1486).
/// #1607: `social_integration/subscript_map_key_1607_*` (typed casts; +4 → 1487).
/// #1574: `unwind_variant_null_literal_1574` and
/// `unwind_variant_null_literal_count_1574` (two rows, both lower → 1485).
/// #1378 residual: four `*_1378` rows (`head`/`last`/`tail` of node lists
/// and of lists of them, `count`/`collect` at three levels), minus two
/// nested-aggregate rows that now refuse loudly instead of emitting
/// aggregate-in-aggregate SQL (`collect_of_three_levels...` and the
/// pre-existing `test_nested_aggregate_error`); net +2 → 1539.
/// #1362: `union_list_literal_nodes_p` / `..._nodes_p_all` /
/// `union_list_literal_relationships_p` / `..._relationships_p_all` (+4 → 1541).
/// #1068: three duration/datetime corpus rows (ISO values, fraction trim).
/// #1419: three UNWIND facet rows (a null list element, unwound and
/// returned; `size()` of an unwound string) (+3 → 1540).
/// #1573: four bool-and-number list rows (return_bool_number_list,
/// `return_number_bool_list`, `unwind_bool_number_list`,
/// `bool_number_list_subscript`; +4 → 1541).
/// #1487: seven temporal-constructor corpus rows lower on ClickHouse;
/// on Databricks the `time()` row is refused (no TIME type), so that
/// census is one less — the first dialect split of this count.
/// #1605: ten operand-class corpus rows. Unproved operands keep today's
/// SQL (VALUE_TYPES.md §1), so no row is refused for type unknowns.
/// #1625: eight whole-float arithmetic corpus rows (+8), plus two
/// list-element rows (UNWIND over a whole-float element; a list
/// literal of whole floats) (+2).
/// #1099: eleven `w6_vlp_*` rows (all lower on both dialects, as their
/// recursive spellings did; no existing row changed status).
/// #1585 slice 1: `ldbc_official/bi_bi_10` (in-query `subgraphNodes` CALL; +1 both dialects).
/// #1585 CALL {} slice: `social_integration/correlated_call_duplicate_outer_rows`
/// and `correlated_call_union_arm_distinct` (a per-row number carries the
/// body / arm over duplicate outer rows; +2 both dialects).
/// #1378b: `min`/`max` of node lists (the pre-existing
/// `min_of_list_of_nodes` row flips from refused, +1), `reverse()` of a
/// node list, and maps holding node lists (whole and read back): six new
/// `*_1378b` rows and the flip, +7 on both dialects.
/// #1378c: `ORDER BY` node lists (and one element, a whole node) and
/// direct node values in maps (whole and read back): seven new
/// `*_1378c` rows, +7 on both dialects.
const LOWERED_CLICKHOUSE: usize = 1611;
const LOWERED_DATABRICKS: usize = 1610;

/// The census of the corpus (not of `CENSUS_CORPUS`) lowers its dialect's
/// count above.
fn locked(dialect: SqlDialect, lowered: usize) {
    if std::env::var("CENSUS_CORPUS").is_err() {
        let expected = match dialect {
            SqlDialect::Databricks => LOWERED_DATABRICKS,
            _ => LOWERED_CLICKHOUSE,
        };
        assert_eq!(
            lowered, expected,
            "corpus queries lowered (raise LOWERED with a new slice)"
        );
    }
}

/// Lower every corpus query on `dialect`: no panic, and every lowered
/// query yields SQL. Returns how many lowered.
fn census(dialect: SqlDialect) -> usize {
    let schema_map = load_schema_map();
    let mut schemas: HashMap<String, GraphSchema> = HashMap::new();
    let mut lowered = Vec::new();
    let mut sqls = Vec::new();
    let mut reasons: BTreeMap<String, usize> = BTreeMap::new();
    let mut failures = Vec::new();
    // `CENSUS_CORPUS=<path>`: these queries instead (lines as the corpus's).
    let corpus_path = std::env::var("CENSUS_CORPUS")
        .unwrap_or_else(|_| format!("{}/queries.jsonl", corpus_root()));
    let corpus = std::fs::read_to_string(corpus_path).unwrap();
    for line in corpus.lines().filter(|l| !l.trim().is_empty()) {
        let entry: serde_json::Value = serde_json::from_str(line).unwrap();
        let (cypher, name, schema_name) = (
            entry["cypher"].as_str().unwrap(),
            entry["name"].as_str().unwrap(),
            entry["schema"].as_str().unwrap(),
        );
        let Some(map_entry) = schema_map.get(schema_name) else {
            continue;
        };
        let schema = schemas
            .entry(schema_name.to_string())
            .or_insert_with(|| load_schema_entry(map_entry));
        let cleaned = strip_comments(cypher);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_query_context_sync(QueryContext::new(None), || {
                set_current_dialect(dialect);
                set_current_schema(std::sync::Arc::new(schema.clone()));
                clickgraph::translate::translate_bound_plan(
                    &cleaned,
                    schema,
                    &clickgraph::translate::ReadOptions::default(),
                )
            })
        }));
        match result {
            Err(_) => failures.push(format!("PANIC {schema_name}/{name}: {cypher}")),
            Ok(Ok(t)) => {
                let sql = t.sql;
                assert!(
                    sql.starts_with("SELECT") || sql.starts_with("WITH "),
                    "{schema_name}/{name}: {sql}"
                );
                lowered.push(format!("{schema_name}/{name}"));
                sqls.push(serde_json::json!({
                    "schema": schema_name, "name": name, "cypher": cypher, "sql": sql,
                }));
            }
            Ok(Err(why)) => {
                if std::env::var("LOWER_TRACE").is_ok_and(|t| cypher.contains(&t)) {
                    println!("not lowered {schema_name}/{name}: {why}: {cypher}");
                }
                let key = why.split(':').take(2).collect::<Vec<_>>().join(":");
                *reasons.entry(key).or_default() += 1;
            }
        }
    }
    println!("lowered ({dialect:?}): {}", lowered.len());
    let mut by_count: Vec<_> = reasons.into_iter().collect();
    by_count.sort_by(|a, b| b.1.cmp(&a.1));
    for (why, n) in by_count.iter().take(25) {
        println!("  {n:5}  {why}");
    }
    if let Ok(path) = std::env::var("LOWERED_LIST") {
        std::fs::write(path, lowered.join("\n") + "\n").unwrap();
    }
    // `CENSUS_SQL_OUT=<dir>`: each lowered query's SQL, one JSON object a
    // line, in `<dir>/<dialect>.jsonl` (the dialects' differential, S12).
    if let Ok(dir) = std::env::var("CENSUS_SQL_OUT") {
        let lines: Vec<String> = sqls.iter().map(|v| v.to_string()).collect();
        std::fs::write(
            format!("{dir}/{}.jsonl", format!("{dialect:?}").to_lowercase()),
            lines.join("\n") + "\n",
        )
        .unwrap();
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    lowered.len()
}
