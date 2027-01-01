//! Vector similarity search procedures for Neo4j GraphRAG compatibility.
//!
//! Implements `db.index.vector.queryNodes()` by translating to ClickHouse
//! distance functions (cosineDistance, L2Distance).
//!
//! These procedures bypass ProcedureRegistry (like APOC export) because they
//! need async ClickHouse execution rather than sync schema introspection.
//!
//! # Neo4j API
//! ```cypher
//! CALL db.index.vector.queryNodes('index-name', k, [embedding...]) YIELD node, score
//! ```
//!
//! # Generated SQL (cosine)
//! ```sql
//! SELECT *, 1 - cosineDistance(embedding_col, [0.1, 0.2, ...]) AS score
//! FROM db.table
//! ORDER BY cosineDistance(embedding_col, [0.1, 0.2, ...]) ASC
//! LIMIT k
//! ```
//! A label with a `filter:` or a label column: [`filtered_search_sql`].

use crate::graph_catalog::graph_schema::{GraphSchema, VectorIndexConfig};
use crate::open_cypher_parser::ast::Expression;

/// Check if a procedure name is a vector search procedure
pub fn is_vector_search_procedure(name: &str) -> bool {
    name.eq_ignore_ascii_case("db.index.vector.querynodes")
}

/// Parsed arguments from a vector search procedure call
#[derive(Debug, Clone)]
pub struct VectorSearchArgs {
    /// Vector index name
    pub index_name: String,
    /// Number of results (k)
    pub top_k: u64,
    /// Query embedding vector
    pub query_vector: Vec<f64>,
}

/// Parse arguments from a vector search CALL statement.
///
/// Expected: `db.index.vector.queryNodes('index-name', k, [v1, v2, ...])`
pub fn parse_vector_search_args(args: &[&Expression<'_>]) -> Result<VectorSearchArgs, String> {
    if args.len() < 3 {
        return Err(format!(
            "Vector search procedures require 3 arguments (indexName, numberOfNearestNeighbours, queryVector), got {}",
            args.len()
        ));
    }

    // Arg 1: index name (string literal)
    let index_name = extract_string_literal(args[0])?;

    // Arg 2: top-k (integer literal)
    let top_k = extract_integer_literal(args[1])?;
    if top_k == 0 {
        return Err("numberOfNearestNeighbours must be > 0".to_string());
    }

    // Arg 3: query vector (list of floats)
    let query_vector = extract_float_list(args[2])?;
    if query_vector.is_empty() {
        return Err("queryVector must not be empty".to_string());
    }

    Ok(VectorSearchArgs {
        index_name,
        top_k,
        query_vector,
    })
}

/// Build ClickHouse SQL for vector similarity search.
///
/// Validates vector dimensions against the index config before generating SQL.
pub fn build_vector_search_sql(
    args: &VectorSearchArgs,
    index_config: &VectorIndexConfig,
) -> Result<String, String> {
    // Validate dimensions if configured
    if let Some(expected_dims) = index_config.dimensions {
        if args.query_vector.len() != expected_dims as usize {
            return Err(format!(
                "Vector dimension mismatch for index '{}': expected {} dimensions, got {}",
                index_config.name,
                expected_dims,
                args.query_vector.len()
            ));
        }
    }

    let (from, rows) = super::searched_rows(&index_config.table, index_config.filter.as_ref())?;
    if let Some(rows) = rows {
        return Ok(filtered_search_sql(args, index_config, &from, &rows));
    }

    let vector = format_vector_literal(&args.query_vector);
    let (column, similarity) = (&index_config.column, &index_config.similarity);
    Ok(format!(
        "SELECT *, {} AS score FROM {} ORDER BY {} ASC LIMIT {}",
        build_score_expression(column, &vector, similarity),
        from,
        build_distance_expression(column, &vector, similarity),
        args.top_k,
    ))
}

/// The nearest rows a filtered search takes from a vector index: first the
/// fewer, then the more.
const CANDIDATES: [u64; 2] = [1_000, 10_000];

/// The `top_k` nearest of the rows that satisfy `rows`.
///
/// ClickHouse has no filter inside a vector index: it takes the nearest rows
/// and filters those, so a search with a filter can find too few, silently
/// (and with `SELECT *` it fills up with other rows of the same granules,
/// which are not the nearest). Here each lookup asks for ids only, which
/// returns just the filtered candidates, so that finding fewer than `top_k`
/// shows. Then the next lookup takes more candidates, and when the last finds
/// too few, every row the filter leaves is compared. Without a vector index
/// the first lookup compares them all, and is exact.
///
/// The ids found are more than `top_k` where there are, and are ordered by the
/// exact score: an index may hold rounded vectors.
fn filtered_search_sql(
    args: &VectorSearchArgs,
    index: &VectorIndexConfig,
    from: &str,
    rows: &str,
) -> String {
    const VECTOR: &str = "__cg_vector";
    const ID: &str = "__cg_id";
    let k = args.top_k;
    let distance = build_distance_expression(&index.column, VECTOR, &index.similarity);
    let score = build_score_expression(&index.column, VECTOR, &index.similarity);
    let columns: Vec<String> = index
        .id_columns
        .iter()
        .map(|c| {
            let column = crate::clickhouse_query_generator::quote_identifier(c);
            format!("{}.{column}", super::NODE)
        })
        .collect();
    // An id with a NULL part is not found by `IN`, so it does not count as
    // found (`groupArray` itself skips a NULL).
    let (id, ids) = match columns.as_slice() {
        [column] => (column.clone(), format!("groupArray({ID})")),
        _ => {
            let whole: Vec<String> = (1..=columns.len())
                .map(|i| format!("tupleElement({ID}, {i}) IS NOT NULL"))
                .collect();
            (
                format!("({})", columns.join(", ")),
                format!("groupArrayIf({ID}, {})", whole.join(" AND ")),
            )
        }
    };

    // The vector is written once: with thousands of numbers, one copy per use
    // could exceed ClickHouse's `max_query_size`.
    let mut with = vec![format!(
        "{} AS {VECTOR}",
        format_vector_literal(&args.query_vector)
    )];
    let mut found: Option<String> = None;
    // A lookup that takes few more than `top_k` would seldom find enough.
    let lookups = CANDIDATES.iter().filter(|n| k.saturating_mul(2) <= **n);
    for (i, candidates) in lookups.enumerate() {
        if columns.is_empty() {
            break;
        }
        let wanted = k.saturating_mul(4).clamp(100, *candidates);
        let only_if = match &found {
            Some(found) => format!(" AND length({found}) < {k}"),
            None => String::new(),
        };
        // `use_query_condition_cache`: ClickHouse 26.7 would remember the rows
        // the index did not pick as ones the filter rejects, and later queries
        // with the same filter would lose them.
        with.push(format!(
            "(SELECT {ids} FROM (SELECT {id} AS {ID} FROM {from} WHERE {rows}{only_if} \
             ORDER BY {distance} ASC LIMIT {wanted} SETTINGS \
             vector_search_index_fetch_multiplier = {}, \
             max_limit_for_vector_search_queries = {candidates}, \
             use_query_condition_cache = 0)) AS __cg_near{i}",
            candidates / wanted,
        ));
        found = Some(match found {
            Some(found) => format!("if(length({found}) < {k}, __cg_near{i}, {found})"),
            None => format!("__cg_near{i}"),
        });
    }
    let nearest = found
        .map(|f| format!(" AND (length({f}) < {k} OR {id} IN (SELECT arrayJoin({f})))"))
        .unwrap_or_default();
    // Ordered by the score, which no index is for: this part compares exactly
    // the rows it is given.
    format!(
        "WITH {} SELECT *, {score} AS score FROM {from} WHERE {rows}{nearest} \
         ORDER BY {score} DESC LIMIT {k}",
        with.join(", "),
    )
}

/// Look up vector index config by name from GraphSchema
pub fn resolve_vector_index<'a>(
    schema: &'a GraphSchema,
    index_name: &str,
) -> Result<&'a VectorIndexConfig, String> {
    schema.get_vector_index(index_name).ok_or_else(|| {
        let available: Vec<_> = schema.vector_indexes().keys().collect();
        if available.is_empty() {
            format!(
                "Vector index '{}' not found. No vector indexes are configured in the schema. \
                 Add a vector_indexes section to your schema YAML.",
                index_name
            )
        } else {
            format!(
                "Vector index '{}' not found. Available indexes: {:?}",
                index_name, available
            )
        }
    })
}

/// Build the raw distance expression (for ORDER BY)
fn build_distance_expression(column: &str, vector: &str, similarity: &str) -> String {
    match similarity {
        "euclidean" => format!("L2Distance({column}, {vector})"),
        _ => format!("cosineDistance({column}, {vector})"),
    }
}

/// Build the score expression (for SELECT — higher = more similar)
fn build_score_expression(column: &str, vector: &str, similarity: &str) -> String {
    match similarity {
        "euclidean" => format!("1 / (1 + L2Distance({column}, {vector}))"),
        _ => format!("1 - cosineDistance({column}, {vector})"),
    }
}

/// Format a vector as a ClickHouse array literal
fn format_vector_literal(vector: &[f64]) -> String {
    let elements: Vec<String> = vector.iter().map(|v| format!("{}", v)).collect();
    format!("[{}]", elements.join(", "))
}

// ─── Expression extraction helpers ───

fn extract_string_literal(expr: &Expression<'_>) -> Result<String, String> {
    match expr {
        Expression::Literal(lit) => match lit {
            crate::open_cypher_parser::ast::Literal::String(s) => Ok(s.to_string()),
            other => Err(format!(
                "Expected string literal for index name, got {:?}",
                other
            )),
        },
        other => Err(format!(
            "Expected string literal for index name, got {:?}",
            other
        )),
    }
}

fn extract_integer_literal(expr: &Expression<'_>) -> Result<u64, String> {
    match expr {
        Expression::Literal(lit) => match lit {
            crate::open_cypher_parser::ast::Literal::Integer(n) => {
                if *n < 0 {
                    Err(format!(
                        "numberOfNearestNeighbours must be positive, got {}",
                        n
                    ))
                } else {
                    Ok(*n as u64)
                }
            }
            other => Err(format!(
                "Expected integer literal for numberOfNearestNeighbours, got {:?}",
                other
            )),
        },
        other => Err(format!(
            "Expected integer literal for numberOfNearestNeighbours, got {:?}",
            other
        )),
    }
}

fn extract_float_list(expr: &Expression<'_>) -> Result<Vec<f64>, String> {
    match expr {
        Expression::List(items) => {
            let mut result = Vec::with_capacity(items.len());
            for item in items {
                let value = extract_single_float(item)?;
                if !value.is_finite() {
                    return Err(format!(
                        "Non-finite value ({}) in queryVector is not supported",
                        value
                    ));
                }
                result.push(value);
            }
            Ok(result)
        }
        other => Err(format!(
            "Expected list literal for queryVector (e.g., [0.1, 0.2, ...]), got {:?}",
            other
        )),
    }
}

/// Extract a single float value from a vector element expression.
fn extract_single_float(item: &Expression<'_>) -> Result<f64, String> {
    match item {
        Expression::Literal(lit) => match lit {
            crate::open_cypher_parser::ast::Literal::Float(f) => Ok(*f),
            crate::open_cypher_parser::ast::Literal::Integer(n) => Ok(*n as f64),
            other => Err(format!(
                "Expected numeric literal in queryVector, got {:?}",
                other
            )),
        },
        Expression::OperatorApplicationExp(op_app) => {
            if op_app.operator == crate::open_cypher_parser::ast::Operator::Subtraction
                && op_app.operands.len() == 1
            {
                match &op_app.operands[0] {
                    Expression::Literal(lit) => match lit {
                        crate::open_cypher_parser::ast::Literal::Float(f) => Ok(-f),
                        crate::open_cypher_parser::ast::Literal::Integer(n) => Ok(-(*n as f64)),
                        other => Err(format!(
                            "Expected numeric literal in queryVector, got -{:?}",
                            other
                        )),
                    },
                    other => Err(format!(
                        "Expected numeric literal in queryVector, got -{:?}",
                        other
                    )),
                }
            } else {
                Err(format!(
                    "Unsupported expression in queryVector: {:?}",
                    op_app
                ))
            }
        }
        other => Err(format!(
            "Expected numeric literal in queryVector, got {:?}",
            other
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_catalog::filter_parser::SchemaFilter;
    use crate::open_cypher_parser::ast::{Expression, Literal, Operator, OperatorApplication};

    fn make_test_index() -> VectorIndexConfig {
        VectorIndexConfig {
            name: "article-embeddings".to_string(),
            label: "Article".to_string(),
            property: "embedding".to_string(),
            column: "embedding_vec".to_string(),
            table: "brahmand.articles".to_string(),
            id_columns: vec!["article_id".to_string()],
            filter: None,
            dimensions: Some(3),
            similarity: "cosine".to_string(),
        }
    }

    #[test]
    fn test_is_vector_search_procedure() {
        assert!(is_vector_search_procedure("db.index.vector.queryNodes"));
        // Case insensitive
        assert!(is_vector_search_procedure("db.index.vector.QUERYNODES"));
        assert!(is_vector_search_procedure("DB.INDEX.VECTOR.QUERYNODES"));
        // Not vector search
        assert!(!is_vector_search_procedure("db.labels"));
        assert!(!is_vector_search_procedure("apoc.export.csv.query"));
        assert!(!is_vector_search_procedure(
            "db.index.vector.createNodeIndex"
        ));
        // queryRelationships not supported yet
        assert!(!is_vector_search_procedure(
            "db.index.vector.queryRelationships"
        ));
    }

    #[test]
    fn test_build_vector_search_sql_cosine() {
        let args = VectorSearchArgs {
            index_name: "article-embeddings".to_string(),
            top_k: 5,
            query_vector: vec![0.1, 0.2, 0.3],
        };
        let index = make_test_index();
        let sql = build_vector_search_sql(&args, &index).unwrap();
        assert_eq!(
            sql,
            "SELECT *, 1 - cosineDistance(embedding_vec, [0.1, 0.2, 0.3]) AS score \
             FROM brahmand.articles \
             ORDER BY cosineDistance(embedding_vec, [0.1, 0.2, 0.3]) ASC \
             LIMIT 5"
        );
    }

    /// #1683: the rows the schema hides are not searched. Two lookups in the
    /// vector index, and every row of the filter when both find too few.
    #[test]
    fn a_filtered_search_looks_up_ids_then_falls_back_to_every_row() {
        let mut args = VectorSearchArgs {
            index_name: "article-embeddings".to_string(),
            top_k: 5,
            query_vector: vec![0.1, 0.2, 0.3],
        };
        let mut index = make_test_index();
        index.filter = Some(SchemaFilter::new("hidden = 0").unwrap());
        assert_eq!(
            build_vector_search_sql(&args, &index).unwrap(),
            "WITH [0.1, 0.2, 0.3] AS __cg_vector, \
             (SELECT groupArray(__cg_id) FROM (SELECT __cg_node.article_id AS __cg_id \
             FROM brahmand.articles AS __cg_node WHERE ((__cg_node.hidden = 0)) \
             ORDER BY cosineDistance(embedding_vec, __cg_vector) ASC LIMIT 100 SETTINGS \
             vector_search_index_fetch_multiplier = 10, \
             max_limit_for_vector_search_queries = 1000, \
             use_query_condition_cache = 0)) AS __cg_near0, \
             (SELECT groupArray(__cg_id) FROM (SELECT __cg_node.article_id AS __cg_id \
             FROM brahmand.articles AS __cg_node WHERE ((__cg_node.hidden = 0)) \
             AND length(__cg_near0) < 5 \
             ORDER BY cosineDistance(embedding_vec, __cg_vector) ASC LIMIT 100 SETTINGS \
             vector_search_index_fetch_multiplier = 100, \
             max_limit_for_vector_search_queries = 10000, \
             use_query_condition_cache = 0)) AS __cg_near1 \
             SELECT *, 1 - cosineDistance(embedding_vec, __cg_vector) AS score \
             FROM brahmand.articles AS __cg_node WHERE ((__cg_node.hidden = 0)) \
             AND (length(if(length(__cg_near0) < 5, __cg_near1, __cg_near0)) < 5 \
             OR __cg_node.article_id IN \
             (SELECT arrayJoin(if(length(__cg_near0) < 5, __cg_near1, __cg_near0)))) \
             ORDER BY 1 - cosineDistance(embedding_vec, __cg_vector) DESC LIMIT 5"
        );

        // More rows than a lookup would find: only the lookups that could.
        args.top_k = 600;
        let sql = build_vector_search_sql(&args, &index).unwrap();
        assert!(
            sql.contains("__cg_near0") && !sql.contains("__cg_near1"),
            "{sql}"
        );
        assert!(sql.contains("LIMIT 2400 SETTINGS"), "{sql}");
        args.top_k = 6000;
        let sql = build_vector_search_sql(&args, &index).unwrap();
        assert!(!sql.contains("__cg_near"), "{sql}");

        // A composite id, whose NULL part `IN` would not find.
        args.top_k = 5;
        index.id_columns = vec!["tenant".to_string(), "id".to_string()];
        let sql = build_vector_search_sql(&args, &index).unwrap();
        assert!(
            sql.contains(
                "groupArrayIf(__cg_id, tupleElement(__cg_id, 1) IS NOT NULL \
                 AND tupleElement(__cg_id, 2) IS NOT NULL)"
            ) && sql.contains("(__cg_node.tenant, __cg_node.id) IN (SELECT"),
            "{sql}"
        );
    }

    #[test]
    fn test_build_vector_search_sql_euclidean() {
        let args = VectorSearchArgs {
            index_name: "article-euclidean".to_string(),
            top_k: 10,
            query_vector: vec![1.0, 2.0],
        };
        let mut index = make_test_index();
        index.similarity = "euclidean".to_string();
        index.dimensions = Some(2);
        let sql = build_vector_search_sql(&args, &index).unwrap();
        assert_eq!(
            sql,
            "SELECT *, 1 / (1 + L2Distance(embedding_vec, [1, 2])) AS score \
             FROM brahmand.articles \
             ORDER BY L2Distance(embedding_vec, [1, 2]) ASC \
             LIMIT 10"
        );
    }

    #[test]
    fn test_parse_vector_search_args_valid() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("my-index")),
            Expression::Literal(Literal::Integer(5)),
            Expression::List(vec![
                Expression::Literal(Literal::Float(0.1)),
                Expression::Literal(Literal::Float(0.2)),
                Expression::Literal(Literal::Float(0.3)),
            ]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let result = parse_vector_search_args(&arg_refs).unwrap();
        assert_eq!(result.index_name, "my-index");
        assert_eq!(result.top_k, 5);
        assert_eq!(result.query_vector, vec![0.1, 0.2, 0.3]);
    }

    #[test]
    fn test_parse_vector_search_args_integer_vector() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(3)),
            Expression::List(vec![
                Expression::Literal(Literal::Integer(1)),
                Expression::Literal(Literal::Integer(2)),
                Expression::Literal(Literal::Integer(3)),
            ]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let result = parse_vector_search_args(&arg_refs).unwrap();
        assert_eq!(result.query_vector, vec![1.0, 2.0, 3.0]);
    }

    #[test]
    fn test_parse_vector_search_args_negative_values() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(3)),
            Expression::List(vec![
                Expression::Literal(Literal::Integer(-1)),
                Expression::Literal(Literal::Float(0.3)),
            ]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let result = parse_vector_search_args(&arg_refs).unwrap();
        assert_eq!(result.query_vector, vec![-1.0, 0.3]);
    }

    #[test]
    fn test_parse_vector_search_args_unary_minus() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(3)),
            Expression::List(vec![Expression::OperatorApplicationExp(
                OperatorApplication {
                    operator: Operator::Subtraction,
                    operands: vec![Expression::Literal(Literal::Float(0.5))],
                },
            )]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let result = parse_vector_search_args(&arg_refs).unwrap();
        assert_eq!(result.query_vector, vec![-0.5]);
    }

    #[test]
    fn test_parse_vector_search_args_too_few_args() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("my-index")),
            Expression::Literal(Literal::Integer(5)),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let err = parse_vector_search_args(&arg_refs).unwrap_err();
        assert!(err.contains("require 3 arguments"));
    }

    #[test]
    fn test_parse_vector_search_args_zero_k() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(0)),
            Expression::List(vec![Expression::Literal(Literal::Float(0.1))]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let err = parse_vector_search_args(&arg_refs).unwrap_err();
        assert!(err.contains("must be > 0"));
    }

    #[test]
    fn test_parse_vector_search_args_empty_vector() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(5)),
            Expression::List(vec![]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let err = parse_vector_search_args(&arg_refs).unwrap_err();
        assert!(err.contains("must not be empty"));
    }

    #[test]
    fn test_format_vector_literal() {
        assert_eq!(format_vector_literal(&[0.1, 0.2, 0.3]), "[0.1, 0.2, 0.3]");
        assert_eq!(format_vector_literal(&[1.0, 2.0]), "[1, 2]");
        assert_eq!(format_vector_literal(&[-0.5, 0.0, 0.5]), "[-0.5, 0, 0.5]");
    }

    #[test]
    fn test_parse_vector_search_args_rejects_nan() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(5)),
            Expression::List(vec![Expression::Literal(Literal::Float(f64::NAN))]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let err = parse_vector_search_args(&arg_refs).unwrap_err();
        assert!(err.contains("Non-finite"));
    }

    #[test]
    fn test_parse_vector_search_args_rejects_infinity() {
        let args: Vec<Expression> = vec![
            Expression::Literal(Literal::String("idx")),
            Expression::Literal(Literal::Integer(5)),
            Expression::List(vec![Expression::Literal(Literal::Float(f64::INFINITY))]),
        ];
        let arg_refs: Vec<&Expression> = args.iter().collect();
        let err = parse_vector_search_args(&arg_refs).unwrap_err();
        assert!(err.contains("Non-finite"));
    }

    #[test]
    fn test_build_vector_search_sql_dimension_mismatch() {
        let args = VectorSearchArgs {
            index_name: "article-embeddings".to_string(),
            top_k: 5,
            query_vector: vec![0.1, 0.2], // 2 dims, index expects 3
        };
        let index = make_test_index(); // dimensions: Some(3)
        let err = build_vector_search_sql(&args, &index).unwrap_err();
        assert!(err.contains("dimension mismatch"));
        assert!(err.contains("expected 3"));
        assert!(err.contains("got 2"));
    }

    #[test]
    fn test_build_vector_search_sql_no_dimension_check_when_none() {
        let args = VectorSearchArgs {
            index_name: "article-embeddings".to_string(),
            top_k: 5,
            query_vector: vec![0.1, 0.2],
        };
        let mut index = make_test_index();
        index.dimensions = None; // No dimension constraint
        assert!(build_vector_search_sql(&args, &index).is_ok());
    }
}
