use std::{collections::HashMap, sync::Arc, time::Instant};

use axum::{
    extract::State,
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Json, Response},
};

use crate::{
    open_cypher_parser,
    query_planner::{self, types::QueryType},
    server::query_context::{
        attach_current_table_stats, set_current_schema, set_current_schema_name,
        with_query_context, QueryContext,
    },
};

use super::{
    graph_catalog,
    models::{
        ErrorDetails, SqlGenerationError, SqlGenerationMetadata, SqlGenerationRequest,
        SqlGenerationResponse,
    },
    query_cache::QueryCacheKey,
    AppState, GLOBAL_QUERY_CACHE,
};

/// Handler for POST /query/sql - Generate SQL without execution (production API)
pub async fn sql_generation_handler(
    State(app_state): State<Arc<AppState>>,
    Json(mut payload): Json<SqlGenerationRequest>,
) -> Result<Response, (StatusCode, Json<SqlGenerationError>)> {
    let principal = super::handlers::current_http_principal();
    // Audit capture before the payload moves (#1561): names only, plus
    // the raw text only when the sink includes sanitized query text.
    let audit_on = app_state.security.audit.is_some();
    let start = Instant::now();
    // RBAC (#1562, §3.3): SQL generation is read-tier. Deny before any
    // generation, audited first (§2.4); the payload CH `role` is
    // attempted-and-ignored (§3.5) — never emitted as SET ROLE or echoed.
    let rbac_on = app_state.security.rbac_on();
    let attempted_ch_role = if rbac_on { payload.role.clone() } else { None };
    if rbac_on {
        use crate::server::security::{Action, Authorization};
        if let Authorization::Deny { reason } = app_state
            .security
            .authorize(&principal, &Action::SqlGeneration)
        {
            if audit_on {
                let mut event = super::handlers::rbac_deny_event(
                    &principal,
                    crate::server::security::AuditKind::SqlGeneration,
                    Action::SqlGeneration,
                    attempted_ch_role,
                    "forbidden",
                );
                event.duration_ms = start.elapsed().as_secs_f64() * 1000.0;
                app_state.security.record_audit(&event);
            }
            return Ok((
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "forbidden", "reason": reason })),
            )
                .into_response());
        }
        payload.role = None;
    }
    // Background boot replay (#1674 follow-up): while the restore is
    // `in_progress`, a schema name that is not registered yet may simply
    // not be restored — answering the inner handler's plain schema error
    // would mislead clients into treating it as absent. Answer the same
    // 503 + `Retry-After: 5` the named-schema HTTP sites use, in this
    // endpoint's `SqlGenerationError` shape. Only the boot window pays
    // the extra resolution; off-window this is a boolean check, and a
    // name that fails the front end falls through to the inner handler's
    // own refusal, unchanged.
    if app_state.schema_restore.is_in_progress() {
        if let Ok(prepared) = crate::translate::PreparedStatement::parse(&payload.query) {
            if let Ok(graph) = prepared.targets.graph(payload.schema_name.as_deref()) {
                if graph_catalog::get_graph_schema_by_name(graph.as_str())
                    .await
                    .is_err()
                {
                    let mut resp = (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(SqlGenerationError {
                            cypher_query: payload.query.clone(),
                            error: "schema restore in progress".to_string(),
                            error_type: "SchemaError".to_string(),
                            error_details: Some(ErrorDetails {
                                position: None,
                                line: None,
                                column: None,
                                hint: Some(
                                    "Schema restore is in progress; retry shortly".to_string(),
                                ),
                            }),
                        }),
                    )
                        .into_response();
                    resp.headers_mut()
                        .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
                    return Ok(resp);
                }
            }
        }
    }
    let audit_schema = if audit_on {
        // The resolved graph (the inner handler applies the same rule).
        payload.schema_name.clone().or_else(|| {
            crate::translate::PreparedStatement::parse(&payload.query)
                .ok()
                .and_then(|prepared| prepared.targets.graph(None).ok())
                .map(|graph| graph.as_str().to_string())
        })
    } else {
        None
    };
    let audit_raw = if audit_on && app_state.security.audit_include_query() {
        payload.query.clone()
    } else {
        String::new()
    };
    let audit_param_keys = if audit_on {
        let mut keys: Vec<String> = Vec::new();
        if let Some(params) = &payload.parameters {
            keys.extend(params.keys().cloned());
        }
        if let Some(params) = &payload.view_parameters {
            keys.extend(params.keys().cloned());
        }
        crate::server::security::sorted_param_keys(keys)
    } else {
        Vec::new()
    };
    // Shares the `/query` concurrency permit: SQL generation is the
    // same parse/plan CPU work the semaphore bounds there, and this
    // route must not be the unbounded parallel path around it.
    let _permit = match app_state.query_semaphore.clone() {
        Some(sem) => match sem.try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(SqlGenerationError {
                        cypher_query: payload.query.clone(),
                        error: "Server is at maximum query capacity. Please retry later."
                            .to_string(),
                        error_type: "CapacityError".to_string(),
                        error_details: None,
                    }),
                ));
            }
        },
        None => None,
    };
    // Like `/query`: the whole request runs in its own task-local query
    // context (schema, dialect, table stats, per-query alias counters).
    // Without it, translation fell back to process-global state, and
    // concurrent requests rewound each other's generated aliases.
    let result = with_query_context(
        QueryContext::new(None),
        sql_generation_handler_inner(payload),
    )
    .await;
    if audit_on {
        use crate::server::security::{Action, AuditEvent, AuditKind, PrincipalSource};
        let mut event = AuditEvent::new(
            AuditKind::SqlGeneration,
            "anonymous",
            PrincipalSource::HttpGateway,
        );
        event.action = Some(Action::SqlGeneration);
        event.schema = audit_schema;
        if let Ok(response) = &result {
            event.query_type = Some(response.0.metadata.query_type.clone());
        }
        event.with_query_text(&audit_raw, app_state.security.audit_include_query());
        event.param_keys = audit_param_keys;
        event.stamp_rbac(&principal, rbac_on, attempted_ch_role);
        if let Err((status, _)) = &result {
            event.failed(
                crate::server::metrics::ErrorClass::from_status(status.as_u16())
                    .as_str()
                    .to_string(),
            );
        }
        event.duration_ms = start.elapsed().as_secs_f64() * 1000.0;
        app_state.security.record_audit(&event);
    }
    result.map(|json| json.into_response())
}

async fn sql_generation_handler_inner(
    payload: SqlGenerationRequest,
) -> Result<Json<SqlGenerationResponse>, (StatusCode, Json<SqlGenerationError>)> {
    let start_time = Instant::now();

    // Validate target database - only ClickHouse is currently supported
    if !payload.target_database.is_supported() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(SqlGenerationError {
                cypher_query: payload.query.clone(),
                error: format!(
                    "Unsupported target database: '{}'. Currently only 'clickhouse' is supported.",
                    payload.target_database.as_str()
                ),
                error_type: "UnsupportedDialectError".to_string(),
                error_details: Some(ErrorDetails {
                    position: None,
                    line: None,
                    column: None,
                    hint: Some(
                        "Supported dialects: clickhouse. Future: postgresql, duckdb, mysql, sqlite"
                            .to_string(),
                    ),
                }),
            }),
        ));
    }

    // The statement front end, as `/query` reads it (`translate::prepared`):
    // the prelude (`CYPHER ..`) is read and dropped, comments are stripped,
    // and the schema is the first arm's USE, else `schema_name`, else the
    // default (a later arm's USE naming another graph is refused).
    let refused = |e: crate::translate::PrepareError| {
        (
            StatusCode::BAD_REQUEST,
            Json(SqlGenerationError {
                cypher_query: payload.query.clone(),
                error: e.to_string(),
                error_type: "QueryError".to_string(),
                error_details: None,
            }),
        )
    };
    let prepared = crate::translate::PreparedStatement::parse(&payload.query).map_err(refused)?;
    // As on `/query`: this endpoint returns the SQL a query runs, which
    // EXPLAIN / PROFILE do not ask for.
    if prepared.prelude.mode != crate::translate::prepared::ExecutionMode::Run {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(SqlGenerationError {
                cypher_query: payload.query.clone(),
                error: "Not supported: EXPLAIN / PROFILE (this endpoint returns the SQL a query \
                        runs)"
                    .to_string(),
                error_type: "NotSupported".to_string(),
                error_details: None,
            }),
        ));
    }
    let schema_name = prepared
        .targets
        .graph(payload.schema_name.as_deref())
        .map_err(refused)?;
    let schema_name = schema_name.as_str();

    // Check query cache first
    // Scoped to this endpoint, and to the view parameters the SQL is planned
    // with (they change parameterized-view SQL).
    let vp_strings = view_parameter_strings(&payload);
    let cache_key =
        QueryCacheKey::with_view_scope(prepared.text(), schema_name, None, vp_strings.as_ref())
            .for_route("query_sql");

    let mut cache_status = "MISS";
    let cached_sql = if let Some(cache) = GLOBAL_QUERY_CACHE.get() {
        if let Some(sql) = cache.get(&cache_key) {
            cache_status = "HIT";
            Some(sql)
        } else {
            None
        }
    } else {
        None
    };

    // If we have cached SQL, return it immediately
    if let Some(ch_query) = cached_sql {
        let mut sql_statements = Vec::new();

        // Add SET ROLE if specified
        if let Some(role) = &payload.role {
            sql_statements.push(format!("SET ROLE {}", role));
        }

        // Add the cached query.
        // #1314: SQL returned for external execution carries the semantic
        // session settings (join_use_nulls) in the statement itself.
        sql_statements.push(crate::sql_generator::portable_sql(
            &ch_query,
            crate::server::query_context::get_current_dialect(),
        ));

        let elapsed = start_time.elapsed();

        return Ok(Json(SqlGenerationResponse {
            cypher_query: payload.query.clone(),
            target_database: payload.target_database.as_str().to_string(),
            sql: sql_statements,
            parameters: payload.parameters.clone(),
            view_parameters: payload.view_parameters.clone(),
            role: payload.role.clone(),
            metadata: SqlGenerationMetadata {
                query_type: "unknown".to_string(),
                cache_status: cache_status.to_string(),
                parse_time_ms: 0.0,
                planning_time_ms: 0.0,
                sql_generation_time_ms: 0.0,
                total_time_ms: elapsed.as_secs_f64() * 1000.0,
            },
            logical_plan: None,
            dialect_notes: None,
        }));
    }

    // Get graph schema
    let graph_schema = match graph_catalog::get_graph_schema_by_name(schema_name).await {
        Ok(schema) => schema,
        Err(e) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(SqlGenerationError {
                    cypher_query: payload.query.clone(),
                    error: format!("Schema error: {}", e),
                    error_type: "SchemaError".to_string(),
                    error_details: Some(ErrorDetails {
                        position: None,
                        line: None,
                        column: None,
                        hint: Some("Available schemas can be listed via GET /schemas".to_string()),
                    }),
                }),
            ));
        }
    };
    // Same per-query setup as `/query`: downstream code reads the schema from
    // the context, and stats-informed planning needs the snapshot before
    // planning.
    set_current_schema_name(Some(schema_name.to_string()));
    set_current_schema(Arc::new(graph_schema.clone()));
    attach_current_table_stats(&graph_schema).await;

    // Without the prelude and comments (#516 made parse_cypher_statement
    // all-consuming: a trailing `//`/`/* */` comment must not be mistaken
    // for garbage input).
    let clean_query = prepared.text().trim();

    // Phase 1: Parse query (support UNION ALL)
    let parse_start = Instant::now();
    let parse_error = |e: String| {
        (
            StatusCode::BAD_REQUEST,
            Json(SqlGenerationError {
                cypher_query: payload.query.clone(),
                error: e,
                error_type: "ParseError".to_string(),
                error_details: Some(ErrorDetails {
                    position: None,
                    line: None,
                    column: None,
                    hint: Some(
                        "Check Cypher syntax. See docs/wiki/Cypher-Language-Reference.md"
                            .to_string(),
                    ),
                }),
            }),
        )
    };
    // `None` with the legacy parse error: text only the clause-list parser
    // reads (P-4c S10b), a read query the bound plan translates from the
    // text or the error is reported.
    let (cypher_statement, legacy_parse_error) =
        match open_cypher_parser::parse_cypher_statement(clean_query) {
            Ok((_, stmt)) => (Some(stmt), None),
            Err(e) if crate::translate::clause_list_parses(clean_query) => {
                (None, Some(format!("{}", e)))
            }
            Err(e) => return Err(parse_error(format!("{}", e))),
        };
    let parse_time = parse_start.elapsed().as_secs_f64() * 1000.0;

    // Extract the first query for query_type detection
    // For UNION queries, all branches should have the same type
    let first_query = match &cypher_statement {
        None => None,
        Some(open_cypher_parser::ast::CypherStatement::Query { query, .. }) => Some(query),
        Some(open_cypher_parser::ast::CypherStatement::ProcedureCall(_)) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(SqlGenerationError {
                    cypher_query: payload.query.clone(),
                    error: "Procedure calls not supported in SQL generation endpoint".to_string(),
                    error_type: "UnsupportedQuery".to_string(),
                    error_details: None,
                }),
            ));
        }
        Some(open_cypher_parser::ast::CypherStatement::CopyTo(_)) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(SqlGenerationError {
                    cypher_query: payload.query.clone(),
                    error: "COPY TO statements not supported in SQL generation endpoint"
                        .to_string(),
                    error_type: "UnsupportedQuery".to_string(),
                    error_details: None,
                }),
            ));
        }
    };

    let query_type = first_query.map_or(QueryType::Read, |q| query_planner::get_query_type(q));
    let query_type_str = match query_type {
        QueryType::Read => "read",
        QueryType::Ddl => "ddl",
        QueryType::Update => "update",
        QueryType::Delete => "delete",
        QueryType::Call => "call",
        QueryType::Procedure => "procedure",
    }
    .to_string();

    let is_read = query_type == QueryType::Read;
    let is_call = query_type == QueryType::Call;

    // `session_ids`: the SQL holds the server's reading of `id()` numbers,
    // which holds only now (`ReadTranslation::session_ids`): not cached.
    let (ch_query, logical_plan_str, planning_time, sql_gen_time, session_ids): (
        String,
        Option<String>,
        f64,
        f64,
        bool,
    ) = if is_call {
        // Handle CALL queries (like PageRank)
        // Note: CALL with UNION doesn't make sense, so we use the first query
        let planning_start = Instant::now();
        let Some(first_query) = first_query else {
            return Err(parse_error(
                "CALL queries need the legacy parser".to_string(),
            ));
        };
        let pagerank =
            match query_planner::evaluate_call_query((**first_query).clone(), &graph_schema) {
                Ok(plan) => plan,
                Err(e) => {
                    let _planning_time = planning_start.elapsed().as_secs_f64() * 1000.0;
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(SqlGenerationError {
                            cypher_query: payload.query.clone(),
                            error: format!("{}", e),
                            error_type: "PlanningError".to_string(),
                            error_details: None,
                        }),
                    ));
                }
            };
        let planning_time = planning_start.elapsed().as_secs_f64() * 1000.0;

        let sql_gen_start = Instant::now();
        let ch_sql = {
            use crate::clickhouse_query_generator::pagerank::{PageRankConfig, PageRankGenerator};

            let config = PageRankConfig {
                iterations: pagerank.iterations,
                damping_factor: pagerank.damping_factor,
                convergence_threshold: None,
            };

            let generator = PageRankGenerator::new(
                &graph_schema,
                config,
                pagerank.graph_name.clone(),
                pagerank.node_labels.clone(),
                pagerank.relationship_types.clone(),
            );
            match generator.generate_pagerank_sql() {
                Ok(sql) => sql,
                Err(e) => {
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(SqlGenerationError {
                            cypher_query: payload.query.clone(),
                            error: format!("{}", e),
                            error_type: "SqlGenerationError".to_string(),
                            error_details: None,
                        }),
                    ));
                }
            }
        };
        let sql_gen_time = sql_gen_start.elapsed().as_secs_f64() * 1000.0;

        let plan_str = if payload.include_plan.unwrap_or(false) {
            Some(format!("{:#?}", pagerank))
        } else {
            None
        };

        (ch_sql, plan_str, planning_time, sql_gen_time, false)
    } else if is_read {
        // Phase 2: Plan query

        // The same conversion the cache key used.
        let view_parameter_values = vp_strings.clone();

        // The same translate seam as `/query`, so this endpoint returns the
        // SQL `/query` would run (`id()` values read through this mapper).
        use crate::server::bolt_protocol::id_mapper::IdMapper;
        let mut id_mapper = IdMapper::new();
        id_mapper.set_scope_with_views(
            Some(schema_name.to_string()),
            None,
            view_parameter_values.as_ref(),
        );
        let read_options = crate::translate::ReadOptions {
            view_parameter_values,
            cypher: clean_query.to_string(),
            id_mapper: Some(id_mapper.clone()),
            ..Default::default()
        };
        let translated = match cypher_statement {
            Some(statement) => {
                crate::translate::translate_read(statement, &graph_schema, read_options)
            }
            None => match crate::translate::translate_text_read(
                clean_query,
                &graph_schema,
                read_options,
            ) {
                Ok(Some(t)) => Ok(t),
                Ok(None) => return Err(parse_error(legacy_parse_error.unwrap_or_default())),
                Err(e) => Err(e),
            },
        };
        let translation = match translated {
            Ok(t) => t,
            Err(e) => {
                // A query Neo4j also rejects is the client's error (400), as
                // on `/query`.
                let (status, error_type) = match e {
                    crate::translate::TranslateError::Invalid(_) => {
                        (StatusCode::BAD_REQUEST, "QueryError")
                    }
                    crate::translate::TranslateError::Unsupported(_) => {
                        (StatusCode::BAD_REQUEST, "NotSupported")
                    }
                    crate::translate::TranslateError::Internal(_) => {
                        (StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                    }
                };
                return Err((
                    status,
                    Json(SqlGenerationError {
                        cypher_query: payload.query.clone(),
                        error: format!("{}", e),
                        error_type: error_type.to_string(),
                        error_details: None,
                    }),
                ));
            }
        };
        let planning_time = translation.timings.planning.as_secs_f64() * 1000.0;
        let sql_gen_time = (translation.timings.render + translation.timings.sql_generation)
            .as_secs_f64()
            * 1000.0;
        // The result's shape: each RETURN item's kind and columns.
        let plan_str = if payload.include_plan.unwrap_or(false) {
            Some(format!("{:#?}", translation.shape))
        } else {
            None
        };
        let session_ids = translation.session_ids;
        let ch_query = translation.sql;

        (ch_query, plan_str, planning_time, sql_gen_time, session_ids)
    } else {
        // DDL/Update/Delete operations not supported
        return Err((
            StatusCode::BAD_REQUEST,
            Json(SqlGenerationError {
                cypher_query: payload.query.clone(),
                error: "ClickGraph is read-only. Write operations (CREATE, SET, DELETE, MERGE) are not supported.".to_string(),
                error_type: "ReadOnlyError".to_string(),
                error_details: Some(ErrorDetails {
                    position: None,
                    line: None,
                    column: None,
                    hint: Some("Use ClickHouse INSERT/UPDATE for data modifications".to_string()),
                }),
            }),
        ));
    };

    // Store in cache. The statement's classification rides with the template
    // so a later hit is recorded under this type (see `record_cache_hit`).
    if let (Some(cache), false) = (GLOBAL_QUERY_CACHE.get(), session_ids) {
        cache.insert_typed(cache_key, ch_query.clone(), query_type_str.clone());
    }

    // Build SQL statements array
    let mut sql_statements = Vec::new();

    // Add SET ROLE if specified
    if let Some(role) = &payload.role {
        sql_statements.push(format!("SET ROLE {}", role));
    }

    // Add the main query
    // #1314: SQL returned for external execution carries the semantic
    // session settings (join_use_nulls) in the statement itself.
    sql_statements.push(crate::sql_generator::portable_sql(
        &ch_query,
        crate::server::query_context::get_current_dialect(),
    ));

    let total_time = start_time.elapsed().as_secs_f64() * 1000.0;

    Ok(Json(SqlGenerationResponse {
        cypher_query: payload.query.clone(),
        target_database: payload.target_database.as_str().to_string(),
        sql: sql_statements,
        parameters: payload.parameters.clone(),
        view_parameters: payload.view_parameters.clone(),
        role: payload.role.clone(),
        metadata: SqlGenerationMetadata {
            query_type: query_type_str,
            cache_status: cache_status.to_string(),
            parse_time_ms: parse_time,
            planning_time_ms: planning_time,
            sql_generation_time_ms: sql_gen_time,
            total_time_ms: total_time,
        },
        logical_plan: logical_plan_str,
        dialect_notes: None, // Future: Add ClickHouse-specific optimization hints
    }))
}

/// The request's view parameters as strings: used for BOTH the cache key and
/// planning, so the two can never disagree.
fn view_parameter_strings(payload: &SqlGenerationRequest) -> Option<HashMap<String, String>> {
    payload.view_parameters.as_ref().map(|params| {
        params
            .iter()
            .map(|(k, v)| {
                let string_value = match v {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Number(n) => n.to_string(),
                    serde_json::Value::Bool(b) => b.to_string(),
                    _ => v.to_string(),
                };
                (k.clone(), string_value)
            })
            .collect()
    })
}
