//! Segmented execution of queries with a host segment (#1585 slice 2):
//! `gds.graph.project.cypher` / `gds.graph.drop` /
//! `gds.shortestPath.dijkstra.stream` generate no SQL. The bound plan is
//! split at the segment ops into SQL stages (lowered and run through the
//! active [`QueryExecutor`]) and host stages (evaluated here over the
//! rows the previous stage exported). A stage after a host segment reads
//! its input rows from the `__cg_in` CTE spliced into its SQL
//! (`BoundOp::Input`), typed as the segments declared their outputs.
//!
//! Projections are statement-scoped: registered here, fetched once per
//! statement through the executor, gone when it ends. A graph name no
//! statement projected is a loud error, never catalog state.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::{json, Value};

use crate::bound_plan::lower::parse_var;
use crate::bound_plan::lower::{lower_statement, ResultColumn, ResultKind};
use crate::bound_plan::types::{
    Binding, BindingKind, BindingSource, BoundOp, BoundStatement, ProjItem, Projection,
    ProjectionKind, SegType, VarId,
};
use crate::graph_catalog::graph_schema::GraphSchema;
use crate::query_planner::logical_expr::{Literal, LogicalExpr, TableAlias};
use crate::sql_generator::SqlDialect;

use super::{ExecutorError, QueryExecutor};

/// What a segmented execution returns: the final stage's shape and its
/// rows as executor JSON objects keyed by the shape's columns — the same
/// pair a translated SQL execution hands the result transformers.
#[derive(Debug)]
pub struct SegmentedResult {
    pub shape: Vec<ResultColumn>,
    pub rows: Vec<Value>,
}

/// Whether `stmt`'s plan holds a host segment op anywhere (a `CALL { }`
/// body's included).
pub fn contains_host_segment(stmt: &BoundStatement) -> bool {
    fn walk(op: &BoundOp) -> bool {
        match op {
            BoundOp::ProjectGraph { .. } | BoundOp::DropGraph { .. } | BoundOp::Dijkstra { .. } => {
                true
            }
            BoundOp::Unit | BoundOp::Input { .. } => false,
            BoundOp::Match { input, .. }
            | BoundOp::Unwind { input, .. }
            | BoundOp::Project { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. } => walk(input),
            BoundOp::Call { input, plan, .. } => walk(input) || walk(plan),
            BoundOp::Union { arms, .. } => arms.iter().any(walk),
        }
    }
    walk(&stmt.plan)
}

/// A fetched projection: its node ids and directed adjacency (parallel
/// edges folded to their smallest weight).
struct Graph {
    /// Canonical id key -> the id value(s) as fetched.
    ids: HashMap<String, Value>,
    /// Canonical source key -> (target key, weight), sorted by target.
    adj: HashMap<String, Vec<(String, f64)>>,
}

type Row = HashMap<VarId, Value>;

struct Ctx<'a> {
    schema: &'a GraphSchema,
    executor: &'a dyn QueryExecutor,
    params: &'a HashMap<String, Value>,
    options: &'a crate::bound_plan::lower::LowerOptions,
    bindings: &'a [Binding],
    graphs: HashMap<String, Arc<Graph>>,
    /// Declared segment types by variable, shared across nested
    /// executions (a `CALL { }` body's outputs keep their types out).
    declared: HashMap<VarId, SegType>,
}

struct ChainResult {
    rows: Vec<Row>,
    shape: Vec<ResultColumn>,
    /// The executor's JSON rows when the final stage was SQL (the common
    /// case): handed through untouched.
    json_rows: Option<Vec<Value>>,
}

/// The bound plan of `cypher` when it holds a host segment, else `None`
/// (a text the binder refuses falls through to the read path's own error).
pub fn plan_if_segmented(cypher: &str, schema: &GraphSchema) -> Option<BoundStatement> {
    let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(cypher).ok()?;
    let bound = crate::bound_plan::bind_statement(&stmt, schema).ok()?;
    contains_host_segment(&bound).then_some(bound)
}

/// Lowering options for segmented execution, mirroring the read seam's
/// (`translate::bound_plan_or_reason`): view parameters, compat modes,
/// the session id mapper.
pub fn segment_options(
    id_mapper: Option<crate::server::bolt_protocol::id_mapper::IdMapper>,
    view_parameter_values: Option<HashMap<String, String>>,
    tenant_id: Option<&str>,
) -> crate::bound_plan::lower::LowerOptions {
    use crate::bound_plan::lower::LowerOptions;
    use crate::server::query_context;
    let merged = match (tenant_id, view_parameter_values) {
        (Some(t), Some(mut v)) => {
            v.entry("tenant_id".to_string())
                .or_insert_with(|| t.to_string());
            Some(v)
        }
        (Some(t), None) => Some(HashMap::from([("tenant_id".to_string(), t.to_string())])),
        (None, v) => v,
    };
    LowerOptions {
        view_parameter_values: merged,
        neo4j_compat: query_context::server_neo4j_compat(),
        check_node_properties: query_context::check_node_properties(),
        wide_numbers_as_text: query_context::wide_numbers_as_text(),
        id_lookup: id_mapper.map(|mapper| {
            let schema = query_context::get_current_schema().unwrap_or_else(|| {
                // No schema in context: ids resolve against none and
                // read as themselves (the read seam always has one).
                std::sync::Arc::new(crate::graph_catalog::graph_schema::GraphSchema::build(
                    1,
                    "segmented".to_string(),
                    HashMap::new(),
                    HashMap::new(),
                ))
            });
            let elements = mapper.clone();
            crate::bound_plan::lower::IdLookup {
                node: std::sync::Arc::new(move |id| {
                    crate::server::bolt_protocol::id_mapper::resolve_node_id(
                        &mapper,
                        Some(&schema),
                        id,
                    )
                }),
                element: std::sync::Arc::new(move |id| elements.get_element_id(id)),
            }
        }),
        dialect: query_context::get_current_dialect(),
        ..LowerOptions::default()
    }
}

/// Parse, bind and execute `cypher` when it holds a host segment;
/// `None` when it does not (the read path then owns the query).
pub async fn run_if_segmented(
    cypher: &str,
    schema: &GraphSchema,
    executor: &dyn QueryExecutor,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
) -> Option<Result<SegmentedResult, String>> {
    let bound = plan_if_segmented(cypher, schema)?;
    Some(execute_statement(&bound, schema, executor, params, options).await)
}

/// Execute a bound statement that may hold host segments, stage by stage.
/// `params` supplies `$parameter` values for segment expressions and SQL
/// placeholder substitution in each stage.
pub async fn execute_statement(
    stmt: &BoundStatement,
    schema: &GraphSchema,
    executor: &dyn QueryExecutor,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
) -> Result<SegmentedResult, String> {
    let mut ctx = Ctx {
        schema,
        executor,
        params,
        options,
        bindings: &stmt.bindings,
        graphs: HashMap::new(),
        declared: HashMap::new(),
    };
    let result = ctx.execute(stmt).await?;
    let rows = match result.json_rows {
        Some(rows) => rows,
        None => {
            // Rows keyed by the statement's columns, in column order.
            let mut out = Vec::new();
            for row in &result.rows {
                let mut obj = serde_json::Map::new();
                for (name, var) in &stmt.columns {
                    obj.insert(name.clone(), row.get(var).cloned().unwrap_or(Value::Null));
                }
                out.push(Value::Object(obj));
            }
            out
        }
    };
    Ok(SegmentedResult {
        shape: result.shape,
        rows,
    })
}

impl Ctx<'_> {
    fn execute<'a>(
        &'a mut self,
        stmt: &'a BoundStatement,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<ChainResult, String>> + Send + 'a>>
    {
        Box::pin(self.execute_inner(stmt))
    }

    async fn execute_inner(&mut self, stmt: &BoundStatement) -> Result<ChainResult, String> {
        let mut declared = std::mem::take(&mut self.declared);
        let result = self.execute_body(stmt, &mut declared).await;
        self.declared.extend(declared);
        result
    }

    async fn execute_body(
        &mut self,
        stmt: &BoundStatement,
        declared: &mut HashMap<VarId, SegType>,
    ) -> Result<ChainResult, String> {
        if let BoundOp::Union {
            arms,
            arm_columns,
            all,
        } = &stmt.plan
        {
            return self.execute_union(stmt, arms, arm_columns, *all).await;
        }
        // Flatten the linear chain from the Unit out.
        let mut chain: Vec<&BoundOp> = Vec::new();
        let mut cur = &stmt.plan;
        loop {
            match cur {
                BoundOp::Unit | BoundOp::Input { .. } => break,
                BoundOp::Match { input, .. }
                | BoundOp::Unwind { input, .. }
                | BoundOp::Project { input, .. }
                | BoundOp::Sort { input, .. }
                | BoundOp::Filter { input, .. }
                | BoundOp::Skip { input, .. }
                | BoundOp::Limit { input, .. }
                | BoundOp::Call { input, .. }
                | BoundOp::ProjectGraph { input, .. }
                | BoundOp::DropGraph { input, .. }
                | BoundOp::Dijkstra { input, .. } => {
                    chain.push(cur);
                    cur = input;
                }
                BoundOp::Union { .. } => {
                    chain.push(cur);
                    break;
                }
            }
        }
        chain.reverse();
        let defs = definitions(stmt);

        let mut rows: Vec<Row> = vec![HashMap::new()]; // the Unit's one empty row
        let mut scope: Vec<(String, VarId)> = Vec::new();
        let mut shape: Vec<ResultColumn> = Vec::new();
        let mut json_rows: Option<Vec<Value>> = None;
        let mut i = 0;
        while i < chain.len() {
            let op = chain[i];
            match op {
                BoundOp::ProjectGraph { .. }
                | BoundOp::DropGraph { .. }
                | BoundOp::Dijkstra { .. } => {
                    json_rows = None;
                    rows = self.host_op(op, rows, declared).await?;
                    // Outputs' declared types for the next stage's Input.
                    match op {
                        BoundOp::ProjectGraph { graph, .. } | BoundOp::DropGraph { graph, .. } => {
                            declared.insert(*graph, SegType::Str);
                        }
                        BoundOp::Dijkstra { outputs, .. } => {
                            for (_, var, ty) in outputs {
                                declared.insert(*var, ty.clone());
                            }
                        }
                        _ => {}
                    }
                    apply_scope(&mut scope, op, stmt);
                    i += 1;
                }
                BoundOp::Call { plan, outputs, .. } => {
                    json_rows = None;
                    let body = BoundStatement {
                        plan: (**plan).clone(),
                        bindings: stmt.bindings.clone(),
                        columns: outputs.clone(),
                        subqueries: stmt.subqueries.clone(),
                    };
                    let body_result = self.execute(&body).await?;
                    // Segment types the body declared ride out with it.
                    declared.extend(std::mem::take(&mut self.declared));
                    let mut joined = Vec::new();
                    for row in &rows {
                        for brow in &body_result.rows {
                            let mut merged = row.clone();
                            for (_, var) in outputs {
                                if let Some(v) = brow.get(var) {
                                    merged.insert(*var, v.clone());
                                }
                            }
                            joined.push(merged);
                        }
                    }
                    rows = joined;
                    apply_scope(&mut scope, op, stmt);
                    i += 1;
                }
                BoundOp::Union { arms, .. } => {
                    // A mid-plan UNION over the current rows: only its
                    // SQL lowering can run it as one stage when no arm
                    // holds a host segment.
                    if arms.iter().any(|a| {
                        contains_host_segment(&BoundStatement {
                            plan: a.clone(),
                            bindings: stmt.bindings.clone(),
                            columns: Vec::new(),
                            subqueries: stmt.subqueries.clone(),
                        })
                    }) {
                        return Err(
                            "a host segment inside a correlated CALL { } UNION arm is not \
                             supported by the segmented executor"
                                .to_string(),
                        );
                    }
                    let stage: Vec<&BoundOp> = chain[i..].to_vec();
                    let (out_rows, out_shape, out_json) = self
                        .sql_stage(stmt, &stage, &rows, &scope, declared)
                        .await?;
                    rows = out_rows;
                    shape = out_shape;
                    json_rows = out_json;
                    i = chain.len();
                }
                _ => {
                    // A run of SQL ops: through the op before the next
                    // host op, `CALL`, mid-plan UNION or the end.
                    let start = i;
                    while i < chain.len() {
                        match chain[i] {
                            BoundOp::ProjectGraph { .. }
                            | BoundOp::DropGraph { .. }
                            | BoundOp::Dijkstra { .. }
                            | BoundOp::Call { .. }
                            | BoundOp::Union { .. } => break,
                            _ => i += 1,
                        }
                    }
                    let stage = &chain[start..i];
                    let last = i == chain.len();
                    let (out_rows, out_shape, out_json) =
                        self.sql_stage(stmt, stage, &rows, &scope, declared).await?;
                    rows = out_rows;
                    shape = out_shape;
                    if last {
                        json_rows = out_json;
                    }
                    // The stage's scope is what crosses to the next stage.
                    for op in stage {
                        apply_scope(&mut scope, op, stmt);
                        propagate_declared(op, declared, stmt, self.schema, &defs, self.params);
                    }
                    if last {
                        // The statement's RETURN closed the chain; its
                        // scope is the result's, for callers above.
                        scope = stmt.columns.iter().map(|(n, v)| (n.clone(), *v)).collect();
                    }
                }
            }
        }
        Ok(ChainResult {
            rows,
            shape,
            json_rows,
        })
    }

    /// A UNION statement: each arm executes (segmented if it must), its
    /// rows keyed by the statement's columns.
    async fn execute_union(
        &mut self,
        stmt: &BoundStatement,
        arms: &[BoundOp],
        arm_columns: &[Vec<VarId>],
        all: bool,
    ) -> Result<ChainResult, String> {
        let names: Vec<String> = stmt.columns.iter().map(|(n, _)| n.clone()).collect();
        let mut rows: Vec<Row> = Vec::new();
        let mut shape: Vec<ResultColumn> = Vec::new();
        let mut json_rows: Vec<Value> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut seen_json: HashSet<String> = HashSet::new();
        for (arm, cols) in arms.iter().zip(arm_columns) {
            let arm_stmt = BoundStatement {
                plan: arm.clone(),
                bindings: stmt.bindings.clone(),
                columns: names
                    .iter()
                    .cloned()
                    .zip(cols.iter())
                    .map(|(n, v)| (n, *v))
                    .collect(),
                subqueries: stmt.subqueries.clone(),
            };
            let result = self.execute(&arm_stmt).await?;
            if shape.is_empty() {
                shape = result.shape.clone();
            }
            for row in &result.rows {
                let mut mapped = HashMap::new();
                for (j, (_, col_var)) in stmt.columns.iter().enumerate() {
                    if let Some(v) = row.get(&cols[j]) {
                        mapped.insert(*col_var, v.clone());
                    }
                }
                if !all {
                    let key: Vec<String> = stmt
                        .columns
                        .iter()
                        .map(|(_, v)| {
                            mapped
                                .get(v)
                                .map(|x| x.to_string())
                                .unwrap_or_else(|| "null".to_string())
                        })
                        .collect();
                    if !seen.insert(key.join(",")) {
                        continue;
                    }
                }
                rows.push(mapped);
            }
            if let Some(json) = &result.json_rows {
                let mut fresh = Vec::new();
                for jrow in json {
                    if !all && !seen_json.insert(jrow.to_string()) {
                        continue;
                    }
                    fresh.push(jrow.clone());
                }
                json_rows.extend(fresh);
            }
        }
        Ok(ChainResult {
            rows,
            shape,
            json_rows: Some(json_rows),
        })
    }

    /// One SQL stage: `ops` over the input rows (`Input` leaf when a
    /// segment ran before, the Unit at the start), exported through a
    /// synthetic bare projection unless `final` (the statement's own
    /// RETURN closes it: no union-arm stage is final here). Returns the
    /// mapped rows, the stage shape and, when final, the executor JSON.
    async fn sql_stage(
        &mut self,
        stmt: &BoundStatement,
        ops: &[&BoundOp],
        input_rows: &[Row],
        scope: &[(String, VarId)],
        declared: &HashMap<VarId, SegType>,
    ) -> Result<(Vec<Row>, Vec<ResultColumn>, Option<Vec<Value>>), String> {
        let (base, input_vars): (BoundOp, Vec<(VarId, SegType)>) = if scope.is_empty() {
            (BoundOp::Unit, Vec::new())
        } else {
            // Every carried variable crosses at a type the plan proves
            // (declared segment output, or inferred from its defining
            // expression); an unprovable one refuses loudly here, never
            // by a guessed cast in the splice below.
            let defs = definitions(stmt);
            let mut vars: Vec<(VarId, SegType)> = Vec::new();
            for (name, v) in scope {
                let ty = match stmt.bindings[v.0 as usize].kind {
                    // A node's identity type is proved from its carried
                    // values (the splice types its parts the same way);
                    // a composite identity reads as text.
                    BindingKind::Node { .. } => node_id_seg_type(input_rows, *v),
                    BindingKind::Rel { .. } | BindingKind::Path => {
                        return Err(format!(
                            "variable `{name}` cannot be carried across a host segment \
                             (a relationship or path does not cross; project its \
                             properties as values first)"
                        ));
                    }
                    BindingKind::Value => match declared.get(v) {
                        Some(ty) => ty.clone(),
                        None => {
                            infer_carried_type(*v, stmt, self.schema, declared, &defs, self.params)
                                .map_err(|why| {
                                    format!(
                                "variable `{name}` cannot be carried across a host segment: {why}"
                            )
                                })?
                        }
                    },
                };
                vars.push((*v, ty));
            }
            (BoundOp::Input { vars: vars.clone() }, vars)
        };
        let has_input = matches!(base, BoundOp::Input { .. });
        let mut plan = base;
        for op in ops {
            plan = graft(plan, (*op).clone());
        }
        // The stage's exported scope: the scope after its ops.
        let mut out_scope: Vec<(String, VarId)> = scope.to_vec();
        for op in ops {
            apply_scope(&mut out_scope, op, stmt);
        }
        let is_final = matches!(plan, BoundOp::Project { .. })
            && matches!(ops.last(), Some(BoundOp::Project { projection, .. }) if matches!(projection.kind, ProjectionKind::Return));
        let (stage_stmt, map_vars): (BoundStatement, Vec<VarId>) = if is_final {
            (
                BoundStatement {
                    plan: plan.clone(),
                    bindings: stmt.bindings.clone(),
                    columns: stmt.columns.clone(),
                    subqueries: stmt.subqueries.clone(),
                },
                stmt.columns.iter().map(|(_, v)| *v).collect(),
            )
        } else {
            // Append a bare export projection over the stage's scope.
            let mut bindings = stmt.bindings.clone();
            let mut items = Vec::new();
            let mut export_vars: Vec<(String, VarId, VarId)> = Vec::new();
            for (name, var) in &out_scope {
                let src = &stmt.bindings[var.0 as usize];
                let new_var = VarId(bindings.len() as u32);
                bindings.push(Binding {
                    id: new_var,
                    name: Some(name.clone()),
                    kind: src.kind.clone(),
                    nullable: src.nullable,
                    source: BindingSource::Projection {
                        clause: 0,
                        of: Some(*var),
                    },
                });
                // A node variable exports only its identity: its other
                // properties do not cross a host segment (a whole-node
                // export would demand them all).
                let expr = match src.kind {
                    BindingKind::Node { .. } => LogicalExpr::ScalarFnCall(
                        crate::query_planner::logical_expr::ScalarFnCall {
                            name: "id".to_string(),
                            args: vec![LogicalExpr::TableAlias(TableAlias(var.name()))],
                        },
                    ),
                    _ => LogicalExpr::TableAlias(TableAlias(var.name())),
                };
                items.push(ProjItem {
                    var: new_var,
                    name: var.name(),
                    expr,
                    aggregate: false,
                    carried: false,
                });
                export_vars.push((name.clone(), *var, new_var));
            }
            let plan = BoundOp::Project {
                input: Box::new(plan),
                projection: Projection {
                    kind: ProjectionKind::Return,
                    distinct: false,
                    items,
                    order_by: Vec::new(),
                    skip: None,
                    limit: None,
                    filter: None,
                },
            };
            (
                BoundStatement {
                    plan,
                    bindings,
                    columns: export_vars
                        .iter()
                        .map(|(n, _, v)| (n.clone(), *v))
                        .collect(),
                    subqueries: stmt.subqueries.clone(),
                },
                export_vars.iter().map(|(_, src, _)| *src).collect(),
            )
        };
        let lowered = lower_statement(&stage_stmt, self.schema, self.options)
            .map_err(|e| format!("{e} [stage plan: {:?}]", stage_stmt.plan))?;
        let mut sql = crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(
            lowered.plan.clone(),
        );
        if has_input {
            let names: HashMap<VarId, String> =
                scope.iter().map(|(n, v)| (*v, n.clone())).collect();
            let cte = input_cte(&input_vars, input_rows, &names)?;
            sql = splice_input(&sql, &cte);
        }
        let sql = substitute(&sql, self.params)?;
        let json_rows = self
            .executor
            .execute_json(&sql, None)
            .await
            .map_err(|e: ExecutorError| e.to_string())?;
        let shape = lowered.shape.clone();
        // Map JSON rows to VarId rows over the exported scope: the
        // shape's columns are in the exported items' order.
        let rows = json_rows_to_rows(&json_rows, &shape, &map_vars, stmt, self.schema);
        Ok((rows, shape, Some(json_rows)))
    }

    /// One host stage over the row stream.
    async fn host_op(
        &mut self,
        op: &BoundOp,
        rows: Vec<Row>,
        _declared: &HashMap<VarId, SegType>,
    ) -> Result<Vec<Row>, String> {
        match op {
            BoundOp::ProjectGraph {
                name,
                graph,
                node_query,
                rel_query,
                ..
            } => {
                let mut out = Vec::new();
                for row in rows {
                    let gname = eval_string(name, &row, self.schema, self.params, self.bindings)
                        .ok_or_else(|| {
                            "procedure `gds.graph.project.cypher`: graph name is not a string"
                                .to_string()
                        })?;
                    if !self.graphs.contains_key(&gname) {
                        let graph = self.fetch_graph(node_query, rel_query).await?;
                        self.graphs.insert(gname.clone(), Arc::new(graph));
                    }
                    let mut row = row;
                    row.insert(*graph, Value::String(gname));
                    out.push(row);
                }
                Ok(out)
            }
            BoundOp::DropGraph {
                name,
                graph,
                require,
                ..
            } => {
                let mut out = Vec::new();
                for row in rows {
                    let gname = eval_string(name, &row, self.schema, self.params, self.bindings)
                        .ok_or_else(|| {
                            "procedure `gds.graph.drop`: graph name is not a string".to_string()
                        })?;
                    let existed = self.graphs.remove(&gname).is_some();
                    let required = eval(require, &row, self.schema, self.params, self.bindings)
                        .map(|v| v.as_bool().unwrap_or(false))
                        .unwrap_or(false);
                    if !existed && required {
                        return Err(format!(
                            "procedure `gds.graph.drop`: graph `{gname}` does not exist"
                        ));
                    }
                    let mut row = row;
                    row.insert(*graph, Value::String(gname));
                    out.push(row);
                }
                Ok(out)
            }
            BoundOp::Dijkstra {
                graph,
                source,
                target,
                weight_property,
                outputs,
                ..
            } => {
                let mut out = Vec::new();
                for row in rows {
                    let gname = eval_string(graph, &row, self.schema, self.params, self.bindings)
                        .ok_or_else(|| {
                        "procedure `gds.shortestPath.dijkstra.stream`: graph name is not \
                             a string"
                            .to_string()
                    })?;
                    let g = self.graphs.get(&gname).ok_or_else(|| {
                        format!(
                            "procedure `gds.shortestPath.dijkstra.stream`: unknown graph \
                             `{gname}` (projections are statement-scoped)"
                        )
                    })?;
                    let src = eval_id(source, &row, self.schema, self.params, self.bindings)?;
                    let dst = eval_id(target, &row, self.schema, self.params, self.bindings)?;
                    let Some((path, costs)) = dijkstra(g, &src, &dst) else {
                        continue;
                    };
                    let total = costs.last().copied().unwrap_or(0.0);
                    let path_values: Vec<Value> = path.iter().map(|k| g.ids[k].clone()).collect();
                    let _ = weight_property;
                    let mut row = row;
                    for (name, var, _) in outputs {
                        let v = match name.as_str() {
                            "index" => json!(0),
                            "sourceNode" => g.ids[&src].clone(),
                            "targetNode" => g.ids[&dst].clone(),
                            "totalCost" => json!(total),
                            "nodeIds" | "path" => Value::Array(path_values.clone()),
                            "costs" => Value::Array(costs.iter().map(|c| json!(c)).collect()),
                            _ => Value::Null,
                        };
                        row.insert(*var, v);
                    }
                    out.push(row);
                }
                Ok(out)
            }
            _ => unreachable!("host_op on a non-host op"),
        }
    }

    /// Fetch a projection's relations once: node ids, then edges.
    async fn fetch_graph(
        &self,
        node_query: &BoundStatement,
        rel_query: &BoundStatement,
    ) -> Result<Graph, String> {
        let node_rows = self.run_query(node_query).await?;
        let mut ids: HashMap<String, Value> = HashMap::new();
        for row in &node_rows {
            let Value::Object(obj) = row else { continue };
            let Some((_, id)) = obj.iter().next() else {
                continue;
            };
            ids.insert(id_key(id), id.clone());
        }
        let rel_rows = self.run_query(rel_query).await?;
        let weighted = rel_query.columns.len() >= 3;
        let mut edges: HashMap<(String, String), f64> = HashMap::new();
        for row in &rel_rows {
            let Value::Object(obj) = row else { continue };
            let cols: Vec<&Value> = obj.values().collect();
            if cols.len() < 2 {
                continue;
            }
            let (src, dst) = (id_key(cols[0]), id_key(cols[1]));
            if !ids.contains_key(&src) || !ids.contains_key(&dst) {
                continue;
            }
            let w = if weighted {
                cols[2].as_f64().ok_or_else(|| {
                    "procedure `gds.graph.project.cypher`: relationship weight is not a \
                     number"
                        .to_string()
                })?
            } else {
                1.0
            };
            if !w.is_finite() || w < 0.0 {
                return Err(format!(
                    "procedure `gds.graph.project.cypher`: relationship weight {w} is not a \
                     non-negative finite number"
                ));
            }
            let e = edges.entry((src, dst)).or_insert(w);
            *e = e.min(w);
        }
        let mut adj: HashMap<String, Vec<(String, f64)>> = HashMap::new();
        for ((src, dst), w) in edges {
            adj.entry(src).or_default().push((dst, w));
        }
        for list in adj.values_mut() {
            list.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
        }
        Ok(Graph { ids, adj })
    }

    /// Lower and run one projection subquery, returning its JSON rows
    /// with each row's columns in shape order.
    async fn run_query(&self, stmt: &BoundStatement) -> Result<Vec<Value>, String> {
        let lowered = lower_statement(stmt, self.schema, self.options)
            .map_err(|e| format!("{e} [projection subquery: {:?}]", stmt.plan))?;
        let sql = crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(
            lowered.plan.clone(),
        );
        let sql = substitute(&sql, self.params)?;
        let rows = self
            .executor
            .execute_json(&sql, None)
            .await
            .map_err(|e: ExecutorError| e.to_string())?;
        // Re-key each row by its shape columns in order so the caller
        // reads positional columns whatever the aliases spell.
        let mut out = Vec::new();
        for row in rows {
            let Value::Object(obj) = &row else {
                continue;
            };
            let mut ordered = serde_json::Map::new();
            for (i, col) in lowered.shape.iter().flat_map(|c| &c.columns).enumerate() {
                if let Some(v) = obj.get(&col.1) {
                    ordered.insert(i.to_string(), v.clone());
                }
            }
            out.push(Value::Object(ordered));
        }
        Ok(out)
    }
}

/// The plan `op` over `base`: `op`'s chain with its input replaced.
fn graft(base: BoundOp, op: BoundOp) -> BoundOp {
    match op {
        BoundOp::Unit => base,
        BoundOp::Match {
            optional,
            pattern,
            predicate,
            introduces,
            ..
        } => BoundOp::Match {
            input: Box::new(base),
            optional,
            pattern,
            predicate,
            introduces,
        },
        BoundOp::Unwind { expr, var, .. } => BoundOp::Unwind {
            input: Box::new(base),
            expr,
            var,
        },
        BoundOp::Project { projection, .. } => BoundOp::Project {
            input: Box::new(base),
            projection,
        },
        BoundOp::Sort { keys, .. } => BoundOp::Sort {
            input: Box::new(base),
            keys,
        },
        BoundOp::Skip { count, .. } => BoundOp::Skip {
            input: Box::new(base),
            count,
        },
        BoundOp::Limit { count, .. } => BoundOp::Limit {
            input: Box::new(base),
            count,
        },
        BoundOp::Filter { predicate, .. } => BoundOp::Filter {
            input: Box::new(base),
            predicate,
        },
        other => other,
    }
}

/// The scope after `op` (name -> binding), applied in place.
fn apply_scope(scope: &mut Vec<(String, VarId)>, op: &BoundOp, stmt: &BoundStatement) {
    let insert = |scope: &mut Vec<(String, VarId)>, name: String, var: VarId| {
        if let Some(e) = scope.iter_mut().find(|(n, _)| *n == name) {
            e.1 = var;
        } else {
            scope.push((name, var));
        }
    };
    match op {
        BoundOp::Match { introduces, .. } => {
            for v in introduces {
                if let Some(name) = &stmt.bindings[v.0 as usize].name {
                    insert(scope, name.clone(), *v);
                }
            }
        }
        BoundOp::Project { projection, .. } => {
            *scope = projection
                .items
                .iter()
                .map(|i| (i.name.clone(), i.var))
                .collect();
        }
        BoundOp::Unwind { var, .. } => {
            if let Some(name) = &stmt.bindings[var.0 as usize].name {
                insert(scope, name.clone(), *var);
            }
        }
        BoundOp::Call { outputs, .. } => {
            for (name, var) in outputs {
                insert(scope, name.clone(), *var);
            }
        }
        BoundOp::ProjectGraph { graph, .. } | BoundOp::DropGraph { graph, .. } => {
            if let Some(name) = &stmt.bindings[graph.0 as usize].name {
                insert(scope, name.clone(), *graph);
            }
        }
        BoundOp::Dijkstra { outputs, .. } => {
            for (name, var, _) in outputs {
                insert(scope, name.clone(), *var);
            }
        }
        BoundOp::Union { arm_columns, .. } => {
            if let Some(first) = arm_columns.first() {
                *scope = first
                    .iter()
                    .map(|v| {
                        (
                            stmt.bindings[v.0 as usize]
                                .name
                                .clone()
                                .unwrap_or_else(|| v.name()),
                            *v,
                        )
                    })
                    .collect();
            }
        }
        BoundOp::Unit
        | BoundOp::Input { .. }
        | BoundOp::Sort { .. }
        | BoundOp::Filter { .. }
        | BoundOp::Skip { .. }
        | BoundOp::Limit { .. } => {}
    }
}

/// The expression each projection item / UNWIND variable of `op` was
/// defined from (the executor's own `projected_items` walk).
fn collect_defs<'a>(op: &'a BoundOp, out: &mut HashMap<VarId, &'a LogicalExpr>) {
    match op {
        BoundOp::Project { input, projection } => {
            collect_defs(input, out);
            for item in &projection.items {
                out.insert(item.var, &item.expr);
            }
        }
        BoundOp::Unwind { input, expr, var } => {
            collect_defs(input, out);
            out.insert(*var, expr);
        }
        BoundOp::Match { input, .. }
        | BoundOp::Sort { input, .. }
        | BoundOp::Filter { input, .. }
        | BoundOp::Skip { input, .. }
        | BoundOp::Limit { input, .. }
        | BoundOp::ProjectGraph { input, .. }
        | BoundOp::DropGraph { input, .. }
        | BoundOp::Dijkstra { input, .. } => collect_defs(input, out),
        BoundOp::Call { input, plan, .. } => {
            collect_defs(input, out);
            collect_defs(plan, out);
        }
        BoundOp::Union { arms, .. } => arms.iter().for_each(|a| collect_defs(a, out)),
        BoundOp::Unit | BoundOp::Input { .. } => {}
    }
}

fn definitions(stmt: &BoundStatement) -> HashMap<VarId, &LogicalExpr> {
    let mut out = HashMap::new();
    collect_defs(&stmt.plan, &mut out);
    out
}

/// A declared/inferred segment type follows projection items and UNWIND
/// variables whose expressions prove one (`WITH totalCost AS tw` keeps
/// DOUBLE; `WITH 1.5 AS f` proves Float). Unprovable items stay absent:
/// carrying such a variable across a segment refuses loudly where the
/// crossing happens (`sql_stage`), never by guessing here.
fn propagate_declared(
    op: &BoundOp,
    declared: &mut HashMap<VarId, SegType>,
    stmt: &BoundStatement,
    schema: &GraphSchema,
    defs: &HashMap<VarId, &LogicalExpr>,
    params: &HashMap<String, Value>,
) {
    match op {
        BoundOp::Project { projection, .. } => {
            for item in &projection.items {
                if declared.contains_key(&item.var) {
                    continue;
                }
                if let Ok(ty) = infer_expr(&item.expr, stmt, schema, declared, defs, params, 0) {
                    declared.insert(item.var, ty);
                }
            }
        }
        BoundOp::Unwind { expr, var, .. } => {
            if !declared.contains_key(var) {
                if let Ok(SegType::List(inner)) =
                    infer_expr(expr, stmt, schema, declared, defs, params, 0)
                {
                    declared.insert(*var, *inner);
                }
            }
        }
        _ => {}
    }
}

/// The segment type a carried node's identity proves from its values:
/// every row's parts agreeing in kind (any fractional part makes it a
/// float; a composite identity reads as text). No values at all proves
/// only the integer placeholder the splice types empty parts by.
fn node_id_seg_type(rows: &[Row], var: VarId) -> SegType {
    let mut arity_max = 0;
    let mut kinds: Vec<&'static str> = Vec::new();
    for row in rows {
        let Some((_, ids)) = seg_node(row.get(&var)) else {
            continue;
        };
        arity_max = arity_max.max(ids.len());
        for id in &ids {
            if id.is_null() {
                continue;
            }
            let kind = match id {
                Value::Bool(_) => "bool",
                Value::String(_) => "string",
                Value::Number(n) if n.as_f64().is_some_and(|f| f.fract() != 0.0) => "float",
                Value::Number(_) => "int",
                _ => "other",
            };
            let kind = if kind == "int" && kinds.contains(&"float") {
                "float"
            } else {
                kind
            };
            if !kinds.contains(&kind) {
                kinds.push(kind);
            }
        }
    }
    if arity_max > 1 {
        return SegType::Str;
    }
    match kinds.as_slice() {
        ["bool"] => SegType::Bool,
        ["string"] => SegType::Str,
        ["float"] | ["int", "float"] | ["float", "int"] => SegType::Float,
        _ => SegType::Int,
    }
}

/// The type a value variable proves for itself, for carrying across a
/// segment (fix round 1): declared segment types first, then the type
/// its defining expression proves. Anything else is refused by the
/// caller naming the variable — never a guessed Int.
fn infer_carried_type(
    var: VarId,
    stmt: &BoundStatement,
    schema: &GraphSchema,
    declared: &HashMap<VarId, SegType>,
    defs: &HashMap<VarId, &LogicalExpr>,
    params: &HashMap<String, Value>,
) -> Result<SegType, String> {
    if let Some(ty) = declared.get(&var) {
        return Ok(ty.clone());
    }
    match defs.get(&var) {
        Some(expr) => infer_expr(expr, stmt, schema, declared, defs, params, 0),
        None => Err("its type is not provable from the query".to_string()),
    }
}

fn infer_var(
    var: VarId,
    stmt: &BoundStatement,
    schema: &GraphSchema,
    declared: &HashMap<VarId, SegType>,
    defs: &HashMap<VarId, &LogicalExpr>,
    params: &HashMap<String, Value>,
    depth: usize,
) -> Result<SegType, String> {
    if depth > 16 {
        return Err("its type is not provable from the query".to_string());
    }
    if let Some(ty) = declared.get(&var) {
        return Ok(ty.clone());
    }
    // A node/relationship variable's own type is its element, which a
    // segment splice does not carry as a value.
    match stmt.bindings[var.0 as usize].kind {
        BindingKind::Node { .. } | BindingKind::Rel { .. } | BindingKind::Path => {
            return Err(
                "it holds a node, relationship or path, not a carryable scalar".to_string(),
            );
        }
        BindingKind::Value => {}
    }
    match defs.get(&var) {
        Some(expr) => infer_expr(expr, stmt, schema, declared, defs, params, depth + 1),
        None => Err("its type is not provable from the query".to_string()),
    }
}

/// A property's provable segment type: the schema's plain column type
/// for the property (every label/type agreeing), else unprovable.
fn property_seg_type(
    var: VarId,
    prop: &str,
    stmt: &BoundStatement,
    schema: &GraphSchema,
) -> Result<SegType, String> {
    let unprovable = || format!("property `{prop}` has no plain column type in the schema");
    match &stmt.bindings[var.0 as usize].kind {
        BindingKind::Node { labels } => {
            let mut out: Option<SegType> = None;
            for label in labels {
                let Some(ns) = schema.node_schema_opt(label) else {
                    return Err(format!("label {label} has no node schema"));
                };
                // The identity under its logical name: its part type(s).
                let id_cols = ns.id_physical_columns();
                let is_id = ns.property_mappings.get(prop).is_some_and(|pv| {
                    matches!(pv, crate::graph_catalog::expression_parser::PropertyValue::Column(c) if id_cols.contains(c))
                });
                let ty = if is_id {
                    if id_cols.len() == 1 {
                        ns.node_id
                            .part_types
                            .first()
                            .and_then(|t| SegType::from_plain_column(&t.raw))
                    } else {
                        Some(SegType::Str)
                    }
                } else {
                    ns.property_column_type(prop)
                        .and_then(|t| SegType::from_plain_column(&t.raw))
                };
                let Some(ty) = ty else {
                    return Err(unprovable());
                };
                match &out {
                    None => out = Some(ty),
                    Some(prev) if *prev != ty => return Err(unprovable()),
                    _ => {}
                }
            }
            out.ok_or_else(unprovable)
        }
        BindingKind::Rel {
            types,
            length: None,
        } => {
            let mut out: Option<SegType> = None;
            for ty_name in types {
                for def in schema.rel_schemas_for_type(ty_name) {
                    let Some(ty) = def
                        .property_column_type(prop)
                        .and_then(|t| SegType::from_plain_column(&t.raw))
                    else {
                        return Err(unprovable());
                    };
                    match &out {
                        None => out = Some(ty),
                        Some(prev) if *prev != ty => return Err(unprovable()),
                        _ => {}
                    }
                }
            }
            out.ok_or_else(unprovable)
        }
        _ => Err(format!("property `{prop}` of a value is not provable")),
    }
}

fn infer_expr(
    e: &LogicalExpr,
    stmt: &BoundStatement,
    schema: &GraphSchema,
    declared: &HashMap<VarId, SegType>,
    defs: &HashMap<VarId, &LogicalExpr>,
    params: &HashMap<String, Value>,
    depth: usize,
) -> Result<SegType, String> {
    use crate::query_planner::logical_expr::Operator as O;
    let unprovable = |why: &str| format!("{why} is not provable from the query");
    match e {
        LogicalExpr::Literal(Literal::Integer(_)) => Ok(SegType::Int),
        LogicalExpr::Literal(Literal::Float(_)) => Ok(SegType::Float),
        LogicalExpr::Literal(Literal::String(_)) => Ok(SegType::Str),
        LogicalExpr::Literal(Literal::Boolean(_)) => Ok(SegType::Bool),
        LogicalExpr::Literal(Literal::Null) => Err(unprovable("a NULL literal")),
        LogicalExpr::Parameter(name) => params
            .get(name)
            .and_then(seg_type_of_value)
            .ok_or_else(|| unprovable("a parameter's type")),
        LogicalExpr::TableAlias(TableAlias(n)) => {
            let var = parse_var(n).ok_or_else(|| unprovable("a variable"))?;
            infer_var(var, stmt, schema, declared, defs, params, depth)
        }
        LogicalExpr::PropertyAccessExp(pa) => {
            let crate::graph_catalog::expression_parser::PropertyValue::Column(prop) = &pa.column
            else {
                return Err(unprovable("a computed property access"));
            };
            let var = parse_var(&pa.table_alias.0).ok_or_else(|| unprovable("a property"))?;
            property_seg_type(var, prop, stmt, schema)
        }
        LogicalExpr::List(items) => {
            let mut out: Option<SegType> = None;
            for item in items {
                let ty = infer_expr(item, stmt, schema, declared, defs, params, depth + 1)?;
                match &out {
                    None => out = Some(ty),
                    Some(prev) if *prev != ty => return Err(unprovable("a mixed list literal")),
                    _ => {}
                }
            }
            out.map(|t| SegType::List(Box::new(t)))
                .ok_or_else(|| unprovable("an empty list literal"))
        }
        LogicalExpr::MapLiteral(_) => {
            Err("a map cannot be carried across a host segment".to_string())
        }
        LogicalExpr::OperatorApplicationExp(op) | LogicalExpr::Operator(op) => match op.operator {
            O::And
            | O::Or
            | O::Xor
            | O::Not
            | O::IsNull
            | O::IsNotNull
            | O::Equal
            | O::NotEqual
            | O::LessThan
            | O::GreaterThan
            | O::LessThanEqual
            | O::GreaterThanEqual
            | O::In
            | O::NotIn
            | O::StartsWith
            | O::EndsWith
            | O::Contains
            | O::RegexMatch => Ok(SegType::Bool),
            O::Addition
            | O::Subtraction
            | O::Multiplication
            | O::Division
            | O::ModuloDivision
            | O::Exponentiation => {
                let mut tys = Vec::new();
                for operand in &op.operands {
                    tys.push(infer_expr(
                        operand,
                        stmt,
                        schema,
                        declared,
                        defs,
                        params,
                        depth + 1,
                    )?);
                }
                if op.operator == O::Division {
                    return Ok(SegType::Float);
                }
                if tys.iter().all(|t| *t == SegType::Int) {
                    return Ok(SegType::Int);
                }
                if tys
                    .iter()
                    .all(|t| matches!(t, SegType::Int | SegType::Float))
                {
                    return Ok(SegType::Float);
                }
                if op.operator == O::Addition && tys.iter().all(|t| *t == SegType::Str) {
                    return Ok(SegType::Str);
                }
                Err(unprovable("an arithmetic expression"))
            }
            O::Distinct => Err(unprovable("a DISTINCT expression")),
        },
        LogicalExpr::ScalarFnCall(f) => {
            let name = f.name.to_ascii_lowercase();
            let arg_ty = |i: usize| {
                f.args
                    .get(i)
                    .ok_or_else(|| unprovable("a function argument"))
                    .and_then(|a| infer_expr(a, stmt, schema, declared, defs, params, depth + 1))
            };
            match name.as_str() {
                "id" => {
                    let Some(LogicalExpr::TableAlias(TableAlias(n))) = f.args.first() else {
                        return Err(unprovable("id() of a computed value"));
                    };
                    let var = parse_var(n).ok_or_else(|| unprovable("id()"))?;
                    let BindingKind::Node { labels } = &stmt.bindings[var.0 as usize].kind else {
                        return Err(unprovable("id() of a non-node"));
                    };
                    let mut out: Option<SegType> = None;
                    for label in labels {
                        let Some(ns) = schema.node_schema_opt(label) else {
                            return Err(format!("label {label} has no node schema"));
                        };
                        let parts = ns.id_physical_columns();
                        let ty = if parts.len() == 1 {
                            ns.node_id
                                .part_types
                                .first()
                                .and_then(|t| SegType::from_plain_column(&t.raw))
                        } else if parts.len() > 1 {
                            // A composite identity reads as its text.
                            Some(SegType::Str)
                        } else {
                            None
                        };
                        let Some(ty) = ty else {
                            return Err(unprovable("id()"));
                        };
                        match &out {
                            None => out = Some(ty),
                            Some(prev) if *prev != ty => return Err(unprovable("id()")),
                            _ => {}
                        }
                    }
                    out.ok_or_else(|| unprovable("id()"))
                }
                "size" | "length" => Ok(SegType::Int),
                "tostring" | "type" => Ok(SegType::Str),
                "tointeger" => Ok(SegType::Int),
                "tofloat" => Ok(SegType::Float),
                "toboolean" => Ok(SegType::Bool),
                "toupper" | "tolower" | "trim" | "ltrim" | "rtrim" | "substring" | "left"
                | "right" | "replace" => Ok(SegType::Str),
                "split" => Ok(SegType::List(Box::new(SegType::Str))),
                "range" => Ok(SegType::List(Box::new(SegType::Int))),
                "labels" | "keys" => Ok(SegType::List(Box::new(SegType::Str))),
                "round" | "abs" | "ceil" | "floor" => arg_ty(0),
                "sign" => Ok(SegType::Int),
                "sqrt" | "exp" | "log" | "log10" | "atan2" | "rand" | "pi" | "e" => {
                    Ok(SegType::Float)
                }
                "coalesce" => {
                    let mut out: Option<SegType> = None;
                    for a in &f.args {
                        if matches!(a, LogicalExpr::Literal(Literal::Null)) {
                            continue;
                        }
                        let ty = infer_expr(a, stmt, schema, declared, defs, params, depth + 1)?;
                        match &out {
                            None => out = Some(ty),
                            Some(prev) if *prev != ty => {
                                return Err(unprovable("coalesce() of mixed types"))
                            }
                            _ => {}
                        }
                    }
                    out.ok_or_else(|| unprovable("coalesce()"))
                }
                "head" | "last" => match arg_ty(0)? {
                    SegType::List(inner) => Ok(*inner),
                    _ => Err(unprovable("head()/last() of a non-list")),
                },
                "tail" | "reverse" => match arg_ty(0)? {
                    t @ SegType::List(_) => Ok(t),
                    _ => Err(unprovable("tail()/reverse() of a non-list")),
                },
                "nodes" => match f.args.first() {
                    // A segment's own re-exported id list stays one.
                    Some(LogicalExpr::TableAlias(TableAlias(n)))
                        if parse_var(n).is_some_and(|v| {
                            declared.get(&v) == Some(&SegType::List(Box::new(SegType::Int)))
                        }) =>
                    {
                        Ok(SegType::List(Box::new(SegType::Int)))
                    }
                    _ => Err("a list of nodes cannot be carried across a host segment".to_string()),
                },
                _ => Err(unprovable("a function call")),
            }
        }
        LogicalExpr::AggregateFnCall(f) => {
            let name = f.name.to_ascii_lowercase();
            match name.as_str() {
                "count" => Ok(SegType::Int),
                "sum" | "min" | "max" => {
                    let Some(a) = f.args.first() else {
                        return Err(unprovable("an aggregate"));
                    };
                    infer_expr(a, stmt, schema, declared, defs, params, depth + 1)
                }
                "avg" | "stdev" | "stdevp" | "percentilecont" | "percentiledisc" => {
                    Ok(SegType::Float)
                }
                "collect" => {
                    let Some(a) = f.args.first() else {
                        return Err(unprovable("collect()"));
                    };
                    if matches!(a, LogicalExpr::MapLiteral(_)) {
                        return Err(
                            "a list of maps cannot be carried across a host segment".to_string()
                        );
                    }
                    infer_expr(a, stmt, schema, declared, defs, params, depth + 1)
                        .map(|t| SegType::List(Box::new(t)))
                }
                _ => Err(unprovable("an aggregate")),
            }
        }
        LogicalExpr::Case(c) => {
            let mut out: Option<SegType> = None;
            let fresh = |ty: SegType, out: &mut Option<SegType>| -> Result<(), String> {
                match out {
                    None => {
                        *out = Some(ty);
                        Ok(())
                    }
                    Some(prev) if *prev != ty => Err(unprovable("a CASE of mixed types")),
                    _ => Ok(()),
                }
            };
            for (_, t) in &c.when_then {
                fresh(
                    infer_expr(t, stmt, schema, declared, defs, params, depth + 1)?,
                    &mut out,
                )?;
            }
            if let Some(e) = &c.else_expr {
                fresh(
                    infer_expr(e, stmt, schema, declared, defs, params, depth + 1)?,
                    &mut out,
                )?;
            }
            out.ok_or_else(|| unprovable("a CASE"))
        }
        LogicalExpr::ArraySubscript { array, .. } => {
            match infer_expr(array, stmt, schema, declared, defs, params, depth + 1)? {
                SegType::List(inner) => Ok(*inner),
                _ => Err(unprovable("a subscript of a non-list")),
            }
        }
        _ => Err(unprovable("this expression")),
    }
}

/// The segment type a runtime JSON value proves (a `$parameter`'s), when
/// every element agrees; maps and mixed lists prove none.
fn seg_type_of_value(v: &Value) -> Option<SegType> {
    match v {
        Value::Bool(_) => Some(SegType::Bool),
        Value::String(_) => Some(SegType::Str),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() || n.as_f64().is_some_and(|f| f.fract() == 0.0) {
                Some(SegType::Int)
            } else {
                Some(SegType::Float)
            }
        }
        Value::Array(items) => {
            let mut out: Option<SegType> = None;
            for item in items {
                if item.is_null() {
                    continue;
                }
                let ty = seg_type_of_value(item)?;
                match &out {
                    None => out = Some(ty),
                    Some(prev) if *prev != ty => return None,
                    _ => {}
                }
            }
            out.map(|t| SegType::List(Box::new(t)))
        }
        _ => None,
    }
}

/// Map executor JSON rows to VarId rows over `vars` (in the stage
/// shape's item order): a value variable takes its column; a node
/// variable becomes the segment node object (identity + exported
/// properties).
fn json_rows_to_rows(
    json_rows: &[Value],
    shape: &[ResultColumn],
    vars: &[VarId],
    stmt: &BoundStatement,
    schema: &GraphSchema,
) -> Vec<Row> {
    json_rows
        .iter()
        .map(|row| {
            let Value::Object(obj) = row else {
                return HashMap::new();
            };
            let mut out: Row = HashMap::new();
            for (col, var) in shape.iter().zip(vars) {
                let b = &stmt.bindings[var.0 as usize];
                match (&b.kind, &col.kind) {
                    (BindingKind::Node { .. }, ResultKind::NodeId { label }) => {
                        // An `id(node)` export: the identity columns in order.
                        let ids: Vec<Value> = col
                            .columns
                            .iter()
                            .map(|(_, column)| obj.get(column).cloned().unwrap_or(Value::Null))
                            .collect();
                        out.insert(
                            *var,
                            json!({
                                "__seg_label": label,
                                "__seg_id": ids,
                                "__seg_props": {},
                            }),
                        );
                    }
                    (BindingKind::Node { .. }, ResultKind::Node { label }) => {
                        // The identity's logical properties, by the schema.
                        let id_props: Vec<String> = schema
                            .node_schema_opt(label)
                            .map(|ns| {
                                let id_cols = ns.id_physical_columns();
                                ns.property_mappings
                                    .iter()
                                    .filter(|(_, pv)| {
                                        matches!(pv, crate::graph_catalog::expression_parser::PropertyValue::Column(c) if id_cols.contains(c))
                                    })
                                    .map(|(p, _)| p.clone())
                                    .collect()
                            })
                            .unwrap_or_default();
                        let mut ids: Vec<Value> = Vec::new();
                        let mut props = serde_json::Map::new();
                        for (key, column) in &col.columns {
                            if id_props.contains(key) {
                                ids.push(obj.get(column).cloned().unwrap_or(Value::Null));
                            } else {
                                props.insert(
                                    key.clone(),
                                    obj.get(column).cloned().unwrap_or(Value::Null),
                                );
                            }
                        }
                        out.insert(
                            *var,
                            json!({
                                "__seg_label": label,
                                "__seg_id": ids,
                                "__seg_props": props,
                            }),
                        );
                    }
                    _ => {
                        if let Some((_, column)) = col.columns.first() {
                            if let Some(v) = obj.get(column) {
                                out.insert(*var, v.clone());
                            }
                        }
                    }
                }
            }
            out
        })
        .collect()
}

/// Substitute `$parameters` in a stage's SQL when any were supplied.
fn substitute(sql: &str, params: &HashMap<String, Value>) -> Result<String, String> {
    if params.is_empty() {
        return Ok(sql.to_string());
    }
    crate::server::parameter_substitution::substitute_parameters(sql, params)
        .map_err(|e| e.to_string())
}

/// Splice the `__cg_in` CTE into a rendered plan's WITH list.
fn splice_input(sql: &str, cte: &str) -> String {
    if let Some(rest) = sql.strip_prefix("WITH RECURSIVE ") {
        format!("WITH RECURSIVE __cg_in AS ({cte}), {rest}")
    } else if let Some(rest) = sql.strip_prefix("WITH ") {
        format!("WITH __cg_in AS ({cte}), {rest}")
    } else {
        format!("WITH __cg_in AS ({cte}) {sql}")
    }
}

fn dialect() -> SqlDialect {
    crate::server::query_context::get_current_dialect()
}

/// A CTE column's SQL type for a declared segment type (or a node's id
/// column type as the schema spells it).
fn seg_sql_type(ty: &SegType) -> String {
    let spark = matches!(dialect(), SqlDialect::Databricks);
    match ty {
        SegType::Int => if spark { "BIGINT" } else { "Int64" }.to_string(),
        SegType::Float => if spark { "DOUBLE" } else { "Float64" }.to_string(),
        SegType::Str => if spark { "STRING" } else { "String" }.to_string(),
        SegType::Bool => if spark { "BOOLEAN" } else { "Bool" }.to_string(),
        SegType::List(inner) => {
            let i = seg_sql_type(inner);
            if spark {
                format!("ARRAY<{i}>")
            } else {
                format!("Array({i})")
            }
        }
    }
}

fn seg_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => {
            if matches!(dialect(), SqlDialect::Databricks) {
                b.to_string()
            } else if *b {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        Value::Number(n) => n.to_string(),
        Value::String(s) => crate::utils::sql_literal::string_value_to_sql_literal(s),
        Value::Array(items) => {
            let inner: Vec<String> = items.iter().map(seg_literal).collect();
            if matches!(dialect(), SqlDialect::Databricks) {
                format!("array({})", inner.join(", "))
            } else {
                format!("[{}]", inner.join(", "))
            }
        }
        Value::Object(_) => "NULL".to_string(),
    }
}

/// Verify one carried value against its declared type: a value the
/// declaration does not describe refuses loudly by variable name —
/// the splice never casts a guessed type over a real value.
fn check_carried(v: &Value, ty: &SegType, name: &str) -> Result<(), String> {
    if v.is_null() {
        return Ok(());
    }
    let refuse = |what: &str| {
        Err(format!(
            "variable `{name}` cannot be carried across a host segment: its value {v} is not {what}"
        ))
    };
    match ty {
        SegType::Int => match v.as_f64() {
            Some(f) if f.fract() == 0.0 => Ok(()),
            _ => refuse("an integer"),
        },
        SegType::Float => match v.as_f64() {
            Some(_) => Ok(()),
            None => refuse("a number"),
        },
        SegType::Str => {
            if v.is_string() {
                Ok(())
            } else {
                refuse("a string")
            }
        }
        SegType::Bool => {
            if v.is_boolean() {
                Ok(())
            } else {
                refuse("a boolean")
            }
        }
        SegType::List(inner) => match v.as_array() {
            Some(items) => {
                for item in items {
                    check_carried(item, inner, name)?;
                }
                Ok(())
            }
            None => refuse("a list"),
        },
    }
}

/// The `__cg_in` CTE body: value vars by generated name, typed as
/// declared; node vars by `{var}__{index}` over their id tuple (the
/// lowerer's `Input` reads them by that index), each part typed from its
/// first carried value. One typed SELECT per row, UNION ALLed; the
/// empty relation types its columns from the declarations. Every value
/// is verified against its declared type first.
fn input_cte(
    vars: &[(VarId, SegType)],
    rows: &[Row],
    names: &HashMap<VarId, String>,
) -> Result<String, String> {
    let spark = matches!(dialect(), SqlDialect::Databricks);
    let int_ty = if spark { "BIGINT" } else { "Int64" };
    let part_ty = |v: &Value| -> String {
        match v {
            Value::String(_) => if spark { "STRING" } else { "String" }.to_string(),
            Value::Bool(_) => if spark { "BOOLEAN" } else { "Bool" }.to_string(),
            v if v.as_f64().is_some_and(|f| f.fract() != 0.0) => {
                if spark { "DOUBLE" } else { "Float64" }.to_string()
            }
            _ => int_ty.to_string(),
        }
    };
    // Verify every carried value against its declared type, and unify
    // each node id part's kind across rows (a part typed from its first
    // row must not truncate a later fractional one).
    let mut columns: Vec<(String, String)> = Vec::new();
    for (var, ty) in vars {
        let name = names.get(var).cloned().unwrap_or_else(|| var.name());
        let is_node = rows.iter().any(|r| seg_node(r.get(var)).is_some());
        if is_node {
            let arity = rows
                .iter()
                .filter_map(|r| seg_node(r.get(var)))
                .map(|n| n.1.len())
                .max()
                .unwrap_or(1)
                .max(1);
            for i in 0..arity {
                let mut part: Option<String> = None;
                let mut kinds: Vec<&'static str> = Vec::new();
                for r in rows {
                    let Some((_, ids)) = seg_node(r.get(var)) else {
                        continue;
                    };
                    let Some(v) = ids.get(i) else { continue };
                    if v.is_null() {
                        continue;
                    }
                    let kind = match v {
                        Value::Bool(_) => "bool",
                        Value::String(_) => "string",
                        Value::Number(_) => "number",
                        _ => "other",
                    };
                    if !kinds.contains(&kind) {
                        kinds.push(kind);
                    }
                    let t = part_ty(v);
                    part = Some(match part {
                        None => t,
                        Some(prev)
                            if (prev.contains("Float") || prev.contains("DOUBLE"))
                                || t.contains("Float")
                                || t.contains("DOUBLE") =>
                        {
                            if spark { "DOUBLE" } else { "Float64" }.to_string()
                        }
                        Some(prev) => prev,
                    });
                }
                if kinds.len() > 1 {
                    return Err(format!(
                        "variable `{name}` cannot be carried across a host segment: its \
                         identity part {i} changes kind across rows"
                    ));
                }
                columns.push((
                    format!("{}__{}", var.name(), i),
                    part.unwrap_or_else(|| int_ty.to_string()),
                ));
            }
        } else {
            for row in rows {
                check_carried(&row.get(var).cloned().unwrap_or(Value::Null), ty, &name)?;
            }
            columns.push((var.name(), seg_sql_type(ty)));
        }
    }
    if rows.is_empty() {
        let sels: Vec<String> = columns
            .iter()
            .map(|(c, t)| format!("CAST(NULL AS {t}) AS {c}"))
            .collect();
        return Ok(format!("SELECT {} WHERE false", sels.join(", ")));
    }
    let col_ty: HashMap<&str, &str> = columns
        .iter()
        .map(|(c, t)| (c.as_str(), t.as_str()))
        .collect();
    let mut selects = Vec::new();
    for row in rows {
        let mut cells: Vec<String> = Vec::new();
        for (var, ty) in vars {
            let is_node = seg_node(row.get(var)).is_some();
            if is_node {
                let (_, ids) = seg_node(row.get(var)).unwrap();
                for (i, id) in ids.iter().enumerate() {
                    let col = format!("{}__{}", var.name(), i);
                    cells.push(format!(
                        "CAST({} AS {}) AS {}",
                        seg_literal(id),
                        col_ty.get(col.as_str()).copied().unwrap_or(int_ty),
                        col
                    ));
                }
            } else {
                let v = row.get(var).cloned().unwrap_or(Value::Null);
                cells.push(format!(
                    "CAST({} AS {}) AS {}",
                    seg_literal(&v),
                    seg_sql_type(ty),
                    var.name()
                ));
            }
        }
        selects.push(format!("SELECT {}", cells.join(", ")));
    }
    Ok(selects.join("\n    UNION ALL\n    "))
}

/// A segment node object: (label, id tuple).
fn seg_node(v: Option<&Value>) -> Option<(String, Vec<Value>)> {
    let Value::Object(obj) = v? else { return None };
    let label = obj.get("__seg_label")?.as_str()?.to_string();
    let ids = obj.get("__seg_id")?.as_array()?.clone();
    Some((label, ids))
}

/// The canonical key one id value joins on.
fn id_key(v: &Value) -> String {
    v.to_string()
}

/// Lexicographic path order over id keys (their JSON values compared:
/// numbers numerically, so 2 precedes 10).
fn path_cmp(a: &[String], b: &[String]) -> Ordering {
    for (x, y) in a.iter().zip(b) {
        let ord = cmp_id(
            &serde_json::from_str(x).unwrap_or(Value::Null),
            &serde_json::from_str(y).unwrap_or(Value::Null),
        );
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

/// Compare two id values: numbers numerically, strings lexically.
fn cmp_id(a: &Value, b: &Value) -> Ordering {
    match (a.as_f64(), b.as_f64()) {
        (Some(x), Some(y)) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
        _ => match (a.as_str(), b.as_str()) {
            (Some(x), Some(y)) => x.cmp(y),
            _ => a.to_string().cmp(&b.to_string()),
        },
    }
}

/// Forward Dijkstra with early exit; ties break on the node-id sequence.
/// Returns (node keys, cumulative costs) or `None` (no path).
fn dijkstra(g: &Graph, src: &str, dst: &str) -> Option<(Vec<String>, Vec<f64>)> {
    if !g.ids.contains_key(src) || !g.ids.contains_key(dst) {
        return None;
    }
    if src == dst {
        return Some((vec![src.to_string()], vec![0.0]));
    }
    #[derive(PartialEq)]
    struct State {
        cost: f64,
        path: Vec<String>,
    }
    impl Eq for State {}
    impl PartialOrd for State {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for State {
        fn cmp(&self, other: &Self) -> Ordering {
            // Min-heap by (cost, path keys lexicographic).
            other
                .cost
                .total_cmp(&self.cost)
                .then_with(|| path_cmp(&other.path, &self.path))
        }
    }
    let mut heap = BinaryHeap::new();
    heap.push(State {
        cost: 0.0,
        path: vec![src.to_string()],
    });
    let mut best: HashMap<String, (f64, Vec<String>)> = HashMap::new();
    best.insert(src.to_string(), (0.0, vec![src.to_string()]));
    while let Some(State { cost, path }) = heap.pop() {
        let node = path.last().unwrap().clone();
        if let Some((bc, bp)) = best.get(&node) {
            if *bc < cost || (*bc == cost && path_cmp(bp, &path) == Ordering::Less) {
                continue;
            }
        }
        if node == dst {
            // Cumulative costs along the path.
            let mut costs = vec![0.0];
            let mut acc = 0.0;
            for w in path.windows(2) {
                let wgt = g
                    .adj
                    .get(&w[0])
                    .and_then(|es| es.iter().find(|(d, _)| *d == w[1]))
                    .map(|(_, w)| *w)
                    .unwrap_or(0.0);
                acc += wgt;
                costs.push(acc);
            }
            return Some((path, costs));
        }
        if let Some(edges) = g.adj.get(&node) {
            for (next, w) in edges {
                if path.contains(next) {
                    continue;
                }
                let nc = cost + w;
                let mut np = path.clone();
                np.push(next.clone());
                let better = match best.get(next) {
                    None => true,
                    Some((bc, bp)) => {
                        nc < *bc || (nc == *bc && path_cmp(&np, bp) == Ordering::Less)
                    }
                };
                if better {
                    best.insert(next.clone(), (nc, np.clone()));
                    heap.push(State { cost: nc, path: np });
                }
            }
        }
    }
    None
}

/// Evaluate a segment expression over a row (the subset the segment
/// arguments spell: literals, variables, node identity/property reads,
/// parameters, arithmetic and string concatenation).
fn eval(
    e: &LogicalExpr,
    row: &Row,
    schema: &GraphSchema,
    params: &HashMap<String, Value>,
    bindings: &[Binding],
) -> Result<Value, String> {
    match e {
        LogicalExpr::Literal(Literal::Integer(i)) => Ok(json!(i)),
        LogicalExpr::Literal(Literal::Float(f)) => Ok(json!(f)),
        LogicalExpr::Literal(Literal::String(s)) => Ok(Value::String(s.clone())),
        LogicalExpr::Literal(Literal::Boolean(b)) => Ok(Value::Bool(*b)),
        LogicalExpr::Literal(Literal::Null) => Ok(Value::Null),
        LogicalExpr::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| format!("missing parameter `${name}` for a host segment")),
        LogicalExpr::TableAlias(TableAlias(n)) => {
            let var =
                parse_var(n).ok_or_else(|| format!("unbound variable `{n}` in a host segment"))?;
            row.get(&var)
                .cloned()
                .ok_or_else(|| format!("variable `{n}` was not carried into the host segment"))
        }
        LogicalExpr::PropertyAccessExp(pa) => {
            let var = parse_var(&pa.table_alias.0)
                .ok_or_else(|| "bad property base in a host segment".to_string())?;
            let base = row.get(&var).cloned().unwrap_or(Value::Null);
            let crate::graph_catalog::expression_parser::PropertyValue::Column(prop) = &pa.column
            else {
                return Err("a computed property key in a host segment".to_string());
            };
            seg_property(&base, prop, schema, var, bindings)
        }
        LogicalExpr::OperatorApplicationExp(op) => {
            use crate::query_planner::logical_expr::Operator as O;
            let mut args = op.operands.iter();
            match op.operator {
                O::Addition => {
                    let a = eval(args.next().unwrap(), row, schema, params, bindings)?;
                    let b = eval(args.next().unwrap(), row, schema, params, bindings)?;
                    match (&a, &b) {
                        (Value::String(x), Value::String(y)) => {
                            Ok(Value::String(format!("{x}{y}")))
                        }
                        (Value::String(x), other) => Ok(Value::String(format!("{x}{other}"))),
                        (other, Value::String(y)) => Ok(Value::String(format!("{other}{y}"))),
                        _ => num_op(a, b, |x, y| x + y, "+", row, schema, params),
                    }
                }
                O::Subtraction => bin(op, row, schema, params, bindings, |x, y| x - y),
                O::Multiplication => bin(op, row, schema, params, bindings, |x, y| x * y),
                O::Division => bin(op, row, schema, params, bindings, |x, y| x / y),
                _ => Err(format!(
                    "operator {:?} in a host segment argument is not supported",
                    op.operator
                )),
            }
        }
        LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("id") && f.args.len() == 1 => {
            let v = eval(&f.args[0], row, schema, params, bindings)?;
            match seg_node(Some(&v)) {
                Some((_, ids)) if ids.len() == 1 => Ok(ids[0].clone()),
                Some((_, ids)) => Ok(Value::Array(ids)),
                None => Ok(v),
            }
        }
        LogicalExpr::ScalarFnCall(f)
            if f.name.eq_ignore_ascii_case("toString") && f.args.len() == 1 =>
        {
            let v = eval(&f.args[0], row, schema, params, bindings)?;
            Ok(Value::String(match &v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            }))
        }
        LogicalExpr::List(items) => Ok(Value::Array(
            items
                .iter()
                .map(|i| eval(i, row, schema, params, bindings))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        LogicalExpr::MapLiteral(entries) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in entries {
                obj.insert(k.clone(), eval(v, row, schema, params, bindings)?);
            }
            Ok(Value::Object(obj))
        }
        other => Err(format!(
            "expression `{other:?}` in a host segment argument is not supported"
        )),
    }
}

fn num_op(
    a: Value,
    b: Value,
    f: impl Fn(f64, f64) -> f64,
    _op: &str,
    _row: &Row,
    _schema: &GraphSchema,
    _params: &HashMap<String, Value>,
) -> Result<Value, String> {
    let (Some(x), Some(y)) = (a.as_f64(), b.as_f64()) else {
        return Err("arithmetic on non-numbers in a host segment".to_string());
    };
    Ok(json!(f(x, y)))
}

fn bin(
    op: &crate::query_planner::logical_expr::OperatorApplication,
    row: &Row,
    schema: &GraphSchema,
    params: &HashMap<String, Value>,
    bindings: &[Binding],
    f: impl Fn(f64, f64) -> f64,
) -> Result<Value, String> {
    let a = eval(&op.operands[0], row, schema, params, bindings)?;
    let b = eval(&op.operands[1], row, schema, params, bindings)?;
    num_op(a, b, f, "", row, schema, params)
}

/// A property of a segment value: a node object's exported property (or
/// its identity under the id property's name), a map's key. A property
/// of a carried node that only its id crossed refuses loudly by name —
/// never a NULL the caller would mistake for an absent endpoint.
fn seg_property(
    base: &Value,
    prop: &str,
    schema: &GraphSchema,
    var: VarId,
    bindings: &[Binding],
) -> Result<Value, String> {
    if let Some((label, ids)) = seg_node(Some(base)) {
        let Value::Object(obj) = base else {
            return Ok(Value::Null);
        };
        if let Some(props) = obj.get("__seg_props").and_then(|p| p.as_object()) {
            if let Some(v) = props.get(prop) {
                return Ok(v.clone());
            }
        }
        // The identity under its logical property name.
        if let Some(ns) = schema.node_schema_opt(&label) {
            for (logical, pv) in &ns.property_mappings {
                if logical == prop {
                    if let crate::graph_catalog::expression_parser::PropertyValue::Column(c) = pv {
                        if let Some(i) = ns.id_physical_columns().iter().position(|x| x == c) {
                            if let Some(id) = ids.get(i) {
                                return Ok(id.clone());
                            }
                        }
                    }
                }
            }
        }
        let name = bindings
            .get(var.0 as usize)
            .and_then(|b| b.name.clone())
            .unwrap_or_else(|| var.name());
        return Err(format!(
            "property `{prop}` of `{name}` was not carried across the host segment \
             (only its id crosses); project it as a value before the segment"
        ));
    }
    match base {
        Value::Object(obj) => Ok(obj.get(prop).cloned().unwrap_or(Value::Null)),
        Value::Null => Ok(Value::Null),
        _ => Err(format!(
            "property `{prop}` of a scalar value in a host segment argument"
        )),
    }
}

fn eval_string(
    e: &LogicalExpr,
    row: &Row,
    schema: &GraphSchema,
    params: &HashMap<String, Value>,
    bindings: &[Binding],
) -> Option<String> {
    match eval(e, row, schema, params, bindings).ok()? {
        Value::String(s) => Some(s),
        _ => None,
    }
}

/// A source/target id: the evaluated value's identity (a node object its
/// id tuple's sole value; a scalar itself).
fn eval_id(
    e: &LogicalExpr,
    row: &Row,
    schema: &GraphSchema,
    params: &HashMap<String, Value>,
    bindings: &[Binding],
) -> Result<String, String> {
    let v = eval(e, row, schema, params, bindings)?;
    let null_endpoint = || {
        "a dijkstra source/target node is NULL (an unmatched node cannot start or \
         end a segment search)"
            .to_string()
    };
    match seg_node(Some(&v)) {
        Some((_, ids)) if ids.len() == 1 => {
            if ids[0].is_null() {
                Err(null_endpoint())
            } else {
                Ok(id_key(&ids[0]))
            }
        }
        Some(_) => Err(
            "a composite node identity as a dijkstra source/target is not supported by the \
             host segment"
                .to_string(),
        ),
        None if v.is_null() => Err(null_endpoint()),
        None => Ok(id_key(&v)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bound_plan::bind_statement;
    use crate::graph_catalog::config::GraphSchemaConfig;
    use async_trait::async_trait;

    fn social() -> GraphSchema {
        GraphSchemaConfig::from_yaml_str(include_str!("../../schemas/test/social_integration.yaml"))
            .unwrap()
            .to_graph_schema()
            .unwrap()
    }

    /// Every SQL string the fake was handed, for stage assertions.
    static RECORDED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    fn recorded_sqls() -> Vec<String> {
        RECORDED.lock().unwrap().clone()
    }

    /// A fake CH: canned projection relations, canned exported prefix
    /// rows, and a canned final row (spliced stages are asserted by the
    /// SQL they were handed).
    struct Fake {
        prefix_row: Value,
    }

    impl Default for Fake {
        fn default() -> Self {
            Fake {
                // Export aliases are the exported variables' generated
                // names; cover the numbering variants the tests bind.
                prefix_row: json!({"v0": 1, "v1": 3, "v2": 1, "v3": 3, "v4": 1}),
            }
        }
    }
    #[async_trait]
    impl QueryExecutor for Fake {
        async fn execute_json(
            &self,
            sql: &str,
            _role: Option<&str>,
        ) -> Result<Vec<Value>, ExecutorError> {
            RECORDED.lock().unwrap().push(sql.to_string());
            if sql.contains("__cg_in") {
                return Ok(vec![json!({"c": 5.0})]);
            }
            if sql.contains("user_follows_test") {
                return Ok(vec![
                    json!({"source": 1, "target": 2, "weight": 2.0}),
                    json!({"source": 2, "target": 3, "weight": 3.0}),
                    json!({"source": 1, "target": 3, "weight": 9.0}),
                ]);
            }
            if sql.contains("users_test") {
                // The projection node query or the prefix MATCH export:
                // the node query selects one id column only.
                if sql.contains("AS \"id\"") || sql.contains("AS `id`") {
                    return Ok(vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
                }
                return Ok(vec![self.prefix_row.clone()]);
            }
            Ok(vec![])
        }
        async fn execute_text(
            &self,
            _sql: &str,
            _format: &str,
            _role: Option<&str>,
        ) -> Result<String, ExecutorError> {
            Ok(String::new())
        }
    }

    #[test]
    fn dijkstra_picks_the_cheapest_path_with_early_exit() {
        let mut ids = HashMap::new();
        for i in [1, 2, 3] {
            ids.insert(i.to_string(), json!(i));
        }
        let mut adj: HashMap<String, Vec<(String, f64)>> = HashMap::new();
        adj.insert("1".into(), vec![("2".into(), 2.0), ("3".into(), 9.0)]);
        adj.insert("2".into(), vec![("3".into(), 3.0)]);
        let g = Graph { ids, adj };
        let (path, costs) = dijkstra(&g, "1", "3").unwrap();
        assert_eq!(path, ["1", "2", "3"]);
        assert_eq!(costs, [0.0, 2.0, 5.0]);
        assert!(dijkstra(&g, "3", "1").is_none());
        let (self_path, self_costs) = dijkstra(&g, "2", "2").unwrap();
        assert_eq!(self_path, ["2"]);
        assert_eq!(self_costs, [0.0]);
    }

    #[test]
    fn segmented_futures_are_send() {
        fn assert_send<F: Send>(_: &F) {}
        let schema = social();
        let fake = Fake::default();
        let params: HashMap<String, Value> = HashMap::new();
        let options = crate::bound_plan::lower::LowerOptions::default();
        let f1 = run_if_segmented("MATCH (a:User) RETURN a", &schema, &fake, &params, &options);
        assert_send(&f1);
        let (_, stmt) =
            crate::open_cypher_parser::clause_list::parse_clause_statement("RETURN 1 AS x")
                .unwrap();
        let bound = bind_statement(&stmt, &schema).unwrap();
        let f2 = execute_statement(&bound, &schema, &fake, &params, &options);
        assert_send(&f2);
    }

    #[tokio::test]
    async fn a_projected_dijkstra_runs_between_sql_stages() {
        let schema = social();
        let q = "MATCH (a:User), (b:User) \
            CALL gds.graph.project.cypher('g', \
              'MATCH (p:User) RETURN id(p) AS id', \
              'MATCH (x:User)-[:FOLLOWS]->(y:User) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
            YIELD graphName \
            CALL gds.shortestPath.dijkstra.stream(graphName, \
              {sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}) \
            YIELD totalCost, path \
            RETURN totalCost AS c";
        let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(q).unwrap();
        let bound = bind_statement(&stmt, &schema).unwrap();
        let result = execute_statement(
            &bound,
            &schema,
            &Fake::default(),
            &HashMap::new(),
            &crate::bound_plan::lower::LowerOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(result.rows, vec![json!({"c": 5.0})]);
    }

    const PROJECT: &str = "CALL gds.graph.project.cypher('g', \
        'MATCH (p:User) RETURN id(p) AS id', \
        'MATCH (x:User)-[:FOLLOWS]->(y:User) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
        YIELD graphName";

    async fn run_fake(q: &str, fake: &Fake) -> Result<SegmentedResult, String> {
        let schema = social();
        let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(q)
            .unwrap_or_else(|e| panic!("parse {q}: {e:?}"));
        let bound = bind_statement(&stmt, &schema).unwrap_or_else(|e| panic!("bind {q}: {e}"));
        execute_statement(
            &bound,
            &schema,
            fake,
            &HashMap::new(),
            &crate::bound_plan::lower::LowerOptions::default(),
        )
        .await
    }

    /// Fix round 1 (Finding 1): carried float/bool/string variables cross
    /// a segment at their own types, never cast to a guessed Int.
    #[tokio::test]
    async fn carried_scalars_keep_their_types_across_a_segment() {
        RECORDED.lock().unwrap().clear();
        let fake = Fake {
            prefix_row: json!({
                "v2": 1, "v3": 3,
                "v4": 1.5, "v5": true, "v6": "x",
            }),
        };
        let q = format!(
            "MATCH (a:User), (b:User) \
             WITH a, b, 1.5 AS f, true AS bo, 'x' AS s \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN f AS f, bo AS bo, s AS s, totalCost AS c"
        );
        run_fake(&q, &fake).await.unwrap();
        let sql = recorded_sqls().join("\n");
        for cast in [
            "CAST(1.5 AS Float64)",
            "CAST(true AS Bool)",
            "CAST('x' AS String)",
        ] {
            assert!(sql.contains(cast), "missing `{cast}` in:\n{sql}");
        }
        assert!(
            !sql.contains("CAST(1.5 AS Int64)"),
            "float cast to Int in:\n{sql}"
        );
    }

    /// Fix round 1 (Finding 1): a carried list of scalars crosses at its
    /// element type.
    #[tokio::test]
    async fn carried_list_of_ints_survives_a_segment() {
        RECORDED.lock().unwrap().clear();
        let fake = Fake {
            prefix_row: json!({"v2": 1, "v3": 3, "v4": [1, 2]}),
        };
        let q = format!(
            "MATCH (a:User), (b:User) \
             WITH a, b, [1, 2] AS xs \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN size(xs) AS n"
        );
        run_fake(&q, &fake).await.unwrap();
        let sql = recorded_sqls().join("\n");
        assert!(
            sql.contains("CAST([1, 2] AS Array(Int64))"),
            "no typed list cast in:\n{sql}"
        );
    }

    /// Fix round 1 (Finding 1): a carried map cannot cross a segment —
    /// loud refusal by name, never a NULL cast.
    #[tokio::test]
    async fn carried_map_refuses_loudly() {
        let q = format!(
            "MATCH (a:User), (b:User) \
             WITH a, b, {{k: 1}} AS m \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN m.k AS k"
        );
        match run_fake(&q, &Fake::default()).await {
            Err(e) if e.contains('m') && e.contains("carried") => {}
            other => panic!("expected loud carried-map refusal, got {other:?}"),
        }
    }

    /// Fix round 1 (Finding 2): a non-id property of a carried node as a
    /// dijkstra endpoint refuses loudly — never a silent zero-row skip.
    #[tokio::test]
    async fn carried_node_name_as_source_refuses_loudly() {
        let q = format!(
            "MATCH (p:User) \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: p.name, targetNode: p, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN totalCost AS c"
        );
        match run_fake(&q, &Fake::default()).await {
            Err(e) if e.contains("name") => {}
            other => panic!("expected loud refusal naming `name`, got {other:?}"),
        }
    }
}
