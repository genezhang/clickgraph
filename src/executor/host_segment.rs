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
//!
//! Dijkstra runs in rounds (#1585 slice 2 review): the search expands
//! the frontier (the cheapest unsettled batch on one side) at a time,
//! from both ends, and stops when the cheapest open node on each side
//! sums to at least the best complete path found. Each round asks the
//! executor only for the edges of the frontier nodes about to expand —
//! the filter is pushed into the relationship query as an `IN` list
//! when that query is a plain scan-and-project; the fetched edges are
//! used for the round and dropped. Small graphs, and relationship
//! queries that cannot be frontier-filtered cheaply (an aggregation
//! over the whole graph, say), load their edges once instead, bounded
//! by [`MAX_EDGES_HELD`]. Distances stay local in integer-indexed
//! arrays; a node carries a previous-node pointer, never a path.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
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
            BoundOp::ProjectGraph { .. }
            | BoundOp::DropGraph { .. }
            | BoundOp::Dijkstra { .. }
            | BoundOp::Wcc { .. } => true,
            BoundOp::Unit | BoundOp::Input { .. } => false,
            BoundOp::Match { input, .. }
            | BoundOp::Unwind { input, .. }
            | BoundOp::Project { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. }
            | BoundOp::RowId { input, .. } => walk(input),
            BoundOp::Call { input, plan, .. } => walk(input) || walk(plan),
            BoundOp::Union { arms, .. } => arms.iter().any(walk),
        }
    }
    walk(&stmt.plan)
}

/// At most this many projected nodes are held in memory; more is a
/// loud error naming the limit and the count, never a truncation.
pub const MAX_NODES_HELD: usize = 1_000_000;
/// At most this many edges are held (a loaded projection's folded CSR,
/// or the cumulative edges one rounds search fetches); more is a loud
/// error naming the limit and the count.
pub const MAX_EDGES_HELD: usize = 2_000_000;
/// A graph of at most this many nodes loads its edges once and searches
/// locally: below it the edge set is small beside the cap above, and one
/// fetch beats a round-trip per frontier layer. Above it (and only for
/// a frontier-filterable relationship query) Dijkstra fetches edges
/// round by round instead of copying the whole graph in.
pub const SMALL_GRAPH_NODES: usize = 4_096;

/// The host segment's resource bounds, bundleable in tests.
#[derive(Debug, Clone, Copy)]
struct SegmentLimits {
    max_nodes: usize,
    max_edges: usize,
    small_graph_nodes: usize,
    /// WCC rounds (#1688): each round is min-propagation plus a pointer
    /// jump in ClickHouse; pointer jumping makes the count logarithmic
    /// in path length, so 256 is far past any converging graph and a
    /// loud cap exists only to refuse a pathological non-convergence.
    max_wcc_rounds: usize,
}

impl Default for SegmentLimits {
    fn default() -> Self {
        Self {
            max_nodes: MAX_NODES_HELD,
            max_edges: MAX_EDGES_HELD,
            small_graph_nodes: SMALL_GRAPH_NODES,
            max_wcc_rounds: 256,
        }
    }
}

/// The deadline `CLICKGRAPH_QUERY_TIMEOUT_SECS` gives a statement (`0`
/// or unset-in-config is 300s, matching the server's own default; `0`
/// means no deadline). The HTTP handler passes its configured timeout
/// explicitly instead; Bolt has none, so the environment is its bound.
fn env_deadline() -> Option<Instant> {
    let secs: u64 = std::env::var("CLICKGRAPH_QUERY_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(300);
    (secs > 0).then(|| Instant::now() + Duration::from_secs(secs))
}

/// Refuse once `deadline` has passed: checked between rounds and
/// between rows, so a timed-out search stops near on time instead of
/// after an unbounded local loop.
fn check_deadline(deadline: Option<Instant>) -> Result<(), String> {
    check_deadline_named(
        deadline,
        "gds.shortestPath.dijkstra.stream",
        "the search was aborted between rounds",
    )
}

fn check_deadline_named(
    deadline: Option<Instant>,
    proc_name: &str,
    what: &str,
) -> Result<(), String> {
    match deadline {
        Some(d) if Instant::now() >= d => Err(format!(
            "procedure `{proc_name}`: host segment timed out \
             (query timeout reached; {what})"
        )),
        _ => Ok(()),
    }
}

/// A projection's node ids, interned once: `ids[i]` is node `i`'s id
/// value, ordered by id, and `index_of` maps an id's canonical key to
/// its integer index. The search works on indexes, not id strings.
#[derive(Clone, Debug)]
struct NodeIndex {
    inner: Arc<NodeIndexInner>,
}

#[derive(Debug)]
struct NodeIndexInner {
    ids: Vec<Value>,
    index_of: HashMap<String, u32>,
}

impl NodeIndex {
    fn len(&self) -> usize {
        self.inner.ids.len()
    }

    fn id(&self, idx: u32) -> &Value {
        &self.inner.ids[idx as usize]
    }

    fn index_of_key(&self, key: &str) -> Option<u32> {
        self.inner.index_of.get(key).copied()
    }

    fn index_of_value(&self, v: &Value) -> Option<u32> {
        self.index_of_key(&id_key(v))
    }
}

/// A loaded projection's edges as CSR in both directions (parallel
/// edges folded to their smallest weight): `offsets[n]..offsets[n+1]`
/// in `targets`/`weights` is `n`'s out-edge list (forward), and in
/// `rev_targets`/`rev_weights` the list of edges into `n`.
#[derive(Debug)]
struct LoadedGraph {
    offsets: Vec<u32>,
    targets: Vec<u32>,
    weights: Vec<f64>,
    rev_offsets: Vec<u32>,
    rev_targets: Vec<u32>,
    rev_weights: Vec<f64>,
}

/// The `(target, weight)` pairs of CSR row `node`.
fn csr_row<'a>(
    offsets: &[u32],
    targets: &'a [u32],
    weights: &'a [f64],
    node: u32,
) -> impl Iterator<Item = (u32, f64)> + 'a {
    let (s, e) = (
        offsets[node as usize] as usize,
        offsets[node as usize + 1] as usize,
    );
    targets[s..e]
        .iter()
        .copied()
        .zip(weights[s..e].iter().copied())
}

/// A projected graph: its node ids (fetched at projection) and its
/// edges — either loaded once as CSR, or still behind the relationship
/// query, to be fetched frontier-by-frontier at search time.
struct Graph {
    nodes: NodeIndex,
    edges: GraphEdges,
    /// The projection's own queries (#1688): WCC rounds splice their SQL
    /// into ClickHouse as subqueries, so the labels never leave the
    /// server store; dijkstra reads only `nodes`/`edges`.
    node_query: Arc<BoundStatement>,
    rel_query: Arc<BoundStatement>,
}

enum GraphEdges {
    Loaded(Arc<LoadedGraph>),
    /// Edges not yet fetched: the relationship query as bound, its
    /// weighted flag, and the source/target expressions its projection
    /// returns (the frontier filter's operands).
    Lazy(Box<LazyEdges>),
}

/// The not-yet-fetched half of [`GraphEdges`], boxed for size.
struct LazyEdges {
    rel_query: Arc<BoundStatement>,
    weighted: bool,
    source_expr: LogicalExpr,
    target_expr: LogicalExpr,
}

type Row = HashMap<VarId, Value>;

/// The caller's executor with the caller's ClickHouse role applied to every
/// statement: a segment sends many (stages, projections, search rounds), and
/// one sent without the role would read with the server user's own rights.
struct AsRole<'a> {
    executor: &'a dyn QueryExecutor,
    role: Option<&'a str>,
}

#[async_trait::async_trait]
impl QueryExecutor for AsRole<'_> {
    async fn execute_json(
        &self,
        sql: &str,
        _role: Option<&str>,
    ) -> Result<Vec<Value>, ExecutorError> {
        self.executor.execute_json(sql, self.role).await
    }

    async fn execute_json_with_settings(
        &self,
        sql: &str,
        _role: Option<&str>,
        settings: &[(String, String)],
    ) -> Result<Vec<Value>, ExecutorError> {
        self.executor
            .execute_json_with_settings(sql, self.role, settings)
            .await
    }

    async fn execute_text(
        &self,
        sql: &str,
        format: &str,
        _role: Option<&str>,
    ) -> Result<String, ExecutorError> {
        self.executor.execute_text(sql, format, self.role).await
    }
}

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
    /// When the statement must stop by (its query timeout); checked
    /// between search rounds and between rows.
    deadline: Option<Instant>,
    limits: SegmentLimits,
    /// The `CLICKGRAPH_SCRATCH_DATABASE` in effect for this statement
    /// (empty = off); resolved once at entry from the lowering options,
    /// else the process-wide setting / environment.
    scratch_database: String,
    /// Final WCC labels per graph (#1688), computed once per statement:
    /// later input rows cross with the same table instead of re-running
    /// the scratch rounds. The labels themselves stay in ClickHouse
    /// during iteration; only the finished output rows are held, as
    /// every host segment's output rows are.
    wcc_cache: HashMap<String, Arc<Vec<(Value, Value)>>>,
    /// The id type WCC discovered for the current statement's outputs,
    /// re-declared for the next SQL stage (the binder's is a hint).
    wcc_output_ty: Option<SegType>,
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
        scratch_database: query_context::scratch_database(),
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
    role: Option<&str>,
) -> Option<Result<SegmentedResult, String>> {
    let bound = plan_if_segmented(cypher, schema)?;
    Some(execute_statement(&bound, schema, executor, params, options, role).await)
}

/// Execute a bound statement that may hold host segments, stage by stage.
/// `params` supplies `$parameter` values for segment expressions and SQL
/// placeholder substitution in each stage; `role` is the ClickHouse role
/// every one of its queries runs as (`None`: the server user's own).
pub async fn execute_statement(
    stmt: &BoundStatement,
    schema: &GraphSchema,
    executor: &dyn QueryExecutor,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
    role: Option<&str>,
) -> Result<SegmentedResult, String> {
    let scratch = resolve_scratch_database(options);
    execute_statement_inner(
        stmt,
        schema,
        &AsRole { executor, role },
        params,
        options,
        env_deadline(),
        SegmentLimits::default(),
        scratch,
    )
    .await
}

/// The scratch database in effect: the caller's lowering options win,
/// else the process-wide setting / `CLICKGRAPH_SCRATCH_DATABASE`.
fn resolve_scratch_database(options: &crate::bound_plan::lower::LowerOptions) -> String {
    if !options.scratch_database.trim().is_empty() {
        options.scratch_database.trim().to_string()
    } else {
        crate::server::query_context::scratch_database()
    }
}

/// [`execute_statement`] with the server-configured query timeout
/// (`0` = no deadline): the HTTP handler's bound, handed to the rounds
/// loop so the search itself stops near on time.
pub async fn execute_statement_with_timeout(
    stmt: &BoundStatement,
    schema: &GraphSchema,
    executor: &dyn QueryExecutor,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
    role: Option<&str>,
    timeout_secs: u64,
) -> Result<SegmentedResult, String> {
    let deadline = (timeout_secs > 0).then(|| Instant::now() + Duration::from_secs(timeout_secs));
    let scratch = resolve_scratch_database(options);
    execute_statement_inner(
        stmt,
        schema,
        &AsRole { executor, role },
        params,
        options,
        deadline,
        SegmentLimits::default(),
        scratch,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_statement_inner(
    stmt: &BoundStatement,
    schema: &GraphSchema,
    executor: &dyn QueryExecutor,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
    deadline: Option<Instant>,
    limits: SegmentLimits,
    scratch_database: String,
) -> Result<SegmentedResult, String> {
    // The parameters' kinds (#1664), as the read path passes them.
    let options = &crate::bound_plan::lower::LowerOptions {
        parameter_kinds: crate::bound_plan::lower::param_kinds_of(params),
        ..options.clone()
    };
    let mut ctx = Ctx {
        schema,
        executor,
        params,
        options,
        bindings: &stmt.bindings,
        graphs: HashMap::new(),
        declared: HashMap::new(),
        deadline,
        limits,
        scratch_database,
        wcc_cache: HashMap::new(),
        wcc_output_ty: None,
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
                | BoundOp::RowId { input, .. }
                | BoundOp::Dijkstra { input, .. }
                | BoundOp::Wcc { input, .. } => {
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
                | BoundOp::Dijkstra { .. }
                | BoundOp::Wcc { .. } => {
                    json_rows = None;
                    rows = self.host_op(op, rows, declared).await?;
                    // Outputs' declared types for the next stage's Input.
                    match op {
                        BoundOp::ProjectGraph { graph, .. } | BoundOp::DropGraph { graph, .. } => {
                            declared.insert(*graph, SegType::Str);
                        }
                        BoundOp::Dijkstra { outputs, .. } => {
                            for (_, _, var, ty) in outputs {
                                declared.insert(*var, ty.clone());
                            }
                        }
                        BoundOp::Wcc { outputs, .. } => {
                            // The discovered id type wins (the binder's
                            // is a hint): UInt64 ids stay exact (#1688).
                            let ty = self.wcc_output_ty.clone();
                            for (_, _, var, bound_ty) in outputs {
                                declared
                                    .insert(*var, ty.clone().unwrap_or_else(|| bound_ty.clone()));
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
                            | BoundOp::Wcc { .. }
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
        // The spliced fan-in payload is usually far past ClickHouse's
        // default 256KiB `max_query_size`; raise it for THIS statement
        // only (a per-statement setting on the executor call, never
        // session/global state — a trailing SQL SETTINGS clause is read
        // too late, the parser enforces the limit while scanning),
        // sized to the statement actually being sent.
        let settings: Vec<(String, String)> =
            if has_input && !matches!(dialect(), SqlDialect::Databricks) {
                vec![(
                    "max_query_size".to_string(),
                    sql.len()
                        .saturating_mul(2)
                        .saturating_add(1_000_000)
                        .to_string(),
                )]
            } else {
                Vec::new()
            };
        let json_rows = self
            .executor
            .execute_json_with_settings(&sql, None, &settings)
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
                    check_deadline(self.deadline)?;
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
                    check_deadline(self.deadline)?;
                    let gname = eval_string(graph, &row, self.schema, self.params, self.bindings)
                        .ok_or_else(|| {
                        "procedure `gds.shortestPath.dijkstra.stream`: graph name is not \
                             a string"
                            .to_string()
                    })?;
                    let g = self.graphs.get(&gname).cloned().ok_or_else(|| {
                        format!(
                            "procedure `gds.shortestPath.dijkstra.stream`: unknown graph \
                             `{gname}` (projections are statement-scoped)"
                        )
                    })?;
                    let src_key = eval_id(source, &row, self.schema, self.params, self.bindings)?;
                    let dst_key = eval_id(target, &row, self.schema, self.params, self.bindings)?;
                    let (Some(src), Some(dst)) = (
                        g.nodes.index_of_key(&src_key),
                        g.nodes.index_of_key(&dst_key),
                    ) else {
                        continue;
                    };
                    let Some(found) = self.search(&gname, &g, src, dst).await? else {
                        continue;
                    };
                    let total = found.costs.last().copied().unwrap_or(0.0);
                    let path_values: Vec<Value> =
                        found.nodes.iter().map(|n| g.nodes.id(*n).clone()).collect();
                    let _ = weight_property;
                    let mut row = row;
                    for (canonical, _, var, _) in outputs {
                        let v = match canonical.as_str() {
                            "index" => json!(0),
                            "sourceNode" => g.nodes.id(src).clone(),
                            "targetNode" => g.nodes.id(dst).clone(),
                            "totalCost" => json!(total),
                            "nodeIds" | "path" => Value::Array(path_values.clone()),
                            "costs" => Value::Array(found.costs.iter().map(|c| json!(c)).collect()),
                            _ => Value::Null,
                        };
                        row.insert(*var, v);
                    }
                    out.push(row);
                }
                Ok(out)
            }
            BoundOp::Wcc { graph, outputs, .. } => {
                let mut out = Vec::new();
                for row in rows {
                    check_deadline_named(
                        self.deadline,
                        "gds.wcc.stream",
                        "the WCC rounds were aborted between rounds",
                    )?;
                    let gname = eval_string(graph, &row, self.schema, self.params, self.bindings)
                        .ok_or_else(|| {
                        "procedure `gds.wcc.stream`: graph name is not a string".to_string()
                    })?;
                    let g = self.graphs.get(&gname).cloned().ok_or_else(|| {
                        format!(
                            "procedure `gds.wcc.stream`: unknown graph `{gname}` \
                             (projections are statement-scoped)"
                        )
                    })?;
                    let labels = self.wcc_labels(&gname, &g).await?;
                    for (node_id, component_id) in labels.iter() {
                        let mut row = row.clone();
                        for (canonical, _, var, _) in outputs {
                            let v = match canonical.as_str() {
                                "nodeId" => node_id.clone(),
                                "componentId" => component_id.clone(),
                                _ => Value::Null,
                            };
                            row.insert(*var, v);
                        }
                        out.push(row);
                    }
                }
                Ok(out)
            }
            _ => unreachable!("host_op on a non-host op"),
        }
    }

    /// Weakly connected components of a registered projection (#1688):
    /// labels live in per-statement ClickHouse scratch tables — never
    /// the user's own tables — and iterate there (min-propagation +
    /// pointer jump per round) while this server only collects each
    /// round's changed count and enforces deadline/cap between rounds.
    /// The scratch tables are dropped on every exit this code controls
    /// (success, error, deadline); a panic mid-rounds cannot run an
    /// async drop, so the tables' 1-hour TTL reaps those leftovers.
    /// Results are cached per graph for the statement (later input
    /// rows cross with the same component table).
    async fn wcc_labels(
        &mut self,
        gname: &str,
        g: &Arc<Graph>,
    ) -> Result<Arc<Vec<(Value, Value)>>, String> {
        let proc = "gds.wcc.stream";
        if matches!(dialect(), SqlDialect::Databricks) {
            return Err(format!(
                "procedure `{proc}`: not supported on Databricks (its scratch \
                 tables would be Delta tables, a different storage story; \
                 run WCC on ClickHouse)"
            ));
        }
        let scratch = validate_scratch_database(&self.scratch_database)?;
        if let Some(cached) = self.wcc_cache.get(gname) {
            return Ok(cached.clone());
        }
        let (node_sql, node_shape) =
            projection_sql(self.schema, self.params, self.options, &g.node_query)?;
        let node_col = single_id_column(&node_shape, "node query")?;
        let (rel_sql, rel_shape) =
            projection_sql(self.schema, self.params, self.options, &g.rel_query)?;
        let (src_col, dst_col) = rel_endpoint_columns(&rel_shape)?;
        // The scratch type is the projection's own discovered id type,
        // never a guess: DESCRIBE both projection queries in ClickHouse
        // (a multi-label UNION's columns DESCRIBE as `Dynamic`; those
        // resolve to their single runtime type — see
        // `resolve_column_type`).
        let node_type = resolve_column_type(self.executor, &node_sql, &node_col).await?;
        let id_ty = match &node_type {
            // An empty Dynamic column has no values to mis-cast; any
            // supported type would do, so the empty graph picks UInt64.
            None => ScratchIdType {
                raw: "UInt64".to_string(),
                seg: SegType::UInt,
            },
            Some(t) => scratch_id_type(t)?,
        };
        self.wcc_output_ty = Some(id_ty.seg_type());
        let mut rel_types: Vec<String> = Vec::new();
        for col in [&src_col, &dst_col] {
            if let Some(t) = resolve_column_type(self.executor, &rel_sql, col).await? {
                rel_types.push(t);
            }
        }
        if !rel_types.iter().all(|t| rel_type_compatible(&id_ty.raw, t)) {
            return Err(format!(
                "procedure `{proc}`: relationship endpoint types {:?} do not \
                 match the node id type `{}` (both directions must join \
                 against the node ids; refusing instead of guessing a cast)",
                rel_types, id_ty.raw
            ));
        }
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let tables = [
            format!("labels_{suffix}"),
            format!("labels_{suffix}_p"),
            format!("labels_{suffix}_s"),
        ];
        let qualified: Vec<String> = tables
            .iter()
            .map(|t| format!("{}.{}", quote_ident(&scratch), quote_ident(t)))
            .collect();
        // Endpoints are cast to the scratch id type here: a
        // multi-label UNION's endpoints are `Dynamic`, which cannot
        // GROUP BY or join typed columns. `accurateCastOrNull` reads
        // NULL for a value the cast cannot represent (an endpoint
        // outside the projection's id range), and the rounds' joins
        // then ignore that edge instead of erroring the statement.
        let src_cast = format!(
            "accurateCastOrNull({}, '{}')",
            quote_ident(&src_col),
            id_ty.raw
        );
        let dst_cast = format!(
            "accurateCastOrNull({}, '{}')",
            quote_ident(&dst_col),
            id_ty.raw
        );
        let edges = format!(
            "(SELECT {src_cast} AS src, {dst_cast} AS dst FROM ({rel_sql}) \
             UNION ALL \
             SELECT {dst_cast} AS src, {src_cast} AS dst FROM ({rel_sql}))",
            src_cast = src_cast,
            dst_cast = dst_cast,
            rel_sql = rel_sql,
        );
        let outcome = self
            .wcc_run_scratch(
                &scratch, &qualified, &id_ty.raw, &node_sql, &node_col, &edges,
            )
            .await;
        // Drop-guard: every exit path above (success, SQL error,
        // deadline, cap) drops all three tables before returning.
        let mut cleanup_err: Option<String> = None;
        for table in &qualified {
            let sql = format!("DROP TABLE IF EXISTS {table}");
            if let Err(e) = self.executor.execute_json(&sql, None).await {
                if cleanup_err.is_none() {
                    cleanup_err = Some(e.to_string());
                }
            }
        }
        let labels = match (outcome, cleanup_err) {
            (Ok(labels), None) => labels,
            (Ok(_), Some(e)) => {
                return Err(format!(
                    "procedure `{proc}`: scratch cleanup failed ({e}); \
                     leftovers carry a 1-hour TTL and are reaped by ClickHouse"
                ));
            }
            (Err(e), _) => return Err(e),
        };
        let labels = Arc::new(labels);
        self.wcc_cache.insert(gname.to_string(), labels.clone());
        Ok(labels)
    }

    /// One scratch execution: create the database and label tables,
    /// initialise label = id, then rounds of min-propagation and
    /// pointer jumping until a round changes nothing. The caller owns
    /// dropping the tables; this fn only writes inside them.
    async fn wcc_run_scratch(
        &self,
        scratch: &str,
        tables: &[String],
        id_type: &str,
        node_sql: &str,
        node_col: &str,
        edges: &str,
    ) -> Result<Vec<(Value, Value)>, String> {
        let proc = "gds.wcc.stream";
        let (cur, prop, stage) = (&tables[0], &tables[1], &tables[2]);
        let exec = |sql: String| {
            let executor = self.executor;
            async move {
                executor
                    .execute_json(&sql, None)
                    .await
                    .map_err(|e: ExecutorError| e.to_string())
            }
        };
        exec(format!(
            "CREATE DATABASE IF NOT EXISTS {}",
            quote_ident(scratch)
        ))
        .await?;
        for table in tables {
            exec(format!(
                "CREATE TABLE {table} (node_id {id_type}, label_id {id_type}, \
                 created_at DateTime DEFAULT now()) \
                 ENGINE = MergeTree ORDER BY node_id \
                 TTL created_at + INTERVAL 1 HOUR DELETE"
            ))
            .await?;
        }
        let col = quote_ident(node_col);
        exec(format!(
            "INSERT INTO {cur} (node_id, label_id) /* wcc:init */ \
             SELECT DISTINCT {col} AS node_id, {col} AS label_id \
             FROM ({node_sql}) WHERE {col} IS NOT NULL"
        ))
        .await?;
        let cap = self.limits.max_wcc_rounds;
        let mut rounds = 0usize;
        let mut last_changed: i64 = 0;
        loop {
            check_deadline_named(
                self.deadline,
                proc,
                "the WCC rounds were aborted between rounds; scratch tables are dropped",
            )?;
            if rounds >= cap {
                return Err(format!(
                    "procedure `{proc}`: iteration cap of {cap} rounds reached \
                     after {rounds} rounds without converging \
                     (last round changed {last_changed} labels; scratch \
                     tables are dropped)"
                ));
            }
            rounds += 1;
            // (1) Min-propagation: a node's label becomes the smallest
            // label among itself and its (both-direction) neighbours.
            exec(format!("TRUNCATE TABLE {prop}")).await?;
            exec(format!(
                "INSERT INTO {prop} (node_id, label_id) /* wcc:min-propagation */ \
                 SELECT c.node_id AS node_id, \
                   CASE WHEN nb.l IS NULL OR c.label_id <= nb.l \
                     THEN c.label_id ELSE nb.l END AS label_id \
                 FROM {cur} AS c \
                 LEFT JOIN (\
                   SELECT e.src AS node_id, min(c2.label_id) AS l \
                   FROM {edges} AS e \
                   JOIN {cur} AS c2 ON c2.node_id = e.dst \
                   GROUP BY e.src) AS nb ON nb.node_id = c.node_id"
            ))
            .await?;
            // (2) Pointer jump: label := label[label], a self-join on
            // the label value in the one unified label table — it
            // resolves across source labels because every node's label
            // row lives in that same table, whatever label the node
            // came from. This is the shortcut that collapses chains
            // from O(length) rounds to O(log length).
            exec(format!("TRUNCATE TABLE {stage}")).await?;
            exec(format!(
                "INSERT INTO {stage} (node_id, label_id) /* wcc:pointer-jump */ \
                 SELECT a.node_id AS node_id, \
                   coalesce(b.label_id, a.label_id) AS label_id \
                 FROM {prop} AS a \
                 LEFT JOIN {prop} AS b ON b.node_id = a.label_id"
            ))
            .await?;
            let changed_rows = exec(format!(
                "SELECT /* wcc:changed */ count() AS changed \
                 FROM {cur} AS c JOIN {stage} AS s ON s.node_id = c.node_id \
                 WHERE c.label_id != s.label_id"
            ))
            .await?;
            let changed = changed_rows
                .first()
                .and_then(|row| match row {
                    Value::Object(obj) => obj
                        .values()
                        .find_map(|v| v.as_i64().or_else(|| v.as_u64().map(|u| u as i64))),
                    _ => None,
                })
                .unwrap_or_default();
            last_changed = changed;
            exec(format!("TRUNCATE TABLE {cur}")).await?;
            exec(format!(
                "INSERT INTO {cur} (node_id, label_id) \
                 SELECT node_id, label_id FROM {stage}"
            ))
            .await?;
            if changed == 0 {
                break;
            }
        }
        let rows = exec(format!(
            "SELECT /* wcc:final */ node_id AS nodeId, label_id AS componentId \
             FROM {cur} ORDER BY node_id"
        ))
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let Value::Object(obj) = row else { continue };
            out.push((
                obj.get("nodeId").cloned().unwrap_or(Value::Null),
                obj.get("componentId").cloned().unwrap_or(Value::Null),
            ));
        }
        Ok(out)
    }

    /// Register a projection: fetch its node ids once (bounded), then
    /// either load its edges once as CSR — a small graph, or one whose
    /// relationship query cannot be frontier-filtered — or leave them
    /// behind the query for the rounds search to fetch per frontier.
    async fn fetch_graph(
        &self,
        node_query: &BoundStatement,
        rel_query: &BoundStatement,
    ) -> Result<Graph, String> {
        check_deadline(self.deadline)?;
        let node_rows = run_query(
            self.schema,
            self.executor,
            self.params,
            self.options,
            node_query,
        )
        .await?;
        check_deadline(self.deadline)?;
        let limits = self.limits;
        let nodes = tokio::task::spawn_blocking(move || build_node_index(&node_rows, limits))
            .await
            .map_err(|e| {
                format!("procedure `gds.graph.project.cypher`: node indexing panicked: {e}")
            })??;
        let weighted = rel_query.columns.len() >= 3;
        let filterable = frontier_filterable(rel_query);
        let load_once = nodes.len() <= limits.small_graph_nodes || filterable.is_none();
        let edges = if load_once {
            let rel_rows = run_query(
                self.schema,
                self.executor,
                self.params,
                self.options,
                rel_query,
            )
            .await?;
            check_deadline(self.deadline)?;
            GraphEdges::Loaded(Arc::new(
                load_edges_blocking(nodes.clone(), rel_rows, weighted, limits).await?,
            ))
        } else {
            let (source_expr, target_expr) = filterable.expect("filterable checked above");
            GraphEdges::Lazy(Box::new(LazyEdges {
                rel_query: Arc::new(rel_query.clone()),
                weighted,
                source_expr,
                target_expr,
            }))
        };
        Ok(Graph {
            nodes,
            edges,
            node_query: Arc::new(node_query.clone()),
            rel_query: Arc::new(rel_query.clone()),
        })
    }

    /// One dijkstra search over a registered graph, in rounds. A lazy
    /// graph whose edges a round cannot represent as a frontier filter
    /// loads once here (bounded) and is cached loaded for later rows.
    async fn search(
        &mut self,
        gname: &str,
        g: &Arc<Graph>,
        src: u32,
        dst: u32,
    ) -> Result<Option<FoundPath>, String> {
        check_deadline(self.deadline)?;
        // A lazy graph that stayed lazy (large, filterable at project)
        // searches by SQL rounds; one that must load (small graphs were
        // loaded at project; this covers a registry graph a later row
        // meets unloaded) loads now through the same provider fallback.
        match &g.edges {
            GraphEdges::Loaded(loaded) => {
                let mut provider = LoadedProvider(loaded.clone());
                bidirectional(
                    &mut provider,
                    &g.nodes,
                    src,
                    dst,
                    self.deadline,
                    &self.limits,
                )
                .await
            }
            GraphEdges::Lazy(lazy) => {
                let (rel_query, weighted, source_expr, target_expr) = (
                    &lazy.rel_query,
                    lazy.weighted,
                    &lazy.source_expr,
                    &lazy.target_expr,
                );
                let mut provider = SqlProvider {
                    schema: self.schema,
                    executor: self.executor,
                    params: self.params,
                    options: self.options,
                    deadline: self.deadline,
                    limits: self.limits,
                    rel_query: rel_query.clone(),
                    weighted,
                    source_expr: source_expr.clone(),
                    target_expr: target_expr.clone(),
                    nodes: g.nodes.clone(),
                    fetched: 0,
                    loaded: None,
                };
                let found = bidirectional(
                    &mut provider,
                    &g.nodes,
                    src,
                    dst,
                    self.deadline,
                    &self.limits,
                )
                .await?;
                if let Some(loaded) = provider.loaded.take() {
                    // Replace the registry entry; the caller's clone
                    // keeps the same nodes alive for its output row.
                    self.graphs.insert(
                        gname.to_string(),
                        Arc::new(Graph {
                            nodes: g.nodes.clone(),
                            edges: GraphEdges::Loaded(loaded),
                            node_query: g.node_query.clone(),
                            rel_query: g.rel_query.clone(),
                        }),
                    );
                }
                Ok(found)
            }
        }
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
        BoundOp::Unwind { var, .. } | BoundOp::RowId { var, .. } => {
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
        BoundOp::Dijkstra { outputs, .. } | BoundOp::Wcc { outputs, .. } => {
            for (_, bound, var, _) in outputs {
                insert(scope, bound.clone(), *var);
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
        | BoundOp::RowId { input, .. }
        | BoundOp::Dijkstra { input, .. }
        | BoundOp::Wcc { input, .. } => collect_defs(input, out),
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
        SegType::UInt => if spark { "BIGINT" } else { "UInt64" }.to_string(),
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
        SegType::UInt => {
            if v.as_u64().is_some()
                || v.as_i64().is_some_and(|i| i >= 0)
                || v.as_f64().is_some_and(|f| f.fract() == 0.0 && f >= 0.0)
            {
                Ok(())
            } else {
                refuse("an unsigned integer")
            }
        }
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
/// first carried value. ClickHouse reads all rows from one literal
/// ([`literal_input_cte`]; one SELECT per row UNION ALLed blows the
/// optimizer limit at a few thousand rows); Databricks keeps the per-row
/// SELECTs. The empty relation types its columns from the declarations.
/// Every value is verified against its declared type first.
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
            // ClickHouse refuses NULL as a type that is not Nullable, even in
            // a relation of no rows.
            .map(|(c, t)| match spark {
                true => format!("CAST(NULL AS {t}) AS {c}"),
                false => format!("defaultValueOfTypeName('{t}') AS {c}"),
            })
            .collect();
        return Ok(format!("SELECT {} WHERE false", sels.join(", ")));
    }
    if !spark {
        return literal_input_cte(&columns, vars, rows, names);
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

/// The ClickHouse `__cg_in` body: every row in one text literal, cast to
/// the types `input_cte` declared. `format(JSONEachRow, …)` would read as
/// well, but a table function that is not `values` needs the grant `CREATE
/// TEMPORARY TABLE`, which a user that may only read does not have. The
/// cast refuses a value that is not of its type, but reads a NULL as the
/// type's default, so a NULL is refused here, by its variable's name.
fn literal_input_cte(
    columns: &[(String, String)],
    vars: &[(VarId, SegType)],
    rows: &[Row],
    names: &HashMap<VarId, String>,
) -> Result<String, String> {
    fn cell(v: Option<&Value>, name: &str) -> Result<String, String> {
        fn has_null(v: &Value) -> bool {
            match v {
                Value::Null => true,
                Value::Array(items) => items.iter().any(has_null),
                _ => false,
            }
        }
        match v {
            Some(v) if !has_null(v) => Ok(seg_literal(v)),
            _ => Err(format!(
                "variable `{name}` cannot be carried across a host segment: its \
                 value is NULL and cannot be typed as the declared non-nullable type"
            )),
        }
    }
    let mut tuples = Vec::with_capacity(rows.len());
    for row in rows {
        let mut cells = Vec::with_capacity(columns.len());
        for (var, _) in vars {
            let name = names.get(var).cloned().unwrap_or_else(|| var.name());
            let part_prefix = format!("{}__", var.name());
            let parts = columns
                .iter()
                .filter(|(c, _)| c.starts_with(&part_prefix))
                .count();
            if parts == 0 {
                cells.push(cell(row.get(var), &name)?);
                continue;
            }
            let ids = seg_node(row.get(var)).map_or_else(Vec::new, |(_, ids)| ids);
            for i in 0..parts {
                cells.push(cell(ids.get(i), &name)?);
            }
        }
        tuples.push(format!("({})", cells.join(",")));
    }
    let types: Vec<&str> = columns.iter().map(|(_, t)| t.as_str()).collect();
    let selected: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, (c, _))| format!("__cg_row.{} AS {c}", i + 1))
        .collect();
    Ok(format!(
        "SELECT {} FROM (SELECT arrayJoin(CAST({} AS Array(Tuple({})))) AS __cg_row)",
        selected.join(", "),
        crate::utils::sql_literal::string_value_to_sql_literal(&format!("[{}]", tuples.join(","))),
        types.join(", ")
    ))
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

/// Validate the `CLICKGRAPH_SCRATCH_DATABASE` value before it is ever
/// interpolated into DDL: a plain (single-segment) identifier only —
/// the operator's env var is still never trusted with the statement
/// text. Empty names the setting as the refusal's cause.
fn validate_scratch_database(name: &str) -> Result<String, String> {
    let t = name.trim();
    if t.is_empty() {
        return Err(
            "procedure `gds.wcc.stream`: CLICKGRAPH_SCRATCH_DATABASE is not set \
             (WCC labels live in ClickHouse scratch tables, which need a \
             dedicated database the server user may CREATE/INSERT/DROP in; \
             set CLICKGRAPH_SCRATCH_DATABASE to enable it)"
                .to_string(),
        );
    }
    let mut chars = t.chars();
    let first = chars.next().expect("non-empty checked above");
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(format!(
            "procedure `gds.wcc.stream`: CLICKGRAPH_SCRATCH_DATABASE value \
             `{t}` is not a plain database identifier \
             ([A-Za-z_][A-Za-z0-9_]*); refusing to interpolate it"
        ));
    }
    Ok(t.to_string())
}

fn quote_ident(name: &str) -> String {
    crate::clickhouse_query_generator::quote_identifier(name)
}

/// Lower a projection subquery to its SQL text and result shape (the
/// `run_query` lowering, without executing it): WCC splices this SQL
/// into ClickHouse as a subquery instead of fetching its rows here.
fn projection_sql(
    schema: &GraphSchema,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
    stmt: &BoundStatement,
) -> Result<(String, Vec<ResultColumn>), String> {
    let lowered = lower_statement(stmt, schema, options)
        .map_err(|e| format!("{e} [projection subquery: {:?}]", stmt.plan))?;
    let sql = crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(
        lowered.plan.clone(),
    );
    let sql = substitute(&sql, params)?;
    Ok((sql, lowered.shape))
}

/// The one physical column a projection id query returns: a plain
/// value or an `id(n)` column. A whole-node or multi-column shape is
/// a multi-part identity WCC cannot order — refused by name.
fn single_id_column(shape: &[ResultColumn], what: &str) -> Result<String, String> {
    let proc = "gds.wcc.stream";
    if shape.len() != 1 {
        return Err(format!(
            "procedure `{proc}`: {what} must return exactly one id column, \
             got {} column(s)",
            shape.len()
        ));
    }
    let col = &shape[0];
    match &col.kind {
        // `ElementIdNumber` is id() over several labels (#1383): the
        // column holds the same element-id number the user reads back
        // from id() itself, in the same space on both projection
        // queries, so it rounds and outputs consistently.
        ResultKind::Value | ResultKind::NodeId { .. } | ResultKind::ElementIdNumber => {}
        other => {
            return Err(format!(
                "procedure `{proc}`: {what} returns a {other:?}, not a plain \
                 node id; composite (multi-part) node ids are not supported \
                 by gds.wcc.stream"
            ));
        }
    }
    if col.columns.len() != 1 {
        return Err(format!(
            "procedure `{proc}`: {what} returns a multi-part node id \
             ({} columns); composite ids are not supported by gds.wcc.stream",
            col.columns.len()
        ));
    }
    Ok(col.columns[0].1.clone())
}

/// A relationship query's source/target physical columns, each a plain
/// value column like the node query's id.
fn rel_endpoint_columns(shape: &[ResultColumn]) -> Result<(String, String), String> {
    let proc = "gds.wcc.stream";
    if !(2..=3).contains(&shape.len()) {
        return Err(format!(
            "procedure `{proc}`: relationship query must return source and \
             target (and optionally a weight)"
        ));
    }
    Ok((
        single_id_column(&shape[0..1], "relationship query")?,
        single_id_column(&shape[1..2], "relationship query")?,
    ))
}

/// `DESCRIBE (<sql>)` through the executor: `[{name, type, …}]` rows.
/// Types are matched by output column name, falling back to position.
async fn describe_column_types(
    executor: &dyn QueryExecutor,
    sql: &str,
    columns: &[String],
) -> Result<Vec<String>, String> {
    let rows = executor
        .execute_json(&format!("DESCRIBE ({sql})"), None)
        .await
        .map_err(|e: ExecutorError| e.to_string())?;
    let mut out = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        let ty = rows.iter().find_map(|row| {
            let Value::Object(obj) = row else { return None };
            let by_name = obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| *n == col.as_str())
                .and_then(|_| obj.get("type").and_then(Value::as_str));
            by_name.or_else(|| {
                rows.get(i).and_then(|r| {
                    let Value::Object(o) = r else { return None };
                    o.get("type").and_then(Value::as_str)
                })
            })
        });
        out.push(
            ty.ok_or_else(|| {
                format!(
                    "procedure `gds.wcc.stream`: ClickHouse DESCRIBE returned \
                     no type for column `{col}`"
                )
            })?
            .to_string(),
        );
    }
    Ok(out)
}

async fn describe_column_type(
    executor: &dyn QueryExecutor,
    sql: &str,
    column: &str,
) -> Result<String, String> {
    Ok(describe_column_types(executor, sql, &[column.to_string()])
        .await?
        .into_iter()
        .next()
        .expect("one column asked"))
}

/// A projection column's concrete ClickHouse type: its `DESCRIBE`
/// type, except `Dynamic` (what a multi-label UNION's id column
/// DESCRIBEs as in ClickHouse 25.8, its arms CAST to Dynamic),
/// which resolves to the column's single runtime type via
/// `dynamicType`. Several runtime types refuse loudly (ids of
/// mixed types have no minimum), and an empty Dynamic column —
/// an empty projection — resolves to `None` (no values exist to
/// type).
async fn resolve_column_type(
    executor: &dyn QueryExecutor,
    sql: &str,
    column: &str,
) -> Result<Option<String>, String> {
    let described = describe_column_type(executor, sql, column).await?;
    if described != "Dynamic" {
        return Ok(Some(described));
    }
    let col = quote_ident(column);
    let rows = executor
        .execute_json(
            &format!(
                "SELECT DISTINCT dynamicType({col}) AS t FROM ({sql}) \
                 WHERE {col} IS NOT NULL"
            ),
            None,
        )
        .await
        .map_err(|e: ExecutorError| e.to_string())?;
    let mut types: Vec<String> = Vec::new();
    for row in &rows {
        if let Value::Object(obj) = row {
            if let Some(t) = obj.get("t").and_then(Value::as_str) {
                if !types.iter().any(|x| x == t) {
                    types.push(t.to_string());
                }
            }
        }
    }
    match types.len() {
        0 => Ok(None),
        1 => Ok(Some(types.into_iter().next().expect("one type"))),
        _ => Err(format!(
            "procedure `gds.wcc.stream`: column `{column}` holds several \
             runtime types {types:?}; node ids of mixed types have no \
             minimum, so WCC refuses instead of ordering across types"
        )),
    }
}

/// A promotable scratch id type: the discovered ClickHouse type of
/// the projection's node column, unwrapped, when `gds.wcc.stream`
/// can order and output it exactly. Anything else (Float, Date,
/// Decimal, Tuple/composite, wide ints whose JSON form loses digits)
/// refuses loudly by type name.
struct ScratchIdType {
    raw: String,
    seg: SegType,
}

impl ScratchIdType {
    fn seg_type(&self) -> SegType {
        self.seg.clone()
    }
}

fn scratch_id_type(discovered: &str) -> Result<ScratchIdType, String> {
    let raw = unwrap_wrapper(discovered);
    let seg = match raw.as_str() {
        "UInt8" | "UInt16" | "UInt32" | "UInt64" => SegType::UInt,
        "Int8" | "Int16" | "Int32" | "Int64" => SegType::Int,
        "String" => SegType::Str,
        _ => {
            return Err(format!(
                "procedure `gds.wcc.stream`: node id type `{discovered}` is \
                 not supported (supported: Int8/16/32/64, UInt8/16/32/64, \
                 String; composite/multi-part and other id types refuse \
                 loudly instead of being ordered by guesswork)"
            ));
        }
    };
    Ok(ScratchIdType { raw, seg })
}

/// Strip one `Nullable(…)` / `LowCardinality(…)` wrapper, if present.
fn unwrap_wrapper(ty: &str) -> String {
    let t = ty.trim();
    for prefix in ["Nullable(", "LowCardinality("] {
        if let Some(inner) = t.strip_prefix(prefix).and_then(|s| s.strip_suffix(')')) {
            return inner.trim().to_string();
        }
    }
    t.to_string()
}

/// Whether a relationship endpoint type can join against scratch ids
/// of the given node type without a guessing cast: integer families
/// join each other in ClickHouse, text joins text.
fn rel_type_compatible(node_type: &str, rel_type: &str) -> bool {
    let rel = unwrap_wrapper(rel_type);
    let integer = |t: &str| {
        matches!(
            t,
            "Int8"
                | "Int16"
                | "Int32"
                | "Int64"
                | "Int128"
                | "Int256"
                | "UInt8"
                | "UInt16"
                | "UInt32"
                | "UInt64"
                | "UInt128"
                | "UInt256"
        )
    };
    match node_type {
        "String" => rel == "String" || rel.starts_with("FixedString("),
        _ => integer(node_type) && integer(&rel),
    }
}

/// Lower and run one projection subquery, returning its JSON rows
/// re-keyed positionally (`"0"`, `"1"`, …) in shape order.
async fn run_query(
    schema: &GraphSchema,
    executor: &dyn QueryExecutor,
    params: &HashMap<String, Value>,
    options: &crate::bound_plan::lower::LowerOptions,
    stmt: &BoundStatement,
) -> Result<Vec<Value>, String> {
    let lowered = lower_statement(stmt, schema, options)
        .map_err(|e| format!("{e} [projection subquery: {:?}]", stmt.plan))?;
    let sql = crate::clickhouse_query_generator::to_sql_query::render_plan_to_sql_plain(
        lowered.plan.clone(),
    );
    let sql = substitute(&sql, params)?;
    let rows = executor
        .execute_json(&sql, None)
        .await
        .map_err(|e: ExecutorError| e.to_string())?;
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

/// Intern a projection's node rows: dedup by id key, ordered by id so
/// a node's integer index compares as its id does. Over the node
/// limit is a loud error naming the limit and the count, never a
/// truncation.
fn build_node_index(rows: &[Value], limits: SegmentLimits) -> Result<NodeIndex, String> {
    let mut by_key: HashMap<String, Value> = HashMap::new();
    for row in rows {
        let Value::Object(obj) = row else { continue };
        let Some((_, id)) = obj.iter().next() else {
            continue;
        };
        by_key.entry(id_key(id)).or_insert_with(|| id.clone());
        if by_key.len() > limits.max_nodes {
            return Err(format!(
                "procedure `gds.graph.project.cypher`: projection holds more than {} nodes \
                 (host-segment limit {} nodes; refusing instead of truncating)",
                by_key.len(),
                limits.max_nodes
            ));
        }
    }
    let mut ids: Vec<Value> = by_key.into_values().collect();
    ids.sort_by(cmp_id);
    let index_of: HashMap<String, u32> = ids
        .iter()
        .enumerate()
        .map(|(i, v)| (id_key(v), i as u32))
        .collect();
    Ok(NodeIndex {
        inner: Arc::new(NodeIndexInner { ids, index_of }),
    })
}

/// Validate one edge weight: a number, finite and non-negative —
/// anything else refuses loudly by name, as the load-once path always
/// did (Dijkstra cannot price a negative edge).
fn edge_weight(w: Option<f64>) -> Result<f64, String> {
    let w = w.ok_or_else(|| {
        "procedure `gds.graph.project.cypher`: relationship weight is not a number".to_string()
    })?;
    if !w.is_finite() || w < 0.0 {
        return Err(format!(
            "procedure `gds.graph.project.cypher`: relationship weight {w} is not a \
             non-negative finite number"
        ));
    }
    Ok(w)
}

/// The `(source, target, weight)` of one re-keyed relationship row,
/// interned; an end outside the projection drops the edge, as the
/// load-once fetch always did.
fn row_edge(
    row: &Value,
    nodes: &NodeIndex,
    weighted: bool,
) -> Result<Option<(u32, u32, f64)>, String> {
    let Value::Object(obj) = row else {
        return Ok(None);
    };
    let (Some(src_v), Some(dst_v)) = (obj.get("0"), obj.get("1")) else {
        return Ok(None);
    };
    let (Some(src), Some(dst)) = (nodes.index_of_value(src_v), nodes.index_of_value(dst_v)) else {
        return Ok(None);
    };
    let w = if weighted {
        edge_weight(obj.get("2").and_then(Value::as_f64))?
    } else {
        1.0
    };
    Ok(Some((src, dst, w)))
}

/// Build a loaded graph's CSR (both directions, parallel edges folded
/// to their smallest weight) from relationship rows. Over the edge
/// limit is a loud error naming the limit and the count.
fn build_loaded(
    nodes: &NodeIndex,
    rows: &[Value],
    weighted: bool,
    limits: SegmentLimits,
) -> Result<LoadedGraph, String> {
    let mut folded: HashMap<(u32, u32), f64> = HashMap::new();
    for row in rows {
        let Some((src, dst, w)) = row_edge(row, nodes, weighted)? else {
            continue;
        };
        let e = folded.entry((src, dst)).or_insert(w);
        *e = e.min(w);
        if folded.len() > limits.max_edges {
            return Err(format!(
                "procedure `gds.graph.project.cypher`: projection holds more than {} edges \
                 (host-segment limit {} edges; refusing instead of truncating)",
                folded.len(),
                limits.max_edges
            ));
        }
    }
    let mut edges: Vec<(u32, u32, f64)> = folded.into_iter().map(|((s, t), w)| (s, t, w)).collect();
    edges.sort_by_key(|(s, t, _)| (*s, *t));
    let n = nodes.len();
    let (mut offsets, mut targets, mut weights) = (vec![0u32; n + 1], Vec::new(), Vec::new());
    for (s, t, w) in &edges {
        targets.push(*t);
        weights.push(*w);
        offsets[*s as usize + 1] += 1;
    }
    for i in 1..n + 1 {
        offsets[i] += offsets[i - 1];
    }
    // The second pass only counted; rebuild order-aligned slices.
    let (mut rev_offsets, mut rev_targets, mut rev_weights) = (
        vec![0u32; n + 1],
        Vec::with_capacity(edges.len()),
        Vec::with_capacity(edges.len()),
    );
    for (_, t, _) in &edges {
        rev_offsets[*t as usize + 1] += 1;
    }
    for i in 1..n + 1 {
        rev_offsets[i] += rev_offsets[i - 1];
    }
    let mut cursor: Vec<u32> = rev_offsets[..n].to_vec(); // per-target write positions
    rev_targets.resize(edges.len(), 0);
    rev_weights.resize(edges.len(), 0.0);
    for (s, t, w) in &edges {
        let slot = cursor[*t as usize] as usize;
        rev_targets[slot] = *s;
        rev_weights[slot] = *w;
        cursor[*t as usize] += 1;
    }
    Ok(LoadedGraph {
        offsets,
        targets,
        weights,
        rev_offsets,
        rev_targets,
        rev_weights,
    })
}

/// `build_loaded` off the async workers: interning and sorting a
/// whole projection is the long local work the review names.
async fn load_edges_blocking(
    nodes: NodeIndex,
    rows: Vec<Value>,
    weighted: bool,
    limits: SegmentLimits,
) -> Result<LoadedGraph, String> {
    tokio::task::spawn_blocking(move || build_loaded(&nodes, &rows, weighted, limits))
        .await
        .map_err(|e| format!("procedure `gds.graph.project.cypher`: edge loading panicked: {e}"))?
}

/// Whether a relationship query can take a frontier filter cheaply:
/// its plan is a projection over a plain match chain (no `WITH`, no
/// aggregation, no `UNION`) — filtering its rows after the match,
/// before the projection, keeps exactly the edges the frontier needs.
/// Anything else (an aggregate over the whole graph, say) loads once.
/// Returns the projection's source and target expressions.
fn frontier_filterable(rel_query: &BoundStatement) -> Option<(LogicalExpr, LogicalExpr)> {
    let BoundOp::Project { input, projection } = &rel_query.plan else {
        return None;
    };
    if projection.items.len() < 2 || projection.items.iter().any(|i| i.aggregate) {
        return None;
    }
    fn plain(op: &BoundOp) -> bool {
        match op {
            BoundOp::Unit | BoundOp::Input { .. } => true,
            BoundOp::Match { input, .. } | BoundOp::Filter { input, .. } => plain(input),
            _ => false,
        }
    }
    if !plain(input) {
        return None;
    }
    Some((
        projection.items[0].expr.clone(),
        projection.items[1].expr.clone(),
    ))
}

/// A bound-plan literal for a frontier id value, when one spells
/// faithfully (integers within `i64`, finite floats, strings, bools);
/// `None` makes the round fall back to loading the edges once.
fn value_literal(v: &Value) -> Option<Literal> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(Literal::Integer(i))
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).ok().map(Literal::Integer)
            } else {
                n.as_f64().filter(|f| f.is_finite()).map(Literal::Float)
            }
        }
        Value::String(s) => Some(Literal::String(s.clone())),
        Value::Bool(b) => Some(Literal::Boolean(*b)),
        _ => None,
    }
}

/// The relationship query with a frontier filter spliced in: the
/// outermost `MATCH` of its chain takes an `IN` predicate on the
/// source (forward) or target (backward) expression, so the filter
/// renders in the query's own `WHERE` — not a whole-table fetch
/// filtered after the fact.
fn frontier_filtered(
    rel_query: &BoundStatement,
    expr: &LogicalExpr,
    frontier_ids: &[Value],
) -> Option<BoundStatement> {
    let mut literals = Vec::new();
    for v in frontier_ids {
        if v.is_null() {
            continue;
        }
        literals.push(LogicalExpr::Literal(value_literal(v)?));
    }
    if literals.is_empty() {
        return None;
    }
    let predicate = LogicalExpr::OperatorApplicationExp(
        crate::query_planner::logical_expr::OperatorApplication {
            operator: crate::query_planner::logical_expr::Operator::In,
            operands: vec![expr.clone(), LogicalExpr::List(literals)],
        },
    );
    fn add_pred(op: &BoundOp, pred: &LogicalExpr) -> Option<BoundOp> {
        match op {
            BoundOp::Match {
                input,
                optional,
                pattern,
                predicate,
                introduces,
            } => {
                let combined = match predicate {
                    Some(p) => LogicalExpr::OperatorApplicationExp(
                        crate::query_planner::logical_expr::OperatorApplication {
                            operator: crate::query_planner::logical_expr::Operator::And,
                            operands: vec![p.clone(), pred.clone()],
                        },
                    ),
                    None => pred.clone(),
                };
                Some(BoundOp::Match {
                    input: input.clone(),
                    optional: *optional,
                    pattern: pattern.clone(),
                    predicate: Some(combined),
                    introduces: introduces.clone(),
                })
            }
            BoundOp::Filter { input, predicate } => Some(BoundOp::Filter {
                input: Box::new(add_pred(input, pred)?),
                predicate: predicate.clone(),
            }),
            _ => None,
        }
    }
    let BoundOp::Project { input, projection } = &rel_query.plan else {
        return None;
    };
    let mut stmt = rel_query.clone();
    stmt.plan = BoundOp::Project {
        input: Box::new(add_pred(input, &predicate)?),
        projection: projection.clone(),
    };
    Some(stmt)
}

/// One search's answer: node indexes and their cumulative costs.
#[derive(Debug)]
struct FoundPath {
    nodes: Vec<u32>,
    costs: Vec<f64>,
}

/// Where a search gets the edges of the frontier it is about to
/// expand, in original direction: `out_edges` returns edges leaving
/// the frontier, `in_edges` edges entering it.
#[async_trait]
trait EdgeProvider {
    async fn out_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String>;
    async fn in_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String>;
}

/// Edges served from a loaded CSR, one `spawn_blocking` slice at a
/// time so a hub node's slice never blocks the async workers.
struct LoadedProvider(Arc<LoadedGraph>);

#[async_trait]
impl EdgeProvider for LoadedProvider {
    async fn out_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String> {
        let graph = self.0.clone();
        let frontier: Vec<u32> = frontier.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            for node in frontier {
                for (t, w) in csr_row(&graph.offsets, &graph.targets, &graph.weights, node) {
                    out.push((node, t, w));
                }
            }
            out
        })
        .await
        .map_err(|e| format!("dijkstra edge expansion panicked: {e}"))
    }

    async fn in_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String> {
        let graph = self.0.clone();
        let frontier: Vec<u32> = frontier.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            for node in frontier {
                for (s, w) in csr_row(
                    &graph.rev_offsets,
                    &graph.rev_targets,
                    &graph.rev_weights,
                    node,
                ) {
                    out.push((s, node, w));
                }
            }
            out
        })
        .await
        .map_err(|e| format!("dijkstra edge expansion panicked: {e}"))
    }
}

/// Edges fetched frontier-by-frontier: each round runs the
/// relationship query with its `IN` frontier filter in the SQL. A
/// frontier whose ids no literal spells falls back to loading the
/// edges once (bounded, cached for the rest of the search).
struct SqlProvider<'a> {
    schema: &'a GraphSchema,
    executor: &'a dyn QueryExecutor,
    params: &'a HashMap<String, Value>,
    options: &'a crate::bound_plan::lower::LowerOptions,
    deadline: Option<Instant>,
    limits: SegmentLimits,
    rel_query: Arc<BoundStatement>,
    weighted: bool,
    source_expr: LogicalExpr,
    target_expr: LogicalExpr,
    nodes: NodeIndex,
    fetched: usize,
    loaded: Option<Arc<LoadedGraph>>,
}

impl SqlProvider<'_> {
    async fn fetch(
        &mut self,
        frontier: &[u32],
        forward: bool,
    ) -> Result<Vec<(u32, u32, f64)>, String> {
        check_deadline(self.deadline)?;
        if let Some(loaded) = &self.loaded {
            let mut p = LoadedProvider(loaded.clone());
            return if forward {
                p.out_edges(frontier).await
            } else {
                p.in_edges(frontier).await
            };
        }
        let ids: Vec<Value> = frontier.iter().map(|n| self.nodes.id(*n).clone()).collect();
        let expr = if forward {
            &self.source_expr
        } else {
            &self.target_expr
        };
        let Some(stmt) = frontier_filtered(&self.rel_query, expr, &ids) else {
            // No faithful literal for some frontier id (or an empty
            // frontier): load the edges once instead of guessing.
            let rows = run_query(
                self.schema,
                self.executor,
                self.params,
                self.options,
                &self.rel_query,
            )
            .await?;
            check_deadline(self.deadline)?;
            let loaded =
                load_edges_blocking(self.nodes.clone(), rows, self.weighted, self.limits).await?;
            self.loaded = Some(Arc::new(loaded));
            let mut p = LoadedProvider(self.loaded.clone().expect("just loaded"));
            return if forward {
                p.out_edges(frontier).await
            } else {
                p.in_edges(frontier).await
            };
        };
        // The frontier holds the graph's own ids, never ids the server gave.
        let raw_ids = crate::bound_plan::lower::LowerOptions {
            id_lookup: None,
            ..self.options.clone()
        };
        let rows = run_query(self.schema, self.executor, self.params, &raw_ids, &stmt).await?;
        check_deadline(self.deadline)?;
        self.fetched += rows.len();
        if self.fetched > self.limits.max_edges {
            return Err(format!(
                "procedure `gds.shortestPath.dijkstra.stream`: search fetched more than {} \
                 edges (host-segment limit {} edges; refusing instead of holding them all)",
                self.fetched, self.limits.max_edges
            ));
        }
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Some(e) = row_edge(row, &self.nodes, self.weighted)? {
                out.push(e);
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl EdgeProvider for SqlProvider<'_> {
    async fn out_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String> {
        self.fetch(frontier, true).await
    }

    async fn in_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String> {
        self.fetch(frontier, false).await
    }
}

/// A cost that orders: total order on the float, then the node index.
#[derive(Clone, Copy, PartialEq)]
struct QueueEntry {
    cost: f64,
    node: u32,
}

impl Eq for QueueEntry {}
impl PartialOrd for QueueEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for QueueEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cost
            .total_cmp(&other.cost)
            .then_with(|| self.node.cmp(&other.node))
    }
}

/// Bidirectional Dijkstra in rounds over `provider` (the maintainer's
/// #1585 design): each round settles the cheapest frontier batch on
/// one side — fetching only that batch's edges — and the search stops
/// when the cheapest open node on each side sums to at least the best
/// complete path found (`mu`). Distances live in integer-indexed
/// arrays with previous-node pointers; no queue entry carries a path.
async fn bidirectional<P: EdgeProvider>(
    provider: &mut P,
    nodes: &NodeIndex,
    src: u32,
    dst: u32,
    deadline: Option<Instant>,
    _limits: &SegmentLimits,
) -> Result<Option<FoundPath>, String> {
    if src == dst {
        return Ok(Some(FoundPath {
            nodes: vec![src],
            costs: vec![0.0],
        }));
    }
    let n = nodes.len();
    let (inf, none) = (f64::INFINITY, u32::MAX);
    let mut dist_f = vec![inf; n];
    let mut dist_b = vec![inf; n];
    let mut prev_f = vec![none; n];
    let mut prev_b = vec![none; n];
    let mut prev_wf = vec![0.0f64; n];
    let mut prev_wb = vec![0.0f64; n];
    let mut settled_f = vec![false; n];
    let mut settled_b = vec![false; n];
    let mut heap_f = BinaryHeap::new();
    let mut heap_b = BinaryHeap::new();
    dist_f[src as usize] = 0.0;
    heap_f.push(std::cmp::Reverse(QueueEntry {
        cost: 0.0,
        node: src,
    }));
    dist_b[dst as usize] = 0.0;
    heap_b.push(std::cmp::Reverse(QueueEntry {
        cost: 0.0,
        node: dst,
    }));
    let mut mu = inf;
    let mut meet: Option<(u32, u32, f64)> = None; // (forward end, backward end, edge weight)

    fn clean_top(
        heap: &mut BinaryHeap<std::cmp::Reverse<QueueEntry>>,
        dist: &[f64],
        settled: &[bool],
    ) -> Option<f64> {
        loop {
            let top = heap.peek()?;
            let e = top.0;
            if settled[e.node as usize] || dist[e.node as usize] != e.cost {
                heap.pop();
                continue;
            }
            return Some(e.cost);
        }
    }
    fn settle_batch(
        heap: &mut BinaryHeap<std::cmp::Reverse<QueueEntry>>,
        dist: &[f64],
        settled: &mut [bool],
        cost: f64,
    ) -> Vec<u32> {
        let mut batch = Vec::new();
        while let Some(top) = heap.peek() {
            let e = top.0;
            if settled[e.node as usize] || dist[e.node as usize] != e.cost {
                heap.pop();
                continue;
            }
            if e.cost != cost {
                break;
            }
            heap.pop();
            settled[e.node as usize] = true;
            batch.push(e.node);
        }
        batch
    }

    loop {
        check_deadline(deadline)?;
        let (Some(top_f), Some(top_b)) = (
            clean_top(&mut heap_f, &dist_f, &settled_f),
            clean_top(&mut heap_b, &dist_b, &settled_b),
        ) else {
            break;
        };
        if top_f + top_b >= mu {
            break;
        }
        if top_f <= top_b {
            let batch = settle_batch(&mut heap_f, &dist_f, &mut settled_f, top_f);
            if batch.is_empty() {
                break;
            }
            let edges = provider.out_edges(&batch).await?;
            check_deadline(deadline)?;
            for (u, v, w) in edges {
                let du = dist_f[u as usize];
                let nd = du + w;
                if nd < dist_f[v as usize] {
                    dist_f[v as usize] = nd;
                    prev_f[v as usize] = u;
                    prev_wf[v as usize] = w;
                    heap_f.push(std::cmp::Reverse(QueueEntry { cost: nd, node: v }));
                }
                if dist_b[v as usize] < inf {
                    let cand = du + w + dist_b[v as usize];
                    if cand < mu {
                        mu = cand;
                        meet = Some((u, v, w));
                    }
                }
            }
        } else {
            let batch = settle_batch(&mut heap_b, &dist_b, &mut settled_b, top_b);
            if batch.is_empty() {
                break;
            }
            let edges = provider.in_edges(&batch).await?;
            check_deadline(deadline)?;
            for (u, v, w) in edges {
                let dv = dist_b[v as usize];
                let nd = dv + w;
                if nd < dist_b[u as usize] {
                    dist_b[u as usize] = nd;
                    prev_b[u as usize] = v;
                    prev_wb[u as usize] = w;
                    heap_b.push(std::cmp::Reverse(QueueEntry { cost: nd, node: u }));
                }
                if dist_f[u as usize] < inf {
                    let cand = dist_f[u as usize] + w + dv;
                    if cand < mu {
                        mu = cand;
                        meet = Some((u, v, w));
                    }
                }
            }
        }
    }

    let Some((meet_f, meet_b, meet_w)) = meet else {
        return Ok(None);
    };
    let _ = mu;
    // Reconstruct src..meet_f, the meet edge, then meet_b..dst.
    let mut path: Vec<u32> = Vec::new();
    let mut weights: Vec<f64> = Vec::new();
    let mut cur = meet_f;
    loop {
        path.push(cur);
        if cur == src {
            break;
        }
        let p = prev_f[cur as usize];
        if p == none {
            return Err("dijkstra reconstruction lost the source chain".to_string());
        }
        weights.push(prev_wf[cur as usize]);
        cur = p;
    }
    path.reverse();
    weights.reverse();
    path.push(meet_b);
    weights.push(meet_w);
    let mut cur = meet_b;
    loop {
        if cur == dst {
            break;
        }
        let p = prev_b[cur as usize];
        if p == none {
            return Err("dijkstra reconstruction lost the target chain".to_string());
        }
        weights.push(prev_wb[cur as usize]);
        path.push(p);
        cur = p;
    }
    let mut costs = vec![0.0];
    let mut acc = 0.0;
    for w in &weights {
        acc += w;
        costs.push(acc);
    }
    Ok(Some(FoundPath { nodes: path, costs }))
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

    thread_local! {
        /// Every SQL string the fake was handed, for stage assertions. Per
        /// thread: a `#[tokio::test]` runs on its own, so tests that run at
        /// the same time don't clear or add to each other's record.
        static RECORDED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    fn recorded_sqls() -> Vec<String> {
        RECORDED.with_borrow(|sqls| sqls.clone())
    }

    /// A fake CH: canned projection relations, canned exported prefix
    /// rows, and a canned final row (spliced stages are asserted by the
    /// SQL they were handed).
    struct Fake {
        prefix_row: Value,
        /// Artificial latency on relationship fetches (timeout test).
        delay: Duration,
    }

    impl Default for Fake {
        fn default() -> Self {
            Fake {
                // Export aliases are the exported variables' generated
                // names; cover the numbering variants the tests bind.
                prefix_row: json!({"v0": 1, "v1": 3, "v2": 1, "v3": 3, "v4": 1}),
                delay: Duration::ZERO,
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
            RECORDED.with_borrow_mut(|sqls| sqls.push(sql.to_string()));
            if sql.contains("__cg_in") {
                return Ok(vec![json!({"c": 5.0})]);
            }
            if sql.contains("user_follows_test") {
                if !self.delay.is_zero() {
                    tokio::time::sleep(self.delay).await;
                }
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

    #[tokio::test]
    async fn dijkstra_picks_the_cheapest_path_with_early_exit() {
        // (kept name; the search is the bidirectional rounds core now)
        let nodes = node_index_of(&[1, 2, 3]);
        let mut provider = MapProvider::new(vec![(1, 2, 2.0), (2, 3, 3.0), (1, 3, 9.0)]);
        let found = bidirectional(&mut provider, &nodes, 0, 2, None, &SegmentLimits::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.nodes, [0, 1, 2]);
        assert_eq!(found.costs, [0.0, 2.0, 5.0]);
        let mut provider = MapProvider::new(vec![(1, 2, 2.0), (2, 3, 3.0), (1, 3, 9.0)]);
        assert!(
            bidirectional(&mut provider, &nodes, 2, 0, None, &SegmentLimits::default())
                .await
                .unwrap()
                .is_none()
        );
        let mut provider = MapProvider::new(vec![]);
        let self_path = bidirectional(&mut provider, &nodes, 1, 1, None, &SegmentLimits::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(self_path.nodes, [1]);
        assert_eq!(self_path.costs, [0.0]);
    }

    fn node_index_of(ids: &[i64]) -> NodeIndex {
        let rows: Vec<Value> = ids.iter().map(|i| json!({"0": i})).collect();
        build_node_index(&rows, SegmentLimits::default()).unwrap()
    }

    /// A rounds provider over a canned edge list (ids as values),
    /// recording every frontier it was asked to expand.
    struct MapProvider {
        edges: Vec<(i64, i64, f64)>,
        calls: Vec<(bool, Vec<u32>)>,
        nodes: NodeIndex,
    }

    impl MapProvider {
        fn new(edges: Vec<(i64, i64, f64)>) -> Self {
            let mut ids: Vec<i64> = edges.iter().flat_map(|(a, b, _)| [*a, *b]).collect();
            ids.sort_unstable();
            ids.dedup();
            let nodes = node_index_of(&ids);
            Self {
                edges,
                calls: Vec::new(),
                nodes,
            }
        }

        fn idx(&self, id: i64) -> u32 {
            self.nodes.index_of_value(&json!(id)).unwrap()
        }
    }

    #[async_trait]
    impl EdgeProvider for MapProvider {
        async fn out_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String> {
            self.calls.push((true, frontier.to_vec()));
            Ok(self
                .edges
                .iter()
                .filter(|(a, _, _)| frontier.contains(&self.idx(*a)))
                .map(|(a, b, w)| (self.idx(*a), self.idx(*b), *w))
                .collect())
        }

        async fn in_edges(&mut self, frontier: &[u32]) -> Result<Vec<(u32, u32, f64)>, String> {
            self.calls.push((false, frontier.to_vec()));
            Ok(self
                .edges
                .iter()
                .filter(|(_, b, _)| frontier.contains(&self.idx(*b)))
                .map(|(a, b, w)| (self.idx(*a), self.idx(*b), *w))
                .collect())
        }
    }

    async fn search_ids(
        edges: Vec<(i64, i64, f64)>,
        src: i64,
        dst: i64,
    ) -> (Option<FoundPath>, MapProvider) {
        let mut provider = MapProvider::new(edges);
        let (s, t) = (provider.idx(src), provider.idx(dst));
        let nodes = provider.nodes.clone();
        let found = bidirectional(&mut provider, &nodes, s, t, None, &SegmentLimits::default())
            .await
            .unwrap();
        (found, provider)
    }

    fn path_ids(provider: &MapProvider, found: &FoundPath) -> Vec<i64> {
        found
            .nodes
            .iter()
            .map(|n| provider.nodes.id(*n).as_i64().unwrap())
            .collect()
    }

    /// Rounds: a search whose answer is one hop out never expands the
    /// expensive rest of the graph — the only fetch is the source's.
    #[tokio::test]
    async fn rounds_fetch_only_the_frontier_they_expand() {
        let (found, provider) = search_ids(
            vec![
                (1, 2, 1.0),
                (1, 3, 50.0),
                (3, 4, 1.0),
                (4, 5, 1.0),
                (5, 2, 1.0),
            ],
            1,
            2,
        )
        .await;
        let found = found.unwrap();
        assert_eq!(found.costs, [0.0, 1.0]);
        assert_eq!(provider.calls, vec![(true, vec![provider.idx(1)])]);
    }

    /// A node first reached dearly in an early round is re-reached
    /// cheaply by a later round before it settles, and the path
    /// prices through the cheaper arrival.
    #[tokio::test]
    async fn a_node_reached_again_in_a_later_round_prices_cheaper() {
        let (found, provider) = search_ids(
            vec![
                (1, 2, 10.0),
                (1, 3, 1.0),
                (3, 2, 1.0),
                (2, 4, 1.0),
                (1, 4, 20.0),
            ],
            1,
            4,
        )
        .await;
        let found = found.unwrap();
        assert_eq!(path_ids(&provider, &found), [1, 3, 2, 4]);
        assert_eq!(found.costs, [0.0, 1.0, 2.0, 3.0]);
    }

    /// Bidirectional stop-condition edges: equal-cost alternatives
    /// (either middle node is a shortest path) and a zero-weight
    /// chain (same-cost batches must still terminate).
    #[tokio::test]
    async fn bidirectional_stop_on_ties_and_zero_weights() {
        let (found, provider) = search_ids(
            vec![(1, 2, 1.0), (1, 3, 1.0), (2, 4, 1.0), (3, 4, 1.0)],
            1,
            4,
        )
        .await;
        let found = found.unwrap();
        assert_eq!(*found.costs.last().unwrap(), 2.0);
        let ids = path_ids(&provider, &found);
        assert!(ids == [1, 2, 4] || ids == [1, 3, 4], "path {ids:?}");
        assert_eq!(found.costs.len(), found.nodes.len());

        let (found, provider) = search_ids(vec![(1, 2, 0.0), (2, 3, 0.0), (1, 3, 5.0)], 1, 3).await;
        let found = found.unwrap();
        assert_eq!(path_ids(&provider, &found), [1, 2, 3]);
        assert_eq!(found.costs, [0.0, 0.0, 0.0]);
    }

    /// Rounds agree with an independent textbook Dijkstra on a
    /// generated graph, for several pairs: same total cost, and the
    /// returned path prices edge-by-edge to that cost.
    #[tokio::test]
    async fn rounds_match_an_independent_dijkstra_on_a_generated_graph() {
        let mut seed: u64 = 0x5eed_1234;
        let mut next = move || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as u32
        };
        let mut edges: Vec<(i64, i64, f64)> = Vec::new();
        for i in 1..200i64 {
            for _ in 0..3 {
                let to = 1 + (next() % 199) as i64;
                if to != i {
                    edges.push((i, to, 1.0 + (next() % 9) as f64));
                }
            }
            edges.push((i, i + 1, 3.0));
        }
        let adj: HashMap<i64, Vec<(i64, f64)>> = {
            let mut m: HashMap<i64, Vec<(i64, f64)>> = HashMap::new();
            for (a, b, w) in &edges {
                m.entry(*a).or_default().push((*b, *w));
            }
            m
        };
        let reference = |src: i64, dst: i64| -> Option<f64> {
            let mut dist: HashMap<i64, f64> = HashMap::new();
            let mut heap: BinaryHeap<std::cmp::Reverse<(usize, i64)>> = BinaryHeap::new();
            dist.insert(src, 0.0);
            heap.push(std::cmp::Reverse((0, src)));
            while let Some(std::cmp::Reverse((_, u))) = heap.pop() {
                let du = dist[&u];
                if u == dst {
                    return Some(du);
                }
                if let Some(es) = adj.get(&u) {
                    for (v, w) in es {
                        let nd = du + w;
                        if nd < *dist.get(v).unwrap_or(&f64::INFINITY) {
                            dist.insert(*v, nd);
                            heap.push(std::cmp::Reverse((nd as usize, *v)));
                        }
                    }
                }
            }
            None
        };
        for (src, dst) in [(1, 200), (7, 150), (199, 3), (42, 42), (100, 101)] {
            let (found, provider) = search_ids(edges.clone(), src, dst).await;
            match (reference(src, dst), found) {
                (None, None) => {}
                // The reference heap keys on whole costs, so compare
                // within its rounding; generated weights are integral.
                (Some(want), Some(got)) => {
                    assert_eq!(
                        got.costs.last().copied(),
                        Some(want),
                        "pair {src}->{dst}: rounds {:?} != reference {want}",
                        got.costs
                    );
                    let ids = path_ids(&provider, &got);
                    assert_eq!(ids.first(), Some(&src));
                    assert_eq!(ids.last(), Some(&dst));
                    let wsum: f64 = ids
                        .windows(2)
                        .map(|w| {
                            edges
                                .iter()
                                .filter(|(a, b, _)| *a == w[0] && *b == w[1])
                                .map(|(_, _, x)| *x)
                                .fold(f64::INFINITY, f64::min)
                        })
                        .sum();
                    assert_eq!(
                        wsum, want,
                        "pair {src}->{dst} path {ids:?} does not price out"
                    );
                }
                (want, got) => panic!("pair {src}->{dst}: reference {want:?}, rounds {got:?}"),
            }
        }
    }

    /// A negative (or non-numeric) weight refuses loudly at edge
    /// ingestion — Dijkstra cannot price it.
    #[test]
    fn a_negative_weight_refuses_loudly() {
        let nodes = node_index_of(&[1, 2]);
        let rows = vec![json!({"0": 1, "1": 2, "2": -1.0})];
        match build_loaded(&nodes, &rows, true, SegmentLimits::default()) {
            Err(e) if e.contains("non-negative") => {}
            other => panic!("expected loud negative-weight refusal, got {other:?}"),
        }
        let rows = vec![json!({"0": 1, "1": 2, "2": "heavy"})];
        match build_loaded(&nodes, &rows, true, SegmentLimits::default()) {
            Err(e) if e.contains("is not a number") => {}
            other => panic!("expected loud non-numeric-weight refusal, got {other:?}"),
        }
    }

    /// The held-state limits refuse loudly, naming limit and count.
    #[test]
    fn held_nodes_and_edges_refuse_over_the_limit() {
        let limits = SegmentLimits {
            max_nodes: 2,
            max_edges: 1,
            small_graph_nodes: 0,
            max_wcc_rounds: 256,
        };
        let rows: Vec<Value> = [1, 2, 3].iter().map(|i| json!({"0": i})).collect();
        match build_node_index(&rows, limits) {
            Err(e) if e.contains("limit 2 nodes") => {}
            other => panic!("expected node-limit refusal, got {other:?}"),
        }
        let nodes = node_index_of(&[1, 2, 3]);
        let rows = vec![
            json!({"0": 1, "1": 2, "2": 1.0}),
            json!({"0": 2, "1": 3, "2": 1.0}),
        ];
        match build_loaded(&nodes, &rows, true, limits) {
            Err(e) if e.contains("limit 1 edges") => {}
            other => panic!("expected edge-limit refusal, got {other:?}"),
        }
    }
    #[test]
    fn segmented_futures_are_send() {
        fn assert_send<F: Send>(_: &F) {}
        let schema = social();
        let fake = Fake::default();
        let params: HashMap<String, Value> = HashMap::new();
        let options = crate::bound_plan::lower::LowerOptions::default();
        let f1 = run_if_segmented(
            "MATCH (a:User) RETURN a",
            &schema,
            &fake,
            &params,
            &options,
            None,
        );
        assert_send(&f1);
        let (_, stmt) =
            crate::open_cypher_parser::clause_list::parse_clause_statement("RETURN 1 AS x")
                .unwrap();
        let bound = bind_statement(&stmt, &schema).unwrap();
        let f2 = execute_statement(&bound, &schema, &fake, &params, &options, None);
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
            None,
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
            None,
        )
        .await
    }

    /// The caller's ClickHouse role is on every query a segment sends: the
    /// stage before it, both projections, the search rounds, the stage after.
    #[tokio::test]
    async fn every_query_of_a_segment_runs_as_the_callers_role() {
        type Seen = std::sync::Mutex<Vec<(Option<String>, String, Vec<(String, String)>)>>;
        struct Roles {
            fake: Fake,
            seen: Seen,
        }
        #[async_trait]
        impl QueryExecutor for Roles {
            async fn execute_json(
                &self,
                sql: &str,
                role: Option<&str>,
            ) -> Result<Vec<Value>, ExecutorError> {
                let seen = (role.map(str::to_string), sql.to_string(), Vec::new());
                self.seen.lock().unwrap().push(seen);
                self.fake.execute_json(sql, role).await
            }
            async fn execute_json_with_settings(
                &self,
                sql: &str,
                role: Option<&str>,
                settings: &[(String, String)],
            ) -> Result<Vec<Value>, ExecutorError> {
                let seen = (role.map(str::to_string), sql.to_string(), settings.to_vec());
                self.seen.lock().unwrap().push(seen);
                self.fake
                    .execute_json_with_settings(sql, role, settings)
                    .await
            }
            async fn execute_text(
                &self,
                sql: &str,
                format: &str,
                role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                self.fake.execute_text(sql, format, role).await
            }
        }
        let schema = social();
        let q = format!(
            "MATCH (a:User), (b:User) {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost RETURN totalCost AS c"
        );
        let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(&q).unwrap();
        let bound = bind_statement(&stmt, &schema).unwrap();
        for role in [Some("analyst"), None] {
            let roles = Roles {
                fake: Fake::default(),
                seen: Default::default(),
            };
            let options = crate::bound_plan::lower::LowerOptions::default();
            let params = HashMap::new();
            execute_statement(&bound, &schema, &roles, &params, &options, role)
                .await
                .unwrap();
            let seen = roles.seen.into_inner().unwrap();
            assert!(seen.len() >= 4, "{seen:?}");
            for (got, sql, _) in &seen {
                assert_eq!(got.as_deref(), role, "{sql}");
            }
            // The raised `max_query_size` rides only on the spliced
            // fan-in statement, sized past ClickHouse's 256KiB default.
            let raised: Vec<&String> = seen
                .iter()
                .filter(|(_, _, settings)| !settings.is_empty())
                .map(|(_, sql, _)| sql)
                .collect();
            assert_eq!(raised.len(), 1, "settings on: {raised:?}");
            assert!(raised[0].contains("__cg_in"), "{}", raised[0]);
            let settings: Vec<&(String, String)> =
                seen.iter().flat_map(|(_, _, s)| s.iter()).collect();
            assert_eq!(settings.len(), 1, "{settings:?}");
            assert_eq!(settings[0].0, "max_query_size");
            assert!(
                settings[0].1.parse::<usize>().unwrap_or(0) > 262_144,
                "{settings:?}"
            );
        }
    }

    /// Fix round 1 (Finding 1): carried float/bool/string variables cross
    /// a segment at their own types, never cast to a guessed Int.
    #[tokio::test]
    async fn carried_scalars_keep_their_types_across_a_segment() {
        RECORDED.with_borrow_mut(Vec::clear);
        let fake = Fake {
            prefix_row: json!({
                "v2": 1, "v3": 3,
                "v4": 1.5, "v5": true, "v6": "x",
            }),
            delay: Duration::ZERO,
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
        // One literal typed at each carried scalar's own type, never a
        // guessed Int cast.
        assert!(
            sql.contains("arrayJoin(CAST('[(") && !sql.contains("UNION ALL"),
            "fan-in is not one literal in:\n{sql}"
        );
        for ty in ["Float64", "Bool", "String"] {
            assert!(sql.contains(ty), "missing type `{ty}` in:\n{sql}");
        }
        for cell in ["1.5", "true", "''x''"] {
            assert!(sql.contains(cell), "missing payload `{cell}` in:\n{sql}");
        }
        assert!(
            !sql.contains("CAST(1.5 AS Int64)"),
            "float read as Int in:\n{sql}"
        );
    }

    /// Fix round 1 (Finding 1): a carried list of scalars crosses at its
    /// element type.
    #[tokio::test]
    async fn carried_list_of_ints_survives_a_segment() {
        RECORDED.with_borrow_mut(Vec::clear);
        let fake = Fake {
            prefix_row: json!({"v2": 1, "v3": 3, "v4": [1, 2]}),
            delay: Duration::ZERO,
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
            sql.contains("Array(Int64)") && sql.contains("[1, 2]"),
            "list not carried at its element type in:\n{sql}"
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
    async fn run_fake_with(
        q: &str,
        fake: &Fake,
        limits: SegmentLimits,
        deadline: Option<Instant>,
    ) -> Result<SegmentedResult, String> {
        run_fake_as(q, fake, limits, deadline, Default::default()).await
    }

    async fn run_fake_as(
        q: &str,
        fake: &Fake,
        limits: SegmentLimits,
        deadline: Option<Instant>,
        options: crate::bound_plan::lower::LowerOptions,
    ) -> Result<SegmentedResult, String> {
        let schema = social();
        let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(q)
            .unwrap_or_else(|e| panic!("parse {q}: {e:?}"));
        let bound = bind_statement(&stmt, &schema).unwrap_or_else(|e| panic!("bind {q}: {e}"));
        execute_statement_inner(
            &bound,
            &schema,
            fake,
            &HashMap::new(),
            &options,
            deadline,
            limits,
            resolve_scratch_database(&options),
        )
        .await
    }

    /// Rounds for a large graph (here: every graph, by a zero small
    /// threshold): relationship fetches carry the frontier `IN` list
    /// in their SQL, and no fetch is an unfiltered whole-table scan.
    #[tokio::test]
    async fn rounds_push_the_frontier_filter_into_the_relationship_query() {
        RECORDED.with_borrow_mut(Vec::clear);
        let limits = SegmentLimits {
            small_graph_nodes: 0,
            ..SegmentLimits::default()
        };
        let q = format!(
            "MATCH (a:User), (b:User) \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN totalCost AS c"
        );
        let result = run_fake_with(&q, &Fake::default(), limits, None)
            .await
            .unwrap();
        assert_eq!(result.rows, vec![json!({"c": 5.0})]);
        let sqls = recorded_sqls();
        let rel_sqls: Vec<&String> = sqls
            .iter()
            .filter(|s| s.contains("user_follows_test"))
            .collect();
        assert!(
            !rel_sqls.is_empty(),
            "no relationship fetch in:\n{}",
            sqls.join("\n")
        );
        // A one-node frontier renders as a single equality, a wider
        // one as an IN list; either way the filter is in the fetch's
        // own WHERE on a node id column.
        let filtered = rel_sqls.iter().all(|sql| {
            let where_part = sql.split("WHERE").nth(1).unwrap_or_default();
            where_part.contains("user_id")
                && (where_part.contains(" IN ") || where_part.contains(" = "))
        });
        assert!(
            filtered,
            "a relationship fetch without the frontier filter in:\n{}",
            sqls.join("\n")
        );
    }

    /// On the server `id(x) = 7` names the node the server numbered 7. A
    /// round's frontier holds the graph's own ids, so its fetch must not read
    /// them as the server's: one it never gave names no node, and the search
    /// would find no path.
    #[tokio::test]
    async fn rounds_read_the_frontier_as_the_graphs_own_ids() {
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = asked.clone();
        let options = crate::bound_plan::lower::LowerOptions {
            id_lookup: Some(crate::bound_plan::lower::IdLookup {
                node: std::sync::Arc::new(move |id| {
                    seen.lock().unwrap().push(id);
                    None
                }),
                element: std::sync::Arc::new(|_| None),
            }),
            ..Default::default()
        };
        let limits = SegmentLimits {
            small_graph_nodes: 0,
            ..SegmentLimits::default()
        };
        let q = format!(
            "MATCH (a:User), (b:User) \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN totalCost AS c"
        );
        let result = run_fake_as(&q, &Fake::default(), limits, None, options)
            .await
            .unwrap();
        assert_eq!(result.rows, vec![json!({"c": 5.0})]);
        assert_eq!(*asked.lock().unwrap(), Vec::<i64>::new());
    }

    /// `YIELD totalCost AS cost`: the bound (alias) name is `cost`, the
    /// canonical output is `totalCost`; the filled row must carry the
    /// cost under the alias — never a NULL the next stage casts.
    #[tokio::test]
    async fn an_aliased_dijkstra_yield_populates_its_output() {
        RECORDED.with_borrow_mut(Vec::clear);
        let q = format!(
            "MATCH (a:User), (b:User) \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost AS cost, path AS p \
             RETURN cost AS c"
        );
        run_fake(&q, &Fake::default()).await.unwrap();
        let sql = recorded_sqls().join("\n");
        assert!(
            sql.contains("5.0"),
            "aliased totalCost (5.0) never reached the next stage in:\n{sql}"
        );
        assert!(
            !sql.contains("NULL"),
            "aliased output was filled with NULL in:\n{sql}"
        );
    }

    /// The `__cg_in` fan-in is one typed literal (node id parts included),
    /// never one SELECT per row UNION ALLed (the optimizer-limit blowup at
    /// a few thousand rows), nor a table function, which needs a grant a
    /// user that may only read does not have.
    #[test]
    fn segment_input_is_one_literal() {
        let node = |id: i64| json!({"__seg_label": "User", "__seg_id": [id], "__seg_props": {}});
        let rows: Vec<Row> = vec![
            HashMap::from([
                (VarId(1), node(1)),
                (VarId(2), node(3)),
                (VarId(3), json!(5.0)),
            ]),
            HashMap::from([
                (VarId(1), node(3)),
                (VarId(2), node(1)),
                (VarId(3), json!(5.0)),
            ]),
        ];
        let got = input_cte(
            &[
                (VarId(1), SegType::Int),
                (VarId(2), SegType::Int),
                (VarId(3), SegType::Float),
            ],
            &rows,
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT __cg_row.1 AS v1__0, __cg_row.2 AS v2__0, __cg_row.3 AS v3 FROM \
             (SELECT arrayJoin(CAST('[(1,3,5.0),(3,1,5.0)]' AS \
             Array(Tuple(Int64, Int64, Float64)))) AS __cg_row)"
        );
        let null = vec![HashMap::from([(VarId(3), Value::Null)])];
        let err = input_cte(&[(VarId(3), SegType::Float)], &null, &HashMap::new()).unwrap_err();
        assert!(err.contains("its value is NULL"), "{err}");
    }

    /// No path is no row: the stage after the search reads a typed relation
    /// without rows, which ClickHouse refuses as `CAST(NULL AS Int64)`.
    #[test]
    fn an_empty_segment_input_is_typed_without_null() {
        let (cost, name) = (VarId(1), VarId(2));
        let got = input_cte(
            &[(cost, SegType::Float), (name, SegType::Str)],
            &[],
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT defaultValueOfTypeName('Float64') AS v1, \
             defaultValueOfTypeName('String') AS v2 WHERE false"
        );
    }

    /// A working timeout: with a 20ms deadline against a relationship
    /// fetch that takes 100ms, the search refuses timed-out between
    /// rounds instead of running to completion (measured in the
    /// assertion message; it returns after the in-flight fetch).
    #[tokio::test]
    async fn a_search_deadline_stops_between_rounds() {
        let limits = SegmentLimits {
            small_graph_nodes: 0,
            ..SegmentLimits::default()
        };
        let fake = Fake {
            delay: Duration::from_millis(100),
            ..Fake::default()
        };
        let q = format!(
            "MATCH (a:User), (b:User) \
             {PROJECT} \
             CALL gds.shortestPath.dijkstra.stream(graphName, \
               {{sourceNode: a, targetNode: b, relationshipWeightProperty: 'weight'}}) \
             YIELD totalCost \
             RETURN totalCost AS c"
        );
        let started = Instant::now();
        let deadline = Some(Instant::now() + Duration::from_millis(20));
        match run_fake_with(&q, &fake, limits, deadline).await {
            Err(e) if e.contains("timed out") => {
                let elapsed = started.elapsed();
                assert!(
                    elapsed < Duration::from_secs(5),
                    "deadline overshoot: {elapsed:?} for a 20ms deadline"
                );
            }
            other => panic!("expected a timed-out refusal, got {other:?}"),
        }
    }

    // ---- #1688: gds.wcc.stream over ClickHouse scratch tables ----

    const WCC_PROJECT: &str = "CALL gds.graph.project.cypher('g', \
        'MATCH (p:User) RETURN id(p) AS id', \
        'MATCH (x:User)-[:FOLLOWS]->(y:User) RETURN id(x) AS source, id(y) AS target, 1.0 AS weight') \
        YIELD graphName \
        CALL gds.wcc.stream(graphName) YIELD nodeId, componentId \
        RETURN nodeId AS nodeId, componentId AS componentId";

    /// Stub executor for the scratch rounds: DESCRIBE answers by table,
    /// changed-counts come from a queue, scratch DDL/DML is recorded,
    /// and an injected marker fails mid-rounds.
    struct WccFake {
        node_type: String,
        rel_type: String,
        dynamic_types: Vec<String>,
        changed: std::sync::Mutex<std::collections::VecDeque<i64>>,
        final_rows: Vec<Value>,
        fail_marker: Option<String>,
    }

    impl WccFake {
        fn new(changed: &[i64], final_rows: Vec<Value>) -> Self {
            Self {
                node_type: "UInt64".to_string(),
                rel_type: "UInt64".to_string(),
                dynamic_types: vec!["UInt64".to_string()],
                changed: std::sync::Mutex::new(changed.iter().copied().collect()),
                final_rows,
                fail_marker: None,
            }
        }
    }

    #[async_trait]
    impl QueryExecutor for WccFake {
        async fn execute_json(
            &self,
            sql: &str,
            _role: Option<&str>,
        ) -> Result<Vec<Value>, ExecutorError> {
            RECORDED.with_borrow_mut(|sqls| sqls.push(sql.to_string()));
            if let Some(marker) = &self.fail_marker {
                if sql.contains(marker.as_str()) {
                    return Err(ExecutorError::QueryFailed("injected wcc failure".into()));
                }
            }
            let trimmed = sql.trim_start();
            if trimmed.starts_with("DESCRIBE") {
                if sql.contains("user_follows_test") {
                    return Ok(vec![
                        json!({"name": "source", "type": self.rel_type}),
                        json!({"name": "target", "type": self.rel_type}),
                    ]);
                }
                return Ok(vec![json!({"name": "id", "type": self.node_type})]);
            }
            if sql.contains("dynamicType") {
                return Ok(self.dynamic_types.iter().map(|t| json!({"t": t})).collect());
            }
            if sql.contains("__cg_in") {
                return Ok(self.final_rows.clone());
            }
            if sql.contains("wcc:changed") {
                let n = self.changed.lock().unwrap().pop_front().unwrap_or_default();
                return Ok(vec![json!({"changed": n})]);
            }
            if sql.contains("wcc:final") {
                return Ok(self.final_rows.clone());
            }
            if sql.contains("user_follows_test") {
                return Ok(vec![
                    json!({"source": 1, "target": 2, "weight": 1.0}),
                    json!({"source": 2, "target": 3, "weight": 1.0}),
                ]);
            }
            if sql.contains("users_test")
                && (sql.contains("AS \"id\"") || sql.contains("AS `id`"))
                && !sql.contains("wcc:")
            {
                return Ok(vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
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

    async fn run_wcc(
        fake: &WccFake,
        scratch: &str,
        limits: SegmentLimits,
    ) -> Result<SegmentedResult, String> {
        let schema = social();
        let (_, stmt) =
            crate::open_cypher_parser::clause_list::parse_clause_statement(WCC_PROJECT).unwrap();
        let bound = bind_statement(&stmt, &schema).unwrap();
        execute_statement_inner(
            &bound,
            &schema,
            fake,
            &HashMap::new(),
            &crate::bound_plan::lower::LowerOptions::default(),
            None,
            limits,
            scratch.to_string(),
        )
        .await
    }

    fn count_sql(sqls: &[String], needle: &str) -> usize {
        sqls.iter().filter(|s| s.contains(needle)).count()
    }

    #[tokio::test]
    async fn wcc_rounds_in_scratch_stop_at_zero_changed_and_drop_every_table() {
        RECORDED.with_borrow_mut(Vec::clear);
        let fake = WccFake::new(
            &[2, 0],
            vec![
                json!({"nodeId": 1, "componentId": 1}),
                json!({"nodeId": 2, "componentId": 1}),
                json!({"nodeId": 3, "componentId": 3}),
            ],
        );
        let result = run_wcc(&fake, "cg_scratch", SegmentLimits::default())
            .await
            .unwrap();
        assert_eq!(
            result.rows,
            vec![
                json!({"nodeId": 1, "componentId": 1}),
                json!({"nodeId": 2, "componentId": 1}),
                json!({"nodeId": 3, "componentId": 3}),
            ],
            "{result:?}"
        );
        let sqls = recorded_sqls();
        let joined = sqls.join("\n");
        assert!(
            joined.contains("CREATE DATABASE IF NOT EXISTS") && joined.contains("cg_scratch"),
            "no scratch database create:\n{joined}"
        );
        let creates: Vec<&String> = sqls
            .iter()
            .filter(|s| s.trim_start().starts_with("CREATE TABLE"))
            .collect();
        assert_eq!(creates.len(), 3, "creates:\n{joined}");
        for create in &creates {
            assert!(
                create.contains("TTL created_at + INTERVAL 1 HOUR DELETE"),
                "no TTL:\n{create}"
            );
            assert!(
                create.contains("created_at DateTime DEFAULT now()"),
                "no created_at:\n{create}"
            );
            assert!(create.contains("UInt64"), "untyped scratch:\n{create}");
        }
        // Two rounds ran (changed 2, then 0), each with both steps.
        assert_eq!(count_sql(&sqls, "wcc:min-propagation"), 2, "\n{joined}");
        assert_eq!(count_sql(&sqls, "wcc:pointer-jump"), 2, "\n{joined}");
        assert_eq!(count_sql(&sqls, "wcc:changed"), 2, "\n{joined}");
        assert_eq!(count_sql(&sqls, "wcc:final"), 1, "\n{joined}");
        assert_eq!(count_sql(&sqls, "DROP TABLE"), 3, "\n{joined}");
    }

    #[tokio::test]
    async fn wcc_failure_mid_rounds_still_drops_scratch_tables() {
        RECORDED.with_borrow_mut(Vec::clear);
        let mut fake = WccFake::new(&[1, 1], vec![]);
        fake.fail_marker = Some("wcc:pointer-jump".to_string());
        match run_wcc(&fake, "cg_scratch", SegmentLimits::default()).await {
            Err(e) if e.contains("injected wcc failure") => {}
            other => panic!("expected injected failure, got {other:?}"),
        }
        let sqls = recorded_sqls();
        assert_eq!(
            count_sql(&sqls, "DROP TABLE"),
            3,
            "cleanup drops missing:\n{}",
            sqls.join("\n")
        );
        assert_eq!(count_sql(&sqls, "wcc:final"), 0);
    }

    #[tokio::test]
    async fn wcc_refuses_loudly_when_scratch_database_setting_is_off() {
        RECORDED.with_borrow_mut(Vec::clear);
        let fake = WccFake::new(&[0], vec![]);
        match run_wcc(&fake, "", SegmentLimits::default()).await {
            Err(e) if e.contains("CLICKGRAPH_SCRATCH_DATABASE") => {}
            other => panic!("expected setting refusal, got {other:?}"),
        }
        let sqls = recorded_sqls();
        assert_eq!(
            count_sql(&sqls, "CREATE TABLE"),
            0,
            "scratch written while off:\n{}",
            sqls.join("\n")
        );
        assert_eq!(count_sql(&sqls, "CREATE DATABASE"), 0);
    }

    #[tokio::test]
    async fn wcc_refuses_on_databricks_before_any_scratch_write() {
        RECORDED.with_borrow_mut(Vec::clear);
        let fake = WccFake::new(&[0], vec![]);
        let schema = social();
        let (_, stmt) =
            crate::open_cypher_parser::clause_list::parse_clause_statement(WCC_PROJECT).unwrap();
        let bound = bind_statement(&stmt, &schema).unwrap();
        let ctx = crate::server::query_context::QueryContext::new(None);
        let result = crate::server::query_context::with_query_context(ctx, async {
            crate::server::query_context::set_current_dialect(SqlDialect::Databricks);
            execute_statement_inner(
                &bound,
                &schema,
                &fake,
                &HashMap::new(),
                &crate::bound_plan::lower::LowerOptions::default(),
                None,
                SegmentLimits::default(),
                "cg_scratch".to_string(),
            )
            .await
        })
        .await;
        match result {
            Err(e) if e.contains("Databricks") => {}
            other => panic!("expected Databricks refusal, got {other:?}"),
        }
        assert_eq!(count_sql(&recorded_sqls(), "CREATE TABLE"), 0);
        assert_eq!(count_sql(&recorded_sqls(), "CREATE DATABASE"), 0);
    }

    #[tokio::test]
    async fn wcc_round_cap_is_loud_and_still_drops_tables() {
        RECORDED.with_borrow_mut(Vec::clear);
        let fake = WccFake::new(&[1, 1, 1], vec![]);
        let limits = SegmentLimits {
            max_wcc_rounds: 1,
            ..SegmentLimits::default()
        };
        match run_wcc(&fake, "cg_scratch", limits).await {
            Err(e) if e.contains("cap of 1 rounds") && e.contains("gds.wcc.stream") => {}
            other => panic!("expected loud round-cap refusal, got {other:?}"),
        }
        assert_eq!(count_sql(&recorded_sqls(), "DROP TABLE"), 3);
    }

    #[tokio::test]
    async fn wcc_uint64_ids_above_i64_are_exact_through_the_segment() {
        RECORDED.with_borrow_mut(Vec::clear);
        let big: u64 = 18_446_744_073_709_551_001;
        let fake = WccFake::new(&[0], vec![json!({"nodeId": big, "componentId": big})]);
        let result = run_wcc(&fake, "cg_scratch", SegmentLimits::default())
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1, "{result:?}");
        assert_eq!(result.rows[0]["nodeId"].as_u64(), Some(big), "{result:?}");
        assert_eq!(
            result.rows[0]["componentId"].as_u64(),
            Some(big),
            "{result:?}"
        );
        let sqls = recorded_sqls();
        let fan_in: Vec<&String> = sqls.iter().filter(|s| s.contains("__cg_in")).collect();
        assert!(
            fan_in
                .iter()
                .any(|s| s.contains("18446744073709551001") && s.contains("UInt64")),
            "big id lost or mistyped in fan-in:\n{}",
            sqls.join("\n")
        );
    }

    #[tokio::test]
    async fn wcc_refuses_unsupported_id_types_and_bad_scratch_names() {
        RECORDED.with_borrow_mut(Vec::clear);
        let mut fake = WccFake::new(&[0], vec![]);
        fake.node_type = "Tuple(UInt64, String)".to_string();
        match run_wcc(&fake, "cg_scratch", SegmentLimits::default()).await {
            Err(e) if e.contains("Tuple(UInt64, String)") => {}
            other => panic!("expected tuple refusal, got {other:?}"),
        }
        assert_eq!(count_sql(&recorded_sqls(), "CREATE TABLE"), 0);

        RECORDED.with_borrow_mut(Vec::clear);
        let fake = WccFake::new(&[0], vec![]);
        match run_wcc(&fake, "bad;name DROP TABLE x", SegmentLimits::default()).await {
            Err(e) if e.contains("CLICKGRAPH_SCRATCH_DATABASE") => {}
            other => panic!("expected name refusal, got {other:?}"),
        }
        assert_eq!(count_sql(&recorded_sqls(), "CREATE TABLE"), 0);
        assert_eq!(count_sql(&recorded_sqls(), "CREATE DATABASE"), 0);
    }

    #[tokio::test]
    async fn wcc_dynamic_id_columns_resolve_to_their_single_runtime_type() {
        // A multi-label UNION's id column DESCRIBEs as Dynamic
        // (ClickHouse 25.8): one runtime type resolves and runs;
        // several runtime types have no minimum and refuse loudly.
        RECORDED.with_borrow_mut(Vec::clear);
        let mut fake = WccFake::new(&[0], vec![json!({"nodeId": 1, "componentId": 1})]);
        fake.node_type = "Dynamic".to_string();
        fake.rel_type = "Dynamic".to_string();
        let result = run_wcc(&fake, "cg_scratch", SegmentLimits::default())
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1, "{result:?}");
        assert!(
            recorded_sqls().iter().any(|s| s.contains("dynamicType")),
            "runtime type was never probed"
        );

        RECORDED.with_borrow_mut(Vec::clear);
        let mut fake = WccFake::new(&[0], vec![]);
        fake.node_type = "Dynamic".to_string();
        fake.dynamic_types = vec!["UInt64".to_string(), "String".to_string()];
        match run_wcc(&fake, "cg_scratch", SegmentLimits::default()).await {
            Err(e) if e.contains("several runtime types") => {}
            other => panic!("expected mixed-type refusal, got {other:?}"),
        }
        assert_eq!(count_sql(&recorded_sqls(), "CREATE TABLE"), 0);
    }
}
