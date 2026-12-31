//! Types of the bound plan (P-4c S3, `docs/design/EXPLICIT_SCOPE.md` §4.3–4.5).
//!
//! Every variable occurrence the binder resolves becomes a [`VarId`]: one per
//! binding, unique in the statement. Expressions in the bound plan are
//! [`LogicalExpr`]s in which every variable has been renamed to its
//! [`VarId::name`] (`v1`, `v2`, ...). Because every name in a bound expression
//! is generated, a name IS its binding: no lookup after binding can confuse
//! two variables that the query spelled the same (a re-bound name after WITH,
//! a shadowing comprehension variable). The user's spelling is kept in the
//! binding table for result column names.

use std::collections::BTreeSet;

use crate::query_planner::logical_expr::LogicalExpr;

/// A binding: one variable, as introduced by one clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct VarId(pub u32);

impl VarId {
    /// The generated name every reference to this binding is renamed to.
    pub fn name(self) -> String {
        format!("v{}", self.0)
    }
}

impl std::fmt::Display for VarId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "v{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum BindingKind {
    /// A node. `labels` is the set of labels the node can have, after label
    /// inference (§4.7); an empty set means the pattern cannot match.
    Node { labels: BTreeSet<String> },
    /// A relationship; with `length` it is a variable-length relationship,
    /// which binds a LIST of relationships. An empty `types` set means no
    /// relationship can match; for a segment with minimum length 0 the
    /// zero-hop match (end = start) still stands.
    Rel {
        types: BTreeSet<String>,
        length: Option<(u32, Option<u32>)>,
    },
    /// A path variable (`p = ...`).
    Path,
    /// Any other value (a projected expression, an UNWIND element, a
    /// comprehension or reduce variable).
    Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BindingSource {
    /// Introduced by the pattern of the clause with this index.
    Pattern { clause: usize },
    /// Introduced by a WITH / RETURN projection; `of` is the binding a bare
    /// variable item passes through (`WITH a` / `WITH a AS b`).
    Projection { clause: usize, of: Option<VarId> },
    /// Introduced by UNWIND.
    Unwind { clause: usize },
    /// A comprehension, reduce or lambda variable (local to an expression).
    Local,
    /// The value of a subquery expression ([`Subquery`]): never referenced
    /// by name, only by the expression's placeholder.
    Subquery,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Binding {
    pub id: VarId,
    /// The user's name; `None` for an anonymous pattern element.
    pub name: Option<String>,
    pub kind: BindingKind,
    /// Introduced by OPTIONAL MATCH, or carried from such a binding.
    pub nullable: bool,
    pub source: BindingSource,
}

/// The variables visible at a point of a query: user name -> binding, in the
/// order they became visible (the order `*` expands to).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Scope {
    entries: Vec<(String, VarId)>,
}

impl Scope {
    pub fn lookup(&self, name: &str) -> Option<VarId> {
        self.entries
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, v)| *v)
    }
    pub fn insert(&mut self, name: &str, var: VarId) {
        if let Some(e) = self.entries.iter_mut().find(|(n, _)| n == name) {
            e.1 = var;
        } else {
            self.entries.push((name.to_string(), var));
        }
    }
    pub fn entries(&self) -> &[(String, VarId)] {
        &self.entries
    }
}

/// A MATCH or OPTIONAL MATCH pattern: its comma-separated parts.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundPattern {
    pub parts: Vec<PatternPart>,
}

/// One path of a pattern: `nodes[i] -rels[i]- nodes[i+1]`.
#[derive(Debug, Clone, PartialEq)]
pub struct PatternPart {
    pub path_var: Option<VarId>,
    pub shortest: Option<ShortestMode>,
    pub nodes: Vec<PatNode>,
    pub rels: Vec<PatRel>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShortestMode {
    Shortest,
    AllShortest,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PatNode {
    pub var: VarId,
    /// Labels written on this occurrence (`(a:User|Post)`: alternatives).
    pub labels: Vec<String>,
    /// Inline property map, values bound (`{name: $n}`).
    pub props: Vec<(String, LogicalExpr)>,
    /// The variable was already bound before this clause (an identity tie to
    /// the input).
    pub bound_before: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelDirection {
    /// `(a)-[r]->(b)`: r goes from the left node to the right node.
    Right,
    /// `(a)<-[r]-(b)`.
    Left,
    /// `(a)-[r]-(b)`.
    Either,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PatRel {
    pub var: VarId,
    pub types: Vec<String>,
    pub direction: RelDirection,
    pub length: Option<(u32, Option<u32>)>,
    pub props: Vec<(String, LogicalExpr)>,
    pub bound_before: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
    pub expr: LogicalExpr,
    pub descending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionKind {
    With,
    Return,
}

/// One projected column.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjItem {
    /// The binding this column becomes in the output scope.
    pub var: VarId,
    /// The column name (the alias, the variable, or the expression text).
    pub name: String,
    /// Bound in the INPUT scope.
    pub expr: LogicalExpr,
    /// Contains an aggregate function.
    pub aggregate: bool,
    /// Added by a correlated CALL body to keep an outer name visible, not
    /// written by the query (it is not a grouping key the query asked for).
    pub carried: bool,
}

/// WITH / RETURN: project (and aggregate), then sort, skip, limit, filter.
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    pub kind: ProjectionKind,
    pub distinct: bool,
    pub items: Vec<ProjItem>,
    /// Bound in the projected scope extended by the input scope (when the
    /// projection neither aggregates nor is DISTINCT); references to a
    /// projected expression are rewritten to its item's variable.
    pub order_by: Vec<SortKey>,
    pub skip: Option<i64>,
    pub limit: Option<i64>,
    /// A WITH's WHERE, evaluated after the LIMIT (#1311). Same scope as
    /// `order_by`.
    pub filter: Option<LogicalExpr>,
}

impl Projection {
    pub fn aggregates(&self) -> bool {
        self.items.iter().any(|i| i.aggregate)
    }
}

/// The declared type of a host-segment output (#1585 slice 2): what the
/// segment executor produces and what the next SQL stage's typing reads
/// of the variable (a map key's DOUBLE proof, a list's element type).
#[derive(Debug, Clone, PartialEq)]
pub enum SegType {
    Int,
    Float,
    Str,
    Bool,
    List(Box<SegType>),
}

impl SegType {
    /// The segment type a plain column type (`schema_types::KeyPartType`'s
    /// raw spelling) carries across a host segment, when it carries one
    /// faithfully: integer/uint, float/double, string/text, bool, and
    /// arrays of those. Anything else (dates, decimals, enums) declares
    /// none — carrying it would guess.
    pub fn from_plain_column(raw: &str) -> Option<SegType> {
        let l = raw.trim().to_ascii_lowercase();
        if let Some(inner) = l.strip_prefix("array(").and_then(|s| s.strip_suffix(')')) {
            return SegType::from_plain_column(inner).map(|t| SegType::List(Box::new(t)));
        }
        let t = match l.as_str() {
            s if s.starts_with("int") || s.starts_with("uint") => SegType::Int,
            s if s.starts_with("float") || s == "double" => SegType::Float,
            "string" | "text" => SegType::Str,
            "bool" | "boolean" => SegType::Bool,
            _ => return None,
        };
        Some(t)
    }
}

/// `gds.labelPropagation.stream` defaults, Neo4j-GDS-like: at most 10
/// iterations (its `maxIterations` default), stopping early when the
/// fraction of nodes that changed label in an iteration falls below
/// the tolerance (default `0.0001` of nodes).
pub const DEFAULT_LPA_MAX_ITERATIONS: u32 = 10;
pub const DEFAULT_LPA_TOLERANCE: f64 = 0.0001;
/// The hard cap on label-propagation iterations: a configured
/// `maxIterations` above it refuses loudly at bind, never runs.
pub const MAX_LPA_ITERATIONS: u32 = 100;

/// The bound plan: a tree of operators over bindings.
#[derive(Debug, Clone, PartialEq)]
pub enum BoundOp {
    /// One empty record (the start of every query).
    Unit,
    Match {
        input: Box<BoundOp>,
        optional: bool,
        pattern: BoundPattern,
        /// The clause's WHERE (for OPTIONAL MATCH: decides the match, never
        /// drops input records).
        predicate: Option<LogicalExpr>,
        /// Variables this clause introduces.
        introduces: Vec<VarId>,
    },
    Unwind {
        input: Box<BoundOp>,
        expr: LogicalExpr,
        var: VarId,
    },
    /// `CALL { <query> }`: the body `plan` (ending in RETURN) is evaluated
    /// once per input row; its `outputs` (name, binding) join the scope.
    /// This slice's body reads no outer variable.
    Call {
        input: Box<BoundOp>,
        plan: Box<BoundOp>,
        outputs: Vec<(String, VarId)>,
    },
    /// `CALL gds.graph.project.cypher(name, nodeQuery, relQuery)` (#1585
    /// slice 2): a host segment generating no SQL. The two Cypher strings
    /// are bound against the schema as statements of their own; the
    /// executor fetches their relations once per statement and registers
    /// the projection query-scoped. `graph` is the YIELDed name binding.
    ProjectGraph {
        input: Box<BoundOp>,
        name: LogicalExpr,
        graph: VarId,
        node_query: Box<BoundStatement>,
        rel_query: Box<BoundStatement>,
    },
    /// `CALL gds.graph.drop(name, require)` (#1585 slice 2): removes the
    /// registration and echoes `graph`; a missing graph is a no-op row
    /// when `require` is false, a loud error when true.
    DropGraph {
        input: Box<BoundOp>,
        name: LogicalExpr,
        graph: VarId,
        require: LogicalExpr,
    },
    /// `CALL gds.shortestPath.dijkstra.stream(graph, config)` (#1585
    /// slice 2): a per-row host segment over the projection's CSR, with
    /// declared typed outputs (`index` BIGINT, `totalCost` DOUBLE, …) the
    /// next stage's typing reads (`SegType`).
    Dijkstra {
        input: Box<BoundOp>,
        graph: LogicalExpr,
        source: LogicalExpr,
        target: LogicalExpr,
        weight_property: Option<String>,
        outputs: Vec<(String, VarId, SegType)>,
    },
    /// `CALL gds.wcc.stream(graph)` (#1585 host segment): weakly
    /// connected components over a projection this statement registered,
    /// as a host segment like `Dijkstra`. One row per projected node;
    /// `componentId` is the smallest node id of the node's component.
    Wcc {
        input: Box<BoundOp>,
        graph: LogicalExpr,
        outputs: Vec<(String, VarId, SegType)>,
    },
    /// `CALL gds.labelPropagation.stream(graph, config)` (#1585 host
    /// segment): label propagation over a registered projection.
    /// `max_iterations`/`tolerance` are resolved at bind from constant
    /// config values (defaults [`DEFAULT_LPA_MAX_ITERATIONS`] /
    /// [`DEFAULT_LPA_TOLERANCE`]); `communityId` is the smallest node
    /// id of the node's community at convergence.
    LabelPropagation {
        input: Box<BoundOp>,
        graph: LogicalExpr,
        max_iterations: u32,
        tolerance: f64,
        outputs: Vec<(String, VarId, SegType)>,
    },
    /// Materialized rows an executor stage hands the next SQL stage
    /// (#1585 slice 2): the executor splices their values into the stage
    /// SQL as the `__cg_in` CTE; a node variable's identity columns ride
    /// it (its other properties do not cross a segment).
    Input { vars: Vec<(VarId, SegType)> },
    Project {
        input: Box<BoundOp>,
        projection: Projection,
    },
    /// A free-standing ORDER BY.
    Sort {
        input: Box<BoundOp>,
        keys: Vec<SortKey>,
    },
    /// A free-standing SKIP / OFFSET.
    Skip { input: Box<BoundOp>, count: i64 },
    /// A free-standing LIMIT.
    Limit { input: Box<BoundOp>, count: i64 },
    /// The rows whose `predicate` is true: a WITH's WHERE that reads a
    /// subquery of the projected names only, evaluated after the projection
    /// (and its SKIP / LIMIT), as Neo4j does.
    Filter {
        input: Box<BoundOp>,
        predicate: LogicalExpr,
    },
    /// Cypher UNION: arms are complete queries. Columns are matched by NAME
    /// (Neo4j: `RETURN 1 AS a, 2 AS b UNION RETURN 2 AS b, 1 AS a` is valid);
    /// `arm_columns[i]` lists arm i's result bindings in the output order.
    Union {
        arms: Vec<BoundOp>,
        arm_columns: Vec<Vec<VarId>>,
        all: bool,
    },
}

/// What a subquery expression computes of its matches (§4.12).
#[derive(Debug, Clone, PartialEq)]
pub enum SubqueryKind {
    /// `EXISTS { … }`, a pattern predicate, `exists(pattern)`: whether there
    /// is one.
    Exists,
    /// `size(pattern)` (`COUNT { … }` in Neo4j 5), `size([pattern | …])`:
    /// how many.
    Count,
    /// A pattern comprehension: this expression of each match, in a list
    /// (NULLs kept). Bound in the subquery's scope.
    Collect(LogicalExpr),
    /// A pattern predicate of a list comprehension's element `x`, as `x IN`
    /// this (S11o9): the nodes in `x`'s place of the matches, `node` of the
    /// subquery's. `x IN` it is false for a NULL `x` (as the predicate of a
    /// NULL node is, Neo4j) and of no match. `of`: the comprehension's list,
    /// bound in the enclosing scope, when it reads no local: only its
    /// elements are looked for.
    Members {
        node: VarId,
        of: Option<LogicalExpr>,
    },
}

/// A subquery expression (§4.12): a MATCH correlated with the record it is
/// evaluated for. An expression reads its value through a placeholder call
/// `__cg_subquery(<var>, <correlation>...)` (`expr::SUBQUERY_FN`), whose
/// arguments after the first are the correlation, so every check of what an
/// expression reads sees the variables the subquery reads.
#[derive(Debug, Clone, PartialEq)]
pub struct Subquery {
    /// The binding of its value (`BindingSource::Subquery`).
    pub var: VarId,
    pub kind: SubqueryKind,
    /// A `Match` over `Unit`: the pattern, its WHERE, the variables it
    /// introduces (local to the subquery). A variable of the enclosing scope
    /// is bound before it.
    pub plan: BoundOp,
    /// The variables of the enclosing scopes it reads (the correlation set),
    /// nested subqueries' included.
    pub correlation: Vec<VarId>,
}

/// One updating clause's operation (`bind_write_statement`, the embedded
/// write path, S13): on the nodes its read part binds.
#[derive(Debug, Clone, PartialEq)]
pub enum BoundWrite {
    /// `SET v.prop = value`.
    Set {
        var: VarId,
        property: String,
        value: LogicalExpr,
        /// The clause's index: a SET clause's values read the records as
        /// the clauses before it left them.
        clause: usize,
    },
    /// `REMOVE v.prop`.
    Remove {
        var: VarId,
        property: String,
        clause: usize,
    },
    /// `[DETACH] DELETE v`.
    Delete {
        var: VarId,
        detach: bool,
        clause: usize,
    },
    /// `CREATE (:Label {props})`: one node per record of the read part.
    Create {
        label: String,
        properties: Vec<(String, LogicalExpr)>,
        clause: usize,
    },
}

/// A statement of updating clauses after a read part: the read part is
/// `read.plan` (no projection: the records the writes apply to), its
/// variables bound as a read's.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundWriteStatement {
    pub read: BoundStatement,
    /// In clause order.
    pub writes: Vec<BoundWrite>,
    /// A RETURN after the writes: the read part and the RETURN, a read
    /// statement (its bindings `read`'s).
    pub ret: Option<BoundStatement>,
}

/// The result of binding a statement.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundStatement {
    pub plan: BoundOp,
    /// Every binding of the statement, indexed by `VarId.0`.
    pub bindings: Vec<Binding>,
    /// The result columns: (name, binding), in order.
    pub columns: Vec<(String, VarId)>,
    /// Every subquery expression of the statement.
    pub subqueries: Vec<Subquery>,
}

impl BoundStatement {
    pub fn binding(&self, var: VarId) -> &Binding {
        &self.bindings[var.0 as usize]
    }

    /// The subquery whose value is `var`.
    pub fn subquery(&self, var: VarId) -> Option<&Subquery> {
        self.subqueries.iter().find(|s| s.var == var)
    }
}

/// Why a statement could not be bound.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BindError {
    /// The query is invalid Cypher (Neo4j rejects it too).
    #[error("Variable `{0}` not defined")]
    UndefinedVariable(String),
    #[error("Variable `{0}` already declared")]
    AlreadyDeclared(String),
    #[error("Type mismatch: `{name}` is a {bound}, used as a {used}")]
    TypeMismatch {
        name: String,
        bound: &'static str,
        used: &'static str,
    },
    #[error("Expression in {0} must be aliased (use AS)")]
    MissingAlias(&'static str),
    #[error("Multiple result columns with the same name `{0}`")]
    DuplicateColumn(String),
    #[error("{0}")]
    Invalid(String),
    /// Valid Cypher this binder does not handle yet: an error on ClickHouse,
    /// the legacy pipeline on dialects that still fall back.
    #[error("not supported by the bound plan yet: {0}")]
    Unsupported(String),
    /// A statement that is not a read query (`CALL`, an updating clause):
    /// the entry points handle it before translating a read (procedures,
    /// the read-only error, the embedded write path).
    #[error("not a read query: {0}")]
    NotARead(&'static str),
}

impl BindError {
    pub fn is_unsupported(&self) -> bool {
        matches!(self, BindError::Unsupported(_))
    }
}
