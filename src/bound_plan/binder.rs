//! The binder (P-4c S3, `docs/design/EXPLICIT_SCOPE.md` §4.4): walks a
//! clause-list statement once, keeping the current scope, and resolves every
//! variable name against it exactly once.
//!
//! Rules (each checked against Neo4j 5.26; tests in `tests.rs`):
//! * MATCH / OPTIONAL MATCH: a pattern variable already in scope refers to that
//!   binding (an identity tie); otherwise it is new. Anonymous elements get
//!   their own bindings. OPTIONAL MATCH bindings are nullable. The clause's
//!   WHERE sees the scope plus the clause's variables.
//! * UNWIND adds one binding; a name already in scope is an error.
//! * WITH / RETURN: items are bound in the input scope; the output scope is
//!   exactly the items (new bindings). The projection's own ORDER BY and WHERE
//!   see the items' names, and also the input scope unless the projection
//!   aggregates or is DISTINCT; then an input-scope expression is allowed only
//!   where it equals a projected expression, or is a property of a projected
//!   variable (and is rewritten to the item). An ORDER BY expression equal to
//!   a projected expression means that item even where an item's name shadows
//!   the variable it reads (`RETURN a.age AS a ORDER BY a.age`).
//! * An aggregating item may use non-aggregated variables only inside
//!   expressions that are grouping keys, or as properties of a projected
//!   variable.
//! * A free-standing ORDER BY / SKIP / LIMIT sees only the current scope.
//! * UNION arms are bound independently; their column names must agree.
//! * An aggregate is allowed only in a projection item, and in the ORDER BY /
//!   WHERE of an aggregating projection where it equals a projected item.
//! * `*` expands to the variables in scope in name order, minus the names
//!   projected explicitly; the explicit items follow.
//!
//! * A subquery expression (`EXISTS { … }`, a pattern predicate,
//!   `exists(pattern)`, `size(pattern)`, a pattern comprehension, §4.12) is a
//!   MATCH bound in the scope of the expression: a variable of the scope is
//!   bound before it (the correlation), the others are local to it. A pattern
//!   predicate may not introduce a variable (Neo4j: "PatternExpressions are
//!   not allowed to introduce new variables"). A WITH's WHERE that reads a
//!   subquery and only projected names is a `Filter` after the projection.
//!
//! A standalone CALL and updating clauses are `BindError::NotARead`. An
//! in-query procedure CALL binds as a plan segment (#1585):
//! `apoc.path.subgraphNodes` as its bounded walk, the search procedures
//! (`db.index.vector/fulltext.queryNodes`, #1678 rework) as a top-k scan
//! yielding a node and a score, every other procedure a loud
//! `Unsupported` naming it (the `gds.*` host segment is slice 2).
//! Not bound
//! yet (`BindError::Unsupported`): property-map parameters, re-matching a bound
//! variable-length relationship list, the same relationship variable twice in
//! one MATCH, a value-typed variable (list element, `coalesce(a, b)`) used as
//! a node or relationship, and a subquery expression inside a comprehension,
//! `reduce` or lambda, in a property map, or in the ORDER BY / WHERE of a
//! DISTINCT or aggregating projection where it reads an input variable.

use std::collections::{BTreeSet, HashMap};

use crate::graph_catalog::graph_schema::GraphSchema;
use crate::open_cypher_parser::ast::{
    CallClause, Direction, Expression, Literal as AstLiteral, NodePattern, Operator, OrerByOrder,
    PathPattern, Property, RelationshipPattern, UnionType,
};
use crate::open_cypher_parser::clause_list::{Clause, ClauseQuery, ClauseStatement};

/// A bound clause list: its plan, final scope, and a RETURN's columns.
type BoundClauses = (BoundOp, Scope, Vec<(String, VarId)>);
use crate::graph_catalog::expression_parser::PropertyValue;
use crate::query_planner::logical_expr::{
    Literal, LogicalExpr, Operator as LogicalOperator, OperatorApplication, PropertyAccess,
    ScalarFnCall, TableAlias,
};

use super::expr::{
    bind_expr, contains_aggregate, has_subquery, referenced_names, rename_refs, replace_subtrees,
    subquery_vars, NameEnv, RawKind, RawSubquery,
};
use super::labels::{infer, Feasibility, NodeSlot, RelSlot};
use super::types::*;

/// Bind a parsed statement against a schema.
pub fn bind_statement(
    stmt: &ClauseStatement<'_>,
    schema: &GraphSchema,
) -> Result<BoundStatement, BindError> {
    let mut b = Binder {
        bindings: Vec::new(),
        feasibility: Feasibility::from_schema(schema),
        subqueries: Vec::new(),
        clause: 0,
        writes: None,
        created: Vec::new(),
        schema: schema.clone(),
        graphs: HashMap::new(),
        graph_vars: HashMap::new(),
    };
    let (first_plan, first_cols) = b.bind_query(&stmt.first)?;
    if first_cols.is_empty() {
        return Err(BindError::Unsupported(
            "a query ending in CALL (no RETURN)".to_string(),
        ));
    }
    if stmt.unions.is_empty() {
        return Ok(BoundStatement {
            plan: first_plan,
            bindings: b.bindings,
            columns: first_cols,
            subqueries: b.subqueries,
        });
    }
    let all = matches!(stmt.unions[0].0, UnionType::All);
    if stmt
        .unions
        .iter()
        .any(|(t, _)| matches!(t, UnionType::All) != all)
    {
        return Err(BindError::Invalid(
            "Invalid combination of UNION and UNION ALL".to_string(),
        ));
    }
    let names: Vec<String> = first_cols.iter().map(|(n, _)| n.clone()).collect();
    let mut arms = vec![first_plan];
    let mut arm_columns = vec![first_cols.iter().map(|(_, v)| *v).collect::<Vec<_>>()];
    for (_, q) in &stmt.unions {
        let (plan, cols) = b.bind_query(q)?;
        // Matched by name, in the first arm's order.
        let mut by_name: HashMap<&str, VarId> = HashMap::new();
        for (n, v) in &cols {
            by_name.insert(n.as_str(), *v);
        }
        let aligned: Option<Vec<VarId>> = names
            .iter()
            .map(|n| by_name.get(n.as_str()).copied())
            .collect();
        match aligned {
            Some(vars) if cols.len() == names.len() => arm_columns.push(vars),
            _ => {
                return Err(BindError::Invalid(
                    "All sub queries in an UNION must have the same return column names"
                        .to_string(),
                ))
            }
        }
        arms.push(plan);
    }
    let columns = names
        .into_iter()
        .map(|n| {
            let v = b.new_binding(Some(&n), BindingKind::Value, false, BindingSource::Local);
            (n, v)
        })
        .collect();
    Ok(BoundStatement {
        plan: BoundOp::Union {
            arms,
            arm_columns,
            all,
        },
        bindings: b.bindings,
        columns,
        subqueries: b.subqueries,
    })
}

struct Binder {
    bindings: Vec<Binding>,
    feasibility: Feasibility,
    subqueries: Vec<Subquery>,
    /// The index of the clause being bound (a subquery's variables are
    /// introduced by the clause of its expression).
    clause: usize,
    /// Binding a write statement (`bind_write_statement`): its updating
    /// clauses' operations; `None` binds a read.
    writes: Option<Vec<BoundWrite>>,
    /// The variables a CREATE of the write statement named: not readable
    /// by a later clause yet.
    created: Vec<String>,
    /// The schema statements bind against (a projection's subqueries bind
    /// against it too, #1585 slice 2).
    schema: GraphSchema,
    /// Statement-scoped projections (#1585 slice 2): graph name -> its
    /// relationship query's weight column name, when it declares one.
    /// Never catalog state: a fresh statement starts empty.
    graphs: HashMap<String, Option<String>>,
    /// A YIELDed graph-name binding -> the graph it names, when the name
    /// is known at bind.
    graph_vars: HashMap<VarId, String>,
}

/// Bind a statement of updating clauses (SET / REMOVE / DELETE) after a
/// read part, for the embedded write path (S13): the read part as a read's,
/// then each operation in its scope. Other updating statements (CREATE, a
/// RETURN or read clause after an update, a UNION) are `Unsupported`.
pub fn bind_write_statement(
    stmt: &ClauseStatement<'_>,
    schema: &GraphSchema,
) -> Result<BoundWriteStatement, BindError> {
    if !stmt.unions.is_empty() {
        return Err(BindError::Unsupported(
            "an updating clause in a UNION".to_string(),
        ));
    }
    let mut b = Binder {
        bindings: Vec::new(),
        feasibility: Feasibility::from_schema(schema),
        subqueries: Vec::new(),
        clause: 0,
        writes: Some(Vec::new()),
        created: Vec::new(),
        schema: schema.clone(),
        graphs: HashMap::new(),
        graph_vars: HashMap::new(),
    };
    let (plan, columns) = b.bind_query(&stmt.first)?;
    let writes = b.writes.take().unwrap_or_default();
    if writes.is_empty() {
        return Err(BindError::Invalid("not an updating statement".to_string()));
    }
    // A RETURN: its projection over the read part (the updates do not
    // change the records' plan).
    let (read_plan, ret) = match (&plan, columns.is_empty()) {
        (BoundOp::Project { input, .. }, false) => {
            let ret = BoundStatement {
                plan: plan.clone(),
                bindings: b.bindings.clone(),
                columns: columns.clone(),
                subqueries: b.subqueries.clone(),
            };
            ((**input).clone(), Some(ret))
        }
        _ => (plan, None),
    };
    Ok(BoundWriteStatement {
        read: BoundStatement {
            plan: read_plan,
            bindings: b.bindings,
            columns: Vec::new(),
            subqueries: b.subqueries,
        },
        writes,
        ret,
    })
}

/// Name resolution for one expression: the scope, then the binder's local
/// variables.
struct Env<'b> {
    binder: &'b mut Binder,
    scopes: &'b [&'b Scope],
}

impl NameEnv for Env<'_> {
    fn lookup(&self, name: &str) -> Option<VarId> {
        self.scopes.iter().find_map(|s| s.lookup(name))
    }
    fn new_local(&mut self, name: &str) -> VarId {
        self.binder
            .new_binding(Some(name), BindingKind::Value, false, BindingSource::Local)
    }
    fn subquery(&mut self, sq: RawSubquery<'_>) -> Result<VarId, BindError> {
        self.binder.bind_subquery(sq, self.scopes)
    }
    fn correlation(&self, var: VarId) -> Option<Vec<VarId>> {
        self.binder
            .subqueries
            .iter()
            .find(|s| s.var == var)
            .map(|s| s.correlation.clone())
    }
}

impl Binder {
    fn new_binding(
        &mut self,
        name: Option<&str>,
        kind: BindingKind,
        nullable: bool,
        source: BindingSource,
    ) -> VarId {
        let id = VarId(self.bindings.len() as u32);
        self.bindings.push(Binding {
            id,
            name: name.map(str::to_string),
            kind,
            nullable,
            source,
        });
        id
    }

    fn binding(&self, v: VarId) -> &Binding {
        &self.bindings[v.0 as usize]
    }

    /// Bind an expression against `scopes` (searched in order).
    fn expr(&mut self, e: &Expression<'_>, scopes: &[&Scope]) -> Result<LogicalExpr, BindError> {
        let mut env = Env {
            binder: self,
            scopes,
        };
        bind_expr(e, &mut env)
    }

    fn bind_query(
        &mut self,
        q: &ClauseQuery<'_>,
    ) -> Result<(BoundOp, Vec<(String, VarId)>), BindError> {
        let (op, _, columns) = self.bind_clauses(q, None)?;
        Ok((op, columns))
    }

    /// Walk `q`'s clauses from `inline` (a correlated `CALL { }` body: the
    /// outer scope and plan it reads) or from an empty plan. Returns the plan,
    /// the final scope, and a final RETURN's columns.
    fn bind_clauses(
        &mut self,
        q: &ClauseQuery<'_>,
        inline: Option<(Scope, BoundOp)>,
    ) -> Result<BoundClauses, BindError> {
        // A correlated body reads the outer rows and keeps the outer names in
        // scope through every projection: they are grouping keys when the body
        // aggregates, so each outer row is one body evaluation.
        let carry = inline.as_ref().map(|(scope, _)| {
            scope
                .entries()
                .iter()
                .map(|(name, _)| name.clone())
                .collect()
        });
        let body_return = carry.is_some();
        self.bind_clauses_from(q, inline, carry, body_return)
    }

    /// [`Self::bind_clauses`] with the names every projection carries: a
    /// `CALL { }` body's outer names, or none (one arm of a UNION body).
    /// `body_return` is a correlated body's RETURN (a carrying WITH), as
    /// opposed to a UNION arm's RETURN (its result columns), whose
    /// projections may still carry a synthetic row number.
    fn bind_clauses_from(
        &mut self,
        q: &ClauseQuery<'_>,
        inline: Option<(Scope, BoundOp)>,
        carry: Option<Vec<String>>,
        body_return: bool,
    ) -> Result<BoundClauses, BindError> {
        let (mut scope, mut op) = match inline {
            Some((scope, op)) => (scope, op),
            None => (Scope::default(), BoundOp::Unit),
        };
        // A write statement's updating clauses end it (S13).
        let mut wrote = false;
        for (idx, clause) in q.clauses.iter().enumerate() {
            self.clause = idx;
            let updating = matches!(
                clause,
                Clause::Create(_) | Clause::Set(_) | Clause::Remove(_) | Clause::Delete(_)
            );
            // A RETURN after the updates reads the read part's records (S13c);
            // after a CREATE it would read the created nodes: not yet.
            if wrote && !updating && !matches!(clause, Clause::Return(_)) {
                return Err(BindError::Unsupported(
                    "a reading clause after an updating clause".to_string(),
                ));
            }
            let created = self
                .writes
                .as_ref()
                .is_some_and(|w| w.iter().any(|w| matches!(w, BoundWrite::Create { .. })));
            if wrote && created && matches!(clause, Clause::Return(_)) {
                return Err(BindError::Unsupported("RETURN after a CREATE".to_string()));
            }
            if updating && self.writes.is_some() {
                self.bind_update(clause, &scope)?;
                wrote = true;
                continue;
            }
            match clause {
                Clause::Match(m) => {
                    let parts: Vec<(Option<&str>, &PathPattern)> = m
                        .path_patterns
                        .iter()
                        .map(|(v, p)| (v.as_deref(), p))
                        .collect();
                    let where_ = m.where_clause.as_ref().map(|w| &w.conditions);
                    (op, scope) = self.bind_match(op, scope, &parts, where_, false, idx)?;
                }
                Clause::OptionalMatch(o) => {
                    let parts: Vec<(Option<&str>, &PathPattern)> = o
                        .path_patterns
                        .iter()
                        .map(|(v, p)| (v.as_deref(), p))
                        .collect();
                    let where_ = o.where_clause.as_ref().map(|w| &w.conditions);
                    (op, scope) = self.bind_match(op, scope, &parts, where_, true, idx)?;
                }
                Clause::Unwind(u) => {
                    let expr = self.expr(&u.expression, &[&scope])?;
                    no_aggregate(
                        &expr,
                        "Can't use aggregating expressions inside of expressions executing \
                         over lists",
                    )?;
                    if scope.lookup(&u.alias).is_some() {
                        return Err(BindError::AlreadyDeclared(u.alias.to_string()));
                    }
                    let var = self.new_binding(
                        Some(&u.alias),
                        BindingKind::Value,
                        false,
                        BindingSource::Unwind { clause: idx },
                    );
                    scope.insert(&u.alias, var);
                    op = BoundOp::Unwind {
                        input: Box::new(op),
                        expr,
                        var,
                    };
                }
                Clause::With(w) => {
                    let items: Vec<RawItem<'_, '_>> = w
                        .items
                        .iter()
                        .map(|i| RawItem {
                            expr: &i.expression,
                            alias: i.alias.as_deref(),
                            text: None,
                        })
                        .collect();
                    let raw = RawProjection {
                        kind: ProjectionKind::With,
                        distinct: w.distinct,
                        star: w.is_star,
                        items,
                        order_by: w
                            .order_by
                            .as_ref()
                            .map(|o| o.order_by_items.iter().collect())
                            .unwrap_or_default(),
                        skip: w.skip.as_ref().map(|s| s.skip_item),
                        limit: w.limit.as_ref().map(|l| l.limit_item),
                        filter: w.where_clause.as_ref().map(|wc| &wc.conditions),
                        carry: carry.clone().unwrap_or_default(),
                    };
                    let (projection, out_scope, after) = self.bind_projection(&raw, &scope, idx)?;
                    op = BoundOp::Project {
                        input: Box::new(op),
                        projection,
                    };
                    if let Some(predicate) = after {
                        op = BoundOp::Filter {
                            input: Box::new(op),
                            predicate,
                        };
                    }
                    scope = out_scope;
                }
                Clause::Return(r) => {
                    let is_star = |i: &&crate::open_cypher_parser::ast::ReturnItem<'_>| matches!(&i.expression, Expression::Variable(v) if v == "*");
                    let star = r.clause.return_items.iter().any(|i| is_star(&i));
                    if r.clause.return_items.iter().skip(1).any(|i| is_star(&i)) {
                        return Err(BindError::Invalid(
                            "Invalid input '*': `*` must be the first RETURN item".to_string(),
                        ));
                    }
                    let items: Vec<RawItem<'_, '_>> = r
                        .clause
                        .return_items
                        .iter()
                        .filter(|i| !matches!(&i.expression, Expression::Variable(v) if v == "*"))
                        .map(|i| RawItem {
                            expr: &i.expression,
                            alias: i.alias.as_deref(),
                            text: i.original_text,
                        })
                        .collect();
                    let raw = RawProjection {
                        kind: ProjectionKind::Return,
                        distinct: r.clause.distinct,
                        star,
                        items,
                        order_by: r
                            .order_by
                            .as_ref()
                            .map(|o| o.order_by_items.iter().collect())
                            .unwrap_or_default(),
                        skip: r.skip.as_ref().map(|s| s.skip_item),
                        limit: r.limit.as_ref().map(|l| l.limit_item),
                        filter: None,
                        carry: carry.clone().unwrap_or_default(),
                    };
                    let (mut projection, out_scope, _) = self.bind_projection(&raw, &scope, idx)?;
                    if body_return {
                        // The body's RETURN ends inside the enclosing plan:
                        // a carrying WITH the outer clauses continue from.
                        projection.kind = ProjectionKind::With;
                        return Ok((
                            BoundOp::Project {
                                input: Box::new(op),
                                projection,
                            },
                            out_scope,
                            Vec::new(),
                        ));
                    }
                    let columns = projection
                        .items
                        .iter()
                        .map(|i| (i.name.clone(), i.var))
                        .collect();
                    let _ = out_scope;
                    return Ok((
                        BoundOp::Project {
                            input: Box::new(op),
                            projection,
                        },
                        out_scope,
                        columns,
                    ));
                }
                Clause::OrderBy(o) => {
                    let keys = o
                        .order_by_items
                        .iter()
                        .map(|k| {
                            let expr = self.expr(&k.expression, &[&scope])?;
                            not_star(&expr)?;
                            no_aggregate(
                                &expr,
                                "Cannot use aggregation in ORDER BY if there are no aggregate \
                                 expressions in the preceding RETURN",
                            )?;
                            Ok(SortKey {
                                expr,
                                descending: matches!(k.order, OrerByOrder::Desc),
                            })
                        })
                        .collect::<Result<_, BindError>>()?;
                    op = BoundOp::Sort {
                        input: Box::new(op),
                        keys,
                    };
                }
                Clause::Skip(s) => {
                    op = BoundOp::Skip {
                        input: Box::new(op),
                        count: s.skip_item,
                    }
                }
                Clause::Limit(l) => {
                    op = BoundOp::Limit {
                        input: Box::new(op),
                        count: l.limit_item,
                    }
                }
                Clause::Call(call) => {
                    (op, scope) = self.bind_procedure_call(op, scope, call, idx)?;
                }
                Clause::Filter(w) => {
                    let predicate = self.expr(&w.conditions, &[&scope])?;
                    no_aggregate(&predicate, AGGREGATE_MISPLACED)?;
                    op = BoundOp::Filter {
                        input: Box::new(op),
                        predicate,
                    };
                }
                Clause::CallSubquery(c) => {
                    if self.writes.is_some() {
                        return Err(BindError::Unsupported(
                            "a CALL { } subquery in a write statement".to_string(),
                        ));
                    }
                    // A leading WITH of outer names imports them (the
                    // deprecated form the LDBC queries use).
                    let imports =
                        c.query
                            .first
                            .clauses
                            .first()
                            .is_some_and(|clause| match clause {
                                Clause::With(w) => w.items.iter().any(|i| {
                                    matches!(&i.expression, Expression::Variable(v)
                                    if scope.lookup(v).is_some())
                                }),
                                _ => false,
                            });
                    if !c.query.unions.is_empty() && imports {
                        // Every arm is bound on its own copy of the outer
                        // plan: a non-deterministic call in it would be drawn
                        // once per arm, where Neo4j draws it once.
                        if !matches!(op, BoundOp::Unit)
                            && crate::bound_plan::lower::calls_non_deterministic(&op)
                        {
                            return Err(BindError::Unsupported(
                                "a CALL { } subquery with UNION after a non-deterministic call \
                                 (rand, randomUUID): each arm would evaluate it again"
                                    .to_string(),
                            ));
                        }
                        let single = Self::at_most_one_row(&op);
                        let (body, body_scope) = match self.bind_union_body(
                            &c.query,
                            scope.clone(),
                            op.clone(),
                            single,
                            None,
                        ) {
                            Ok(r) => r,
                            Err(BindError::Unsupported(first)) => {
                                // Retry with a per-row number carried by
                                // every arm (see `bind_correlated_with_rowid`).
                                let rowid = self.fresh_rowid(&scope);
                                match self.bind_union_body(
                                    &c.query,
                                    scope.clone(),
                                    op.clone(),
                                    single,
                                    Some(rowid),
                                ) {
                                    Ok(r) => r,
                                    Err(_) => {
                                        return Err(BindError::Unsupported(first));
                                    }
                                }
                            }
                            Err(e) => return Err(e),
                        };
                        op = body;
                        scope = body_scope;
                    } else if imports {
                        // Inline the body on the outer rows: its leading WITH
                        // is a projection over them and its RETURN becomes a
                        // carrying WITH. No CTE export, so a whole node or map
                        // keeps its kind. shortcut: every outer name stays
                        // readable inside the body, not only the imported ones;
                        // Neo4j refuses the others.
                        let carry_names: Vec<String> =
                            scope.entries().iter().map(|(n, _)| n.clone()).collect();
                        let single = Self::at_most_one_row(&op);
                        let distinct = Self::literal_rows_distinct(&op, &scope, &carry_names);
                        // The outer clauses before the CALL are not the body:
                        // their LIMIT is applied once, as Neo4j does.
                        let prefix_ops = Self::op_depth(&op);
                        let (body, body_scope, _) =
                            self.bind_clauses(&c.query.first, Some((scope.clone(), op.clone())))?;
                        let body_ops = Self::op_depth(&body) - prefix_ops;
                        if let Some(why) =
                            Self::inexact_correlated_body(&body, body_ops, single, distinct, false)
                        {
                            // Rebind over a per-row number: the body's
                            // DISTINCT / aggregation then keys by the outer
                            // row itself (duplicate rows included), which
                            // is exact where grouping by the outer values
                            // was not. LIMIT / ORDER BY / an aggregate with
                            // no grouping key stay refused (the row number
                            // is not a grouping key the query wrote).
                            match self.bind_correlated_with_rowid(
                                &c.query.first,
                                scope,
                                op,
                                prefix_ops,
                                single,
                                distinct,
                                idx,
                            ) {
                                Ok((b, s)) => {
                                    op = b;
                                    scope = s;
                                }
                                Err(_) => return Err(BindError::Unsupported(why)),
                            }
                        } else {
                            op = body;
                            scope = body_scope;
                        }
                    } else {
                        // A fresh scope: the body reads no outer variable.
                        // A UNION body binds arm by arm on the same
                        // bindings (bi-15's dijkstra arm + its -1 arm).
                        let (plan, outputs) = if c.query.unions.is_empty() {
                            self.bind_query(&c.query.first)?
                        } else {
                            self.bind_fresh_union(&c.query)?
                        };
                        if outputs.is_empty() {
                            return Err(BindError::Invalid(
                                "A CALL { } subquery must conclude with RETURN".to_string(),
                            ));
                        }
                        for (name, v) in &outputs {
                            if !matches!(self.binding(*v).kind, BindingKind::Value) {
                                return Err(BindError::Unsupported(format!(
                                    "a CALL {{ }} subquery returning `{name}` (only values)"
                                )));
                            }
                            if scope.lookup(name).is_some() {
                                return Err(BindError::AlreadyDeclared(name.clone()));
                            }
                        }
                        for (name, v) in &outputs {
                            scope.insert(name, *v);
                        }
                        op = BoundOp::Call {
                            input: Box::new(op),
                            plan: Box::new(plan),
                            outputs,
                        };
                    }
                }
                Clause::Create(_) | Clause::Set(_) | Clause::Remove(_) | Clause::Delete(_) => {
                    return Err(BindError::NotARead("updating clause"))
                }
            }
        }
        if wrote {
            return Ok((op, scope, Vec::new()));
        }
        if body_return {
            return Err(BindError::Invalid(
                "A CALL { } subquery must conclude with RETURN".to_string(),
            ));
        }
        // The clause-list parser guarantees a final RETURN / CALL / update.
        Err(BindError::Unsupported("query without RETURN".to_string()))
    }

    /// Bind an in-query procedure `CALL` as a plan segment (#1585), never
    /// handler text routing. A standalone CALL (no clause yet) keeps
    /// `NotARead` for its entry point — except the `gds.*` segments, which
    /// bind from the empty input too (bi-15 opens with a drop). The
    /// SQL-native subset (`apoc.path.subgraphNodes`) and the host segment
    /// (`gds.*`, slice 2) bind here; every other in-query procedure is a
    /// loud `Unsupported` naming it.
    fn bind_procedure_call(
        &mut self,
        input: BoundOp,
        scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let name = call.procedure_name;
        if self.writes.is_some() {
            return Err(BindError::Unsupported(format!(
                "procedure `{name}` in a write statement"
            )));
        }
        match name {
            "apoc.path.subgraphNodes" => self.bind_subgraph_nodes(input, scope, call, clause),
            n if n.eq_ignore_ascii_case("db.index.vector.queryNodes") => {
                self.bind_vector_search(input, scope, call, clause)
            }
            n if n.eq_ignore_ascii_case("db.index.fulltext.queryNodes") => {
                self.bind_fulltext_search(input, scope, call, clause)
            }
            "gds.graph.project.cypher" => self.bind_project_graph(input, scope, call, clause),
            "gds.graph.drop" => self.bind_drop_graph(input, scope, call, clause),
            "gds.shortestPath.dijkstra.stream" => self.bind_dijkstra(input, scope, call, clause),
            _ if matches!(input, BoundOp::Unit) && scope.entries().is_empty() => {
                Err(BindError::NotARead("CALL"))
            }
            _ => Err(BindError::Unsupported(format!(
                "in-query procedure `{name}`"
            ))),
        }
    }

    /// The bindings a `YIELD` produces from `canonical` (name, declared
    /// type) in declaration order: no YIELD binds them all; a YIELD binds
    /// the named subset, in YIELD order. Each binding keeps BOTH names —
    /// the canonical output name (what the procedure produces, e.g.
    /// `totalCost`) and the bound name (`totalCost AS cost` binds
    /// `cost`) — because the executor fills a row by the canonical name
    /// while the scope downstream reads the bound one. An unknown output
    /// names the procedure and the output.
    fn yield_bindings(
        &mut self,
        scope: &Scope,
        call: &CallClause<'_>,
        proc: &str,
        canonical: &[(&str, SegType)],
        clause: usize,
    ) -> Result<Vec<(String, String, VarId, SegType)>, BindError> {
        let wanted: Vec<(&str, &str, SegType)> = match call.yield_items.as_deref() {
            None => canonical
                .iter()
                .map(|(name, ty)| (*name, *name, ty.clone()))
                .collect(),
            Some(items) => {
                let mut out: Vec<(&str, &str, SegType)> = Vec::new();
                for item in items {
                    let Some((canonical_name, ty)) =
                        canonical.iter().find(|(n, _)| *n == item.name)
                    else {
                        return Err(BindError::Invalid(format!(
                            "procedure `{proc}`: unknown output `{}`",
                            item.name
                        )));
                    };
                    let bound = item.output_name();
                    if out.iter().any(|(_, n, _)| *n == bound) || scope.lookup(bound).is_some() {
                        return Err(BindError::AlreadyDeclared(bound.to_string()));
                    }
                    out.push((canonical_name, bound, ty.clone()));
                }
                out
            }
        };
        let mut out = Vec::new();
        for (canonical_name, bound, ty) in wanted {
            if scope.lookup(bound).is_some() {
                return Err(BindError::AlreadyDeclared(bound.to_string()));
            }
            let var = self.new_binding(
                Some(bound),
                BindingKind::Value,
                false,
                BindingSource::Projection { clause, of: None },
            );
            out.push((canonical_name.to_string(), bound.to_string(), var, ty));
        }
        Ok(out)
    }

    /// Insert YIELD outputs into `scope` under their bound names (their
    /// names were checked fresh).
    fn insert_yielded(scope: &mut Scope, outputs: &[(String, String, VarId, SegType)]) {
        for (_, bound, var, _) in outputs {
            scope.insert(bound, *var);
        }
    }

    /// A string-literal procedure argument (`a projection's node query`).
    fn literal_string(e: &Expression<'_>, proc: &str, what: &str) -> Result<String, BindError> {
        match e {
            Expression::Literal(AstLiteral::String(s)) => Ok(s.to_string()),
            _ => Err(BindError::Unsupported(format!(
                "procedure `{proc}`: {what} must be a string literal"
            ))),
        }
    }

    /// A projection's Cypher string through the clause-list parser, bound
    /// against this statement's schema (#1585 slice 2).
    fn projection_query(
        &self,
        text: &str,
        what: &str,
        proc: &str,
    ) -> Result<BoundStatement, BindError> {
        let (_, stmt) = crate::open_cypher_parser::clause_list::parse_clause_statement(text)
            .map_err(|e| BindError::Invalid(format!("procedure `{proc}`: {what}: {e:?}")))?;
        bind_statement(&stmt, &self.schema).map_err(|e| match e {
            BindError::Invalid(m) | BindError::Unsupported(m) => {
                BindError::Invalid(format!("procedure `{proc}`: {what}: {m}"))
            }
            other => other,
        })
    }

    /// The graph name a bound expression names at bind, when it is a
    /// string literal.
    fn known_name(e: &LogicalExpr) -> Option<String> {
        match e {
            LogicalExpr::Literal(Literal::String(s)) => Some(s.clone()),
            _ => None,
        }
    }

    /// `gds.graph.project.cypher(name, nodeQuery, relQuery) YIELD graphName`:
    /// registers a statement-scoped projection; the executor fetches its
    /// relations once per statement. One row per input row.
    fn bind_project_graph(
        &mut self,
        input: BoundOp,
        mut scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let proc = "gds.graph.project.cypher";
        if call.arguments.len() != 3 {
            return Err(BindError::Unsupported(format!(
                "procedure `{proc}`: expected (name, nodeQuery, relQuery)"
            )));
        }
        let name = self.expr(&call.arguments[0].value, &[&scope])?;
        let node_text = Self::literal_string(&call.arguments[1].value, proc, "node query")?;
        let rel_text = Self::literal_string(&call.arguments[2].value, proc, "relationship query")?;
        let node_query = self.projection_query(&node_text, "node query", proc)?;
        let rel_query = self.projection_query(&rel_text, "relationship query", proc)?;
        if node_query.columns.len() != 1 {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: node query must return exactly one column (the node id), \
                 got {}",
                node_query.columns.len()
            )));
        }
        if !(2..=3).contains(&rel_query.columns.len()) {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: relationship query must return source and target \
                 (and optionally a weight), got {} column(s)",
                rel_query.columns.len()
            )));
        }
        let weight = (rel_query.columns.len() == 3).then(|| rel_query.columns[2].0.clone());
        if let Some(n) = Self::known_name(&name) {
            if self.graphs.contains_key(&n) {
                return Err(BindError::Invalid(format!(
                    "procedure `{proc}`: graph `{n}` already exists"
                )));
            }
            self.graphs.insert(n, weight);
        }
        let outputs =
            self.yield_bindings(&scope, call, proc, &[("graphName", SegType::Str)], clause)?;
        let graph = outputs[0].2;
        if let Some(n) = Self::known_name(&name) {
            self.graph_vars.insert(graph, n);
        }
        Self::insert_yielded(&mut scope, &outputs);
        Ok((
            BoundOp::ProjectGraph {
                input: Box::new(input),
                name,
                graph,
                node_query: Box::new(node_query),
                rel_query: Box::new(rel_query),
            },
            scope,
        ))
    }

    /// `gds.graph.drop(name, require) YIELD graphName`: removes the
    /// statement-scoped registration and echoes the name.
    fn bind_drop_graph(
        &mut self,
        input: BoundOp,
        mut scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let proc = "gds.graph.drop";
        if call.arguments.len() != 2 {
            return Err(BindError::Unsupported(format!(
                "procedure `{proc}`: expected (name, require)"
            )));
        }
        let name = self.expr(&call.arguments[0].value, &[&scope])?;
        let require = self.expr(&call.arguments[1].value, &[&scope])?;
        if let (Some(n), LogicalExpr::Literal(Literal::Boolean(true))) =
            (Self::known_name(&name), &require)
        {
            if !self.graphs.contains_key(&n) {
                return Err(BindError::Invalid(format!(
                    "procedure `{proc}`: graph `{n}` does not exist"
                )));
            }
        }
        if let Some(n) = Self::known_name(&name) {
            self.graphs.remove(&n);
            self.graph_vars.retain(|_, g| *g != n);
        }
        let outputs =
            self.yield_bindings(&scope, call, proc, &[("graphName", SegType::Str)], clause)?;
        let graph = outputs[0].2;
        Self::insert_yielded(&mut scope, &outputs);
        Ok((
            BoundOp::DropGraph {
                input: Box::new(input),
                name,
                graph,
                require,
            },
            scope,
        ))
    }

    /// The outputs `gds.shortestPath.dijkstra.stream` yields, with their
    /// declared types.
    fn dijkstra_outputs() -> Vec<(&'static str, SegType)> {
        use SegType::{Float, Int, List};
        vec![
            ("index", Int),
            ("sourceNode", Int),
            ("targetNode", Int),
            ("totalCost", Float),
            ("nodeIds", List(Box::new(Int))),
            ("costs", List(Box::new(Float))),
            ("path", List(Box::new(Int))),
        ]
    }

    /// `gds.shortestPath.dijkstra.stream(graph, {sourceNode, targetNode,
    /// relationshipWeightProperty}) YIELD …`: a per-row host segment over
    /// a projection this statement registered.
    fn bind_dijkstra(
        &mut self,
        input: BoundOp,
        mut scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let proc = "gds.shortestPath.dijkstra.stream";
        if call.arguments.len() != 2 {
            return Err(BindError::Unsupported(format!(
                "procedure `{proc}`: expected (graph, config)"
            )));
        }
        let Expression::MapLiteral(entries) = &call.arguments[1].value else {
            return Err(BindError::Unsupported(format!(
                "procedure `{proc}`: config must be a map literal"
            )));
        };
        let mut source: Option<Expression<'_>> = None;
        let mut target: Option<Expression<'_>> = None;
        let mut weight_property: Option<String> = None;
        for (key, value) in entries {
            match key.as_ref() {
                "sourceNode" => source = Some(value.clone()),
                "targetNode" => target = Some(value.clone()),
                "relationshipWeightProperty" => {
                    weight_property = Some(Self::literal_string(
                        value,
                        proc,
                        "relationshipWeightProperty",
                    )?);
                }
                other => {
                    return Err(BindError::Unsupported(format!(
                        "procedure `{proc}`: unknown config key `{other}`"
                    )))
                }
            }
        }
        let (Some(source_ast), Some(target_ast)) = (source, target) else {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: config must carry sourceNode and targetNode"
            )));
        };
        // The graph must be one this statement projected: a literal name
        // in the registry, or a YIELDed name binding that names one.
        let graph_name = match &call.arguments[0].value {
            Expression::Literal(AstLiteral::String(n)) => n.to_string(),
            Expression::Variable(v) => {
                let Some(var) = scope.lookup(v) else {
                    return Err(BindError::UndefinedVariable(v.to_string()));
                };
                match self.graph_vars.get(&var) {
                    Some(n) => n.clone(),
                    None => {
                        return Err(BindError::Invalid(format!(
                            "procedure `{proc}`: `{v}` names no graph this statement projected"
                        )))
                    }
                }
            }
            _ => {
                return Err(BindError::Unsupported(format!(
                    "procedure `{proc}`: graph must be a name or a projected graphName"
                )))
            }
        };
        let Some(declared_weight) = self.graphs.get(&graph_name).cloned() else {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: unknown graph `{graph_name}` \
                 (projections are statement-scoped)"
            )));
        };
        if let Some(w) = &weight_property {
            if declared_weight.as_ref() != Some(w) {
                return Err(BindError::Invalid(format!(
                    "procedure `{proc}`: graph `{graph_name}` has no relationship \
                     weight property `{w}`"
                )));
            }
        }
        let graph = self.expr(&call.arguments[0].value, &[&scope])?;
        let source = self.expr(&source_ast, &[&scope])?;
        let target = self.expr(&target_ast, &[&scope])?;
        let canonical = Self::dijkstra_outputs();
        let outputs = self.yield_bindings(&scope, call, proc, &canonical, clause)?;
        Self::insert_yielded(&mut scope, &outputs);
        Ok((
            BoundOp::Dijkstra {
                input: Box::new(input),
                graph,
                source,
                target,
                weight_property,
                outputs,
            },
            scope,
        ))
    }

    /// `apoc.path.subgraphNodes(start, {relationshipFilter, minLevel,
    /// maxLevel}) YIELD node`: the bounded variable-length walk from the
    /// start scan's seed (`start` bound before the clause), undirected when
    /// the filter carries no direction arrow, `DISTINCT` per row. APOC
    /// levels: `minLevel` defaults to 0, only 0 or 1 is allowed, and at 1
    /// the start node (visited at level 0) is excluded even on a cycle.
    /// shortcut: `minLevel`/`maxLevel` must fold to constants at bind;
    /// a loud refusal names the procedure (a dynamic bound in the walk's
    /// step is a later slice).
    fn bind_subgraph_nodes(
        &mut self,
        input: BoundOp,
        scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let proc = "apoc.path.subgraphNodes";
        let unsupported =
            |why: String| BindError::Unsupported(format!("procedure `{proc}`: {why}"));
        if call.arguments.len() != 2 {
            return Err(unsupported(format!(
                "expected (node, config), got {} argument(s)",
                call.arguments.len()
            )));
        }
        let start_name = match &call.arguments[0].value {
            Expression::Variable(v) => v.to_string(),
            _ => return Err(unsupported("start must be a node variable".to_string())),
        };
        let Some(start) = scope.lookup(&start_name) else {
            return Err(BindError::UndefinedVariable(start_name));
        };
        if !matches!(self.binding(start).kind, BindingKind::Node { .. }) {
            return Err(unsupported(format!("start `{start_name}` is not a node")));
        }
        let Expression::MapLiteral(entries) = &call.arguments[1].value else {
            return Err(unsupported("config must be a map literal".to_string()));
        };
        let mut filter: Option<String> = None;
        let mut min_level: Option<u32> = None;
        let mut max_level: Option<Option<u32>> = None;
        for (key, value) in entries {
            match key.as_ref() {
                "relationshipFilter" => {
                    filter = Some(match value {
                        Expression::Literal(AstLiteral::String(s)) => s.to_string(),
                        _ => {
                            return Err(unsupported(
                                "relationshipFilter must be a string literal".to_string(),
                            ))
                        }
                    });
                }
                "minLevel" => min_level = Some(const_level(value, "minLevel", proc)?),
                "maxLevel" => max_level = Some(Some(const_level(value, "maxLevel", proc)?)),
                other => {
                    return Err(unsupported(format!("unknown config key `{other}`")));
                }
            }
        }
        let (types, direction) = relationship_filter(filter.as_deref().unwrap_or(""), proc)?;
        // APOC 5.26: `minLevel` defaults to 0 and only 0 or 1 is allowed;
        // anything higher (a negative or non-integer already failed at
        // `const_level`) is an error there, so it is refused here too.
        if let Some(m) = min_level {
            if m > 1 {
                return Err(unsupported(format!("minLevel {m}: only 0 or 1 is allowed")));
            }
        }
        let (min, max) = (min_level.unwrap_or(0), max_level.unwrap_or(None));
        // An empty range (levels 1..=0) is the walk of none: a zero-hop
        // walk filtered false, so the endpoint still scans as a node and
        // collect of it is the empty list.
        let empty_range = matches!(max, Some(max) if max < min);
        let length = if empty_range {
            Some((0, Some(0)))
        } else {
            Some((min, max))
        };
        let yield_name = match call.yield_items.as_deref() {
            None => "node",
            Some([y]) if y.name == "node" => y.output_name(),
            Some(items) => {
                return Err(unsupported(format!(
                    "YIELD {} (only `node` is yielded)",
                    items.iter().map(|i| i.name).collect::<Vec<_>>().join(", ")
                )))
            }
        };
        if scope.lookup(yield_name).is_some() {
            return Err(BindError::AlreadyDeclared(yield_name.to_string()));
        }
        let rel_var = self.new_binding(
            None,
            BindingKind::Rel {
                types: BTreeSet::new(),
                length,
            },
            false,
            BindingSource::Pattern { clause },
        );
        let node_var = self.new_binding(
            Some(yield_name),
            BindingKind::Node {
                labels: BTreeSet::new(),
            },
            false,
            BindingSource::Pattern { clause },
        );
        // APOC visits the start at level 0 before any step, so with
        // `minLevel: 1` it is never yielded again, not even when a cycle
        // leads back to it at distance >= 1 (the walk's `DISTINCT` per row
        // would otherwise re-emit it). At level 0 it is yielded once.
        let predicate = if empty_range {
            Some(LogicalExpr::Literal(Literal::Boolean(false)))
        } else if min == 1 {
            Some(LogicalExpr::OperatorApplicationExp(OperatorApplication {
                operator: LogicalOperator::NotEqual,
                operands: vec![
                    LogicalExpr::TableAlias(TableAlias(node_var.name())),
                    LogicalExpr::TableAlias(TableAlias(start.name())),
                ],
            }))
        } else {
            None
        };
        let mut parts = vec![PatternPart {
            path_var: None,
            shortest: None,
            nodes: vec![
                PatNode {
                    var: start,
                    labels: Vec::new(),
                    props: Vec::new(),
                    bound_before: true,
                },
                PatNode {
                    var: node_var,
                    labels: Vec::new(),
                    props: Vec::new(),
                    bound_before: false,
                },
            ],
            rels: vec![PatRel {
                var: rel_var,
                types,
                direction,
                length,
                props: Vec::new(),
                bound_before: false,
            }],
        }];
        self.infer_labels(&mut parts, &[rel_var, node_var]);
        let matched = BoundOp::Match {
            input: Box::new(input),
            optional: false,
            pattern: BoundPattern { parts },
            predicate,
            introduces: vec![rel_var, node_var],
        };
        // DISTINCT (carried names, node): one row per node per input row.
        let mut out = Scope::default();
        let mut items = Vec::new();
        let mut carried: Vec<(String, VarId)> = scope.entries().to_vec();
        carried.push((yield_name.to_string(), node_var));
        for (name, var) in &carried {
            let b = self.binding(*var).clone();
            let item_var = self.new_binding(
                Some(name),
                b.kind.clone(),
                b.nullable,
                BindingSource::Projection {
                    clause,
                    of: Some(*var),
                },
            );
            items.push(ProjItem {
                var: item_var,
                name: name.clone(),
                expr: LogicalExpr::TableAlias(TableAlias(var.name())),
                aggregate: false,
                carried: false,
            });
            if let Some(g) = self.graph_vars.get(var).cloned() {
                self.graph_vars.insert(item_var, g);
            }
            out.insert(name, item_var);
        }
        Ok((
            BoundOp::Project {
                input: Box::new(matched),
                projection: Projection {
                    kind: ProjectionKind::With,
                    distinct: true,
                    items,
                    order_by: Vec::new(),
                    skip: None,
                    limit: None,
                    filter: None,
                },
            },
            out,
        ))
    }

    /// `db.index.vector.queryNodes(index, k, vector) YIELD node, score`
    /// (#1678 rework): the index's top-k scan, desugared like
    /// `subgraphNodes` to a MATCH of the index's label plus a projecting
    /// WITH ordered by score DESC and limited to k — so the yielded
    /// `node` is a real node binding a following MATCH expands (the
    /// scan carries the label's schema `filter:`, as every scan does)
    /// and `score` a float value for RETURN / WHERE / ORDER BY.
    /// shortcut: `k` must fold to a constant at bind (a parameter bound
    /// is a later slice) and the query vector must be a list literal or
    /// a `$parameter`, never a row variable: the scan runs once over
    /// the input rows, so a per-row vector would need per-row top-k.
    fn bind_vector_search(
        &mut self,
        input: BoundOp,
        scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let proc = "db.index.vector.queryNodes";
        let unsupported =
            |why: String| BindError::Unsupported(format!("procedure `{proc}`: {why}"));
        if call.arguments.len() != 3 {
            return Err(unsupported(format!(
                "expected (indexName, numberOfNearestNeighbours, queryVector), got {} argument(s)",
                call.arguments.len()
            )));
        }
        let index_name = Self::literal_string(&call.arguments[0].value, proc, "index name")?;
        let Some(cfg) = self.schema.get_vector_index(&index_name).cloned() else {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: vector index '{index_name}' not found"
            )));
        };
        let k = const_level(&call.arguments[1].value, "numberOfNearestNeighbours", proc)?;
        if k == 0 {
            return Err(unsupported(
                "numberOfNearestNeighbours must be > 0".to_string(),
            ));
        }
        let vector = self.expr(&call.arguments[2].value, &[&scope])?;
        let dims = match &vector {
            LogicalExpr::List(items) => Some(items.len()),
            LogicalExpr::Parameter(_) => None,
            _ => {
                return Err(unsupported(
                    "queryVector must be a list literal or a parameter".to_string(),
                ))
            }
        };
        if let (Some(want), Some(got)) = (cfg.dimensions, dims) {
            if want as usize != got {
                return Err(BindError::Invalid(format!(
                    "procedure `{proc}`: vector dimension mismatch for index \
                     '{index_name}': expected {want} dimensions, got {got}"
                )));
            }
        }
        let (node_out, score_out, want_node, want_score) = search_yield_names(&scope, call, proc)?;
        let node_var = self.new_binding(
            Some(&node_out),
            BindingKind::Node {
                labels: BTreeSet::from([cfg.label.clone()]),
            },
            false,
            BindingSource::Pattern { clause },
        );
        let fn_name = if cfg.similarity == "euclidean" {
            "gds.similarity.euclidean"
        } else {
            "gds.similarity.cosine"
        };
        let score_expr = LogicalExpr::ScalarFnCall(ScalarFnCall {
            name: fn_name.to_string(),
            args: vec![search_prop(node_var, &cfg.property), vector],
        });
        self.finish_search_nodes(
            input,
            scope,
            clause,
            node_var,
            &node_out,
            &score_out,
            (want_node, want_score),
            None,
            score_expr,
            true,
            i64::from(k),
        )
    }

    /// `db.index.fulltext.queryNodes(index, query[, limit]) YIELD node,
    /// score` (#1678 rework): the same desugar as the vector search,
    /// with the analyzer's score and pre-filter spelled as expressions
    /// over the index's properties (standard: `ngramDistance` score +
    /// `multiSearchAnyCaseInsensitive` filter; ngram: score only,
    /// `score > 0`; exact: `hasToken` filter, score 1.0). The limit
    /// defaults to 100, as the standalone procedure's does.
    fn bind_fulltext_search(
        &mut self,
        input: BoundOp,
        scope: Scope,
        call: &CallClause<'_>,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let proc = "db.index.fulltext.queryNodes";
        let unsupported =
            |why: String| BindError::Unsupported(format!("procedure `{proc}`: {why}"));
        if !(2..=3).contains(&call.arguments.len()) {
            return Err(unsupported(format!(
                "expected (indexName, queryString[, limit]), got {} argument(s)",
                call.arguments.len()
            )));
        }
        let index_name = Self::literal_string(&call.arguments[0].value, proc, "index name")?;
        let Some(cfg) = self.schema.get_fulltext_index(&index_name).cloned() else {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: fulltext index '{index_name}' not found"
            )));
        };
        let query_text = Self::literal_string(&call.arguments[1].value, proc, "query string")?;
        if query_text.trim().is_empty() {
            return Err(BindError::Invalid(format!(
                "procedure `{proc}`: queryString must not be empty"
            )));
        }
        let limit = if call.arguments.len() == 3 {
            let k = const_level(&call.arguments[2].value, "limit", proc)?;
            if k == 0 {
                return Err(unsupported("limit must be > 0".to_string()));
            }
            i64::from(k)
        } else {
            // `fulltext_search::DEFAULT_LIMIT`.
            100
        };
        let (node_out, score_out, want_node, want_score) = search_yield_names(&scope, call, proc)?;
        let node_var = self.new_binding(
            Some(&node_out),
            BindingKind::Node {
                labels: BTreeSet::from([cfg.label.clone()]),
            },
            false,
            BindingSource::Pattern { clause },
        );
        if cfg.properties.is_empty() {
            return Err(unsupported(format!(
                "fulltext index '{index_name}' has no properties"
            )));
        }
        let props: Vec<LogicalExpr> = cfg
            .properties
            .iter()
            .map(|p| search_prop(node_var, p))
            .collect();
        let quoted = || LogicalExpr::Literal(Literal::String(query_text.clone()));
        let ngram_score = |p: &LogicalExpr| {
            LogicalExpr::OperatorApplicationExp(OperatorApplication {
                operator: LogicalOperator::Subtraction,
                operands: vec![
                    LogicalExpr::Literal(Literal::Integer(1)),
                    LogicalExpr::ScalarFnCall(ScalarFnCall {
                        name: "ngramDistance".to_string(),
                        args: vec![p.clone(), quoted()],
                    }),
                ],
            })
        };
        let tokens: Vec<&str> = query_text.split_whitespace().collect();
        let (predicate, score_expr, order_desc) = match cfg.analyzer.as_str() {
            "exact" => {
                let token_ok = |tok: &str| {
                    let per_col: Vec<LogicalExpr> = props
                        .iter()
                        .map(|p| {
                            LogicalExpr::ScalarFnCall(ScalarFnCall {
                                name: "hasToken".to_string(),
                                args: vec![
                                    LogicalExpr::ScalarFnCall(ScalarFnCall {
                                        name: "lower".to_string(),
                                        args: vec![p.clone()],
                                    }),
                                    LogicalExpr::Literal(Literal::String(tok.to_lowercase())),
                                ],
                            })
                        })
                        .collect();
                    if per_col.len() == 1 {
                        per_col.into_iter().next().unwrap()
                    } else {
                        LogicalExpr::OperatorApplicationExp(OperatorApplication {
                            operator: LogicalOperator::Or,
                            operands: per_col,
                        })
                    }
                };
                let predicate = tokens.iter().map(|t| token_ok(t)).reduce(|a, b| {
                    LogicalExpr::OperatorApplicationExp(OperatorApplication {
                        operator: LogicalOperator::And,
                        operands: vec![a, b],
                    })
                });
                (predicate, LogicalExpr::Literal(Literal::Float(1.0)), false)
            }
            "ngram" => {
                let score = if props.len() == 1 {
                    ngram_score(&props[0])
                } else {
                    LogicalExpr::ScalarFnCall(ScalarFnCall {
                        name: "greatest".to_string(),
                        args: props.iter().map(&ngram_score).collect(),
                    })
                };
                let predicate = LogicalExpr::OperatorApplicationExp(OperatorApplication {
                    operator: LogicalOperator::GreaterThan,
                    operands: vec![score.clone(), LogicalExpr::Literal(Literal::Integer(0))],
                });
                (Some(predicate), score, true)
            }
            _ => {
                let haystack = if props.len() == 1 {
                    props[0].clone()
                } else {
                    let mut args: Vec<LogicalExpr> = Vec::new();
                    for (i, p) in props.iter().enumerate() {
                        if i > 0 {
                            args.push(LogicalExpr::Literal(Literal::String(" ".to_string())));
                        }
                        args.push(p.clone());
                    }
                    LogicalExpr::ScalarFnCall(ScalarFnCall {
                        name: "concat".to_string(),
                        args,
                    })
                };
                let predicate = LogicalExpr::ScalarFnCall(ScalarFnCall {
                    name: "multiSearchAnyCaseInsensitive".to_string(),
                    args: vec![
                        haystack,
                        LogicalExpr::List(
                            tokens
                                .iter()
                                .map(|t| LogicalExpr::Literal(Literal::String((*t).to_string())))
                                .collect(),
                        ),
                    ],
                });
                let score = if props.len() == 1 {
                    ngram_score(&props[0])
                } else {
                    LogicalExpr::ScalarFnCall(ScalarFnCall {
                        name: "greatest".to_string(),
                        args: props.iter().map(&ngram_score).collect(),
                    })
                };
                (Some(predicate), score, true)
            }
        };
        self.finish_search_nodes(
            input,
            scope,
            clause,
            node_var,
            &node_out,
            &score_out,
            (want_node, want_score),
            predicate,
            score_expr,
            order_desc,
            limit,
        )
    }

    /// The shared tail of an in-query search CALL: a MATCH of `node_var`
    /// (already created, carrying the index label) under `predicate`,
    /// then the projecting WITH that yields it and `score_expr`,
    /// ordered by score DESC where `order_desc` and limited to `limit`.
    /// Input-scope variables are carried through, as `subgraphNodes`
    /// carries them.
    #[allow(clippy::too_many_arguments)]
    fn finish_search_nodes(
        &mut self,
        input: BoundOp,
        scope: Scope,
        clause: usize,
        node_var: VarId,
        node_out: &str,
        score_out: &str,
        want: (bool, bool),
        predicate: Option<LogicalExpr>,
        score_expr: LogicalExpr,
        order_desc: bool,
        limit: i64,
    ) -> Result<(BoundOp, Scope), BindError> {
        let label = match &self.binding(node_var).kind {
            BindingKind::Node { labels } => labels.iter().next().cloned().unwrap_or_default(),
            _ => String::new(),
        };
        let mut parts = vec![PatternPart {
            path_var: None,
            shortest: None,
            nodes: vec![PatNode {
                var: node_var,
                labels: vec![label],
                props: Vec::new(),
                bound_before: false,
            }],
            rels: Vec::new(),
        }];
        self.infer_labels(&mut parts, &[node_var]);
        let matched = BoundOp::Match {
            input: Box::new(input),
            optional: false,
            pattern: BoundPattern { parts },
            predicate,
            introduces: vec![node_var],
        };
        let mut out = Scope::default();
        let mut items: Vec<ProjItem> = Vec::new();
        for (name, var) in scope.entries() {
            let b = self.binding(*var).clone();
            let item_var = self.new_binding(
                Some(name),
                b.kind.clone(),
                b.nullable,
                BindingSource::Projection {
                    clause,
                    of: Some(*var),
                },
            );
            items.push(ProjItem {
                var: item_var,
                name: name.clone(),
                expr: LogicalExpr::TableAlias(TableAlias(var.name())),
                aggregate: false,
                carried: false,
            });
            if let Some(g) = self.graph_vars.get(var).cloned() {
                self.graph_vars.insert(item_var, g);
            }
            out.insert(name, item_var);
        }
        let node_kind = self.binding(node_var).kind.clone();
        let node_item = self.new_binding(
            Some(node_out),
            node_kind,
            false,
            BindingSource::Projection {
                clause,
                of: Some(node_var),
            },
        );
        items.push(ProjItem {
            var: node_item,
            name: node_out.to_string(),
            expr: LogicalExpr::TableAlias(TableAlias(node_var.name())),
            aggregate: false,
            carried: false,
        });
        if want.0 {
            out.insert(node_out, node_item);
        }
        let score_item = self.new_binding(
            Some(score_out),
            BindingKind::Value,
            false,
            BindingSource::Projection { clause, of: None },
        );
        items.push(ProjItem {
            var: score_item,
            name: score_out.to_string(),
            expr: score_expr,
            aggregate: false,
            carried: false,
        });
        if want.1 {
            out.insert(score_out, score_item);
        }
        let order_by = if order_desc {
            vec![SortKey {
                expr: LogicalExpr::TableAlias(TableAlias(score_item.name())),
                descending: true,
            }]
        } else {
            Vec::new()
        };
        Ok((
            BoundOp::Project {
                input: Box::new(matched),
                projection: Projection {
                    kind: ProjectionKind::With,
                    distinct: false,
                    items,
                    order_by,
                    skip: None,
                    limit: Some(limit),
                    filter: None,
                },
            },
            out,
        ))
    }

    /// Bind the arms of an uncorrelated `CALL { }` body's UNION, each on a
    /// fresh scope: the UNION's columns are the first arm's, matched by
    /// name in its order (as a statement's UNION).
    fn bind_fresh_union(
        &mut self,
        q: &ClauseStatement<'_>,
    ) -> Result<(BoundOp, Vec<(String, VarId)>), BindError> {
        let all = matches!(q.unions[0].0, UnionType::All);
        if q.unions
            .iter()
            .any(|(t, _)| matches!(t, UnionType::All) != all)
        {
            return Err(BindError::Invalid(
                "Invalid combination of UNION and UNION ALL".to_string(),
            ));
        }
        let mut arms = Vec::new();
        let mut arm_columns = Vec::new();
        let mut first: Option<Vec<(String, VarId)>> = None;
        for arm in std::iter::once(&q.first).chain(q.unions.iter().map(|(_, q)| q)) {
            let (plan, _, cols) = self.bind_clauses_from(arm, None, None, false)?;
            if cols.is_empty() {
                return Err(BindError::Invalid(
                    "A CALL { } subquery must conclude with RETURN".to_string(),
                ));
            }
            match &first {
                None => {
                    arm_columns.push(cols.iter().map(|(_, v)| *v).collect());
                    first = Some(cols);
                }
                Some(names) => {
                    let aligned: Option<Vec<VarId>> = names
                        .iter()
                        .map(|(n, _)| cols.iter().find(|(m, _)| m == n).map(|(_, v)| *v))
                        .collect();
                    match aligned {
                        Some(vars) if cols.len() == names.len() => arm_columns.push(vars),
                        _ => return Err(BindError::Invalid(
                            "All sub queries in an UNION must have the same return column names"
                                .to_string(),
                        )),
                    }
                }
            }
            arms.push(plan);
        }
        Ok((
            BoundOp::Union {
                arms,
                arm_columns,
                all,
            },
            first.unwrap_or_default(),
        ))
    }

    /// A fresh synthetic row-number binding, named so no outer name collides.
    /// shortcut: the name is user-writable in principle; a body naming
    /// `__cg_call_row` itself would shadow it (and lose it at the drop).
    fn fresh_rowid(&mut self, scope: &Scope) -> (String, VarId) {
        let mut name = "__cg_call_row".to_string();
        let mut n = 0;
        while scope.lookup(&name).is_some() {
            n += 1;
            name = format!("__cg_call_row_{n}");
        }
        let var = self.new_binding(Some(&name), BindingKind::Value, false, BindingSource::Local);
        (name, var)
    }

    /// Bind a correlated `CALL { }` body over `BoundOp::RowId`, then drop
    /// the row number: the retry when grouping by the outer values would
    /// fold duplicate outer rows (the caller's `inexact_correlated_body`).
    #[allow(clippy::too_many_arguments)]
    fn bind_correlated_with_rowid(
        &mut self,
        q: &ClauseQuery<'_>,
        scope: Scope,
        op: BoundOp,
        prefix_ops: usize,
        single: bool,
        distinct: bool,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let (name, var) = self.fresh_rowid(&scope);
        let mut scope2 = scope;
        scope2.insert(&name, var);
        let op2 = BoundOp::RowId {
            input: Box::new(op),
            var,
        };
        let (body, body_scope, _) = self.bind_clauses(q, Some((scope2, op2)))?;
        let body_ops = Self::op_depth(&body) - prefix_ops - 1;
        if let Some(why) = Self::inexact_correlated_body(&body, body_ops, single, distinct, true) {
            return Err(BindError::Unsupported(why));
        }
        let mut items = Vec::new();
        let mut out = Scope::default();
        for (n, v) in body_scope.entries() {
            if n == &name {
                continue;
            }
            let b = self.binding(*v).clone();
            let item_var = self.new_binding(
                Some(n),
                b.kind.clone(),
                b.nullable,
                BindingSource::Projection {
                    clause,
                    of: Some(*v),
                },
            );
            items.push(ProjItem {
                var: item_var,
                name: n.clone(),
                expr: LogicalExpr::TableAlias(TableAlias(v.name())),
                aggregate: false,
                carried: false,
            });
            out.insert(n, item_var);
        }
        Ok((
            BoundOp::Project {
                input: Box::new(body),
                projection: Projection {
                    kind: ProjectionKind::With,
                    distinct: false,
                    items,
                    order_by: Vec::new(),
                    skip: None,
                    limit: None,
                    filter: None,
                },
            },
            out,
        ))
    }

    /// Bind the arms of a `CALL { }` body's UNION on the outer rows: each arm
    /// reads them and returns its columns. The UNION's columns are the first
    /// arm's, and its rows replace the outer ones: an outer name a later
    /// clause needs must be returned by every arm.
    fn bind_union_body(
        &mut self,
        q: &ClauseStatement<'_>,
        scope: Scope,
        input: BoundOp,
        single: bool,
        rowid: Option<(String, VarId)>,
    ) -> Result<(BoundOp, Scope), BindError> {
        let all = matches!(q.unions[0].0, UnionType::All);
        if q.unions
            .iter()
            .any(|(t, _)| matches!(t, UnionType::All) != all)
        {
            return Err(BindError::Invalid(
                "Invalid combination of UNION and UNION ALL".to_string(),
            ));
        }
        // Each arm is lowered once over all outer rows at once, not once per
        // row: an arm that aggregates without an outer name among its
        // grouping keys would fold the rows together, and UNION (not ALL)
        // de-duplicates across them. Both need one outer row.
        if !all && !single {
            return Err(BindError::Unsupported(
                "a CALL { } subquery with UNION (not ALL) over several outer rows".to_string(),
            ));
        }
        // With a row number (the caller's retry after a refusal): each arm
        // carries it as its last column, so its DISTINCT / aggregation keys
        // by the outer row; dropped after the UNION, below.
        let (scope, input, carry) = match &rowid {
            Some((name, var)) => {
                let mut s = scope;
                s.insert(name, *var);
                (
                    s,
                    BoundOp::RowId {
                        input: Box::new(input),
                        var: *var,
                    },
                    Some(vec![name.clone()]),
                )
            }
            None => (scope, input, None),
        };
        let prefix_ops = Self::op_depth(&input);
        let mut first: Option<Vec<(String, VarId)>> = None;
        let mut arms = Vec::new();
        let mut arm_columns = Vec::new();
        for arm in std::iter::once(&q.first).chain(q.unions.iter().map(|(_, q)| q)) {
            let (plan, _, cols) = self.bind_clauses_from(
                arm,
                Some((scope.clone(), input.clone())),
                carry.clone(),
                false,
            )?;
            if let Some(why) = Self::inexact_union_arm(
                &plan,
                Self::op_depth(&plan) - prefix_ops,
                single,
                rowid.is_some(),
            ) {
                return Err(BindError::Unsupported(why));
            }
            // The row number stays a UNION column (each arm's last): the
            // lowering's arm shapes are its RETURN items'. It is dropped
            // by a projection after the UNION, below.
            let Some(names) = &first else {
                arm_columns.push(cols.iter().map(|(_, v)| *v).collect());
                first = Some(cols);
                arms.push(plan);
                continue;
            };
            // Matched by name, in the first arm's order.
            let aligned: Option<Vec<VarId>> = names
                .iter()
                .map(|(n, _)| cols.iter().find(|(m, _)| m == n).map(|(_, v)| *v))
                .collect();
            match aligned {
                Some(vars) if cols.len() == names.len() => arm_columns.push(vars),
                _ => {
                    return Err(BindError::Invalid(
                        "All sub queries in an UNION must have the same return column names"
                            .to_string(),
                    ))
                }
            }
            arms.push(plan);
        }
        let columns = first.unwrap_or_default();
        if columns.is_empty() {
            return Err(BindError::Invalid(
                "A CALL { } subquery must conclude with RETURN".to_string(),
            ));
        }
        let mut out = Scope::default();
        for (name, var) in &columns {
            out.insert(name, *var);
        }
        let union = BoundOp::Union {
            arms,
            arm_columns,
            all,
        };
        // Drop the row number (a UNION column above) from the scope.
        if let Some((rowid_name, _)) = &rowid {
            let mut items = Vec::new();
            let mut dropped = Scope::default();
            for (name, var) in &columns {
                if name == rowid_name {
                    continue;
                }
                let b = self.binding(*var).clone();
                let item_var = self.new_binding(
                    Some(name),
                    b.kind.clone(),
                    b.nullable,
                    BindingSource::Projection {
                        clause: self.clause,
                        of: Some(*var),
                    },
                );
                items.push(ProjItem {
                    var: item_var,
                    name: name.clone(),
                    expr: LogicalExpr::TableAlias(TableAlias(var.name())),
                    aggregate: false,
                    carried: false,
                });
                dropped.insert(name, item_var);
            }
            return Ok((
                BoundOp::Project {
                    input: Box::new(union),
                    projection: Projection {
                        kind: ProjectionKind::With,
                        distinct: false,
                        items,
                        order_by: Vec::new(),
                        skip: None,
                        limit: None,
                        filter: None,
                    },
                },
                dropped,
            ));
        }
        Ok((union, out))
    }

    /// Why a UNION arm's row-shaping clauses are not per outer row, if they
    /// are not: the arm is lowered once over all the outer rows. `body_ops`
    /// stops at the outer plan, which is evaluated once as Neo4j does.
    fn inexact_union_arm(
        op: &BoundOp,
        body_ops: usize,
        single: bool,
        rowid: bool,
    ) -> Option<String> {
        if body_ops == 0 {
            return None;
        }
        let rest = body_ops - 1;
        match op {
            BoundOp::Project { input, projection } => {
                // With a carried row number the arm's DISTINCT keys by it:
                // one evaluation per outer row, duplicates included.
                if !single && !rowid && projection.distinct {
                    return Some(
                        "a CALL { } subquery with UNION whose arm is DISTINCT over several \
                         outer rows"
                            .to_string(),
                    );
                }
                if !single && projection.aggregates() {
                    if !projection.items.iter().any(|i| !i.aggregate && !i.carried) {
                        return Some(
                            "a CALL { } subquery with UNION whose arm aggregates with no \
                             grouping key over several outer rows: for a row with no match \
                             it returns one row (count 0), an inlined arm none"
                                .to_string(),
                        );
                    }
                    if !rowid {
                        return Some(
                            "a CALL { } subquery with UNION whose arm aggregates over several \
                             outer rows"
                                .to_string(),
                        );
                    }
                }
                if !single && (projection.skip.is_some() || projection.limit.is_some()) {
                    return Some(
                        "a CALL { } subquery with UNION whose arm has SKIP or LIMIT over \
                         several outer rows"
                            .to_string(),
                    );
                }
                Self::inexact_union_arm(input, rest, single, rowid)
            }
            BoundOp::Skip { input, .. } | BoundOp::Limit { input, .. } => {
                if !single {
                    return Some(
                        "a CALL { } subquery with UNION whose arm has SKIP or LIMIT over \
                         several outer rows"
                            .to_string(),
                    );
                }
                Self::inexact_union_arm(input, rest, single, rowid)
            }
            BoundOp::Match { input, .. }
            | BoundOp::Unwind { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::Call { input, .. }
            | BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::RowId { input, .. }
            | BoundOp::Dijkstra { input, .. } => {
                Self::inexact_union_arm(input, rest, single, rowid)
            }
            BoundOp::Union { arms, .. } => arms
                .iter()
                .find_map(|a| Self::inexact_union_arm(a, rest, single, rowid)),
            BoundOp::Unit | BoundOp::Input { .. } => None,
        }
    }

    /// Whether `op` has at most one row, whatever rows its input has.
    fn at_most_one_row(op: &BoundOp) -> bool {
        match op {
            BoundOp::Unit => true,
            // An aggregation with no grouping key is one row; a projection
            // with LIMIT 1 (or over at most one row) is at most one.
            BoundOp::Project { input, projection } => {
                projection.limit.is_some_and(|l| l <= 1)
                    || (projection.aggregates() && !projection.items.iter().any(|i| !i.aggregate))
                    || Self::at_most_one_row(input)
            }
            BoundOp::Filter { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::RowId { input, .. }
            | BoundOp::Dijkstra { input, .. } => Self::at_most_one_row(input),
            BoundOp::Limit { input, count } => *count <= 1 || Self::at_most_one_row(input),
            // A cross join: one row iff each side has one.
            BoundOp::Call { input, plan, .. } => {
                Self::at_most_one_row(input) && Self::at_most_one_row(plan)
            }
            BoundOp::Match { .. }
            | BoundOp::Unwind { .. }
            | BoundOp::Union { .. }
            | BoundOp::Input { .. } => false,
        }
    }

    /// The number of clauses in `op`: a linear plan, a UNION's longest arm.
    fn op_depth(op: &BoundOp) -> usize {
        match op {
            BoundOp::Unit => 1,
            BoundOp::Match { input, .. }
            | BoundOp::Unwind { input, .. }
            | BoundOp::Project { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::Call { input, .. }
            | BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::RowId { input, .. }
            | BoundOp::Dijkstra { input, .. } => 1 + Self::op_depth(input),
            BoundOp::Input { .. } => 1,
            BoundOp::Union { arms, .. } => 1 + arms.iter().map(Self::op_depth).max().unwrap_or(0),
        }
    }

    /// Why inlining a correlated CALL body is not exact, if it is not.
    ///
    /// `body_ops` is the number of clauses the body adds on top of the outer
    /// plan (the clauses before the CALL are evaluated once, as Neo4j does).
    /// The body is lowered once over all outer rows. That equals one
    /// evaluation per row only when its row-shaping clauses (DISTINCT, SKIP,
    /// LIMIT, ORDER BY) see one outer row, and an aggregate the query gives no
    /// grouping key is never exact:
    /// over an empty group Neo4j gives it one row (`count` 0), while the
    /// inlined inner join drops the outer row first.
    fn inexact_correlated_body(
        op: &BoundOp,
        body_ops: usize,
        single: bool,
        outer_distinct: bool,
        rowid: bool,
    ) -> Option<String> {
        if body_ops == 0 {
            return None;
        }
        let rest = body_ops - 1;
        match op {
            BoundOp::Project { input, projection } => {
                // With a carried row number DISTINCT keys by it, and an
                // aggregate groups by it: one evaluation per outer row,
                // duplicate outer rows included.
                if !single && !rowid && projection.distinct {
                    return Some(
                        "a CALL { } subquery that is DISTINCT over several outer rows".to_string(),
                    );
                }
                if !single && (projection.skip.is_some() || projection.limit.is_some()) {
                    return Some(
                        "a CALL { } subquery with SKIP or LIMIT over several outer rows"
                            .to_string(),
                    );
                }
                if !single && !projection.order_by.is_empty() {
                    return Some(ORDER_BY_OVER_SEVERAL_ROWS.to_string());
                }
                if projection.aggregates() {
                    if !projection.items.iter().any(|i| !i.aggregate && !i.carried) {
                        return Some(
                            "a CALL { } subquery that aggregates with no grouping key: over an \
                             empty group it returns one row (count 0), an inlined body none"
                                .to_string(),
                        );
                    }
                    if !single && !outer_distinct && !rowid {
                        return Some(
                            "a CALL { } subquery that aggregates over several outer rows that \
                             may repeat"
                                .to_string(),
                        );
                    }
                }
                Self::inexact_correlated_body(input, rest, single, outer_distinct, rowid)
            }
            BoundOp::Skip { input, .. } | BoundOp::Limit { input, .. } => {
                if !single {
                    return Some(
                        "a CALL { } subquery with SKIP or LIMIT over several outer rows"
                            .to_string(),
                    );
                }
                Self::inexact_correlated_body(input, rest, single, outer_distinct, rowid)
            }
            BoundOp::Sort { input, .. } => {
                if !single {
                    return Some(ORDER_BY_OVER_SEVERAL_ROWS.to_string());
                }
                Self::inexact_correlated_body(input, rest, single, outer_distinct, rowid)
            }
            BoundOp::Match { input, .. }
            | BoundOp::Unwind { input, .. }
            | BoundOp::Filter { input, .. }
            | BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::RowId { input, .. }
            | BoundOp::Dijkstra { input, .. } => {
                Self::inexact_correlated_body(input, rest, single, outer_distinct, rowid)
            }
            BoundOp::Input { .. } => None,
            BoundOp::Union { arms, .. } => arms.iter().find_map(|a| {
                Self::inexact_correlated_body(a, rest, single, outer_distinct, rowid)
            }),
            BoundOp::Call { input, .. } => {
                Self::inexact_correlated_body(input, rest, single, outer_distinct, rowid)
            }
            BoundOp::Unit => None,
        }
    }

    /// Whether `op`'s rows, projected on `names`, are pairwise distinct
    /// because every row is written out as a literal: a literal `UNWIND` and
    /// the projections over it. `false` when any row is not literal.
    fn literal_rows_distinct(op: &BoundOp, scope: &Scope, names: &[String]) -> bool {
        let Some(rows) = Self::literal_rows(op) else {
            return false;
        };
        let Some(vars) = names
            .iter()
            .map(|n| scope.lookup(n))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        // Rows are compared as Cypher compares them (`CanonValue`), which is
        // how the inlined body's GROUP BY folds them too.
        let mut seen: Vec<Vec<CanonValue>> = Vec::new();
        // ClickHouse holds a boolean and a number in one column as the same
        // value (`true` and `1`, and any number read as a `Bool`, #1573):
        // rows that differ only so are not proven distinct.
        let mut kinds: HashMap<(usize, Vec<String>), (bool, bool)> = HashMap::new();
        for row in &rows {
            let mut key = Vec::with_capacity(vars.len());
            for (col, v) in vars.iter().enumerate() {
                let Some((_, value)) = row.iter().find(|(w, _)| w == v) else {
                    return false;
                };
                value.leaf_kinds(col, &mut Vec::new(), &mut kinds);
                key.push(value.canonical());
            }
            if seen.contains(&key) {
                return false;
            }
            seen.push(key);
        }
        !kinds.values().any(|(boolean, number)| *boolean && *number)
    }

    /// The literal rows `op` produces: each row is its bindings' values.
    fn literal_rows(op: &BoundOp) -> Option<Vec<Vec<(VarId, LitValue)>>> {
        match op {
            BoundOp::Unit => Some(vec![Vec::new()]),
            BoundOp::Unwind { input, expr, var } => {
                let base = Self::literal_rows(input)?;
                let LogicalExpr::List(items) = expr else {
                    return None;
                };
                let mut out = Vec::new();
                for row in &base {
                    for item in items {
                        let value = Self::literal_value(item, row)?;
                        let mut r = row.clone();
                        r.push((*var, value));
                        out.push(r);
                    }
                }
                Some(out)
            }
            BoundOp::Project { input, projection }
                if !projection.aggregates()
                    && !projection.distinct
                    && projection.skip.is_none()
                    && projection.limit.is_none() =>
            {
                let base = Self::literal_rows(input)?;
                let mut out = Vec::new();
                for row in &base {
                    let mut r = Vec::with_capacity(projection.items.len());
                    for item in &projection.items {
                        r.push((item.var, Self::literal_value(&item.expr, row)?));
                    }
                    out.push(r);
                }
                Some(out)
            }
            // A filter, sort, skip or limit only removes / orders rows: a
            // distinct set stays distinct.
            BoundOp::Filter { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. } => Self::literal_rows(input),
            _ => None,
        }
    }

    /// The value of `e` on `row`, when it is a literal (a map or list of
    /// literals included).
    fn literal_value(e: &LogicalExpr, row: &[(VarId, LitValue)]) -> Option<LitValue> {
        match e {
            LogicalExpr::Literal(l) => Some(LitValue::Lit(l.clone())),
            LogicalExpr::TableAlias(TableAlias(name)) => {
                let var = parse_var(name)?;
                row.iter().find(|(w, _)| *w == var).map(|(_, v)| v.clone())
            }
            LogicalExpr::PropertyAccessExp(pa) => {
                let PropertyValue::Column(key) = &pa.column else {
                    return None;
                };
                let LitValue::Map(entries) =
                    Self::literal_value(&LogicalExpr::TableAlias(pa.table_alias.clone()), row)?
                else {
                    return None;
                };
                entries
                    .iter()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| v.clone())
            }
            LogicalExpr::List(items) => items
                .iter()
                .map(|i| Self::literal_value(i, row))
                .collect::<Option<Vec<_>>>()
                .map(LitValue::List),
            LogicalExpr::MapLiteral(entries) => entries
                .iter()
                .map(|(k, v)| Some((k.clone(), Self::literal_value(v, row)?)))
                .collect::<Option<Vec<_>>>()
                .map(LitValue::Map),
            _ => None,
        }
    }

    /// An updating clause of a write statement (`bind_write_statement`): its
    /// operations, on the nodes `scope` binds.
    fn bind_update(&mut self, clause: &Clause<'_>, scope: &Scope) -> Result<(), BindError> {
        let node = |b: &Binder, name: &str, clause: &str| -> Result<VarId, BindError> {
            if b.created.iter().any(|c| c == name) {
                return Err(BindError::Unsupported(format!(
                    "{clause} of a node a CREATE of the statement created"
                )));
            }
            let Some(v) = scope.lookup(name) else {
                return Err(BindError::UndefinedVariable(name.to_string()));
            };
            match b.binding(v).kind {
                BindingKind::Node { .. } => Ok(v),
                BindingKind::Rel { .. } => Err(BindError::Unsupported(format!(
                    "{clause} of a relationship"
                ))),
                _ => Err(BindError::Unsupported(format!("{clause} of a value"))),
            }
        };
        let mut ops = Vec::new();
        match clause {
            Clause::Set(set) => {
                for item in &set.set_items {
                    let (Operator::Equal, [Expression::PropertyAccessExp(target), value]) =
                        (&item.operator, item.operands.as_slice())
                    else {
                        return Err(BindError::Unsupported(
                            "a SET item other than `v.property = value`".to_string(),
                        ));
                    };
                    let var = node(self, &target.base, "SET")?;
                    if let Some(why) =
                        crate::query_planner::logical_expr::unreadable_property_key(&target.key)
                    {
                        return Err(BindError::Unsupported(why));
                    }
                    let value = self.expr(value, &[scope])?;
                    no_aggregate(&value, "Invalid use of aggregating function in SET")?;
                    ops.push(BoundWrite::Set {
                        var,
                        property: target.key.to_string(),
                        value,
                        clause: self.clause,
                    });
                }
            }
            Clause::Remove(remove) => {
                for item in &remove.remove_items {
                    let var = node(self, &item.base, "REMOVE")?;
                    if let Some(why) =
                        crate::query_planner::logical_expr::unreadable_property_key(&item.key)
                    {
                        return Err(BindError::Unsupported(why));
                    }
                    ops.push(BoundWrite::Remove {
                        var,
                        property: item.key.to_string(),
                        clause: self.clause,
                    });
                }
            }
            Clause::Delete(delete) => {
                for item in &delete.delete_items {
                    let Expression::Variable(name) = item else {
                        return Err(BindError::Unsupported(
                            "a DELETE of other than a variable".to_string(),
                        ));
                    };
                    let var = node(self, name, "DELETE")?;
                    ops.push(BoundWrite::Delete {
                        var,
                        detach: delete.is_detach,
                        clause: self.clause,
                    });
                }
            }
            Clause::Create(create) => {
                for pattern in &create.path_patterns {
                    let PathPattern::Node(n) = pattern else {
                        return Err(BindError::Unsupported(
                            "CREATE of a relationship".to_string(),
                        ));
                    };
                    let label = match n.labels.as_deref() {
                        Some([one]) => one.to_string(),
                        _ => {
                            return Err(BindError::Unsupported(
                                "CREATE of a node of other than one label".to_string(),
                            ))
                        }
                    };
                    if let Some(name) = n.name.as_deref() {
                        if scope.lookup(name).is_some() || self.created.iter().any(|c| c == name) {
                            return Err(BindError::AlreadyDeclared(name.to_string()));
                        }
                        self.created.push(name.to_string());
                    }
                    let mut properties: Vec<(String, LogicalExpr)> = Vec::new();
                    for p in n.properties.iter().flatten() {
                        let Property::PropertyKV(kv) = p else {
                            return Err(BindError::Unsupported(
                                "CREATE with a parameter map".to_string(),
                            ));
                        };
                        if let Some(why) =
                            crate::query_planner::logical_expr::unreadable_property_key(&kv.key)
                        {
                            return Err(BindError::Unsupported(why));
                        }
                        let value = self.expr(&kv.value, &[scope])?;
                        no_aggregate(&value, "Invalid use of aggregating function in CREATE")?;
                        // A key given twice: the last.
                        properties.retain(|(k, _)| *k != kv.key);
                        properties.push((kv.key.to_string(), value));
                    }
                    ops.push(BoundWrite::Create {
                        label,
                        properties,
                        clause: self.clause,
                    });
                }
            }
            _ => {
                return Err(BindError::Unsupported(
                    "internal: not an updating clause".to_string(),
                ))
            }
        }
        if let Some(writes) = self.writes.as_mut() {
            writes.extend(ops);
        }
        Ok(())
    }

    // ---------------------------------------------------------------- MATCH

    #[allow(clippy::too_many_arguments)]
    fn bind_match(
        &mut self,
        input: BoundOp,
        scope: Scope,
        parts: &[(Option<&str>, &PathPattern<'_>)],
        where_: Option<&Expression<'_>>,
        optional: bool,
        clause: usize,
    ) -> Result<(BoundOp, Scope), BindError> {
        let mut pb = PatternBuilder {
            input_scope: &scope,
            clause_vars: HashMap::new(),
            value_nodes: HashMap::new(),
            ties: Vec::new(),
            anon_nodes: HashMap::new(),
            introduces: Vec::new(),
            optional,
            clause,
        };
        // Phase 1: allocate every pattern variable (so inline property maps
        // and the WHERE can refer to any of them).
        let mut shaped: Vec<ShapedPart<'_, '_>> = Vec::new();
        for (path_var, pattern) in parts {
            shaped.push(pb.shape(self, *path_var, pattern)?);
        }
        let mut clause_scope = scope.clone();
        for v in &pb.introduces {
            if let Some(name) = self.binding(*v).name.clone() {
                if self.binding(*v).source != BindingSource::Local {
                    clause_scope.insert(&name, *v);
                }
            }
        }
        // Phase 2: inline property maps.
        let mut bound_parts = Vec::new();
        for sp in shaped {
            bound_parts.push(sp.bind_props(self, &clause_scope)?);
        }
        // Label inference over the whole clause.
        self.infer_labels(&mut bound_parts, &pb.introduces);
        let mut predicate = where_.map(|w| self.expr(w, &[&clause_scope])).transpose()?;
        if let Some(p) = &predicate {
            no_aggregate(p, AGGREGATE_MISPLACED)?;
        }
        // A value used as a node is the clause's node there: the node it
        // holds (`expr::NODE_TIE`; a value that is no node is Neo4j's type
        // error, not lowered).
        for (node, value) in &pb.ties {
            let tie = LogicalExpr::ScalarFnCall(ScalarFnCall {
                name: super::expr::NODE_TIE.to_string(),
                args: vec![
                    LogicalExpr::TableAlias(TableAlias(node.name())),
                    LogicalExpr::TableAlias(TableAlias(value.name())),
                ],
            });
            predicate = Some(match predicate {
                Some(p) => LogicalExpr::OperatorApplicationExp(OperatorApplication {
                    operator: LogicalOperator::And,
                    operands: vec![p, tie],
                }),
                None => tie,
            });
        }
        let pattern = BoundPattern { parts: bound_parts };
        Ok((
            BoundOp::Match {
                input: Box::new(input),
                optional,
                pattern,
                predicate,
                introduces: pb.introduces.clone(),
            },
            clause_scope,
        ))
    }

    fn infer_labels(&mut self, parts: &mut [PatternPart], introduces: &[VarId]) {
        // Slots: one per distinct node variable, one per relationship.
        let mut node_index: HashMap<VarId, usize> = HashMap::new();
        let mut nodes: Vec<NodeSlot> = Vec::new();
        let mut node_vars: Vec<VarId> = Vec::new();
        let mut rels: Vec<RelSlot> = Vec::new();
        let mut rel_vars: Vec<VarId> = Vec::new();
        let f = &self.feasibility;
        for part in parts.iter() {
            for n in &part.nodes {
                let fixed = !introduces.contains(&n.var);
                let idx = *node_index.entry(n.var).or_insert_with(|| {
                    let labels = match &self.bindings[n.var.0 as usize].kind {
                        BindingKind::Node { labels } if fixed => labels.clone(),
                        _ => f.all_labels.clone(),
                    };
                    nodes.push(NodeSlot { labels, fixed });
                    node_vars.push(n.var);
                    nodes.len() - 1
                });
                // Written labels are alternatives; several occurrences of one
                // variable intersect. A label the schema lacks matches nothing.
                // A variable bound before the clause is narrowed here only for
                // this clause's inference; its binding keeps its labels.
                if !n.labels.is_empty() {
                    let written: BTreeSet<String> = n.labels.iter().cloned().collect();
                    let slot = &mut nodes[idx];
                    slot.labels = slot.labels.intersection(&written).cloned().collect();
                }
            }
        }
        for part in parts.iter() {
            for (i, r) in part.rels.iter().enumerate() {
                // A relationship bound before the clause starts from its bound
                // types (its written types, if any, narrow this clause only).
                let start: BTreeSet<String> = match &self.bindings[r.var.0 as usize].kind {
                    BindingKind::Rel { types, .. } if r.bound_before => types.clone(),
                    _ => f.all_types.clone(),
                };
                let types: BTreeSet<String> = if r.types.is_empty() {
                    start
                } else {
                    r.types
                        .iter()
                        .filter(|t| start.contains(*t))
                        .cloned()
                        .collect()
                };
                rels.push(RelSlot {
                    left: node_index[&part.nodes[i].var],
                    right: node_index[&part.nodes[i + 1].var],
                    direction: r.direction,
                    length: r.length,
                    types,
                    fixed: r.bound_before,
                });
                rel_vars.push(r.var);
            }
        }
        infer(f, &mut nodes, &mut rels);
        for (slot, var) in nodes.iter().zip(&node_vars) {
            if introduces.contains(var) {
                self.bindings[var.0 as usize].kind = BindingKind::Node {
                    labels: slot.labels.clone(),
                };
            }
        }
        for (slot, var) in rels.iter().zip(&rel_vars) {
            if introduces.contains(var) {
                if let BindingKind::Rel { types, .. } = &mut self.bindings[var.0 as usize].kind {
                    *types = slot.types.clone();
                }
            }
        }
    }

    // ----------------------------------------------------------- PROJECTION

    fn bind_projection(
        &mut self,
        raw: &RawProjection<'_, '_>,
        input: &Scope,
        clause: usize,
    ) -> Result<(Projection, Scope, Option<LogicalExpr>), BindError> {
        let what = match raw.kind {
            ProjectionKind::With => "WITH",
            ProjectionKind::Return => "RETURN",
        };
        // Explicit items, in the input scope.
        let mut explicit: Vec<ProjItem> = Vec::new();
        for it in &raw.items {
            let name = match (it.alias, it.expr) {
                (Some(a), _) => a.to_string(),
                (None, Expression::Variable(v)) => v.to_string(),
                (None, _) => match (raw.kind, it.text) {
                    (ProjectionKind::Return, Some(t)) => t.to_string(),
                    _ => return Err(BindError::MissingAlias(what)),
                },
            };
            if name.is_empty() {
                // The escaped empty name (`` AS `` ``) is a name in Neo4j; no
                // SQL dialect has an empty column name.
                return Err(BindError::Unsupported(
                    "an empty name (``) as a column".to_string(),
                ));
            }
            if explicit.iter().any(|i| i.name == name) {
                return Err(BindError::DuplicateColumn(name));
            }
            let expr = self.expr(it.expr, &[input])?;
            let aggregate = contains_aggregate(&expr);
            explicit.push(ProjItem {
                var: VarId(u32::MAX), // assigned below
                name,
                expr,
                aggregate,
                carried: false,
            });
        }
        // `*` (Neo4j 5.26): the variables in scope in name order, except the
        // names projected explicitly; the explicit items follow.
        let mut items: Vec<ProjItem> = Vec::new();
        if raw.star {
            let mut entries: Vec<&(String, VarId)> = input.entries().iter().collect();
            if entries.is_empty() {
                return Err(BindError::Invalid(format!(
                    "{what} * is not allowed when there are no variables in scope"
                )));
            }
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, var) in entries {
                if explicit.iter().any(|i| &i.name == name) {
                    continue;
                }
                items.push(ProjItem {
                    var: *var,
                    name: name.clone(),
                    expr: LogicalExpr::TableAlias(TableAlias(var.name())),
                    aggregate: false,
                    carried: false,
                });
            }
        }
        items.extend(explicit);
        // A correlated CALL body keeps the outer names visible (and, when
        // aggregating, groups by them): one body evaluation per outer row.
        for name in &raw.carry {
            if items.iter().any(|i| &i.name == name) {
                continue;
            }
            let Some(var) = input.lookup(name) else {
                continue;
            };
            items.push(ProjItem {
                var,
                name: name.clone(),
                expr: LogicalExpr::TableAlias(TableAlias(var.name())),
                aggregate: false,
                carried: true,
            });
        }
        let aggregating = items.iter().any(|i| i.aggregate);
        // Bare variables projected without aggregation (grouping keys when
        // aggregating), by generated name -> the item.
        let bare_items: Vec<(String, usize)> = items
            .iter()
            .enumerate()
            .filter(|(_, i)| !i.aggregate)
            .filter_map(|(idx, i)| match &i.expr {
                LogicalExpr::TableAlias(TableAlias(n)) => Some((n.clone(), idx)),
                _ => None,
            })
            .collect();
        // Implicit grouping: outside aggregate calls, an aggregating item may
        // only use grouping-key expressions, properties of a grouping-key
        // variable, and its own local variables.
        if aggregating {
            let keys: Vec<(LogicalExpr, LogicalExpr)> = items
                .iter()
                .filter(|i| !i.aggregate)
                .map(|i| {
                    (
                        i.expr.clone(),
                        LogicalExpr::Literal(crate::query_planner::logical_expr::Literal::Null),
                    )
                })
                .collect();
            for it in items.iter().filter(|i| i.aggregate) {
                let without_keys = replace_subtrees(it.expr.clone(), &keys);
                if let Some(v) = referenced_names(&without_keys, true)
                    .into_iter()
                    .find(|n| !self.is_local(n) && !bare_items.iter().any(|(k, _)| k == n))
                {
                    return Err(BindError::Invalid(format!(
                        "Aggregation column contains implicit grouping expressions: `{}` is \
                         neither aggregated nor a grouping key",
                        self.display_name(&v)
                    )));
                }
            }
        }
        // Output bindings: a bare variable passes its binding's kind through.
        let mut out = Scope::default();
        for it in items.iter_mut() {
            let (kind, nullable, of) = match &it.expr {
                LogicalExpr::TableAlias(TableAlias(n)) if !it.aggregate => {
                    let v = parse_var(n).expect("bound name");
                    let b = self.binding(v);
                    (b.kind.clone(), b.nullable, Some(v))
                }
                _ => (BindingKind::Value, false, None),
            };
            it.var = self.new_binding(
                Some(&it.name),
                kind,
                nullable,
                BindingSource::Projection { clause, of },
            );
            // A graph name passed through keeps naming its graph (#1585).
            if let Some(src) = of {
                if let Some(g) = self.graph_vars.get(&src).cloned() {
                    self.graph_vars.insert(it.var, g);
                }
            }
            out.insert(&it.name, it.var);
        }
        // ORDER BY and WHERE: projected names, then (without aggregation or
        // DISTINCT) the input scope. With aggregation or DISTINCT, an input
        // expression is allowed only where it equals a projected one (and a
        // grouping-key variable's properties); it is rewritten to the item.
        let restricted = aggregating || raw.distinct;
        let projected: Vec<(LogicalExpr, LogicalExpr)> = items
            .iter()
            .map(|i| {
                (
                    i.expr.clone(),
                    LogicalExpr::TableAlias(TableAlias(i.var.name())),
                )
            })
            .collect();
        let key_vars: HashMap<String, String> = bare_items
            .iter()
            .map(|(n, idx)| (n.clone(), items[*idx].var.name()))
            .collect();
        let item_vars: BTreeSet<String> = items.iter().map(|i| i.var.name()).collect();
        let out_names: BTreeSet<&str> = items.iter().map(|i| i.name.as_str()).collect();
        let order_by_misplaced = if aggregating {
            "Illegal aggregation expression(s) in order by"
        } else {
            "Cannot use aggregation in ORDER BY if there are no aggregate expressions in the \
             preceding RETURN"
        };
        let bind_modifier = |me: &mut Self,
                             e: &Expression<'_>,
                             is_order_by: bool|
         -> Result<LogicalExpr, BindError> {
            let mut bound = me.expr(e, &[&out, input])?;
            // A subquery reads the record it is evaluated for: with DISTINCT
            // or aggregation, that is the projected one only (an input
            // variable rewritten to an item would leave the subquery reading
            // the variable). The rewrite below would bind it twice.
            let subqueries = subquery_vars(&bound);
            if restricted
                && subqueries.iter().any(|s| {
                    me.subqueries
                        .iter()
                        .filter(|sq| sq.var == *s)
                        .flat_map(|sq| &sq.correlation)
                        .any(|v| !item_vars.contains(&v.name()))
                })
            {
                return Err(BindError::Unsupported(
                    "a subquery expression reading an input variable in the ORDER BY / WHERE \
                     of a DISTINCT or aggregating WITH / RETURN"
                        .to_string(),
                ));
            }
            if is_order_by && subqueries.is_empty() {
                // Neo4j resolves an ORDER BY expression that equals a
                // projected expression to that item before resolving names:
                // `RETURN a.age AS a ORDER BY a.age` sorts by the item. Taken
                // only when nothing left refers to an input variable whose
                // name an item now shadows.
                if let Ok(in_input) = me.expr(e, &[input]) {
                    let rewritten = replace_subtrees(in_input, &projected);
                    let shadowed = referenced_names(&rewritten, false).into_iter().any(|n| {
                        !item_vars.contains(&n)
                            && !me.is_local(&n)
                            && out_names.contains(me.display_name(&n).as_str())
                    });
                    if !shadowed {
                        bound = rewritten;
                    }
                }
            }
            let rewritten = rename_refs(replace_subtrees(bound.clone(), &projected), &key_vars);
            if contains_aggregate(&rewritten) {
                return Err(BindError::Invalid(
                    if is_order_by {
                        order_by_misplaced
                    } else {
                        AGGREGATE_MISPLACED
                    }
                    .to_string(),
                ));
            }
            if !restricted {
                return Ok(bound);
            }
            if let Some(v) = referenced_names(&rewritten, false)
                .into_iter()
                .find(|n| !item_vars.contains(n) && !me.is_local(n))
            {
                return Err(BindError::Invalid(format!(
                    "In a WITH/RETURN with DISTINCT or an aggregation, it is not possible to \
                     access variables declared before the WITH/RETURN: {}",
                    me.display_name(&v)
                )));
            }
            Ok(rewritten)
        };
        let order_by = raw
            .order_by
            .iter()
            .map(|k| {
                let expr = bind_modifier(self, &k.expression, true)?;
                not_star(&expr)?;
                Ok(SortKey {
                    expr,
                    descending: matches!(k.order, OrerByOrder::Desc),
                })
            })
            .collect::<Result<Vec<_>, BindError>>()?;
        let mut filter = raw
            .filter
            .map(|f| bind_modifier(self, f, false))
            .transpose()?;
        // A WHERE that reads a subquery and only projected names: the rows
        // the projection (and its SKIP / LIMIT) kept, filtered after it, where
        // the subquery reads the projected record.
        let after = match &filter {
            Some(f)
                if !subquery_vars(f).is_empty()
                    && referenced_names(f, false)
                        .iter()
                        .all(|n| item_vars.contains(n) || self.is_local(n)) =>
            {
                filter.take()
            }
            _ => None,
        };
        Ok((
            Projection {
                kind: raw.kind,
                distinct: raw.distinct,
                items,
                order_by,
                skip: raw.skip,
                limit: raw.limit,
                filter,
            },
            out,
            after,
        ))
    }

    // ------------------------------------------------------------ subqueries

    /// A subquery expression (§4.12): its pattern and WHERE bound as a MATCH
    /// over the scope `scopes` (searched in order), whose variables it reads
    /// as bound before. Returns the binding of its value.
    fn bind_subquery(
        &mut self,
        sq: RawSubquery<'_>,
        scopes: &[&Scope],
    ) -> Result<VarId, BindError> {
        // One scope: a name resolves where the first scope has it.
        let mut scope = Scope::default();
        for s in scopes.iter().rev() {
            for (n, v) in s.entries() {
                scope.insert(n, *v);
            }
        }
        let outer: BTreeSet<VarId> = scope.entries().iter().map(|(_, v)| *v).collect();
        let parts = [(None, &sq.pattern)];
        let (plan, inner) = self.bind_match(
            BoundOp::Unit,
            scope,
            &parts,
            sq.where_.as_ref(),
            false,
            self.clause,
        )?;
        let BoundOp::Match {
            pattern,
            predicate,
            introduces,
            ..
        } = &plan
        else {
            return Err(BindError::Unsupported(
                "internal: a subquery that is not a MATCH".to_string(),
            ));
        };
        if matches!(
            sq.kind,
            RawKind::Predicate | RawKind::Members { predicate: true }
        ) {
            // The node in a list comprehension's element's place is the
            // element's (S11o9).
            if let Some(name) = introduces
                .iter()
                .filter_map(|v| self.binding(*v).name.clone())
                .find(|n| n != super::expr::MEMBER)
            {
                return Err(BindError::Invalid(format!(
                    "PatternExpressions are not allowed to introduce new variables: '{name}'."
                )));
            }
        }
        let projection = sq
            .projection
            .as_ref()
            .map(|p| self.expr(p, &[&inner]))
            .transpose()?;
        // In the enclosing scope (it reads no local, `expr.rs`).
        let of = sq
            .elements
            .as_ref()
            .map(|l| self.expr(l, scopes))
            .transpose()?;
        if let Some(p) = &projection {
            no_aggregate(
                p,
                "Can't use aggregating expressions inside of expressions executing over lists",
            )?;
        }
        // The correlation: the scope's variables the subquery reads (the
        // pattern's, and in its expressions, nested subqueries' included).
        let mut reads: Vec<VarId> = Vec::new();
        let mut exprs: Vec<&LogicalExpr> = predicate.iter().chain(&projection).chain(&of).collect();
        for part in &pattern.parts {
            for n in &part.nodes {
                if n.bound_before {
                    reads.push(n.var);
                }
                exprs.extend(n.props.iter().map(|(_, e)| e));
            }
            for r in &part.rels {
                if r.bound_before {
                    reads.push(r.var);
                }
                exprs.extend(r.props.iter().map(|(_, e)| e));
            }
        }
        for e in exprs {
            reads.extend(
                referenced_names(e, false)
                    .iter()
                    .filter_map(|n| parse_var(n)),
            );
        }
        reads.retain(|v| outer.contains(v));
        reads.sort();
        reads.dedup();
        let kind = match (sq.kind, projection) {
            (RawKind::Exists | RawKind::Predicate, _) => SubqueryKind::Exists,
            (RawKind::Count, _) => SubqueryKind::Count,
            (RawKind::Collect, Some(p)) => SubqueryKind::Collect(p),
            (RawKind::Members { .. }, Some(LogicalExpr::TableAlias(TableAlias(m)))) => {
                let Some(node) = parse_var(&m) else {
                    return Err(BindError::Unsupported(
                        "internal: a members subquery without its node".to_string(),
                    ));
                };
                SubqueryKind::Members { node, of }
            }
            (RawKind::Collect | RawKind::Members { .. }, _) => {
                return Err(BindError::Unsupported(
                    "internal: a pattern comprehension without its projection".to_string(),
                ))
            }
        };
        let var = self.new_binding(None, BindingKind::Value, false, BindingSource::Subquery);
        self.subqueries.push(Subquery {
            var,
            kind,
            plan,
            correlation: reads,
        });
        Ok(var)
    }

    /// Is `generated` a comprehension / reduce / lambda variable?
    fn is_local(&self, generated: &str) -> bool {
        parse_var(generated)
            .and_then(|v| self.bindings.get(v.0 as usize))
            .is_some_and(|b| b.source == BindingSource::Local)
    }

    /// The user's name for a generated name (for error messages).
    fn display_name(&self, generated: &str) -> String {
        parse_var(generated)
            .and_then(|v| self.bindings.get(v.0 as usize))
            .and_then(|b| b.name.clone())
            .unwrap_or_else(|| generated.to_string())
    }
}

/// Neo4j's message for an aggregate outside a projection item.
const AGGREGATE_MISPLACED: &str = "Aggregations should not be used like this.";

fn no_aggregate(e: &LogicalExpr, message: &str) -> Result<(), BindError> {
    if contains_aggregate(e) {
        return Err(BindError::Invalid(message.to_string()));
    }
    Ok(())
}

/// `ORDER BY *` is not a sort key.
fn not_star(e: &LogicalExpr) -> Result<(), BindError> {
    if matches!(e, LogicalExpr::Star) {
        return Err(BindError::Invalid(
            "Invalid input '*' in ORDER BY".to_string(),
        ));
    }
    Ok(())
}

/// Why a correlated CALL body's ORDER BY is not inlined over several outer
/// rows: Neo4j sorts each row's evaluation and keeps the outer order; the
/// inlined body is one sort of all of them, which a later LIMIT or
/// `collect()` reads.
const ORDER_BY_OVER_SEVERAL_ROWS: &str = "a CALL { } subquery with ORDER BY over several outer \
     rows: the inlined body is sorted across all of them, not within each";

/// A literal value, for proving a correlated CALL's outer rows distinct.
/// Compare two with [`LitValue::canonical`], not as written.
#[derive(Clone)]
enum LitValue {
    Lit(Literal),
    List(Vec<LitValue>),
    Map(Vec<(String, LitValue)>),
}

/// A literal value as Cypher's equality compares it, and so the GROUP BY of
/// an inlined body: an integer and a float of one value are one number, a
/// map's keys in any order are one map. (A large integer that an `f64`
/// rounds compares equal to its neighbour: not proven distinct, refused.)
#[derive(PartialEq)]
enum CanonValue {
    Null,
    Boolean(bool),
    Number(f64),
    String(String),
    List(Vec<CanonValue>),
    Map(Vec<(String, CanonValue)>),
}

impl LitValue {
    fn canonical(&self) -> CanonValue {
        match self {
            LitValue::Lit(Literal::Integer(i)) => CanonValue::Number(*i as f64),
            LitValue::Lit(Literal::Float(f)) => CanonValue::Number(*f),
            LitValue::Lit(Literal::Boolean(b)) => CanonValue::Boolean(*b),
            LitValue::Lit(Literal::String(s)) => CanonValue::String(s.clone()),
            LitValue::Lit(Literal::Null) => CanonValue::Null,
            LitValue::List(items) => CanonValue::List(items.iter().map(Self::canonical).collect()),
            LitValue::Map(entries) => {
                let mut entries: Vec<(String, CanonValue)> = entries
                    .iter()
                    .map(|(k, v)| (k.clone(), v.canonical()))
                    .collect();
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                CanonValue::Map(entries)
            }
        }
    }

    /// Mark whether a boolean or a number is at each position of column
    /// `col` (its map keys, `[]` for a list's elements, which ClickHouse
    /// gives one type).
    fn leaf_kinds(
        &self,
        col: usize,
        path: &mut Vec<String>,
        kinds: &mut HashMap<(usize, Vec<String>), (bool, bool)>,
    ) {
        match self {
            LitValue::Lit(Literal::Boolean(_)) => {
                kinds.entry((col, path.clone())).or_default().0 = true;
            }
            LitValue::Lit(Literal::Integer(_) | Literal::Float(_)) => {
                kinds.entry((col, path.clone())).or_default().1 = true;
            }
            LitValue::Lit(Literal::String(_) | Literal::Null) => {}
            LitValue::List(items) => {
                path.push("[]".to_string());
                for item in items {
                    item.leaf_kinds(col, path, kinds);
                }
                path.pop();
            }
            LitValue::Map(entries) => {
                for (k, v) in entries {
                    path.push(k.clone());
                    v.leaf_kinds(col, path, kinds);
                    path.pop();
                }
            }
        }
    }
}

fn parse_var(generated: &str) -> Option<VarId> {
    generated.strip_prefix('v')?.parse().ok().map(VarId)
}

struct RawItem<'q, 'a> {
    expr: &'q Expression<'a>,
    alias: Option<&'q str>,
    /// RETURN's original text, its default column name.
    text: Option<&'a str>,
}

struct RawProjection<'q, 'a> {
    kind: ProjectionKind,
    distinct: bool,
    star: bool,
    items: Vec<RawItem<'q, 'a>>,
    order_by: Vec<&'q crate::open_cypher_parser::ast::OrderByItem<'a>>,
    skip: Option<i64>,
    limit: Option<i64>,
    filter: Option<&'q Expression<'a>>,
    /// Outer names a correlated CALL body keeps through its projections.
    carry: Vec<String>,
}

// ------------------------------------------------------------------ patterns

struct PatternBuilder<'s> {
    input_scope: &'s Scope,
    /// Named variables introduced by this clause so far.
    clause_vars: HashMap<String, VarId>,
    /// A value-typed variable used as a node (an UNWIND element of a list
    /// of nodes): the clause's node there, by the variable's name, and the
    /// value it is (`ties`: node, value).
    value_nodes: HashMap<String, VarId>,
    ties: Vec<(VarId, VarId)>,
    /// Anonymous nodes, by their (shared) AST node: consecutive steps of a
    /// path share the node between them.
    anon_nodes: HashMap<NodeKey, VarId>,
    introduces: Vec<VarId>,
    optional: bool,
    clause: usize,
}

/// A pattern node as written: a standalone node, or a node shared by two
/// consecutive steps of a path (behind a `RefCell`).
enum NodeAst<'q, 'a> {
    Plain(&'q NodePattern<'a>),
    Shared(std::rc::Rc<std::cell::RefCell<NodePattern<'a>>>),
}

/// A pattern part whose variables are allocated but whose inline property
/// maps are not bound yet (they may refer to any variable of the clause).
struct ShapedPart<'q, 'a> {
    part: PatternPart,
    node_asts: Vec<NodeAst<'q, 'a>>,
    rel_props: Vec<Option<&'q Vec<Property<'a>>>>,
}

impl ShapedPart<'_, '_> {
    fn bind_props(self, b: &mut Binder, scope: &Scope) -> Result<PatternPart, BindError> {
        let mut part = self.part;
        for (n, ast) in part.nodes.iter_mut().zip(&self.node_asts) {
            n.props = match ast {
                NodeAst::Plain(np) => bind_props(b, np.properties.as_ref(), scope)?,
                NodeAst::Shared(rc) => bind_props(b, rc.borrow().properties.as_ref(), scope)?,
            };
        }
        for (r, props) in part.rels.iter_mut().zip(self.rel_props) {
            r.props = bind_props(b, props, scope)?;
        }
        Ok(part)
    }
}

fn bind_props(
    b: &mut Binder,
    props: Option<&Vec<Property<'_>>>,
    scope: &Scope,
) -> Result<Vec<(String, LogicalExpr)>, BindError> {
    let mut out = Vec::new();
    for p in props.into_iter().flatten() {
        match p {
            Property::PropertyKV(kv) => {
                if let Some(why) =
                    crate::query_planner::logical_expr::unreadable_property_key(&kv.key)
                {
                    return Err(BindError::Unsupported(why));
                }
                if has_subquery(&kv.value) {
                    return Err(BindError::Unsupported(
                        "a subquery expression in a property map".to_string(),
                    ));
                }
                let value = b.expr(&kv.value, &[scope])?;
                no_aggregate(&value, AGGREGATE_MISPLACED)?;
                out.push((kv.key.to_string(), value))
            }
            Property::Param(_) => {
                return Err(BindError::Unsupported(
                    "a parameter as a property map".to_string(),
                ))
            }
        }
    }
    Ok(out)
}

/// A property read off a search's node binding, by its Cypher name (the
/// lowering maps it to the physical column, as for any MATCH variable).
fn search_prop(node: VarId, property: &str) -> LogicalExpr {
    LogicalExpr::PropertyAccessExp(PropertyAccess {
        table_alias: TableAlias(node.name()),
        column: PropertyValue::Column(property.to_string()),
    })
}

/// The names an in-query search CALL's YIELD binds: `(node, score)`
/// output names and whether each was asked for (no YIELD: both, under
/// their canonical names). An unknown output names the procedure; a
/// name already in scope or bound twice is `AlreadyDeclared`.
fn search_yield_names(
    scope: &Scope,
    call: &CallClause<'_>,
    proc: &str,
) -> Result<(String, String, bool, bool), BindError> {
    let (mut node_out, mut score_out) = ("node".to_string(), "score".to_string());
    let (mut want_node, mut want_score) = (false, false);
    if let Some(items) = call.yield_items.as_deref() {
        for item in items {
            let slot = match item.name {
                "node" => (&mut node_out, &mut want_node),
                "score" => (&mut score_out, &mut want_score),
                other => {
                    return Err(BindError::Invalid(format!(
                        "procedure `{proc}`: unknown output `{other}`"
                    )))
                }
            };
            if *slot.1 || scope.lookup(item.output_name()).is_some() {
                return Err(BindError::AlreadyDeclared(item.output_name().to_string()));
            }
            *slot.0 = item.output_name().to_string();
            *slot.1 = true;
        }
    } else {
        want_node = true;
        want_score = true;
    }
    // Both outputs bound under one name (`YIELD node, score AS node`).
    if want_node && want_score && node_out == score_out {
        return Err(BindError::AlreadyDeclared(node_out));
    }
    Ok((node_out, score_out, want_node, want_score))
}

/// A `subgraphNodes` level: a constant-folded non-negative integer
/// (`1 + 2`, `3 - 1`); anything else names the procedure loudly.
fn const_level(e: &Expression<'_>, key: &str, proc: &str) -> Result<u32, BindError> {
    fn fold(e: &Expression<'_>) -> Option<i64> {
        match e {
            Expression::Literal(AstLiteral::Integer(i)) => Some(*i),
            Expression::OperatorApplicationExp(op) if op.operands.len() == 2 => {
                let (a, b) = (fold(&op.operands[0])?, fold(&op.operands[1])?);
                match op.operator {
                    Operator::Addition => a.checked_add(b),
                    Operator::Subtraction => a.checked_sub(b),
                    Operator::Multiplication => a.checked_mul(b),
                    _ => None,
                }
            }
            _ => None,
        }
    }
    fold(e).and_then(|v| u32::try_from(v).ok()).ok_or_else(|| {
        BindError::Unsupported(format!(
            "procedure `{proc}`: {key} must be a constant non-negative integer"
        ))
    })
}

/// An APOC `relationshipFilter`: `|`-separated types, `<` before a type
/// for incoming, `>` after it for outgoing, neither (or both) undirected.
/// One direction for every type; mixed directions are refused.
fn relationship_filter(filter: &str, proc: &str) -> Result<(Vec<String>, RelDirection), BindError> {
    if filter.trim().is_empty() {
        return Ok((Vec::new(), RelDirection::Either));
    }
    let mut types: Vec<String> = Vec::new();
    let mut direction: Option<RelDirection> = None;
    for part in filter.split('|') {
        let part = part.trim();
        let (incoming, rest) = match part.strip_prefix('<') {
            Some(r) => (true, r),
            None => (false, part),
        };
        let (outgoing, ty) = match rest.strip_suffix('>') {
            Some(r) => (true, r),
            None => (false, rest),
        };
        if ty.is_empty() {
            return Err(BindError::Unsupported(format!(
                "procedure `{proc}`: malformed relationshipFilter `{filter}`"
            )));
        }
        let d = match (incoming, outgoing) {
            (true, false) => RelDirection::Left,
            (false, true) => RelDirection::Right,
            _ => RelDirection::Either,
        };
        match direction {
            None => direction = Some(d),
            Some(prev) if prev != d => {
                return Err(BindError::Unsupported(format!(
                    "procedure `{proc}`: relationshipFilter `{filter}` mixes directions"
                )))
            }
            _ => {}
        }
        if !types.iter().any(|t| t == ty) {
            types.push(ty.to_string());
        }
    }
    Ok((types, direction.unwrap()))
}

impl<'s> PatternBuilder<'s> {
    fn shape<'q, 'a>(
        &mut self,
        b: &mut Binder,
        path_var: Option<&str>,
        pattern: &'q PathPattern<'a>,
    ) -> Result<ShapedPart<'q, 'a>, BindError> {
        let (pattern, shortest) = match pattern {
            PathPattern::ShortestPath(inner) => (&**inner, Some(ShortestMode::Shortest)),
            PathPattern::AllShortestPaths(inner) => (&**inner, Some(ShortestMode::AllShortest)),
            p => (p, None),
        };
        let mut part = PatternPart {
            path_var: None,
            shortest,
            nodes: Vec::new(),
            rels: Vec::new(),
        };
        let mut node_asts = Vec::new();
        let mut rel_props = Vec::new();
        match pattern {
            PathPattern::Node(np) => {
                part.nodes.push(self.node(b, np, None)?);
                node_asts.push(NodeAst::Plain(np));
            }
            PathPattern::ConnectedPattern(steps) => {
                for (i, step) in steps.iter().enumerate() {
                    if i == 0 {
                        let node = self.node(
                            b,
                            &step.start_node.borrow(),
                            Some(rc_key(&step.start_node)),
                        )?;
                        part.nodes.push(node);
                        node_asts.push(NodeAst::Shared(step.start_node.clone()));
                    }
                    part.rels
                        .push(self.rel(b, &step.relationship, shortest.is_some())?);
                    rel_props.push(step.relationship.properties.as_ref());
                    let node =
                        self.node(b, &step.end_node.borrow(), Some(rc_key(&step.end_node)))?;
                    part.nodes.push(node);
                    node_asts.push(NodeAst::Shared(step.end_node.clone()));
                }
            }
            PathPattern::ShortestPath(_) | PathPattern::AllShortestPaths(_) => {
                return Err(BindError::Invalid(
                    "nested shortestPath is not allowed".to_string(),
                ))
            }
        }
        if let Some(pv) = path_var {
            part.path_var = Some(self.path_var(b, pv)?);
        }
        Ok(ShapedPart {
            part,
            node_asts,
            rel_props,
        })
    }

    fn path_var(&mut self, b: &mut Binder, name: &str) -> Result<VarId, BindError> {
        if self.input_scope.lookup(name).is_some() || self.clause_vars.contains_key(name) {
            return Err(BindError::AlreadyDeclared(name.to_string()));
        }
        let v = b.new_binding(
            Some(name),
            BindingKind::Path,
            self.optional,
            BindingSource::Pattern {
                clause: self.clause,
            },
        );
        self.clause_vars.insert(name.to_string(), v);
        self.introduces.push(v);
        Ok(v)
    }

    fn node(
        &mut self,
        b: &mut Binder,
        np: &NodePattern<'_>,
        shared: Option<NodeKey>,
    ) -> Result<PatNode, BindError> {
        // A union label stands for its node labels (`(m:Message)`: a Post
        // or a Comment).
        let mut labels: Vec<String> = Vec::new();
        for l in np.labels.iter().flatten() {
            for label in b.feasibility.node_labels_of(l) {
                if !labels.contains(&label) {
                    labels.push(label);
                }
            }
        }
        let (var, bound_before) = match np.name.as_deref() {
            Some(name) => self.named(b, name, "node", || BindingKind::Node {
                labels: BTreeSet::new(),
            })?,
            None => match shared.and_then(|k| self.anon_nodes.get(&k).copied()) {
                Some(v) => (v, false),
                None => {
                    let v = b.new_binding(
                        None,
                        BindingKind::Node {
                            labels: BTreeSet::new(),
                        },
                        self.optional,
                        BindingSource::Pattern {
                            clause: self.clause,
                        },
                    );
                    if let Some(k) = shared {
                        self.anon_nodes.insert(k, v);
                    }
                    self.introduces.push(v);
                    (v, false)
                }
            },
        };
        Ok(PatNode {
            var,
            labels,
            props: Vec::new(),
            bound_before,
        })
    }

    /// `in_shortest`: the relationship of a `shortestPath` /
    /// `allShortestPaths` pattern.
    fn rel(
        &mut self,
        b: &mut Binder,
        rp: &RelationshipPattern<'_>,
        in_shortest: bool,
    ) -> Result<PatRel, BindError> {
        // Any `*` form binds a LIST of relationships, `[r*1]` included.
        let length = match &rp.variable_length {
            Some(vl) => Some((vl.min_hops.unwrap_or(1), vl.max_hops)),
            // A shortest path over one relationship (S11i) is the path of
            // exactly one: `*1..1`, the same paths. Neo4j binds a named one
            // as that list too (`size(r)` is 1, `type(r)` a type mismatch).
            None if in_shortest => Some((1, Some(1))),
            None => None,
        };
        let types: Vec<String> = rp.labels.iter().flatten().map(|t| t.to_string()).collect();
        let direction = match rp.direction {
            Direction::Outgoing => RelDirection::Right,
            Direction::Incoming => RelDirection::Left,
            Direction::Either => RelDirection::Either,
        };
        let (var, bound_before) = match rp.name.as_deref() {
            Some(name) => {
                let (v, before) = self.named(b, name, "relationship", || BindingKind::Rel {
                    types: BTreeSet::new(),
                    length,
                })?;
                if before {
                    let bound_length = match b.binding(v).kind {
                        BindingKind::Rel { length, .. } => length,
                        _ => None,
                    };
                    match (bound_length, length) {
                        (None, None) => {}
                        (Some(_), None) => {
                            return Err(BindError::TypeMismatch {
                                name: name.to_string(),
                                bound: "List<Relationship>",
                                used: "Relationship",
                            })
                        }
                        (None, Some(_)) => {
                            return Err(BindError::TypeMismatch {
                                name: name.to_string(),
                                bound: "Relationship",
                                used: "List<Relationship>",
                            })
                        }
                        (Some(_), Some(_)) => {
                            return Err(BindError::Unsupported(
                                "re-matching a bound variable-length relationship list".to_string(),
                            ))
                        }
                    }
                }
                (v, before)
            }
            None => {
                let v = b.new_binding(
                    None,
                    BindingKind::Rel {
                        types: BTreeSet::new(),
                        length,
                    },
                    self.optional,
                    BindingSource::Pattern {
                        clause: self.clause,
                    },
                );
                self.introduces.push(v);
                (v, false)
            }
        };
        Ok(PatRel {
            var,
            types,
            direction,
            length,
            props: Vec::new(),
            bound_before,
        })
    }

    /// Resolve a named pattern variable: this clause's, the input scope's, or
    /// new. Returns (binding, bound before this clause).
    fn named(
        &mut self,
        b: &mut Binder,
        name: &str,
        used_as: &'static str,
        new_kind: impl FnOnce() -> BindingKind,
    ) -> Result<(VarId, bool), BindError> {
        let check = |b: &Binder, v: VarId| -> Result<(), BindError> {
            let bound = match b.binding(v).kind {
                BindingKind::Node { .. } => "node",
                BindingKind::Rel { .. } => "relationship",
                BindingKind::Path => "path",
                BindingKind::Value => {
                    // A list element or `coalesce(a, b)` may be a node or a
                    // relationship at runtime; Neo4j accepts it.
                    return Err(BindError::Unsupported(format!(
                        "a value-typed variable `{name}` used as a {used_as}"
                    )));
                }
            };
            if bound != used_as {
                return Err(BindError::TypeMismatch {
                    name: name.to_string(),
                    bound,
                    used: used_as,
                });
            }
            Ok(())
        };
        if let Some(v) = self.value_nodes.get(name).copied() {
            if used_as != "node" {
                return Err(BindError::TypeMismatch {
                    name: name.to_string(),
                    bound: "node",
                    used: used_as,
                });
            }
            return Ok((v, false));
        }
        if let Some(v) = self.clause_vars.get(name).copied() {
            check(b, v)?;
            if used_as == "relationship" {
                // Relationship uniqueness makes the clause match nothing
                // (OPTIONAL MATCH: one null row); lowered in S4/S5.
                return Err(BindError::Unsupported(
                    "the same relationship variable twice in one MATCH".to_string(),
                ));
            }
            return Ok((v, false));
        }
        if let Some(v) = self.input_scope.lookup(name) {
            // A value (an UNWIND element of a list of nodes) used as a node:
            // a node of the clause, tied to it (`bind_match`). Not a name of
            // the clause's scope: after an OPTIONAL MATCH the name is still
            // the value, which the node there may not be.
            if matches!(b.binding(v).kind, BindingKind::Value) && used_as == "node" {
                let node = b.new_binding(
                    None,
                    new_kind(),
                    self.optional,
                    BindingSource::Pattern {
                        clause: self.clause,
                    },
                );
                self.introduces.push(node);
                self.value_nodes.insert(name.to_string(), node);
                self.ties.push((node, v));
                return Ok((node, false));
            }
            check(b, v)?;
            return Ok((v, true));
        }
        let v = b.new_binding(
            Some(name),
            new_kind(),
            self.optional,
            BindingSource::Pattern {
                clause: self.clause,
            },
        );
        self.clause_vars.insert(name.to_string(), v);
        self.introduces.push(v);
        Ok((v, false))
    }
}

/// Identity of a node pattern the parser shares between two steps of a path
/// (`(a)-[]->()-[]->(c)`: the middle node is one `Rc`), used only as a map key.
type NodeKey = *const ();

fn rc_key(rc: &std::rc::Rc<std::cell::RefCell<NodePattern<'_>>>) -> NodeKey {
    std::rc::Rc::as_ptr(rc).cast()
}
