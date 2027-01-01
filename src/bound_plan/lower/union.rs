//! Cypher UNION (S7d, `docs/design/EXPLICIT_SCOPE.md` §4.4):
//! `q1 UNION [ALL] q2 …`.
//!
//! Each arm is a complete query with its own scopes, lowered on its own
//! ([`Query::lower`]) to a CTE `with_w{n}` of its RETURN's columns, named
//! `__cg_w{n}_c{i}` in the UNION's column order (the binder matches the
//! arms' columns by name). Its ORDER BY, SKIP and LIMIT apply to it alone,
//! as in Neo4j, where an ORDER BY / LIMIT after the last arm is that arm's.
//! A CTE is the `UNION ALL` of a SELECT of each arm's CTE, and the final
//! SELECT reads it:
//! * A column of values may hold values of different types in different
//!   arms, as in Cypher, so each arm's value is read as a value of any type
//!   (`CypherUnion::any_type`): ClickHouse's common type of `Bool` and
//!   `UInt8` is `Bool`, which turns `5` into `true`. A statement's own UNION
//!   reads its values so; a `CALL { }` body's leaves the arms' common type,
//!   which the enclosing plan can aggregate. A node or relationship
//!   (its columns), a graph value and an `id()` must be of one label / type
//!   in every arm (otherwise the UNION is not lowered), and keep their
//!   columns' types.
//! * UNION ALL: when an arm's rows are ordered (an ORDER BY), the result is
//!   ordered by arm, then by row: each arm's SELECT numbers its rows in the
//!   order of the sort keys its CTE exports (after the arm's own DISTINCT and
//!   LIMIT). Neo4j returns each arm's rows in turn, in their order. The keys
//!   stay in their arm, so arms need not have keys of one type.
//! * UNION: one row per group of rows equal in every column by
//!   `CypherUnion::distinct_key` (Cypher's DISTINCT: `1` equals `1.0`, not
//!   `true` or `'1'`), and of the same nodes and relationships: each arm's
//!   CTE also exports the identity of each one it returns, alone or in a
//!   graph value, as columns (rows equal in every returned column can be
//!   different relationships, whose `edge_id` is not a property, and a
//!   relationship's graph value has its ends' `elementId`). The identities
//!   must have the same columns in every arm (the same labels' or types'
//!   ids), or the UNION is not lowered. The result has no order.

use std::collections::{BTreeSet, HashMap};

use crate::render_plan::render_expr::{Literal, RenderExpr};
use crate::render_plan::{
    Cte, CteContent, CteItems, FromTableItem, OrderByItem, OrderByOrder, RenderPlan, SelectItem,
    SelectItems, Union, UnionItems, UnionType,
};
use crate::sql_generator::emitters::clickhouse::to_sql_query::{
    order_keys_to_sql_plain, render_expr_to_sql_plain,
};
use crate::sql_generator::function_mapper::current_function_mapper;

use super::unwind::Kind;
use super::{
    col_at, empty_plan, select, table_ref, unsupported, GraphType, LowerError, Lowered,
    LoweredQuery, Query, ResultColumn, ResultKind,
};
use crate::bound_plan::types::{BoundOp, ProjItem, VarId};
use crate::query_planner::logical_expr::LogicalExpr;

/// The UNION's columns of its rows' order: the arm, and the row's number in
/// its arm.
const ARM: &str = "__cg_arm";
const ROW: &str = "__cg_row";

/// One arm's CTE: its alias, the sort keys it exports (none unless the rows
/// are ordered and the UNION is ALL), and the number of identity columns it
/// exports (none unless the UNION is DISTINCT).
struct Arm {
    alias: String,
    keys: Vec<OrderByItem>,
    identity_columns: usize,
    /// The arm's CTE in `ctes`, and which of its output columns are the exact
    /// text of a wide integer (#1536).
    cte: usize,
    wide: Vec<bool>,
    /// Which output columns hold a scalar (`LoweredQuery::scalar`).
    scalar: Vec<bool>,
}

/// Lower the UNION of `arms`, arm `i` returning the bindings
/// `arm_columns[i]` in the UNION's column order; `all` is UNION ALL. Under
/// UNION ALL a column whose arms hold nodes of different labels, or
/// relationships of different definitions, is returned as a value in every
/// arm (`Query::as_values`): the arms are lowered again with it so.
pub(super) fn lower(
    q: &Query<'_>,
    arms: &[BoundOp],
    arm_columns: &[Vec<VarId>],
    all: bool,
    // The CTE names before this UNION's (a `CALL { }` body's, whose arms
    // continue the CTEs already lowered).
    first_cte: usize,
    // Read each value column as `Dynamic` (a statement's own UNION, whose
    // rows are returned) or leave the arms' common type (a `CALL { }` body's,
    // whose rows the enclosing plan aggregates, orders or groups).
    dynamic_values: bool,
) -> Result<Lowered, LowerError> {
    // #1362 round 2: the columns mixing a built list arm with a
    // `nodes(p)` / `relationships(p)` arm, decided from every arm
    // before any is lowered.
    let (text_columns, refuse_columns) = if all {
        (BTreeSet::new(), BTreeSet::new())
    } else {
        mixed_text_columns(arms)
    };
    let mut as_values = q.as_values.clone();
    // Columns an earlier pass found to hold `id()`s read differently
    // (`mixed_ids`): their final kind is the numbered one (S15g, #1383).
    let mut id_columns: BTreeSet<String> = BTreeSet::new();
    loop {
        let q = Query {
            stmt: q.stmt,
            schema: q.schema,
            options: q.options,
            demand: q.demand,
            as_values: as_values.clone(),
            unstable: q.unstable,
            stable: q.stable,
            text_columns: text_columns.clone(),
            refuse_columns: refuse_columns.clone(),
        };
        // Only the last pass's CTEs are the plan's.
        q.unstable.borrow_mut().clear();
        match lower_arms(&q, arms, arm_columns, all, first_cte, dynamic_values)? {
            Pass::Lowered(mut lowered) => {
                // S15g (#1383): a column `AsValues` was triggered for by
                // `mixed_ids` alone keeps the element-id kind at the
                // UNION's return, so its metadata is `ElementIdNumber`
                // and Bolt numbers it from the element-id text.
                for column in lowered.shape.iter_mut() {
                    if id_columns.contains(&column.name) && column.kind == ResultKind::Value {
                        column.kind = ResultKind::ElementIdNumber;
                    }
                }
                return Ok(*lowered);
            }
            Pass::AsValues(names, ids) => {
                if names.is_subset(&as_values) {
                    return unsupported("internal: a UNION column still of different kinds");
                }
                as_values.extend(names);
                id_columns.extend(ids);
            }
        }
    }
}

/// One lowering of a UNION's arms: the UNION, or the columns to return as
/// values in every arm.
enum Pass {
    Lowered(Box<Lowered>),
    /// Columns to return as values in every arm; the subset that are
    /// `mixed_ids` columns (S15g, #1383).
    AsValues(BTreeSet<String>, BTreeSet<String>),
}

fn lower_arms(
    q: &Query<'_>,
    arms: &[BoundOp],
    arm_columns: &[Vec<VarId>],
    all: bool,
    first_cte: usize,
    dynamic_values: bool,
) -> Result<Pass, LowerError> {
    let Some(spelling) = current_function_mapper().cypher_union() else {
        return unsupported("UNION in this SQL dialect");
    };
    let mut ctes = Vec::new();
    let mut lowered: Vec<Arm> = Vec::new();
    let mut first: Option<Vec<ResultColumn>> = None;
    // Every earlier arm's value kinds: a `Bool` must meet a number in no
    // two arms (a NULL first arm hides nothing).
    let mut arm_kinds: Vec<Vec<Kind>> = Vec::new();
    for (arm, columns) in arms.iter().zip(arm_columns) {
        let BoundOp::Project { projection, .. } = arm else {
            return unsupported("internal: a UNION arm that does not end in RETURN");
        };
        let LoweredQuery {
            mut plan,
            shape,
            identities,
            wide,
            scalar,
            value_kinds,
        } = q.lower(arm, &mut ctes)?;
        let shape = in_union_order(shape, &projection.items, columns)?;
        let kinds = in_union_order_by_var(value_kinds, &projection.items, columns);
        // The UNION's column order, which the CTEs export.
        let arm_wide: Vec<bool> = shape
            .iter()
            .flat_map(|c| {
                let wide = c.columns.iter().any(|(_, col)| wide.contains(col));
                std::iter::repeat_n(wide, c.columns.len())
            })
            .collect();
        let arm_scalar: Vec<bool> = shape
            .iter()
            .flat_map(|c| {
                let scalar = c.columns.iter().all(|(_, col)| scalar.contains(col));
                std::iter::repeat_n(scalar, c.columns.len())
            })
            .collect();
        if let Some(first) = &first {
            // `id()`s of different labels (or of a relationship): each arm
            // returns the element id the server numbers (I5b). A text
            // needs no element identity, so under UNION as well as UNION ALL.
            let mixed_ids = mixed_ids(first, &shape);
            if !mixed_ids.is_empty() {
                return Ok(Pass::AsValues(mixed_ids.clone(), mixed_ids));
            }
            let mixed = mixed_elements(first, &shape);
            if !mixed.is_empty() {
                if !all {
                    // Which rows are the same element: the arms identify it
                    // differently (a type union pads its ids, a list's element
                    // is its tuple, a several-label key is a `Variant`).
                    return unsupported(
                        "UNION (not ALL) of a column of nodes of different labels or \
                         relationships of different definitions",
                    );
                }
                return Ok(Pass::AsValues(mixed, BTreeSet::new()));
            }
            same_kinds(first, &shape)?;
            if !dynamic_values {
                for earlier in &arm_kinds {
                    refuse_boolean_number(earlier, &kinds, &shape)?;
                }
            }
        }
        // #1697: a flat Float decode follows the first arm's shape, so
        // a column whose arms read different properties (or a property
        // in only some arms) is not decoded as a Float: no arm's
        // reading can be told from the merged column.
        if let Some(first) = &mut first {
            for (a, b) in first.iter_mut().zip(&shape) {
                if a.float_property != b.float_property {
                    a.float_property = None;
                }
            }
        }
        let alias = format!("w{}", first_cte + ctes.len() + 1);
        let mut items: HashMap<String, SelectItem> = HashMap::new();
        for i in std::mem::take(&mut plan.select.items) {
            let Some(a) = i.col_alias.clone() else {
                return unsupported("internal: a RETURN column without a name");
            };
            items.insert(a.0, i);
        }
        for (n, (_, column)) in shape.iter().flat_map(|c| &c.columns).enumerate() {
            let Some(item) = items.remove(column) else {
                return unsupported(format!("internal: no SELECT column {column}"));
            };
            plan.select
                .items
                .push(select(item.expression, &format!("__cg_{alias}_c{n}")));
        }
        if !items.is_empty() {
            return unsupported("internal: a RETURN column outside the result shape");
        }
        // Each returned element or graph value's identity, in the UNION's
        // column order.
        let mut identity_columns = 0;
        if !all {
            for c in &shape {
                let Some((_, identity)) = identities.iter().find(|(n, _)| *n == c.name) else {
                    if matches!(c.kind, ResultKind::Node { .. } | ResultKind::Rel { .. }) {
                        return unsupported(format!("internal: no identity of {}", c.name));
                    }
                    continue;
                };
                for e in identity {
                    // #1362: in a text column the identity is keyed alike
                    // in every arm — one type for `__cg_k{m}`, so the
                    // arms' UNION ALL type-checks and the final GROUP BY
                    // groups the strings. Every other column keeps
                    // main's raw (named-column) identity.
                    let e = if q.text_columns.contains(&c.name) {
                        RenderExpr::Raw((spelling.distinct_key)(&render_expr_to_sql_plain(e)))
                    } else {
                        e.clone()
                    };
                    plan.select
                        .items
                        .push(select(e, &format!("__cg_{alias}_k{identity_columns}")));
                    identity_columns += 1;
                }
            }
        }
        // The CTE exports the sort keys (`close_segment`); it needs an ORDER
        // BY only for its SKIP / LIMIT.
        let mut keys = Vec::new();
        if all {
            for (k, key) in plan.order_by.0.iter().enumerate() {
                let name = format!("__cg_{alias}_o{k}");
                plan.select
                    .items
                    .push(select(key.expression.clone(), &name));
                keys.push(OrderByItem {
                    expression: col_at(&alias, &name),
                    order: key.order.clone(),
                });
            }
        }
        if plan.skip.0.is_none() && plan.limit.0.is_none() {
            plan.order_by.0.clear();
        }
        ctes.push(Cte::new(
            format!("with_{alias}"),
            CteContent::Structured(Box::new(plan)),
            false,
        ));
        if lowered
            .first()
            .is_some_and(|a| a.identity_columns != identity_columns)
        {
            return unsupported(
                "UNION of nodes or relationships identified by different columns in different arms",
            );
        }
        lowered.push(Arm {
            alias,
            keys,
            identity_columns,
            cte: ctes.len() - 1,
            wide: arm_wide,
            scalar: arm_scalar,
        });
        first.get_or_insert(shape);
        arm_kinds.push(kinds);
    }
    let shape = first.ok_or_else(|| LowerError::Unsupported("internal: no UNION arm".into()))?;
    // #1536: a column that is the exact text of a wide integer in one arm is
    // text in every arm, so one column never holds a string in one row and a
    // number in another (JSON would read the number as a double). A narrower
    // integer spells the same digits as text, so the column's values still
    // compare as they did; a 64-bit integer's text is exact too.
    let columns_count = shape.iter().map(|c| c.columns.len()).sum::<usize>();
    let text: Vec<bool> = (0..columns_count)
        .map(|n| lowered.iter().any(|a| a.wide[n]))
        .collect();
    for arm in &lowered {
        let Some(Cte {
            content: CteContent::Structured(plan),
            ..
        }) = ctes.get_mut(arm.cte)
        else {
            return unsupported("internal: a UNION arm's CTE is not a SELECT");
        };
        for (n, text) in text.iter().enumerate() {
            if *text && !arm.wide[n] {
                let item = &mut plan.select.items[n];
                let e = std::mem::replace(&mut item.expression, RenderExpr::Literal(Literal::Null));
                item.expression =
                    RenderExpr::Raw(format!("toString({})", render_expr_to_sql_plain(&e)));
            }
        }
    }
    let kinds: Vec<&ResultKind> = shape
        .iter()
        .flat_map(|c| c.columns.iter().map(|_| &c.kind))
        .collect();
    let ordered = lowered.iter().any(|a| !a.keys.is_empty());
    let mut selects = Vec::new();
    for (i, arm) in lowered.iter().enumerate() {
        let a = &arm.alias;
        let mut items: Vec<SelectItem> = kinds
            .iter()
            .enumerate()
            .map(|(n, kind)| {
                let column = col_at(a, &format!("__cg_{a}_c{n}"));
                let e = if **kind == ResultKind::Value && dynamic_values {
                    RenderExpr::Raw((spelling.any_type)(&render_expr_to_sql_plain(&column)))
                } else {
                    column
                };
                select(e, &format!("__cg_c{n}"))
            })
            .collect();
        items.extend(
            (0..arm.identity_columns)
                .map(|m| select(col_at(a, &format!("__cg_{a}_k{m}")), &format!("__cg_k{m}"))),
        );
        if ordered {
            items.push(select(RenderExpr::Literal(Literal::Integer(i as i64)), ARM));
            let row = if arm.keys.is_empty() {
                RenderExpr::Literal(Literal::Integer(0))
            } else {
                RenderExpr::Raw((spelling.row_number)(&order_keys_to_sql_plain(&arm.keys)))
            };
            items.push(select(row, ROW));
        }
        selects.push(RenderPlan {
            select: SelectItems {
                items,
                distinct: false,
            },
            from: FromTableItem(Some(table_ref(format!("with_{a}"), a))),
            ..empty_plan()
        });
    }
    let u = format!("w{}", first_cte + ctes.len() + 1);
    ctes.push(Cte::new(
        format!("with_{u}"),
        CteContent::Structured(Box::new(RenderPlan {
            union: UnionItems(Some(Union {
                input: selects,
                union_type: UnionType::All,
            })),
            ..empty_plan()
        })),
        false,
    ));
    // The final SELECT: the UNION's columns, named as the first arm's.
    // UNION: grouped by each column's key (an `id()` as it is, of one type
    // in every arm), and each element's identity.
    let names = shape.iter().flat_map(|c| c.columns.iter().map(|(_, n)| n));
    let mut plan = RenderPlan {
        from: FromTableItem(Some(table_ref(format!("with_{u}"), &u))),
        ..empty_plan()
    };
    for ((n, name), kind) in names.enumerate().zip(&kinds) {
        let column = col_at(&u, &format!("__cg_c{n}"));
        if all {
            plan.select.items.push(select(column, name));
            continue;
        }
        let sql = render_expr_to_sql_plain(&column);
        plan.select
            .items
            .push(select(RenderExpr::Raw((spelling.any)(&sql)), name));
        // An element's columns too: a relationship with no `edge_id` is
        // identified by its ends, and parallel ones differ by their
        // properties. Through the key, as a column may be of a type
        // ClickHouse cannot group by (`Dynamic`).
        plan.group_by.0.push(match kind {
            ResultKind::NodeId { .. } | ResultKind::ElementIdNumber => column,
            // A column of scalars in every arm needs no look into a container.
            ResultKind::Value if lowered.iter().all(|a| a.scalar[n]) => {
                RenderExpr::Raw((spelling.scalar_key)(&sql))
            }
            ResultKind::Value
            | ResultKind::Graph(_)
            | ResultKind::Node { .. }
            | ResultKind::Rel { .. } => RenderExpr::Raw((spelling.distinct_key)(&sql)),
        });
    }
    // Identity columns are of one type in every arm.
    let identity_columns = lowered.first().map_or(0, |a| a.identity_columns);
    plan.group_by
        .0
        .extend((0..identity_columns).map(|m| col_at(&u, &format!("__cg_k{m}"))));
    if ordered {
        plan.order_by.0 = [ARM, ROW]
            .iter()
            .map(|c| OrderByItem {
                expression: col_at(&u, c),
                order: OrderByOrder::Asc,
            })
            .collect();
    }
    plan.ctes = CteItems(ctes);
    let wide = shape
        .iter()
        .flat_map(|c| c.columns.iter().map(|(_, n)| n))
        .zip(&text)
        .filter(|(_, text)| **text)
        .map(|(n, _)| n.clone())
        .collect();
    Ok(Pass::Lowered(Box::new(Lowered { plan, shape, wide })))
}

/// #1362 round 2: a plain UNION's columns mixing a built list arm with a
/// `nodes(p)` / `relationships(p)` arm — the only ones taking the
/// canonical text identity — and, among them, those whose path arm is a
/// walk (variable-length or shortest path), whose casts a built arm
/// cannot spell under. Decided from the arms' bound plans before any
/// arm is lowered: an item is path-derived when, through its own arm's
/// WITH bindings, it is `nodes(p)` / `relationships(p)`.
fn mixed_text_columns(arms: &[BoundOp]) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut kinds: HashMap<String, Vec<Option<bool>>> = HashMap::new();
    for arm in arms {
        let (binds, walks) = arm_bindings(arm);
        let BoundOp::Project { projection, .. } = arm else {
            continue;
        };
        for item in &projection.items {
            let kind = path_kind(&item.expr, &binds, &walks, &mut BTreeSet::new());
            kinds.entry(item.name.clone()).or_default().push(kind);
        }
    }
    let (mut text, mut refuse) = (BTreeSet::new(), BTreeSet::new());
    for (name, ks) in kinds {
        let path = ks.iter().any(Option::is_some);
        let built = ks.iter().any(Option::is_none);
        if path && built {
            if ks.iter().flatten().any(|walk| *walk) {
                refuse.insert(name.clone());
            }
            text.insert(name);
        }
    }
    (text, refuse)
}

/// An arm's bindings (its WITH / RETURN / UNWIND items, the root-most
/// winning) and, per path variable, whether its pattern part walks.
fn arm_bindings(arm: &BoundOp) -> (HashMap<VarId, &LogicalExpr>, HashMap<VarId, bool>) {
    let (mut binds, mut walks): (HashMap<VarId, &LogicalExpr>, HashMap<VarId, bool>) =
        (HashMap::new(), HashMap::new());
    let mut op: Option<&BoundOp> = Some(arm);
    while let Some(current) = op {
        match current {
            BoundOp::Project { input, projection } => {
                for item in &projection.items {
                    binds.entry(item.var).or_insert(&item.expr);
                }
                op = Some(input.as_ref());
            }
            BoundOp::Match { input, pattern, .. } => {
                for part in &pattern.parts {
                    if let Some(p) = part.path_var {
                        let walk =
                            part.shortest.is_some() || part.rels.iter().any(|r| r.length.is_some());
                        *walks.entry(p).or_insert(false) |= walk;
                    }
                }
                op = Some(input.as_ref());
            }
            BoundOp::Unwind { input, expr, var } => {
                binds.entry(*var).or_insert(expr);
                op = Some(input.as_ref());
            }
            BoundOp::Call { input, .. }
            | BoundOp::Sort { input, .. }
            | BoundOp::Skip { input, .. }
            | BoundOp::Limit { input, .. }
            | BoundOp::ProjectGraph { input, .. }
            | BoundOp::DropGraph { input, .. }
            | BoundOp::Dijkstra { input, .. }
            | BoundOp::Filter { input, .. } => op = Some(input.as_ref()),
            BoundOp::Unit | BoundOp::Union { .. } | BoundOp::Input { .. } => op = None,
        }
    }
    (binds, walks)
}

/// `Some(walk)` when `expr` (through `binds`) is `nodes(p)` /
/// `relationships(p)` and `p`'s pattern part walks; `None` otherwise.
fn path_kind(
    expr: &LogicalExpr,
    binds: &HashMap<VarId, &LogicalExpr>,
    walks: &HashMap<VarId, bool>,
    seen: &mut BTreeSet<VarId>,
) -> Option<bool> {
    use crate::query_planner::logical_expr::TableAlias;
    match expr {
        LogicalExpr::TableAlias(TableAlias(n)) => {
            let v = super::parse_var(n)?;
            if !seen.insert(v) {
                return None;
            }
            binds.get(&v).and_then(|e| path_kind(e, binds, walks, seen))
        }
        LogicalExpr::ScalarFnCall(f)
            if matches!(
                f.name.to_ascii_lowercase().as_str(),
                "nodes" | "relationships"
            ) && f.args.len() == 1 =>
        {
            Some(
                final_var(&f.args[0], binds)
                    .and_then(|v| walks.get(&v).copied())
                    .unwrap_or(true),
            )
        }
        _ => None,
    }
}

/// The variable `expr` finally names, through `binds` (`WITH p AS q`).
fn final_var(expr: &LogicalExpr, binds: &HashMap<VarId, &LogicalExpr>) -> Option<VarId> {
    use crate::query_planner::logical_expr::TableAlias;
    match expr {
        LogicalExpr::TableAlias(TableAlias(n)) => {
            let v = super::parse_var(n)?;
            match binds.get(&v) {
                Some(e) => final_var(e, binds),
                None => Some(v),
            }
        }
        _ => None,
    }
}

/// The columns where `first` and `other` hold nodes of different labels, or
/// relationships of different definitions (returned whole, or as values).
fn mixed_elements(first: &[ResultColumn], other: &[ResultColumn]) -> BTreeSet<String> {
    let node = |k: &ResultKind| {
        matches!(
            k,
            ResultKind::Node { .. } | ResultKind::Graph(GraphType::Node)
        )
    };
    let rel = |k: &ResultKind| {
        matches!(
            k,
            ResultKind::Rel { .. } | ResultKind::Graph(GraphType::Relationship)
        )
    };
    first
        .iter()
        .zip(other)
        .filter(|(a, b)| {
            a.kind != b.kind && ((node(&a.kind) && node(&b.kind)) || (rel(&a.kind) && rel(&b.kind)))
        })
        .map(|(a, _)| a.name.clone())
        .collect()
}

/// The columns where `first` and `other` hold `id()`s read differently: of
/// nodes of different labels, or of a relationship or a node of several
/// labels (`ResultKind::ElementIdNumber`).
fn mixed_ids(first: &[ResultColumn], other: &[ResultColumn]) -> BTreeSet<String> {
    let id = |k: &ResultKind| matches!(k, ResultKind::NodeId { .. } | ResultKind::ElementIdNumber);
    first
        .iter()
        .zip(other)
        .filter(|(a, b)| a.kind != b.kind && id(&a.kind) && id(&b.kind))
        .map(|(a, _)| a.name.clone())
        .collect()
}

/// An arm's result shape (one column per RETURN item, in `items`' order) in
/// the UNION's column order: the arm's bindings `columns`.
fn in_union_order(
    shape: Vec<ResultColumn>,
    items: &[ProjItem],
    columns: &[VarId],
) -> Result<Vec<ResultColumn>, LowerError> {
    if shape.len() != items.len() || columns.len() != items.len() {
        return unsupported("internal: a RETURN item without one result column");
    }
    let mut by_var: HashMap<VarId, ResultColumn> = items.iter().map(|i| i.var).zip(shape).collect();
    columns
        .iter()
        .map(|v| {
            by_var
                .remove(v)
                .ok_or_else(|| LowerError::Unsupported(format!("internal: {v} not returned")))
        })
        .collect()
}

/// The arms' values in the UNION's column order (`in_union_order` for the
/// items' kinds, which a UNION's common type may not mix).
fn in_union_order_by_var<T>(values: Vec<T>, items: &[ProjItem], columns: &[VarId]) -> Vec<T> {
    let mut by_var: HashMap<VarId, T> = items.iter().map(|i| i.var).zip(values).collect();
    columns.iter().filter_map(|v| by_var.remove(v)).collect()
}

/// ClickHouse's common type of `Bool` and a number is `Bool`, which turns
/// the number into `true` (and of their lists a list of `Bool`): a
/// `CALL { }` body's UNION keeps the arms' common type (it cannot be
/// `Dynamic`, the enclosing plan may aggregate it), so a `Bool` must not
/// meet a scalar in one column of two arms, at any list depth. (`Scalar` is
/// any non-list value: a string beside a `Bool` is refused too.) A map's
/// values are `Dynamic`, so a map holds both.
fn refuse_boolean_number(
    earlier: &[Kind],
    other: &[Kind],
    shape: &[ResultColumn],
) -> Result<(), LowerError> {
    for ((a, b), c) in earlier.iter().zip(other).zip(shape) {
        if boolean_meets_scalar(a, b) {
            return unsupported(format!(
                "UNION column `{}` mixes a boolean and a number (or another scalar) in its \
                 arms: ClickHouse's common type reads the number as true",
                c.name
            ));
        }
    }
    Ok(())
}

/// Whether one of `a`, `b` is a `Bool` where the other is a scalar, or both
/// are lists whose elements are so.
fn boolean_meets_scalar(a: &Kind, b: &Kind) -> bool {
    let scalar = |k: &Kind| matches!(k, Kind::Scalar | Kind::Unknown);
    match (a, b) {
        (Kind::Boolean, k) | (k, Kind::Boolean) => scalar(k),
        (Kind::List(x), Kind::List(y)) => boolean_meets_scalar(x, y),
        _ => false,
    }
}

/// The arms' columns at each position must be read alike: values, or nodes
/// of one label, relationships of one type between one label pair, graph
/// values of one kind, `id()`s of one label.
fn same_kinds(first: &[ResultColumn], other: &[ResultColumn]) -> Result<(), LowerError> {
    for (a, b) in first.iter().zip(other) {
        let keys = |c: &ResultColumn| c.columns.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>();
        if a.kind != b.kind || keys(a) != keys(b) {
            return unsupported(format!(
                "UNION column `{}` of a different kind or label in another arm",
                a.name
            ));
        }
    }
    Ok(())
}
