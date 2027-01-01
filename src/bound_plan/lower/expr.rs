//! Bound expression → [`RenderExpr`]. Every variable is a binding's generated
//! name (`v{N}`, see `bound_plan::expr`), so a reference resolves through the
//! binding table and the element's scan, never by a user-visible name:
//! * a property of a node or relationship is `v{N}.<mapped column>`; a
//!   property the schema does not map is NULL (the graph has no such
//!   property), and a property of an element that matches nothing is NULL;
//! * a bare node or relationship stands for its identity only where that is
//!   its whole meaning: `count(a)`, `count(DISTINCT a)`, `a = b`, `a <> b`
//!   (elements of different labels / types are never equal), `a IS [NOT]
//!   NULL`. A RETURN item `a` is its columns (`Lowerer::return_element`).
//!   Anywhere else (`[a]`, `collect(a)`, `CASE … a …`) it is the entity's
//!   value: `Unsupported`;
//! * a projected item (ORDER BY after RETURN) is the item's expression;
//! * an element or value carried by a WITH is read from the WITH's CTE.
//!
//! The conversion is structural; it reads the dialect's spellings from its
//! `FunctionMapper`. Shapes that need more than that are `Unsupported`.
//!
//! A node of several possible labels (`Scan::Labels`) is its label and id:
//! `n:L` and `labels(n)` read its label column, and it equals a node of the
//! same label and id. A relationship of several possible types or label
//! pairs (`Scan::Rels`) is its definition and identity: `type(r)` and `r:T`
//! read its type column, and it equals a relationship of the same definition
//! and identity.

use std::collections::HashMap;

use crate::graph_catalog::expression_parser::PropertyValue;
use crate::graph_catalog::schema_types::{KeyPartType, SchemaType};
use crate::query_planner::logical_expr::{
    self as lx, AggregateFnCall as LAgg, LogicalCase, LogicalExpr, OperatorApplication as LOp,
    ScalarFnCall as LScalar,
};
use crate::render_plan::render_expr::{
    AggregateFnCall, Literal, OperatorApplication, PropertyAccess, ReduceExpr, RenderCase,
    RenderExpr, ScalarFnCall, TableAlias,
};
use crate::sql_generator::emitters::clickhouse::function_translator::temporal_component_expr;
use crate::sql_generator::emitters::clickhouse::to_sql_query::render_expr_to_sql_plain;
use crate::sql_generator::emitters::clickhouse::{
    duration_iso8601_literal, duration_iso_parts, duration_unit, interval_expr_for_unit,
    DurationUnit,
};
use crate::sql_generator::function_mapper::{
    current_function_mapper, ElemType, MapEntry, LIST_EQUAL_MAX_DEPTH,
};

use super::elements::Elem;
use super::null_list;
use super::unwind::{comprehension, Class, Comprehension, KeyValue, Kind, Plain};
use super::{parse_var, unsupported, At, LowerError, Lowerer, ParamKind, Scan};
use crate::bound_plan::expr::subquery_var;
use crate::bound_plan::types::{BindingKind, BindingSource, SubqueryKind, VarId};

type Items = HashMap<VarId, RenderExpr>;

/// Whether `e` is a literal list (recursively) (#1478): two of those
/// compared still fold at print time (`cypher_literal_eq` in the SQL
/// emitter), untouched here.
fn literal_only(e: &LogicalExpr) -> bool {
    match e {
        LogicalExpr::Literal(_) => true,
        LogicalExpr::List(xs) => xs.iter().all(literal_only),
        LogicalExpr::MapLiteral(entries) => entries.iter().all(|(_, v)| literal_only(v)),
        _ => false,
    }
}

/// [`literal_only`] of a list already lowered.
fn literal_list(e: &RenderExpr) -> bool {
    match e {
        RenderExpr::List(xs) => xs
            .iter()
            .all(|x| matches!(x, RenderExpr::Literal(_)) || literal_list(x)),
        _ => false,
    }
}

/// A syntactic `duration({...})`'s normalized group totals (#1068 round
/// 2), each `(all-literal value, SQL)`: months, days, nanoseconds.
struct DurationTotals {
    months: (Option<i128>, String),
    days: (Option<i128>, String),
    nanos: (Option<i128>, String),
}

/// The entries of a syntactic `duration({...})` (#1068), `None` otherwise.
fn duration_map_entries(e: &LogicalExpr) -> Option<&Vec<(String, LogicalExpr)>> {
    let LogicalExpr::ScalarFnCall(f) = e else {
        return None;
    };
    if !f.name.eq_ignore_ascii_case("duration") {
        return None;
    }
    match f.args.as_slice() {
        [LogicalExpr::MapLiteral(entries)] => Some(entries),
        _ => None,
    }
}

/// The depth of written-out list `e` where every value in it is as deep:
/// `[[1], [2]]` is 2, `[[1], 2]` and `[]` have none.
fn regular_list_depth(e: &LogicalExpr) -> Option<usize> {
    let LogicalExpr::List(xs) = e else {
        return Some(0);
    };
    let mut depths = xs.iter().map(regular_list_depth);
    let first = depths.next()??;
    depths.all(|d| d == Some(first)).then_some(first + 1)
}

/// A binder name that may be emitted bare as a SQL lambda parameter
/// (`arrayFold(acc, x -> …)`, `arrayMap(p -> …)`): a plain identifier
/// and nothing else. Names reaching those spellings are the query's
/// own text (reduce accumulator/variable, lambda parameters), unlike
/// ordinary variables, which the binder renames to generated `v{N}`.
fn plain_binder_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl Lowerer<'_> {
    /// `v.prop` for a node or relationship binding.
    pub(super) fn property(&self, v: VarId, prop: &str) -> Result<RenderExpr, LowerError> {
        let (mapping, closed, at) = match self.scans.get(&v) {
            // Its CTE's column (the demand pass names what it carries).
            Some(Scan::Labels { arms, of, at, .. }) => {
                return match at {
                    At::Table(alias) if self.label_union_props(*of, arms).contains(prop) => {
                        let defs = self.label_value_definitions(prop, arms);
                        self.one_type(alias, *of, prop, &defs)
                    }
                    At::Table(_) => unsupported(format!("internal: {v}.{prop} is not carried")),
                    At::Exported { props, .. } => match props.get(prop) {
                        Some(e) => Ok(e.clone()),
                        None => unsupported(format!("internal: {v}.{prop} is not exported")),
                    },
                };
            }
            Some(Scan::Rels { arms, of, at, .. }) => {
                return match at {
                    At::Table(alias) if self.rel_union_props(*of, arms).contains(prop) => {
                        let defs = self.rel_value_definitions(prop, arms);
                        self.one_type(alias, *of, prop, &defs)
                    }
                    At::Table(_) => unsupported(format!("internal: {v}.{prop} is not carried")),
                    At::Exported { props, .. } => match props.get(prop) {
                        Some(e) => Ok(e.clone()),
                        None => unsupported(format!("internal: {v}.{prop} is not exported")),
                    },
                };
            }
            Some(Scan::Node { schema, at, .. }) => {
                // A node embedded in edge tables (S8b) has no table whose
                // same-named column an undeclared property could read.
                if !schema.property_mappings.contains_key(prop)
                    && !self.options.neo4j_compat
                    && self
                        .schema
                        .node_relation(&schema.full_table_name())
                        .is_some()
                {
                    return unsupported("an undeclared property of a node embedded in edge tables");
                }
                (
                    schema.property_mappings.get(prop),
                    schema.closed_properties,
                    at,
                )
            }
            Some(Scan::Rel { schema, at, .. }) => (
                schema.property_mappings.get(prop),
                schema.closed_properties,
                at,
            ),
            Some(Scan::Path { .. }) => {
                return unsupported("a property of a variable-length relationship's list")
            }
            Some(Scan::Impossible) => return Ok(RenderExpr::Literal(Literal::Null)),
            None => return unsupported("a property of a variable with no scan"),
        };
        let alias = match at {
            At::Table(alias) => alias,
            // Read from a CTE: exported by the demand pass.
            At::Exported { alias, props, .. } => {
                return match props.get(prop) {
                    Some(e) => Ok(e.clone()),
                    None if alias == "__cg_in" => unsupported(format!(
                        "a property of {v} other than its id, carried across a host segment"
                    )),
                    None => unsupported(format!("internal: {v}.{prop} is not exported")),
                }
            }
        };
        let column = match mapping {
            Some(pv) => pv.clone(),
            // An undeclared property is absent (NULL, as in Cypher) when the
            // element's properties are complete (its columns were discovered)
            // or in Neo4j-compat mode. Otherwise it reads the same-named column,
            // as the legacy planner does: a wide table needs no mapping per
            // column, and a missing column is a ClickHouse error, not a value.
            None if closed || self.options.neo4j_compat => {
                return Ok(RenderExpr::Literal(Literal::Null))
            }
            None => PropertyValue::Column(prop.to_string()),
        };
        Ok(RenderExpr::PropertyAccessExp(PropertyAccess {
            table_alias: TableAlias(alias.clone()),
            column,
        }))
    }

    /// Property `prop` of union element `of` read under `alias`: its column,
    /// or, with values of several definitions (`defs`), their columns as one
    /// value of one type, or an error (`FunctionMapper::one_type_guard`).
    pub(super) fn one_type(
        &self,
        alias: &str,
        of: VarId,
        prop: &str,
        defs: &[Option<usize>],
    ) -> Result<RenderExpr, LowerError> {
        let columns = super::union_property_columns(of, prop, super::definitions_with_value(defs));
        if let [one] = columns.as_slice() {
            return Ok(super::col_at(alias, one));
        }
        let sql: Vec<String> = columns
            .iter()
            .map(|c| render_expr_to_sql_plain(&super::col_at(alias, c)))
            .collect();
        match current_function_mapper().one_type_guard(&sql) {
            Some(sql) => Ok(RenderExpr::Raw(sql)),
            None => unsupported("a property several labels or types have, in this SQL dialect"),
        }
    }

    /// `value`, a constant for matched elements, as NULL when one of `vars`
    /// is NULL (an OPTIONAL MATCH found no match): Cypher's `b:User`,
    /// `type(r)`, `labels(b)`, `a = b` of a NULL element are NULL.
    pub(super) fn unless_null(
        &self,
        vars: &[VarId],
        value: RenderExpr,
    ) -> Result<RenderExpr, LowerError> {
        let mut nulls = Vec::new();
        for v in vars.iter().filter(|v| self.binding(**v).nullable) {
            match self.identity(*v)? {
                Some(id) => nulls.push(super::null_test(&self.presence(*v, &id), true)),
                None => return Ok(RenderExpr::Literal(Literal::Null)),
            }
        }
        if nulls.is_empty() {
            return Ok(value);
        }
        Ok(RenderExpr::Case(RenderCase {
            expr: None,
            when_then: vec![(super::or_all(nulls), RenderExpr::Literal(Literal::Null))],
            else_expr: Some(Box::new(value)),
        }))
    }

    /// A node's or relationship's identity as one expression.
    /// Key `k` of map value `v`, where the segment carries its keys
    /// (`Lowerer::map_keys`, S11m): the key's value, NULL for a key the map
    /// does not have. `None`: its keys are not known here.
    pub(super) fn map_key(&self, v: VarId, k: &str) -> Option<RenderExpr> {
        // `m.a.b`: a key of a key's value, whose own keys are not carried
        // (S11m review: not a key named `a.b`).
        if k.contains('.') {
            return None;
        }
        // A comprehension's parameter: an element of a list of maps, its
        // keys typed where the list says what each value is
        // (`comprehension`), as UNWIND's unwound column's are (bi-16).
        if let Some(keys) = self.local_map_keys.borrow().get(&v) {
            if let Some((_, e)) = keys.iter().find(|(key, _)| key == k) {
                return Some(e.clone());
            }
        }
        let Some(keys) = self.map_keys.get(&v) else {
            let local = self.local_kinds.borrow();
            let Some(Kind::Map(keys)) = local.get(&v) else {
                return None;
            };
            // A key no map of the list has is NULL; a key one has but the
            // list does not type reads as before (an ORDER BY / GROUP BY
            // key is keyed where ClickHouse needs one).
            if !keys.iter().any(|(key, _)| key == k) {
                return Some(RenderExpr::Literal(Literal::Null));
            }
            return Some(RenderExpr::ArraySubscript {
                array: Box::new(RenderExpr::Raw(v.name())),
                index: Box::new(RenderExpr::Literal(Literal::String(
                    crate::utils::sql_literal::value_as_cypher_text(k),
                ))),
            });
        };
        Some(
            keys.iter()
                .find(|(key, _)| key == k)
                .map_or(RenderExpr::Literal(Literal::Null), |(_, e)| e.clone()),
        )
    }

    /// A key read off a list element (`ms[0].id`, `ms[0]['id']`): `array` is
    /// the element read, `index` the key. Where the list is written out
    /// ([`Self::map_key_values`]) the key is read typed, as UNWIND reads it
    /// (`typed_map_keys`, #1587): a `Dynamic` there is a join key ClickHouse
    /// refuses (26.7) or joins to no rows (25.8) (#1607). A key no map has,
    /// or one always NULL, is NULL. Where the list does not prove the key's
    /// type the read keeps today's plain read (the #1612 settlement: typed
    /// where proved, as before elsewhere; the one position where as-before
    /// is silently wrong — a join key — is guarded at the filter, #1607).
    /// `None`: not this shape, or unproved, read as before.
    fn subscript_map_key(
        &self,
        array: &LogicalExpr,
        index: &LogicalExpr,
        items: &Items,
    ) -> Result<Option<RenderExpr>, LowerError> {
        let LogicalExpr::ArraySubscript { array: list, .. } = array else {
            return Ok(None);
        };
        let LogicalExpr::Literal(lx::Literal::String(k)) = index else {
            return Ok(None);
        };
        // The literal is Cypher text; a key is its value (`ms[0]['a\\b']`).
        let key = crate::utils::sql_literal::cypher_string_value(k);
        let values = self.map_key_values(list);
        if matches!(self.kind(list), Kind::List(inner) if !matches!(*inner, Kind::Map(_))) {
            return Ok(None);
        }
        // Unproved: today's plain read, on every dialect (#1607 review).
        let Some(values) = values else {
            return Ok(None);
        };
        match values.iter().find(|(name, _)| *name == key) {
            None => Ok(Some(RenderExpr::Literal(Literal::Null))),
            Some((_, None)) => Ok(None),
            Some((_, Some(KeyValue::Null))) => Ok(Some(RenderExpr::Literal(Literal::Null))),
            Some((name, Some(value @ KeyValue::Typed(_)))) => {
                let element = self.held_list(array, items)?;
                let read = self.typed_map_keys(element, vec![(name.clone(), value.clone())]);
                Ok(Some(read.into_iter().next().expect("one key read").1))
            }
        }
    }

    /// Whether `e` reads a key off a list element whose type the list does
    /// not prove ([`Self::subscript_map_key`]): the read lowers as a plain
    /// `Dynamic` read. A proved read (typed, NULL-valued, or a key no map
    /// has, which reads NULL) is not one.
    pub(super) fn reads_unproved_subscript_key(&self, e: &LogicalExpr) -> bool {
        let mut found = false;
        crate::bound_plan::expr::visit(e, &mut |x| {
            if found {
                return;
            }
            let LogicalExpr::ArraySubscript { array, index } = x else {
                return;
            };
            let (
                LogicalExpr::ArraySubscript { array: list, .. },
                LogicalExpr::Literal(lx::Literal::String(k)),
            ) = (array.as_ref(), index.as_ref())
            else {
                return;
            };
            if matches!(self.kind(list), Kind::List(inner) if !matches!(*inner, Kind::Map(_))) {
                return;
            }
            let key = crate::utils::sql_literal::cypher_string_value(k);
            found = match self.map_key_values(list) {
                None => true,
                Some(values) => values.iter().any(|(name, v)| name == &key && v.is_none()),
            };
        });
        found
    }

    /// `e` (a boolean) false where NULL, in the dialect's spelling
    /// ([`Lists::null_safe_bool`], #1607; #1621 shares it).
    pub(super) fn join_key_guard(&self, e: RenderExpr) -> RenderExpr {
        match current_function_mapper().lists() {
            Some(lists) => RenderExpr::Raw((lists.null_safe_bool)(&render_expr_to_sql_plain(&e))),
            None => e,
        }
    }

    /// `m.k.p` of a collected map `m` (S11o8) or a WITH-carried one
    /// holding a direct element (#1378c): the property `p` of the node
    /// `k` holds, NULL where its row is missing; carried as its own
    /// key for a node of several labels.
    fn collected_map_property(
        &self,
        v: VarId,
        prop: &str,
        element: &dyn Fn(&str) -> Option<Elem>,
    ) -> Result<RenderExpr, LowerError> {
        let keys = self.map_keys.get(&v);
        let find = |name: &str| {
            keys.and_then(|ks| ks.iter().find(|(key, _)| key == name))
                .map(|(_, e)| e.clone())
        };
        let unknown = || unsupported("a property of a map (its value's type is not known)");
        let Some((k, p)) = prop.split_once('.').filter(|(_, p)| !p.contains('.')) else {
            return unknown();
        };
        if let Some(e) = find(&super::collected_key(k, Some(p))) {
            return Ok(e);
        }
        let (Some(elem), Some(t)) = (element(k), find(k)) else {
            return unknown();
        };
        let value = self.elem_property(&t, &elem, p)?;
        // A collected map's row may be missing (its tuple's slots are
        // defaults then): NULL there. A WITH-carried map's key column is
        // the element's tuple itself (NULL-valued where it is NULL):
        // its slot reads as it is (#1378c, `m.k.p` of `{k: a}`).
        Ok(match find(&super::collected_key(k, None)) {
            Some(present) => RenderExpr::Case(RenderCase {
                expr: None,
                when_then: vec![(present, value)],
                else_expr: Some(Box::new(RenderExpr::Literal(Literal::Null))),
            }),
            None => value,
        })
    }

    /// Whether `e` is `id(n)` of a node of a composite id, or an item of a
    /// WITH or the RETURN that is one (`Lowerer::composite_id_vars`): the
    /// same text.
    pub(super) fn composite_id_item(&self, e: &LogicalExpr) -> bool {
        if let LogicalExpr::TableAlias(lx::TableAlias(n)) = e {
            return parse_var(n).is_some_and(|v| self.composite_id_vars.contains(&v));
        }
        let LogicalExpr::ScalarFnCall(f) = e else {
            return false;
        };
        if !f.name.eq_ignore_ascii_case("id") {
            return false;
        }
        let Some(v) = self.entity_arg(&f.args) else {
            return false;
        };
        matches!(self.scans.get(&v), Some(Scan::Node { .. }))
            && matches!(self.identity(v), Ok(Some(cols)) if cols.len() > 1)
    }

    pub(super) fn identity_value(&self, v: VarId) -> Result<RenderExpr, LowerError> {
        match self.identity(v)? {
            None => Ok(RenderExpr::Literal(Literal::Null)),
            Some(mut cols) if cols.len() == 1 => Ok(cols.remove(0)),
            // A composite id is one value as its text in an element id
            // spells it (ELEMENT_IDENTITY.md I5a, #1387).
            Some(_) => self.composite_id_value(v),
        }
    }

    pub(super) fn expr(&self, e: &LogicalExpr, items: &Items) -> Result<RenderExpr, LowerError> {
        Ok(match e {
            LogicalExpr::Literal(l) => RenderExpr::Literal(literal(l)),
            LogicalExpr::Parameter(p) => RenderExpr::Parameter(p.clone()),
            LogicalExpr::Star => RenderExpr::Star,
            LogicalExpr::TableAlias(lx::TableAlias(n)) => self.variable(n, items)?,
            LogicalExpr::PropertyAccessExp(pa) => {
                let PropertyValue::Column(prop) = &pa.column else {
                    return unsupported("a computed property access");
                };
                if prop == super::ALL_PROPERTIES {
                    return unsupported("`v.*` other than as a RETURN item");
                }
                let Some(v) = parse_var(&pa.table_alias.0) else {
                    return unsupported("an unbound property access");
                };
                match (&self.binding(v).kind, self.var_kind(v)) {
                    (BindingKind::Node { .. } | BindingKind::Rel { .. }, _) => {
                        self.property(v, prop)?
                    }
                    // A list's node or relationship (`elements.rs`).
                    (_, Some(Kind::Element(elem))) => {
                        let t = self.variable(&pa.table_alias.0, items)?;
                        self.elem_property(&t, &elem, prop)?
                    }
                    // An element of a segment node-id list (#1585 slice
                    // 2): `.id` is the element.
                    (_, Some(Kind::Scalar))
                        if prop == "id" && self.id_list_elems.borrow().contains(&v) =>
                    {
                        self.variable(&pa.table_alias.0, items)?
                    }
                    // A map's value: the key's own column where a WITH
                    // projected the map's keys (S11m); otherwise its type is
                    // not known here (a value of any type would compare,
                    // sort and count unlike its own).
                    (_, Some(Kind::Map(entries))) => {
                        let element = |k: &str| {
                            entries.iter().find_map(|(key, kind)| match kind {
                                Kind::Element(elem) if key == k => Some(elem.clone()),
                                _ => None,
                            })
                        };
                        if element(prop).is_some()
                            && self.map_keys.get(&v).is_some_and(|ks| {
                                ks.iter()
                                    .any(|(key, _)| *key == super::collected_key(prop, None))
                            })
                        {
                            // A collected map's tuple, its row missing,
                            // is defaults, not the element (S11o8
                            // review): read whole stays loud there. A
                            // WITH-carried map's key column is the
                            // element's tuple itself, read below as
                            // `m.k` is (#1378c).
                            return unsupported(
                                "a node or relationship a collected map holds, read whole",
                            );
                        }
                        match self.map_key(v, prop) {
                            Some(e) => e,
                            None => self.collected_map_property(v, prop, &element)?,
                        }
                    }
                    _ => {
                        return unsupported("a property of a value (map, list element, WITH item)")
                    }
                }
            }
            LogicalExpr::LabelExpression { variable, label } => {
                let Some(v) = parse_var(variable) else {
                    return unsupported("an unbound label test");
                };
                // A node of a union label's labels carries it too.
                let carries = |l: &str| {
                    l == label
                        || self
                            .schema
                            .union_label_members(label)
                            .is_some_and(|m| m.contains(l))
                };
                if let (BindingKind::Value, Some(Kind::Element(elem))) =
                    (&self.binding(v).kind, self.var_kind(v))
                {
                    let holds = match &elem {
                        Elem::Node(l) => carries(l),
                        Elem::Rel { rel_type, .. } => rel_type == label,
                    };
                    let t = self.variable(variable, items)?;
                    return self.elem_unless_null(&t, &elem, Literal::Boolean(holds));
                }
                let holds = match self.scans.get(&v) {
                    Some(Scan::Node { label: l, .. }) => carries(l),
                    // NULL where an OPTIONAL MATCH left it NULL, as Cypher.
                    Some(Scan::Labels { arms, .. }) if arms.iter().any(|(l, _)| carries(l)) => {
                        let column = self.physical(v, super::LABEL_COLUMN)?;
                        let mut tests: Vec<RenderExpr> = arms
                            .iter()
                            .filter(|(l, _)| carries(l))
                            .map(|(l, _)| {
                                RenderExpr::OperatorApplicationExp(OperatorApplication {
                                    operator: lx::Operator::Equal,
                                    operands: vec![
                                        column.clone(),
                                        RenderExpr::Literal(Literal::String(
                                            crate::utils::sql_literal::value_as_cypher_text(l),
                                        )),
                                    ],
                                })
                            })
                            .collect();
                        return Ok(if tests.len() == 1 {
                            tests.remove(0)
                        } else {
                            RenderExpr::OperatorApplicationExp(OperatorApplication {
                                operator: lx::Operator::Or,
                                operands: tests,
                            })
                        });
                    }
                    Some(Scan::Labels { .. }) => false,
                    // NULL where an OPTIONAL MATCH left it NULL, as Cypher.
                    Some(Scan::Rels { arms, .. }) if arms.iter().any(|a| a.rel_type == *label) => {
                        return Ok(RenderExpr::OperatorApplicationExp(OperatorApplication {
                            operator: lx::Operator::Equal,
                            operands: vec![
                                self.physical(v, super::REL_TYPE)?,
                                RenderExpr::Literal(Literal::String(
                                    crate::utils::sql_literal::value_as_cypher_text(label),
                                )),
                            ],
                        }));
                    }
                    Some(Scan::Rels { .. }) => false,
                    Some(Scan::Rel { rel_type, .. }) => rel_type == label,
                    Some(Scan::Impossible) => return Ok(RenderExpr::Literal(Literal::Null)),
                    Some(Scan::Path { .. }) | None => {
                        return unsupported("a label test on a list or an unscanned variable")
                    }
                };
                self.unless_null(&[v], RenderExpr::Literal(Literal::Boolean(holds)))?
            }
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                self.operator(op, items, false)?
            }
            // A list's elements are tuples of one type: of one label, or one
            // definition, and nothing else (`elements.rs`).
            LogicalExpr::List(xs)
                if xs.iter().any(|x| self.holds_elements(x)) && !one_shape(&self.kind(e)) =>
            {
                return unsupported(
                    "a list of nodes or relationships of several labels or types, or with values",
                );
            }
            LogicalExpr::List(xs)
                if matches!(self.kind(e), Kind::List(k) if matches!(*k, Kind::Element(_)))
                    && xs
                        .iter()
                        .any(|x| matches!(x, LogicalExpr::Literal(lx::Literal::Null))) =>
            {
                return unsupported("a NULL in a list of nodes or relationships");
            }
            // A list holding a map that holds a node list (#1378b): the
            // map's rendering at depth has no seam here — loud, never
            // silent tuples.
            LogicalExpr::List(xs)
                if xs
                    .iter()
                    .any(|x| self.contains_map_holding_elements(x, false)) =>
            {
                return unsupported("a map of nodes or relationships of a list");
            }
            // A list holding a map that holds a direct node or
            // relationship (#1378c): likewise no rendering seam for the
            // maps at depth (a carried list's maps would print their
            // tuples) — loud, never silent tuples.
            LogicalExpr::List(xs)
                if xs
                    .iter()
                    .any(|x| self.contains_map_holding_elements(x, true)) =>
            {
                return unsupported("a map of nodes or relationships");
            }
            LogicalExpr::List(xs) => {
                // T4a (#1396): elements of no common type meet in one.
                // (#1419 review round 2: the `Dynamic` meeting is only for
                // the list `UNWIND` spreads — `allow_dynamic_spread_list`,
                // consumed here so nested lists keep main's spelling;
                // elsewhere the list stands as main spells it.)
                let spread = self.allow_dynamic_spread_list.replace(false);
                let dynamic = self
                    .options
                    .dialect
                    .cast_target(&KeyPartType::parse("Dynamic"));
                let target = match self.list_meeting_type(xs) {
                    Some(t) if !spread && t.eq_ignore_ascii_case(&dynamic) => None,
                    other => other,
                };
                for x in xs {
                    self.no_null_element_list(x, items)?;
                }
                // #1573: a bool beside a number (a predicate, a typed
                // property) meets in the wrong common type: spell every
                // element the any-type value instead. A meeting type
                // above never holds a boolean, so the two never contend.
                // A list of literals only is the printer's (`list_sql`).
                let bool_number = target.is_none()
                    && xs
                        .iter()
                        .any(|x| !matches!(x, LogicalExpr::Literal(_) | LogicalExpr::List(_)))
                    && self.list_is_bool_and_number(xs);
                let elements: Vec<RenderExpr> = xs
                    .iter()
                    .map(|x| {
                        self.element(x, items).map(|e| match &target {
                            Some(t) => RenderExpr::Cast {
                                expr: Box::new(e),
                                target: t.clone(),
                            },
                            None if bool_number => {
                                // #1573 review: materialized where the
                                // dialect has it, so two constant
                                // `Dynamic` columns share no type tag.
                                let e = match current_function_mapper().materialize_name() {
                                    Some(name) => RenderExpr::ScalarFnCall(ScalarFnCall {
                                        name: name.to_string(),
                                        args: vec![e],
                                    }),
                                    None => e,
                                };
                                RenderExpr::Cast {
                                    expr: Box::new(e),
                                    target: current_function_mapper().dynamic_type().to_string(),
                                }
                            }
                            None => e,
                        })
                    })
                    .collect::<Result<_, _>>()?;
                RenderExpr::List(elements)
            }
            // A map whose values keep their types (S7e3); `{}` stays a map.
            // A map holding a node list (#1378b) or a direct element
            // (#1378c) holds its tuples here; only the refused entries
            // above (`map_entries_refusal`: a list that may be NULL, a
            // nested such map) stay loud.
            LogicalExpr::MapLiteral(entries) => {
                if let Some(why) = self.map_entries_refusal(entries, items)? {
                    return unsupported(why);
                }
                self.map_literal(entries, items)?
            }
            // A subquery's value, applied to the rows before
            // (`subquery.rs`).
            LogicalExpr::ScalarFnCall(_) if subquery_var(e).is_some() => {
                match subquery_var(e).and_then(|v| self.values.get(&v)) {
                    Some(value) => value.clone(),
                    None => return unsupported("internal: a subquery expression not applied"),
                }
            }
            LogicalExpr::ScalarFnCall(f) => self.list_fn(e, f, items)?,
            LogicalExpr::AggregateFnCall(f) => self.aggregate_fn(f, items)?,
            LogicalExpr::Case(c) => {
                // A CASE of maps holding node lists (#1378b): no rendering
                // seam for the whole map — loud, as a list of them is.
                if c.when_then
                    .iter()
                    .any(|(_, t)| self.contains_map_holding_elements(t, false))
                    || c.else_expr
                        .as_deref()
                        .is_some_and(|e| self.contains_map_holding_elements(e, false))
                {
                    return unsupported("a map of nodes or relationships of a list");
                }
                // A CASE of maps holding a direct element (#1378c): no
                // rendering seam for the whole map either — loud.
                if c.when_then
                    .iter()
                    .any(|(_, t)| self.contains_map_holding_elements(t, true))
                    || c.else_expr
                        .as_deref()
                        .is_some_and(|e| self.contains_map_holding_elements(e, true))
                {
                    return unsupported("a map of nodes or relationships");
                }
                if c.when_then.iter().any(|(_, t)| self.holds_elements(t))
                    || c.else_expr
                        .as_deref()
                        .is_some_and(|e| self.holds_elements(e))
                {
                    // Of element lists of one kind (or NULL, S15b #1378):
                    // the held form (NULL as `[]`, its condition told by
                    // `list_null`). Mixed kinds stay refused.
                    let mut kinds: Vec<Kind> =
                        c.when_then.iter().map(|(_, t)| self.kind(t)).collect();
                    if let Some(e) = &c.else_expr {
                        kinds.push(self.kind(e));
                    }
                    let non_null: Vec<&Kind> = kinds.iter().filter(|k| **k != Kind::Null).collect();
                    let one_kind = match non_null.first() {
                        Some(first) => {
                            non_null.iter().all(|k| *k == *first)
                                && matches!(*first, Kind::List(_))
                                && one_shape(first)
                        }
                        None => false,
                    };
                    if !one_kind {
                        return unsupported("CASE of nodes or relationships of a list");
                    }
                    // Held where a NULL list is `[]` (ClickHouse); a
                    // dialect with NULL lists reads the CASE as it is.
                    if null_list::null_as_empty() {
                        self.case_held(c, true, items)?
                    } else {
                        self.case(c, items)?
                    }
                } else {
                    self.case(c, items)?
                }
            }
            LogicalExpr::ReduceExpr(r) => {
                // The accumulator/variable are emitted bare as the
                // fold's lambda parameters: refuse any name that is
                // not a plain identifier instead of interpolating it.
                if !plain_binder_name(&r.accumulator) || !plain_binder_name(&r.variable) {
                    return unsupported(
                        "a reduce() whose accumulator or variable name is not a plain \
                         identifier (backticked names with spaces or punctuation \
                         cannot be emitted as SQL lambda parameters)",
                    );
                }
                // A map holding elements in the fold or its initial
                // value (#1378b, #1378c): its rendering at depth has no
                // seam — loud, as a comprehension's is.
                if self.contains_map_holding_elements(&r.expression, false)
                    || self.contains_map_holding_elements(&r.initial_value, false)
                {
                    return unsupported("a map of nodes or relationships of a list");
                }
                if self.contains_map_holding_elements(&r.expression, true)
                    || self.contains_map_holding_elements(&r.initial_value, true)
                {
                    return unsupported("a map of nodes or relationships");
                }
                let mut initial = self.expr(&r.initial_value, items)?;
                let list = self.held_list(&r.list, items)?;
                // Both locals, as a comprehension registers its parameter
                // (`comprehension`): the variable is a list element, the
                // accumulator is the initial value's kind (S15h, #1383).
                let mut acc_kind = self.kind(&r.initial_value);
                let var_kind = self.kind(&r.list).element();
                let acc = parse_var(&r.accumulator);
                let var = parse_var(&r.variable);
                let var_prev =
                    var.and_then(|v| self.local_kinds.borrow_mut().insert(v, var_kind.clone()));
                // An empty initial list, typed from the folded list's
                // elements (#1381): bare `[]` is `Array(Nothing)` to the
                // server. Unprovable: the bare `[]`, as before (an unknown
                // type keeps its SQL, `VALUE_TYPES.md` §1), which the
                // server takes where nothing is appended.
                if self.is_empty_list_literal(&r.initial_value, 8)
                    || matches!(initial, RenderExpr::List(ref xs) if xs.is_empty())
                {
                    let chosen = self.list_elem_type(&r.list, 8).and_then(|t| {
                        self.reduce_acc_elem_type(&r.expression, acc, var, &t, &var_kind)
                    });
                    if let (Some((elem_type, elem_kind)), Some(spelling)) =
                        (chosen, current_function_mapper().lists())
                    {
                        acc_kind = Kind::List(Box::new(elem_kind));
                        initial = RenderExpr::Raw((spelling.typed_empty)(&elem_type));
                    }
                }
                let acc_prev = acc.and_then(|v| self.local_kinds.borrow_mut().insert(v, acc_kind));
                let outer = self.in_reduce.replace(true);
                let expression = self.expr(&r.expression, items);
                self.in_reduce.set(outer);
                {
                    let mut lk = self.local_kinds.borrow_mut();
                    for (v, prev) in [(acc, acc_prev), (var, var_prev)] {
                        match (v, prev) {
                            (Some(v), Some(p)) => {
                                lk.insert(v, p);
                            }
                            (Some(v), None) => {
                                lk.remove(&v);
                            }
                            _ => {}
                        }
                    }
                }
                let reduce = RenderExpr::ReduceExpr(ReduceExpr {
                    accumulator: r.accumulator.clone(),
                    initial_value: Box::new(initial),
                    variable: r.variable.clone(),
                    list: Box::new(list),
                    expression: Box::new(expression?),
                });
                // Over a NULL list (held as `[]`, `null_list.rs`): NULL.
                match self.list_null(&r.list, items)? {
                    null_list::ListNull::When(c) => RenderExpr::Case(RenderCase {
                        expr: None,
                        when_then: vec![(c, RenderExpr::Literal(Literal::Null))],
                        else_expr: Some(Box::new(reduce)),
                    }),
                    _ => reduce,
                }
            }
            // A slice of a list of nodes or relationships (S15b, #1378):
            // a list of tuples; a NULL bound makes it NULL, held as `[]`
            // (`element_slice`).
            LogicalExpr::ArraySlicing { array, from, to } if self.holds_elements(array) => {
                self.element_slice(array, from.as_deref(), to.as_deref(), items)?
            }
            // A property of an indexed element (`bs[0].name`, spelled
            // `bs[0]['name']`): its tuple slot. Any other index of an
            // element list is the element itself (`arrayElementOrNull`
            // there: NULL out of range, below).
            LogicalExpr::ArraySubscript { array, index }
                if matches!(self.kind(array), Kind::Element(_)) =>
            {
                match index.as_ref() {
                    LogicalExpr::Literal(lx::Literal::String(k)) => {
                        let Kind::Element(elem) = self.kind(array) else {
                            unreachable!("guarded by kind")
                        };
                        let t = self.expr(array, items)?;
                        let prop = crate::utils::sql_literal::cypher_string_value(k);
                        self.elem_property(&t, &elem, &prop)?
                    }
                    _ => RenderExpr::ArraySubscript {
                        array: Box::new(self.held_list(array, items)?),
                        index: Box::new(self.expr(index, items)?),
                    },
                }
            }
            // A property of an element of a mixed-label list (S15a,
            // #1380): loud, as it was.
            LogicalExpr::ArraySubscript { array, index }
                if matches!(index.as_ref(), LogicalExpr::Literal(lx::Literal::String(_)))
                    && self.is_mixed_indexed(array) =>
            {
                return unsupported(
                    "a property of an element of a list of nodes or relationships \
                     of several labels or types",
                );
            }
            // `duration({...}).days` folds to that component (#1068 round
            // 2): the syntactic form only (a carried variable's access
            // stays loud in the `PropertyAccessExp` arm below). Components
            // convert within their group by totals (`duration_totals`):
            // `.months`/`.days`/`.nanoseconds` are the group totals,
            // every other accessor truncates its group's total toward
            // zero by its unit.
            LogicalExpr::ArraySubscript { array, index }
                if duration_map_entries(array).is_some() =>
            {
                let entries = duration_map_entries(array).unwrap();
                let LogicalExpr::Literal(lx::Literal::String(raw_key)) = index.as_ref() else {
                    return unsupported("a non-literal component of a duration");
                };
                let key = crate::utils::sql_literal::cypher_string_value(raw_key);
                let Some(unit) = duration_unit(&key) else {
                    return unsupported(format!("component '{key}' of a duration"));
                };
                let totals = self.duration_totals(entries, items)?;
                match unit {
                    DurationUnit::Years => self.duration_component(totals.months, Some(12)),
                    DurationUnit::Months => self.duration_component(totals.months, None),
                    DurationUnit::Weeks => self.duration_component(totals.days, Some(7)),
                    DurationUnit::Days => self.duration_component(totals.days, None),
                    DurationUnit::Hours => {
                        self.duration_component(totals.nanos, Some(3_600_000_000_000))
                    }
                    DurationUnit::Minutes => {
                        self.duration_component(totals.nanos, Some(60_000_000_000))
                    }
                    DurationUnit::Seconds => {
                        self.duration_component(totals.nanos, Some(1_000_000_000))
                    }
                    DurationUnit::Milliseconds => {
                        self.duration_component(totals.nanos, Some(1_000_000))
                    }
                    DurationUnit::Microseconds => {
                        self.duration_component(totals.nanos, Some(1_000))
                    }
                    DurationUnit::Nanoseconds => self.duration_component(totals.nanos, None),
                }
            }
            // `m['k']` of a map: as `m.k` (S11m), for a literal key.
            LogicalExpr::ArraySubscript { array, index }
                if matches!(self.kind(array), Kind::Map(_)) =>
            {
                let key = match (array.as_ref(), index.as_ref()) {
                    (
                        LogicalExpr::TableAlias(lx::TableAlias(n)),
                        LogicalExpr::Literal(lx::Literal::String(k)),
                    ) => parse_var(n).and_then(|v| {
                        // The literal is Cypher text; a key is its value
                        // (`m['a\\b']` reads the key `a\b`).
                        self.map_key(v, &crate::utils::sql_literal::cypher_string_value(k))
                    }),
                    _ => None,
                };
                match key {
                    Some(e) => e,
                    None => return unsupported("a key of a map (its value's type is not known)"),
                }
            }
            // An element of a list of nodes or relationships by index
            // (S15b, #1378): bounds-checked. Out of range (or a NULL
            // index) the tuple of NULLs, whose slots read NULL at every
            // consumer (`arrayElementOrNull` of a NULL tuple reads slot
            // defaults instead). The branches' common tuple type makes
            // the NULL tuple's slots nullable.
            LogicalExpr::ArraySubscript { array, index }
                if matches!(self.kind(array), Kind::List(inner) if matches!(*inner, Kind::Element(_)))
                    && !matches!(index.as_ref(), LogicalExpr::Literal(lx::Literal::String(_))) =>
            {
                let Kind::List(inner) = self.kind(array) else {
                    unreachable!("guarded by kind")
                };
                let Kind::Element(elem) = *inner else {
                    unreachable!("guarded by kind")
                };
                let layout = self.layout(&elem)?;
                let Some(spelling) = current_function_mapper().lists() else {
                    return unsupported("a list of nodes or relationships in this SQL dialect");
                };
                let list = render_expr_to_sql_plain(&self.held_list(array, items)?);
                let idx = render_expr_to_sql_plain(&self.expr(index, items)?);
                let elem_sql = render_expr_to_sql_plain(&RenderExpr::ArraySubscript {
                    array: Box::new(self.held_list(array, items)?),
                    index: Box::new(self.expr(index, items)?),
                });
                let nulls = (spelling.tuple)(&vec!["NULL".to_string(); layout.count()]);
                let len = current_function_mapper().list_size(&list);
                let in_bounds = format!(
                    "(({idx}) >= 0 AND ({idx}) < {len}) OR (({idx}) < 0 AND -({idx}) <= {len})"
                );
                RenderExpr::Raw(format!(
                    "CASE WHEN ({idx}) IS NULL THEN {nulls} \
                     WHEN {in_bounds} THEN {elem_sql} ELSE {nulls} END"
                ))
            }
            // (Of a NULL list held as `[]`: NULL, as `[][i]`.)
            LogicalExpr::ArraySubscript { array, index } => {
                match self.subscript_map_key(array, index, items)? {
                    Some(read) => read,
                    None => {
                        let read = RenderExpr::ArraySubscript {
                            array: Box::new(self.held_list(array, items)?),
                            index: Box::new(self.expr(index, items)?),
                        };
                        // #1573 review: off a bool-and-number list the read is a
                        // `Dynamic` (`sum`/`AND`/a filter refuse it, Codes
                        // 43/59); where the index picks an element of a known
                        // type, cast back to it. Else the `Dynamic` read stands.
                        match self.bool_number_subscript_target(array, index) {
                            Some(t) => RenderExpr::Cast {
                                expr: Box::new(read),
                                target: self.nullable_target(&t),
                            },
                            None => read,
                        }
                    }
                }
            }
            LogicalExpr::ArraySlicing { array, from, to } => RenderExpr::ArraySlicing {
                array: Box::new(self.expr(array, items)?),
                from: from
                    .as_ref()
                    .map(|f| self.expr(f, items).map(Box::new))
                    .transpose()?,
                to: to
                    .as_ref()
                    .map(|t| self.expr(t, items).map(Box::new))
                    .transpose()?,
            },
            // A lambda other than a comprehension's (`scalar_fn`): a
            // higher-order function's argument written in the query
            // (`ch.arrayFilter(x -> x > 5, l)`, S11n). Its parameters are
            // the binder's local bindings; their values are the list's.
            LogicalExpr::Lambda(l) => {
                // Parameters are emitted bare as lambda parameters
                // (`mapper.lambda`): same plain-identifier rule as
                // reduce()'s accumulator/variable above.
                if l.params.iter().any(|p| !plain_binder_name(p)) {
                    return unsupported(
                        "a lambda whose parameter name is not a plain identifier \
                         (backticked names with spaces or punctuation cannot be \
                         emitted as SQL lambda parameters)",
                    );
                }
                for p in &l.params {
                    if let Some(v) = parse_var(p) {
                        self.local_kinds.borrow_mut().insert(v, Kind::Unknown);
                    }
                }
                // The function's result is read as a value: a node,
                // relationship or map the body gives would be its tuple.
                if self.holds_elements(&l.body) || self.holds_maps(&l.body) {
                    return unsupported(
                        "a node, relationship or map as a lambda's value (a list comprehension \
                         returns them)",
                    );
                }
                let body = self.expr(&l.body, items)?;
                RenderExpr::Raw(
                    current_function_mapper().lambda(&l.params, &render_expr_to_sql_plain(&body)),
                )
            }
            LogicalExpr::Raw(_) | LogicalExpr::ColumnAlias(_) | LogicalExpr::Column(_) => {
                return unsupported("a planner-internal expression")
            }
            // Subquery expressions are bound as `Subquery`s (S9); these
            // are what conversion makes of a pattern the binder did not take
            // out (a node or shortestPath pattern as a value).
            LogicalExpr::PathPattern(_)
            | LogicalExpr::PatternCount(_)
            | LogicalExpr::PatternComprehension(_) => {
                return unsupported("a graph pattern inside an expression")
            }
        })
    }

    /// A slice of a list of nodes or relationships (S15b, #1378): a list
    /// of tuples, held (`[]`) where a bound is NULL (`list_null` tells
    /// its consumers when), as a NULL list is.
    pub(super) fn element_slice(
        &self,
        array: &LogicalExpr,
        from: Option<&LogicalExpr>,
        to: Option<&LogicalExpr>,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let list = self.held_list(array, items)?;
        let slice = RenderExpr::ArraySlicing {
            array: Box::new(list),
            from: from
                .as_ref()
                .map(|f| self.expr(f, items).map(Box::new))
                .transpose()?,
            to: to
                .as_ref()
                .map(|t| self.expr(t, items).map(Box::new))
                .transpose()?,
        };
        let mut conds = Vec::new();
        for b in [from, to].into_iter().flatten() {
            match self.scalar_null(b, items)? {
                null_list::ListNull::Never => {}
                null_list::ListNull::When(c) => conds.push(c),
                null_list::ListNull::Unknown => {
                    conds.push(super::null_test(&[self.expr(b, items)?], true));
                }
            }
        }
        if conds.is_empty() {
            return Ok(slice);
        }
        let empty = match null_list::null_as_empty() {
            true => null_list::empty_like(&slice),
            false => RenderExpr::Literal(Literal::Null),
        };
        Ok(RenderExpr::Case(RenderCase {
            expr: None,
            when_then: vec![(super::or_all(conds), empty)],
            else_expr: Some(Box::new(slice)),
        }))
    }

    /// A list's element: a boolean one is cast to a boolean, as ClickHouse
    /// holds a comparison as `UInt8` (a list would show 1 / 0; a value in a
    /// column is cast by the emitter).
    pub(super) fn element(&self, e: &LogicalExpr, items: &Items) -> Result<RenderExpr, LowerError> {
        let value = self.expr(e, items)?;
        if self.kind(e) != Kind::Boolean
            || matches!(e, LogicalExpr::Literal(lx::Literal::Boolean(_)))
        {
            return Ok(value);
        }
        Ok(RenderExpr::Raw(
            current_function_mapper().cast_bool(&render_expr_to_sql_plain(&value)),
        ))
    }

    /// Whether `e` is written out as an empty list (through a WITH item
    /// projected from one), the `reduce()` accumulator of #1381.
    fn is_empty_list_literal(&self, e: &LogicalExpr, depth: usize) -> bool {
        if depth == 0 {
            return false;
        }
        match e {
            LogicalExpr::List(xs) => xs.is_empty(),
            LogicalExpr::TableAlias(lx::TableAlias(n)) => parse_var(n).is_some_and(|v| {
                self.projected.get(&v).is_some_and(|src| {
                    !matches!(src, LogicalExpr::TableAlias(lx::TableAlias(m)) if m == n)
                        && self.is_empty_list_literal(src, depth - 1)
                })
            }),
            _ => false,
        }
    }

    /// The element type of a `reduce()` accumulator whose initial list
    /// is empty, and its kind: from the body's `acc + other` (the other
    /// operand's proven element type), else the folded list's element
    /// type, else (a fold over a list of lists by `acc + x`) its inner
    /// type; the first a body of that accumulator a list of itself
    /// proves. The two fallbacks are untrusted — their type is the
    /// list's, not the body's — so they also require the body to be
    /// structurally that fold (`acc`, `acc + [x]`, or `acc + x`, through
    /// CASE branches): a transformed element (`acc + [toInteger(x)]`)
    /// would otherwise pass on kinds alone and be silently coerced by
    /// the server to the list's type (#1381 review).
    fn reduce_acc_elem_type(
        &self,
        body: &LogicalExpr,
        acc: Option<VarId>,
        x: Option<VarId>,
        list_elem: &ElemType,
        list_elem_kind: &Kind,
    ) -> Option<(ElemType, Kind)> {
        // The trusted candidate: the proven element type of the other
        // operand of a top-level `acc + other`.
        let mut trusted: Option<(ElemType, Kind)> = None;
        if let (Some(acc), LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)) =
            (acc, body)
        {
            if op.operator == lx::Operator::Addition && op.operands.len() == 2 {
                let is_acc = |o: &LogicalExpr| matches!(o, LogicalExpr::TableAlias(lx::TableAlias(n)) if parse_var(n) == Some(acc));
                if let Some(other) = op.operands.iter().find(|o| !is_acc(o)) {
                    let t = match other {
                        LogicalExpr::List(xs) if !xs.is_empty() => {
                            let refs: Vec<&LogicalExpr> = xs.iter().collect();
                            self.meet_value_elem_types(&refs, 8)
                        }
                        _ if matches!(self.kind(other), Kind::List(_)) => {
                            self.list_elem_type(other, 8)
                        }
                        _ => self.value_elem_type(other, 8),
                    };
                    if let Some(t) = t {
                        let k = self.kind(other);
                        let k = match k {
                            Kind::List(inner) => *inner,
                            k => k,
                        };
                        trusted = Some((t, k));
                    }
                }
            }
        }
        let mut candidates: Vec<(ElemType, Kind, bool, bool)> = Vec::new();
        if let Some((t, k)) = trusted {
            candidates.push((t, k, true, false));
        }
        // (type, kind, trusted, inner form)
        candidates.push((list_elem.clone(), list_elem_kind.clone(), false, false));
        if let ElemType::Array(inner) = list_elem {
            let k = match list_elem_kind {
                Kind::List(inner_kind) => (**inner_kind).clone(),
                k => k.clone(),
            };
            candidates.push(((**inner).clone(), k, false, true));
        }
        let elem_is_array = matches!(list_elem, ElemType::Array(_));
        for (t, k, trusted, inner_form) in candidates {
            if !trusted
                && !acc
                    .is_some_and(|a| self.reduce_body_shape(body, a, x, inner_form, elem_is_array))
            {
                continue;
            }
            let body_kind = match acc {
                Some(a) => {
                    self.local_kinds
                        .borrow_mut()
                        .insert(a, Kind::List(Box::new(k.clone())));
                    self.kind(body)
                }
                None => self.kind(body),
            };
            if body_kind == Kind::List(Box::new(k.clone()))
                || (trusted && matches!(body_kind, Kind::List(_)))
            {
                return Some((t, k));
            }
        }
        None
    }

    /// Whether `body` is structurally the fold `inner_form` assumes
    /// (#1381 review): `acc` itself, `acc + [x]` (its elements are the
    /// folded list's elements), or — for a list of lists — `acc + x`
    /// (its elements are the inner list's), through CASE branches.
    /// Anything else transforms the element, and the list's type says
    /// nothing about the accumulator's.
    fn reduce_body_shape(
        &self,
        body: &LogicalExpr,
        acc: VarId,
        x: Option<VarId>,
        inner_form: bool,
        elem_is_array: bool,
    ) -> bool {
        let is_var = |e: &LogicalExpr, v: VarId| matches!(e, LogicalExpr::TableAlias(lx::TableAlias(n)) if parse_var(n) == Some(v));
        match body {
            _ if is_var(body, acc) => true,
            LogicalExpr::Case(c) => {
                c.when_then
                    .iter()
                    .all(|(_, t)| self.reduce_body_shape(t, acc, x, inner_form, elem_is_array))
                    && c.else_expr.as_ref().is_none_or(|e| {
                        self.reduce_body_shape(e, acc, x, inner_form, elem_is_array)
                    })
            }
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)
                if op.operator == lx::Operator::Addition && op.operands.len() == 2 =>
            {
                let (a, b) = (&op.operands[0], &op.operands[1]);
                let other = if is_var(a, acc) {
                    b
                } else if is_var(b, acc) {
                    a
                } else {
                    return false;
                };
                match other {
                    // `acc + [x, …]`: only the element variable itself.
                    LogicalExpr::List(xs) => {
                        !inner_form
                            && x.is_some_and(|x| !xs.is_empty() && xs.iter().all(|e| is_var(e, x)))
                    }
                    // `acc + x`: the element itself — for the element
                    // form only when it is no list, for the inner form
                    // (a list of lists) only then.
                    _ => x.is_some_and(|x| is_var(other, x)) && inner_form == elem_is_array,
                }
            }
            _ => false,
        }
    }

    /// The type of one element of list `e`, where its source proves it
    /// (#1381): an element list's tuple type (any slot of unknown type:
    /// `None`), a list literal's meeting type, an `Array(T)` column's
    /// `T`. `None`: not provable here.
    pub(super) fn list_elem_type(&self, e: &LogicalExpr, depth: usize) -> Option<ElemType> {
        if depth == 0 {
            return None;
        }
        if let Kind::List(inner) = self.kind(e) {
            if let Kind::Element(elem) = *inner {
                return self.tuple_elem_type(&elem);
            }
        }
        match self.value_elem_type(e, depth) {
            Some(ElemType::Array(inner)) => Some(*inner),
            _ => None,
        }
    }

    /// The type of `e`'s value, where its source proves it (#1381):
    /// literals, a list of a meeting type, a property's column type, a
    /// WITH item's source, an element's tuple. `None`: not provable here
    /// (a NULL literal is `None` here too; a meeting of values reads it
    /// as a nullable one, `meet_value_elem_types`).
    pub(super) fn value_elem_type(&self, e: &LogicalExpr, depth: usize) -> Option<ElemType> {
        if depth == 0 {
            return None;
        }
        match e {
            LogicalExpr::Literal(l) => {
                let t = match l {
                    lx::Literal::Integer(_) => "Int64",
                    lx::Literal::Float(_) => "Float64",
                    lx::Literal::String(_) => "String",
                    lx::Literal::Boolean(_) => "Bool",
                    lx::Literal::Null => return None,
                };
                Some(ElemType::Scalar(KeyPartType::parse(t)))
            }
            LogicalExpr::List(xs) => {
                let refs: Vec<&LogicalExpr> = xs.iter().collect();
                self.meet_value_elem_types(&refs, depth - 1)
                    .map(|t| ElemType::Array(Box::new(t)))
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let v = parse_var(n)?;
                if let Kind::Element(elem) = self.kind(e) {
                    return self.tuple_elem_type(&elem);
                }
                if let Some(src) = self.projected.get(&v) {
                    if !matches!(src, LogicalExpr::TableAlias(lx::TableAlias(m)) if m == n) {
                        return self.value_elem_type(src, depth - 1);
                    }
                }
                if let Some(list) = self.unwound_lists.get(&v) {
                    return self.list_elem_type(list, depth - 1);
                }
                match self.var_kind(v) {
                    Some(Kind::List(inner)) => match *inner {
                        Kind::Element(elem) => self.tuple_elem_type(&elem),
                        _ => None,
                    },
                    _ => None,
                }
            }
            LogicalExpr::PropertyAccessExp(pa) => {
                let (PropertyValue::Column(p), Some(v)) =
                    (&pa.column, parse_var(&pa.table_alias.0))
                else {
                    return None;
                };
                // A property of a list's element (a comprehension's or a
                // `reduce()`'s local): its tuple slot's type.
                if let Some(Kind::Element(elem)) = self.var_kind(v) {
                    let layout = self.layout(&elem).ok()?;
                    return prop_slot_elem_type(&layout, p);
                }
                let columns = self.property_columns(v, p);
                let first = columns.first().copied().flatten()?;
                if columns
                    .iter()
                    .any(|t| t.is_none_or(|t| !t.raw.eq_ignore_ascii_case(&first.raw)))
                {
                    return None;
                }
                let mut kp = first.clone();
                kp.nullable = columns.iter().any(|t| t.is_some_and(|t| t.nullable));
                elem_type_of_keypart(&kp)
            }
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                match (op.operator, op.operands.as_slice()) {
                    (lx::Operator::Distinct, [x]) => self.value_elem_type(x, depth - 1),
                    (lx::Operator::Addition, [a, b]) => {
                        let (ta, tb) = (
                            self.value_elem_type(a, depth - 1)?,
                            self.value_elem_type(b, depth - 1)?,
                        );
                        let meet = |x: ElemType, y: ElemType| self.meet_elem_type(x, y);
                        match (ta, tb) {
                            (ElemType::Array(x), ElemType::Array(y)) => {
                                meet(*x, *y).map(|m| ElemType::Array(Box::new(m)))
                            }
                            (ElemType::Array(x), y) => {
                                meet(*x, y).map(|m| ElemType::Array(Box::new(m)))
                            }
                            (x, ElemType::Array(y)) => {
                                meet(x, *y).map(|m| ElemType::Array(Box::new(m)))
                            }
                            (x, y) => meet(x, y),
                        }
                    }
                    _ => None,
                }
            }
            LogicalExpr::ScalarFnCall(f) => {
                if let Some((how, x, body, list)) = comprehension(f) {
                    return match how {
                        Comprehension::Filter => self
                            .list_elem_type(list, depth - 1)
                            .map(|t| ElemType::Array(Box::new(t))),
                        Comprehension::Map => {
                            let saved = self
                                .local_kinds
                                .borrow_mut()
                                .insert(x, self.kind(list).element());
                            let t = self.value_elem_type(body, depth - 1);
                            match saved {
                                Some(k) => {
                                    self.local_kinds.borrow_mut().insert(x, k);
                                }
                                None => {
                                    self.local_kinds.borrow_mut().remove(&x);
                                }
                            }
                            t.map(|t| ElemType::Array(Box::new(t)))
                        }
                    };
                }
                match f.name.to_ascii_lowercase().as_str() {
                    "range" => Some(ElemType::Array(Box::new(ElemType::Scalar(
                        KeyPartType::parse("Int64"),
                    )))),
                    "split" | "keys" => Some(ElemType::Array(Box::new(ElemType::Scalar(
                        KeyPartType::parse("String"),
                    )))),
                    "tail" | "reverse" => f
                        .args
                        .first()
                        .and_then(|a| self.value_elem_type(a, depth - 1)),
                    "head" | "last" => f
                        .args
                        .first()
                        .and_then(|a| self.list_elem_type(a, depth - 1)),
                    _ => None,
                }
            }
            LogicalExpr::AggregateFnCall(f) => match f.name.to_ascii_lowercase().as_str() {
                "collect" => f
                    .args
                    .first()
                    .and_then(|a| self.value_elem_type(a, depth - 1))
                    .map(|t| ElemType::Array(Box::new(t))),
                "count" => Some(ElemType::Scalar(KeyPartType::parse("Int64"))),
                _ => None,
            },
            LogicalExpr::Case(c) => {
                let mut refs: Vec<&LogicalExpr> = c.when_then.iter().map(|(_, t)| t).collect();
                match &c.else_expr {
                    Some(el) => refs.push(el),
                    None => refs.push(&LOGICAL_NULL),
                }
                self.meet_value_elem_types(&refs, depth - 1)
            }
            LogicalExpr::ArraySubscript { array, .. } => self.list_elem_type(array, depth - 1),
            LogicalExpr::ArraySlicing { array, .. } => self.value_elem_type(array, depth - 1),
            _ => None,
        }
    }

    /// The meeting type of the values `xs`: the one type each is read as
    /// where they agree, NULL making it nullable (#1381). `None` where
    /// an element's type is not provable, or they do not meet.
    fn meet_value_elem_types(&self, xs: &[&LogicalExpr], depth: usize) -> Option<ElemType> {
        let mut acc: Option<ElemType> = None;
        let mut saw_null = false;
        let mut saw_any = false;
        for x in xs {
            if matches!(x, LogicalExpr::Literal(lx::Literal::Null)) {
                saw_null = true;
                continue;
            }
            let t = self.value_elem_type(x, depth)?;
            saw_any = true;
            acc = Some(match acc {
                None => t,
                Some(a) => self.meet_elem_type(a, t)?,
            });
        }
        if !saw_any {
            return None;
        }
        let t = acc?;
        match saw_null {
            false => Some(t),
            true => match t {
                ElemType::Scalar(mut k) => {
                    k.nullable = true;
                    Some(ElemType::Scalar(k))
                }
                // ClickHouse has no `Nullable(Array)`/`Nullable(Tuple)`.
                _ => None,
            },
        }
    }

    /// The one type where `a` and `b` meet (#1381): the same type (either
    /// nullable), a number meeting in a wider float, and the dialect's
    /// common type where it has none natively.
    fn meet_elem_type(&self, a: ElemType, b: ElemType) -> Option<ElemType> {
        match (a, b) {
            (ElemType::Scalar(x), ElemType::Scalar(y)) => {
                if x.schema == y.schema && x.raw.eq_ignore_ascii_case(&y.raw) {
                    let mut k = x;
                    k.nullable = k.nullable || y.nullable;
                    return Some(ElemType::Scalar(k));
                }
                if is_int_raw(&x.raw) && is_int_raw(&y.raw) {
                    let mut k = self
                        .options
                        .dialect
                        .common_type_where_none(&[x.clone(), y.clone()])?;
                    k.nullable = x.nullable || y.nullable;
                    return Some(ElemType::Scalar(k));
                }
                if (is_int_raw(&x.raw) || is_float_raw(&x.raw))
                    && (is_int_raw(&y.raw) || is_float_raw(&y.raw))
                {
                    let mut k = KeyPartType::parse("Float64");
                    k.nullable = x.nullable || y.nullable;
                    return Some(ElemType::Scalar(k));
                }
                None
            }
            (ElemType::Array(x), ElemType::Array(y)) => self
                .meet_elem_type(*x, *y)
                .map(|m| ElemType::Array(Box::new(m))),
            (ElemType::Tuple(x), ElemType::Tuple(y)) if x.len() == y.len() => x
                .into_iter()
                .zip(y)
                .map(|(a, b)| self.meet_elem_type(a, b))
                .collect::<Option<Vec<_>>>()
                .map(ElemType::Tuple),
            _ => None,
        }
    }

    /// A list element's tuple type (`elements.rs` slots): its id slots,
    /// then its declared properties in name order, each of its schema
    /// column's type. `None` where any slot's type is not known.
    fn tuple_elem_type(&self, elem: &Elem) -> Option<ElemType> {
        let layout = self.layout(elem).ok()?;
        let mut slots = Vec::new();
        match (layout.node, layout.rel) {
            (Some(n), _) => {
                for c in n.id_physical_columns() {
                    slots.push(elem_type_of_keypart(n.column_types.get(&c)?)?);
                }
                for p in &layout.props {
                    slots.push(prop_slot_elem_type(&layout, p)?);
                }
            }
            (_, Some(r)) => {
                let ends = [
                    (r.from_id.columns(), &r.from_node_id_part_types),
                    (r.to_id.columns(), &r.to_node_id_part_types),
                ];
                for (cols, parts) in &ends {
                    for (i, c) in cols.iter().enumerate() {
                        let k = r.column_types.get(*c).cloned().or_else(|| {
                            (parts.len() == cols.len())
                                .then(|| parts.get(i).cloned())
                                .flatten()
                        })?;
                        slots.push(elem_type_of_keypart(&k)?);
                    }
                }
                if let Some(id) = &r.edge_id {
                    for c in id.columns() {
                        slots.push(elem_type_of_keypart(r.column_types.get(c)?)?);
                    }
                }
                for p in &layout.props {
                    slots.push(prop_slot_elem_type(&layout, p)?);
                }
            }
            _ => return None,
        }
        Some(ElemType::Tuple(slots))
    }
}

/// A NULL literal, for a `CASE` with no `ELSE` in a meeting of types.
static LOGICAL_NULL: LogicalExpr = LogicalExpr::Literal(lx::Literal::Null);

/// An integer type's spelling (`#1381` meets).
fn is_int_raw(raw: &str) -> bool {
    let r = raw.to_ascii_lowercase();
    [
        "int8", "int16", "int32", "int64", "int128", "int256", "uint8", "uint16", "uint32",
        "uint64", "uint128", "uint256",
    ]
    .contains(&r.as_str())
}

/// A float type's spelling (`#1381` meets).
fn is_float_raw(raw: &str) -> bool {
    matches!(
        raw.to_ascii_lowercase().as_str(),
        "float32" | "float64" | "double" | "real"
    )
}

/// A column type as an element type: an `Array(T)` column's elements
/// are of `T`'s type, a plain column's of its own; a map, tuple,
/// Dynamic or Variant column is of none spelled here.
fn elem_type_of_keypart(k: &KeyPartType) -> Option<ElemType> {
    if k.raw.is_empty() {
        return None;
    }
    if let Some(inner) = k.array_element() {
        return elem_type_of_keypart(&inner).map(|t| ElemType::Array(Box::new(t)));
    }
    if k.is_complex() {
        return None;
    }
    Some(ElemType::Scalar(k.clone()))
}

/// The type of property `p`'s slot in `layout`'s tuple: a declared
/// boolean's is a boolean (its slot is cast to one, `elements.rs`), else
/// its column's type. `None` where that is not known.
fn prop_slot_elem_type(layout: &super::elements::Layout, p: &str) -> Option<ElemType> {
    let (mappings, types, columns) = match (layout.node, layout.rel) {
        (Some(n), _) => (&n.property_mappings, &n.property_types, &n.column_types),
        (_, Some(r)) => (&r.property_mappings, &r.property_types, &r.column_types),
        _ => return None,
    };
    if types.get(p) == Some(&SchemaType::Boolean) {
        let mut k = KeyPartType::parse("Bool");
        k.nullable = true;
        return Some(ElemType::Scalar(k));
    }
    match mappings.get(p)? {
        PropertyValue::Column(c) => elem_type_of_keypart(columns.get(c)?),
        _ => None,
    }
}

impl Lowerer<'_> {
    /// A list comprehension: `[x IN list WHERE p]` (`Filter`) or `[x IN list
    /// | e]` (`Map`). NULL when the list is.
    /// `held`: its list as an operation that knows its NULL takes it
    /// (`Lowerer::held_list`, `null_list.rs`).
    pub(super) fn comprehension(
        &self,
        how: Comprehension,
        x: VarId,
        body: &LogicalExpr,
        list: &LogicalExpr,
        items: &Items,
        held: bool,
    ) -> Result<RenderExpr, LowerError> {
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list comprehension in this SQL dialect");
        };
        // Also gives the parameter its kind (an element of the list's).
        self.seed_binder_class(x, list);
        let kind = self.kind(list);
        let element = kind.element();
        self.local_kinds.borrow_mut().insert(x, element.clone());
        // A map's keys are typed where the list says what a key's value is
        // (`map_key_values`); a key it does not type reads as before.
        if let Kind::Map(keys) = &element {
            let values = self.map_key_values(list).filter(|values| {
                values.len() == keys.len() && values.iter().zip(keys).all(|((a, _), (b, _))| a == b)
            });
            if let Some(values) = values {
                let typed = values
                    .into_iter()
                    .filter_map(|(k, v)| v.map(|v| (k, v)))
                    .collect::<Vec<_>>();
                if !typed.is_empty() {
                    let keys = self.typed_map_keys(RenderExpr::Raw(x.name()), typed);
                    self.local_map_keys.borrow_mut().insert(x, keys);
                }
            }
        }
        let list = match held {
            true => self.held_list(list, items)?,
            false => self.expr(list, items)?,
        };
        if kind == Kind::Null || matches!(list, RenderExpr::Literal(Literal::Null)) {
            return Ok(RenderExpr::Literal(Literal::Null));
        }
        self.local_lists
            .borrow_mut()
            .insert(x, render_expr_to_sql_plain(&list));
        let (spell, body) = match how {
            Comprehension::Filter => (spelling.filter, self.expr(body, items)?),
            Comprehension::Map => {
                // A map holding a node list as the element (#1378b): its
                // rendering at depth has no seam — loud, as a list of
                // such maps is.
                if self.contains_map_holding_elements(body, false) {
                    return unsupported("a map of nodes or relationships of a list");
                }
                // A map holding a direct element as the element
                // (#1378c): likewise no seam — loud.
                if self.contains_map_holding_elements(body, true) {
                    return unsupported("a map of nodes or relationships");
                }
                self.no_null_element_list(body, items)?;
                (spelling.map, self.element(body, items)?)
            }
        };
        Ok(RenderExpr::Raw(spell(
            &x.name(),
            &render_expr_to_sql_plain(&body),
            &render_expr_to_sql_plain(&list),
        )))
    }

    /// A map literal (non-empty) as a map whose values keep their types.
    fn map_literal(
        &self,
        entries: &[(String, LogicalExpr)],
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a map literal in this SQL dialect");
        };
        let mut keys: Vec<&String> = entries.iter().map(|(k, _)| k).collect();
        keys.sort();
        keys.dedup();
        if keys.len() != entries.len() {
            return unsupported("a map literal with a repeated key");
        }
        let mut values = entries
            .iter()
            .map(|(k, v)| {
                let value = self.element(v, items)?;
                Ok(MapEntry {
                    key: k.clone(),
                    value: render_expr_to_sql_plain(&value),
                    holds_empty_list: holds_empty_list(v),
                })
            })
            .collect::<Result<Vec<_>, LowerError>>()?;
        // In key order: maps are equal by their entries (DISTINCT, grouping,
        // UNION), and ClickHouse compares them in order.
        values.sort_by(|a, b| a.key.cmp(&b.key));
        match (spelling.map_of)(&values) {
            Some(map) => Ok(RenderExpr::Raw(map)),
            None => unsupported("a map holding an empty list in this SQL dialect"),
        }
    }

    /// A map literal as the emitter reads it (a function's argument:
    /// `duration({days: 5})`), in key order.
    fn map_as_is(
        &self,
        entries: &[(String, LogicalExpr)],
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let mut entries = entries
            .iter()
            .map(|(k, v)| Ok((k.clone(), self.expr(v, items)?)))
            .collect::<Result<Vec<_>, LowerError>>()?;
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(RenderExpr::MapLiteral(entries))
    }

    /// The interval-sum SQL of a syntactic `duration({...})` (#1068 round
    /// 2): its production spelling everywhere inside a query, byte-identical
    /// to the emitter arm's interval form.
    fn duration_interval_sql(
        &self,
        entries: &[(String, LogicalExpr)],
        items: &Items,
    ) -> Result<String, LowerError> {
        let dialect = self.options.dialect;
        if entries.is_empty() {
            return Ok(interval_expr_for_unit("days", "0", dialect).unwrap_or_default());
        }
        let mut parts: Vec<String> = Vec::new();
        for (key, value) in entries {
            if duration_unit(key).is_none() {
                return unsupported(format!("duration() with unknown unit '{key}'"));
            }
            if self.holds_maps(value) || self.holds_elements(value) {
                return unsupported("duration() with a map or element component");
            }
            let value_sql = render_expr_to_sql_plain(&self.expr(value, items)?);
            match interval_expr_for_unit(&key.to_ascii_lowercase(), &value_sql, dialect) {
                Some(sql) => parts.push(sql),
                None => return unsupported(format!("duration() with unknown unit '{key}'")),
            }
        }
        match parts.len() {
            1 => Ok(parts.remove(0)),
            _ => Ok(format!("({})", parts.join(" + "))),
        }
    }

    /// An output-boundary `duration({...})` (#1068 round 2): the ISO-8601
    /// string, spelled only by `return_expr` / the `toString()` arm.
    /// All-literal components fold at lowering (normalized, point 5);
    /// expression components spell the dialect's `duration_iso8601`
    /// builder. A non-literal sub-second component is loud (named cut).
    fn duration_bare(
        &self,
        entries: &[(String, LogicalExpr)],
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let mut parts: Vec<(DurationUnit, Option<i128>, String)> = Vec::new();
        for (key, value) in entries {
            let Some(unit) = duration_unit(key) else {
                return unsupported(format!("duration() with unknown unit '{key}'"));
            };
            if self.holds_maps(value) || self.holds_elements(value) {
                return unsupported("duration() with a map or element component");
            }
            let lit = match value {
                LogicalExpr::Literal(lx::Literal::Integer(i)) => Some(i128::from(*i)),
                _ => None,
            };
            if unit.is_sub_second() && lit.is_none() {
                return unsupported("duration() with a non-literal sub-second component");
            }
            let sql = render_expr_to_sql_plain(&self.expr(value, items)?);
            parts.push((unit, lit, sql));
        }
        if parts.iter().all(|(_, lit, _)| lit.is_some()) {
            let literals: Vec<(DurationUnit, i128)> = parts
                .iter()
                .map(|(unit, lit, _)| (*unit, lit.unwrap()))
                .collect();
            let iso = duration_iso8601_literal(&literals);
            return Ok(RenderExpr::Literal(Literal::String(iso)));
        }
        let assembled = duration_iso_parts(&parts);
        Ok(RenderExpr::Raw(current_function_mapper().duration_iso8601(
            assembled.years.as_deref(),
            assembled.months.as_deref(),
            assembled.days.as_deref(),
            assembled.hours.as_deref(),
            assembled.minutes.as_deref(),
            assembled.seconds.as_deref(),
        )))
    }

    /// The normalized group totals of a syntactic `duration({...})`
    /// (#1068 round 2): months (`years*12 + months`), days
    /// (`weeks*7 + days`) and nanoseconds (hours..nanoseconds), each as
    /// `(all-literal value, SQL)`. Component reads and duration equality
    /// compare these totals, never the as-written components.
    fn duration_totals(
        &self,
        entries: &[(String, LogicalExpr)],
        items: &Items,
    ) -> Result<DurationTotals, LowerError> {
        let mut groups: [(Vec<String>, i128, bool); 3] = [
            (Vec::new(), 0, true),
            (Vec::new(), 0, true),
            (Vec::new(), 0, true),
        ];
        for (key, value) in entries {
            let Some(unit) = duration_unit(key) else {
                return unsupported(format!("duration() with unknown unit '{key}'"));
            };
            if self.holds_maps(value) || self.holds_elements(value) {
                return unsupported("duration() with a map or element component");
            }
            let (group, factor): (usize, i128) = match unit {
                DurationUnit::Years => (0, 12),
                DurationUnit::Months => (0, 1),
                DurationUnit::Weeks => (1, 7),
                DurationUnit::Days => (1, 1),
                DurationUnit::Hours => (2, 3_600_000_000_000),
                DurationUnit::Minutes => (2, 60_000_000_000),
                DurationUnit::Seconds => (2, 1_000_000_000),
                DurationUnit::Milliseconds => (2, 1_000_000),
                DurationUnit::Microseconds => (2, 1_000),
                DurationUnit::Nanoseconds => (2, 1),
            };
            let sql = render_expr_to_sql_plain(&self.expr(value, items)?);
            let (terms, total, all_literal) = &mut groups[group];
            match value {
                LogicalExpr::Literal(lx::Literal::Integer(i)) => {
                    *total += factor * i128::from(*i);
                }
                _ => *all_literal = false,
            }
            terms.push(if factor == 1 {
                sql
            } else {
                format!("({sql} * {factor})")
            });
        }
        let finish = |(terms, total, all_literal): (Vec<String>, i128, bool)| {
            let sql = match terms.len() {
                0 => "0".to_string(),
                1 => terms.into_iter().next().unwrap(),
                _ => format!("({})", terms.join(" + ")),
            };
            (all_literal.then_some(total), sql)
        };
        let [months, days, nanos] = groups.map(finish);
        Ok(DurationTotals {
            months,
            days,
            nanos,
        })
    }

    /// One component read off `duration_totals` (#1068 round 2): the
    /// total itself (`unit` = `None`), or the total truncated toward
    /// zero by `unit` (the dialect's integer division). All-literal
    /// totals fold to a literal.
    fn duration_component(&self, total: (Option<i128>, String), unit: Option<i128>) -> RenderExpr {
        let (lit, sql) = total;
        let Some(unit) = unit else {
            return match lit.and_then(|v| i64::try_from(v).ok()) {
                Some(v) => RenderExpr::Literal(Literal::Integer(v)),
                None => RenderExpr::Raw(sql),
            };
        };
        if let Some(v) = lit {
            if let Ok(v) = i64::try_from(v / unit) {
                return RenderExpr::Literal(Literal::Integer(v));
            }
        }
        RenderExpr::Raw(format!(
            "{}({sql}, {unit})",
            current_function_mapper().integer_division()
        ))
    }

    /// Whether `e` is a duration value (#1068 round 2): a syntactic
    /// `duration({...})`, a variable traced through the WITH items it was
    /// projected from (`projected`) or the list it was unwound from, a
    /// CASE / `coalesce` of durations, a duration list's element, or
    /// `duration +- duration`. Products, quotients and unary negation are
    /// not classified here: they keep round 1's interval spelling.
    fn is_duration_expr(&self, e: &LogicalExpr, depth: usize) -> bool {
        if depth > 8 {
            return false;
        }
        let null = |x: &LogicalExpr| matches!(x, LogicalExpr::Literal(lx::Literal::Null));
        match e {
            LogicalExpr::ScalarFnCall(f) if duration_map_entries(e).is_some() => true,
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("coalesce") => {
                f.args.iter().any(|a| self.is_duration_expr(a, depth + 1))
                    && f.args
                        .iter()
                        .all(|a| null(a) || self.is_duration_expr(a, depth + 1))
            }
            LogicalExpr::Case(c) => {
                let branches: Vec<&LogicalExpr> = c
                    .when_then
                    .iter()
                    .map(|(_, t)| t)
                    .chain(c.else_expr.iter().map(|b| b.as_ref()))
                    .collect();
                branches.iter().any(|t| self.is_duration_expr(t, depth + 1))
                    && branches
                        .iter()
                        .all(|t| null(t) || self.is_duration_expr(t, depth + 1))
            }
            LogicalExpr::TableAlias(lx::TableAlias(name)) => {
                let Some(v) = parse_var(name) else {
                    return false;
                };
                if self.union_outputs.contains(&v) {
                    return false;
                }
                match self.projected.get(&v) {
                    Some(source) => self.is_duration_expr(source, depth + 1),
                    None => match self.unwound_lists.get(&v) {
                        Some(list) => self.is_duration_list_expr(list, depth + 1),
                        None => false,
                    },
                }
            }
            LogicalExpr::ArraySubscript { array, index }
                if !matches!(index.as_ref(), LogicalExpr::Literal(lx::Literal::String(_))) =>
            {
                self.is_duration_list_expr(array, depth + 1)
            }
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                matches!(
                    op.operator,
                    lx::Operator::Addition | lx::Operator::Subtraction
                ) && op.operands.len() == 2
                    && op
                        .operands
                        .iter()
                        .all(|o| self.is_duration_expr(o, depth + 1))
            }
            _ => false,
        }
    }

    /// Whether `e` is a list of durations (#1068 round 2): a list literal
    /// of them, a `collect()` of one, a traced variable's list, or a
    /// CASE / `coalesce` of such lists.
    fn is_duration_list_expr(&self, e: &LogicalExpr, depth: usize) -> bool {
        if depth > 8 {
            return false;
        }
        let null = |x: &LogicalExpr| matches!(x, LogicalExpr::Literal(lx::Literal::Null));
        match e {
            LogicalExpr::List(xs) => {
                !xs.is_empty()
                    && xs
                        .iter()
                        .all(|x| null(x) || self.is_duration_expr(x, depth + 1))
            }
            LogicalExpr::AggregateFnCall(f) if f.name.eq_ignore_ascii_case("collect") => {
                match f.args.as_slice() {
                    [arg] => self.is_duration_expr(arg, depth + 1),
                    _ => false,
                }
            }
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("coalesce") => {
                f.args
                    .iter()
                    .any(|a| self.is_duration_list_expr(a, depth + 1))
                    && f.args
                        .iter()
                        .all(|a| null(a) || self.is_duration_list_expr(a, depth + 1))
            }
            LogicalExpr::Case(c) => {
                let branches: Vec<&LogicalExpr> = c
                    .when_then
                    .iter()
                    .map(|(_, t)| t)
                    .chain(c.else_expr.iter().map(|b| b.as_ref()))
                    .collect();
                branches
                    .iter()
                    .any(|t| self.is_duration_list_expr(t, depth + 1))
                    && branches
                        .iter()
                        .all(|t| null(t) || self.is_duration_list_expr(t, depth + 1))
            }
            LogicalExpr::TableAlias(lx::TableAlias(name)) => {
                let Some(v) = parse_var(name) else {
                    return false;
                };
                if self.union_outputs.contains(&v) {
                    return false;
                }
                match self.projected.get(&v) {
                    Some(source) => self.is_duration_list_expr(source, depth + 1),
                    None => match self.unwound_lists.get(&v) {
                        Some(list) => self.is_duration_list_expr(list, depth + 1),
                        None => false,
                    },
                }
            }
            _ => false,
        }
    }

    /// Whether `e` holds a duration a final RETURN would spell as an
    /// interval number: a duration, a list of them, or a map holding one
    /// (#1068 round 2).
    fn holds_duration(&self, e: &LogicalExpr) -> bool {
        self.is_duration_expr(e, 0)
            || self.is_duration_list_expr(e, 0)
            || match e {
                LogicalExpr::MapLiteral(entries) => {
                    entries.iter().any(|(_, v)| self.holds_duration(v))
                }
                LogicalExpr::List(xs) => xs.iter().any(|x| self.holds_duration(x)),
                _ => false,
            }
    }

    /// `e` at an ISO output boundary (#1068 round 2): ISO text where the
    /// duration is written in place (`duration({...})`, also inside CASE /
    /// `coalesce` / a list / a map of them), `None` where it is carried
    /// and its components are no longer spelled here — the caller refuses
    /// loudly rather than returning the interval as a number.
    fn duration_iso_expr(
        &self,
        e: &LogicalExpr,
        items: &Items,
    ) -> Result<Option<RenderExpr>, LowerError> {
        match e {
            LogicalExpr::Literal(lx::Literal::Null) => Ok(Some(RenderExpr::Literal(Literal::Null))),
            _ if duration_map_entries(e).is_some() => Ok(Some(
                self.duration_bare(duration_map_entries(e).unwrap(), items)?,
            )),
            LogicalExpr::Case(c) => {
                let mut when_then = Vec::new();
                for (condition, (_, t)) in self
                    .case_conditions(c, items)?
                    .into_iter()
                    .zip(&c.when_then)
                {
                    let Some(t) = self.duration_iso_expr(t, items)? else {
                        return Ok(None);
                    };
                    if let Some(w) = condition {
                        when_then.push((w, t));
                    }
                }
                let else_expr = match &c.else_expr {
                    Some(t) => match self.duration_iso_expr(t, items)? {
                        Some(t) => Some(Box::new(t)),
                        None => return Ok(None),
                    },
                    None => None,
                };
                if when_then.is_empty() {
                    return Ok(Some(
                        else_expr.map_or(RenderExpr::Literal(Literal::Null), |t| *t),
                    ));
                }
                Ok(Some(RenderExpr::Case(RenderCase {
                    expr: None,
                    when_then,
                    else_expr,
                })))
            }
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("coalesce") => {
                let mut args = Vec::new();
                for a in &f.args {
                    let Some(a) = self.duration_iso_expr(a, items)? else {
                        return Ok(None);
                    };
                    args.push(a);
                }
                Ok(Some(RenderExpr::ScalarFnCall(ScalarFnCall {
                    name: f.name.clone(),
                    args,
                })))
            }
            LogicalExpr::List(xs) => {
                let mut out = Vec::new();
                for x in xs {
                    if self.is_duration_expr(x, 0)
                        || matches!(x, LogicalExpr::Literal(lx::Literal::Null))
                    {
                        let Some(x) = self.duration_iso_expr(x, items)? else {
                            return Ok(None);
                        };
                        out.push(x);
                    } else {
                        out.push(self.expr(x, items)?);
                    }
                }
                Ok(Some(RenderExpr::List(out)))
            }
            LogicalExpr::MapLiteral(entries) => {
                let mut out = Vec::new();
                for (k, v) in entries {
                    if self.holds_duration(v) {
                        let Some(v) = self.duration_iso_expr(v, items)? else {
                            return Ok(None);
                        };
                        out.push((k.clone(), v));
                    } else {
                        out.push((k.clone(), self.expr(v, items)?));
                    }
                }
                Ok(Some(RenderExpr::MapLiteral(out)))
            }
            _ => Ok(None),
        }
    }

    /// A final RETURN item (#1068 round 2): ISO text at the boundary for
    /// a duration written in place, a loud refusal for a carried one,
    /// the interval value everywhere else is the caller's `expr`.
    pub(super) fn return_expr(
        &self,
        e: &LogicalExpr,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        if !self.holds_duration(e) {
            return self.expr(e, items);
        }
        match self.duration_iso_expr(e, items)? {
            Some(iso) => Ok(iso),
            None => unsupported(
                "a duration returned other than as duration({...}), CASE, coalesce or a \
                 list or map of them (#1068)",
            ),
        }
    }

    fn all(&self, xs: &[LogicalExpr], items: &Items) -> Result<Vec<RenderExpr>, LowerError> {
        xs.iter().map(|x| self.expr(x, items)).collect()
    }

    /// A filter's condition, whose NULL drops a row as false does: as
    /// [`Self::expr`], but an `x IN l` reached through ANDs only is the
    /// dialect's two-valued `IN`, the same rows here, which a walk's start
    /// and ClickHouse's key analysis read (#1423 review).
    pub(super) fn condition(
        &self,
        p: &LogicalExpr,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        match p {
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                self.operator(op, items, true)
            }
            _ => self.expr(p, items),
        }
    }

    /// Whether `e` reads an element of a bool-and-number list spelled
    /// `Dynamic` (#1573 review): an unwound element of such a list, a
    /// subscript of one whose element type the index does not prove
    /// (a proved read casts back, [`Self::bool_number_subscript_target`])
    /// — containment, at any depth. A list parameter's element is never
    /// one (round 2: parameters keep main's spelling).
    pub(super) fn reads_dynamic_bool_number_element(&self, e: &LogicalExpr) -> bool {
        self.dynamic_bool_number_read(e).is_some()
    }

    /// Whether variable `v` is an unwound element of a bool-and-number
    /// list, following `WITH` carryings to the unwound variable
    /// (`WITH DISTINCT x`, `WITH x AS y`): the guard must see through
    /// the alias chain or the read becomes a join on a `Dynamic` key.
    fn unwound_dynamic_bool_number(&self, mut v: crate::bound_plan::types::VarId) -> bool {
        loop {
            if let Some(list) = self.unwound_lists.get(&v) {
                return self.is_dynamic_bool_number_list(list);
            }
            match self.projected.get(&v) {
                Some(LogicalExpr::TableAlias(lx::TableAlias(n))) => match parse_var(n) {
                    Some(next) => v = next,
                    None => return false,
                },
                _ => return false,
            }
        }
    }

    /// The `Dynamic` bool-and-number element read contained in `e`, if
    /// any (see [`Self::reads_dynamic_bool_number_element`]).
    fn dynamic_bool_number_read(&self, e: &LogicalExpr) -> Option<LogicalExpr> {
        let mut found: Option<LogicalExpr> = None;
        crate::bound_plan::expr::visit(e, &mut |x| {
            if found.is_some() {
                return;
            }
            let hit = match x {
                LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                    parse_var(n).is_some_and(|v| self.unwound_dynamic_bool_number(v))
                }
                LogicalExpr::ArraySubscript { array, index } => {
                    self.is_dynamic_bool_number_list(array)
                        && self.bool_number_subscript_target(array, index).is_none()
                }
                _ => false,
            };
            if hit {
                found = Some(x.clone());
            }
        });
        found
    }

    /// `filter`: of a condition ([`Self::condition`]).
    pub(super) fn operator(
        &self,
        op: &LOp,
        items: &Items,
        filter: bool,
    ) -> Result<RenderExpr, LowerError> {
        use lx::Operator as O;
        let list = |e: &LogicalExpr| matches!(self.kind(e), Kind::List(_));
        match (op.operator, op.operands.as_slice()) {
            // A NULL list is held as `[]` (`null_list.rs`): NULL where its
            // source is.
            (O::IsNull | O::IsNotNull, [x]) if list(x) => {
                if let Some(c) = self.list_null(x, items)?.condition() {
                    let null = op.operator == O::IsNull;
                    return Ok(match c {
                        RenderExpr::Literal(Literal::Boolean(b)) => {
                            RenderExpr::Literal(Literal::Boolean(b == null))
                        }
                        c if null => c,
                        c => RenderExpr::OperatorApplicationExp(OperatorApplication {
                            operator: O::Not,
                            operands: vec![c],
                        }),
                    });
                }
            }
            // `x IN [a, …]` of lists, one of which may be NULL: `x = a OR …`
            // through `=` of lists (NULL where either is), as Cypher's `IN`.
            (O::In | O::NotIn, [x, LogicalExpr::List(xs)])
                if !xs.is_empty() && (list(x) || xs.iter().any(list)) =>
            {
                let mut parts = Vec::new();
                for e in std::iter::once(x).chain(xs) {
                    if list(e) {
                        parts.push(self.list_null(e, items)?);
                    }
                }
                if matches!(
                    null_list::ListNull::any(parts),
                    null_list::ListNull::When(_)
                ) {
                    let op_of = |operator, operands| {
                        LogicalExpr::OperatorApplicationExp(LOp { operator, operands })
                    };
                    let any = xs
                        .iter()
                        .map(|item| op_of(O::Equal, vec![x.clone(), item.clone()]))
                        .reduce(|a, b| op_of(O::Or, vec![a, b]));
                    if let Some(any) = any {
                        let e = match op.operator {
                            O::NotIn => op_of(O::Not, vec![any]),
                            _ => any,
                        };
                        return self.expr(&e, items);
                    }
                }
            }
            // Lists compared: NULL where either is; else the held lists.
            (
                O::Equal
                | O::NotEqual
                | O::LessThan
                | O::GreaterThan
                | O::LessThanEqual
                | O::GreaterThanEqual,
                [a, b],
            ) if list(a) || list(b) => {
                let mut parts = Vec::new();
                for x in [a, b] {
                    if list(x) {
                        parts.push(self.list_null(x, items)?);
                    }
                }
                if let null_list::ListNull::When(c) = null_list::ListNull::any(parts) {
                    // A list `=`/`<>` the mapper spells three-valued
                    // (`list_comparison_expr`, #1478) wraps its own NULL
                    // lists: fall through to it rather than rebuild a
                    // plain comparison of the held lists here.
                    if matches!(op.operator, O::Equal | O::NotEqual)
                        && self.list_comparison(a, b).is_some()
                    {
                        return self.operator_body(op, items, filter);
                    }
                    // (What it refuses stays refused.)
                    let value = match self.operator_body(op, items, filter)? {
                        constant @ RenderExpr::Literal(_) => constant,
                        _ => RenderExpr::OperatorApplicationExp(OperatorApplication {
                            operator: op.operator,
                            operands: vec![self.held_list(a, items)?, self.held_list(b, items)?],
                        }),
                    };
                    // A boolean, as the comparison is (#1057).
                    return Ok(RenderExpr::Raw(current_function_mapper().cast_bool(
                        &render_expr_to_sql_plain(&RenderExpr::Case(RenderCase {
                            expr: None,
                            when_then: vec![(c, RenderExpr::Literal(Literal::Null))],
                            else_expr: Some(Box::new(value)),
                        })),
                    )));
                }
            }
            _ => {}
        }
        let e = self.operator_body(op, items, filter)?;
        // #1607/#1573 review: a filter equality/`IN` over a `Dynamic`
        // read (an unproved subscript map-key, or a bool-and-number
        // element) would become a join on that key (no rows on 25.8,
        // Code 44 on 26.7). Guarded false where NULL, it stays a filter
        // and answers right on both. Projections keep plain semantics.
        match (filter, op.operator) {
            (true, O::Equal | O::In) => {
                // The read and its partner, where the partner is proved
                // boolean or number: a `Dynamic` boolean is never equal
                // to a number (or the reverse), which the guard's
                // equality alone would read as `1` in ClickHouse.
                let exclusion = (op.operands.len() == 2)
                    .then(|| {
                        op.operands.iter().enumerate().find_map(|(i, o)| {
                            let read = self.dynamic_bool_number_read(o)?;
                            let other_bool = self.element_bool_or_number(&op.operands[1 - i])?;
                            let read_sql = render_expr_to_sql_plain(&self.expr(&read, items).ok()?);
                            Some((read_sql, other_bool))
                        })
                    })
                    .flatten();
                match exclusion {
                    Some((read_sql, other_bool)) => {
                        let Some(lists) = current_function_mapper().lists() else {
                            return Ok(e);
                        };
                        let is_bool = (lists.dynamic_is_bool)(&read_sql);
                        // Partner proved boolean: equality holds only
                        // for a boolean read; proved number: only for a
                        // non-boolean read.
                        let holds = match other_bool {
                            true => is_bool.clone(),
                            false => format!("NOT ({is_bool})"),
                        };
                        Ok(self.join_key_guard(RenderExpr::Raw(format!(
                            "({}) AND ({holds})",
                            render_expr_to_sql_plain(&e)
                        ))))
                    }
                    None if op.operands.iter().any(|o| {
                        self.reads_dynamic_bool_number_element(o)
                            || self.reads_unproved_subscript_key(o)
                            || self.reads_dynamic_spread_element(o)
                    }) =>
                    {
                        Ok(self.join_key_guard(e))
                    }
                    _ => Ok(e),
                }
            }
            _ => Ok(e),
        }
    }

    /// A written-out list as arrays of any-type values, at every depth.
    fn dynamic_list(&self, e: &LogicalExpr, items: &Items) -> Result<String, LowerError> {
        let LogicalExpr::List(xs) = e else {
            let sql = render_expr_to_sql_plain(&self.expr(e, items)?);
            return Ok(current_function_mapper().cast_dynamic(&sql));
        };
        let elements = xs
            .iter()
            .map(|x| self.dynamic_list(x, items))
            .collect::<Result<Vec<_>, LowerError>>()?;
        Ok(current_function_mapper().array_literal(&elements.join(", ")))
    }

    /// A written-out list in the dialect's plain array spelling, at every depth.
    fn plain_list(&self, e: &LogicalExpr, items: &Items) -> Result<RenderExpr, LowerError> {
        let LogicalExpr::List(xs) = e else {
            return self.expr(e, items);
        };
        let elements = xs
            .iter()
            .map(|x| Ok(render_expr_to_sql_plain(&self.plain_list(x, items)?)))
            .collect::<Result<Vec<_>, LowerError>>()?;
        Ok(RenderExpr::Raw(
            current_function_mapper().array_literal(&elements.join(", ")),
        ))
    }

    fn operator_body(
        &self,
        op: &LOp,
        items: &Items,
        filter: bool,
    ) -> Result<RenderExpr, LowerError> {
        use lx::Operator as O;
        // #1068 round 2: a syntactic `duration({...})` is an interval
        // everywhere inside the query (its production in `scalar_fn`), so
        // arithmetic needs no context choice here. What stays loud:
        // ordering comparisons over a syntactic duration, duration op
        // duration, and equality against a carried duration (only two
        // syntactic durations compare, by their normalized group totals).
        {
            let orders = matches!(
                op.operator,
                O::LessThan | O::LessThanEqual | O::GreaterThan | O::GreaterThanEqual
            );
            if orders
                && op
                    .operands
                    .iter()
                    .any(|o| duration_map_entries(o).is_some())
            {
                return unsupported("an ordering comparison over durations");
            }
            if matches!(op.operator, O::Equal | O::NotEqual) && op.operands.len() == 2 {
                let (a, b) = (&op.operands[0], &op.operands[1]);
                match (duration_map_entries(a), duration_map_entries(b)) {
                    (Some(ea), Some(eb)) => {
                        let (ta, tb) = (
                            self.duration_totals(ea, items)?,
                            self.duration_totals(eb, items)?,
                        );
                        if ta.months.0.is_some()
                            && ta.days.0.is_some()
                            && ta.nanos.0.is_some()
                            && tb.months.0.is_some()
                            && tb.days.0.is_some()
                            && tb.nanos.0.is_some()
                        {
                            let eq = ta.months.0 == tb.months.0
                                && ta.days.0 == tb.days.0
                                && ta.nanos.0 == tb.nanos.0;
                            return Ok(RenderExpr::Literal(Literal::Boolean(
                                eq == (op.operator == O::Equal),
                            )));
                        }
                        let eq = format!(
                            "(({} = {}) AND ({} = {}) AND ({} = {}))",
                            ta.months.1, tb.months.1, ta.days.1, tb.days.1, ta.nanos.1, tb.nanos.1,
                        );
                        return Ok(RenderExpr::Raw(match op.operator {
                            O::Equal => eq,
                            _ => format!("NOT {eq}"),
                        }));
                    }
                    (Some(_), None) | (None, Some(_)) => {
                        let other = if duration_map_entries(a).is_some() {
                            b
                        } else {
                            a
                        };
                        if self.is_duration_expr(other, 0) {
                            return unsupported(
                                "equality of a duration with a carried duration (#1068)",
                            );
                        }
                    }
                    (None, None) => {}
                }
            }
            // `+`/`-` (unary minus is `0 - duration{...}`) and `*`/`/` of one
            // syntactic duration keep the interval form (#1068 round 1);
            // two durations are loud in either group.
            if matches!(
                op.operator,
                O::Addition | O::Subtraction | O::Multiplication | O::Division
            ) && op.operands.len() == 2
            {
                let durations: Vec<bool> = op
                    .operands
                    .iter()
                    .map(|o| duration_map_entries(o).is_some())
                    .collect();
                if durations == [true, true] {
                    return unsupported(match op.operator {
                        O::Multiplication | O::Division => "multiplying or dividing two durations",
                        _ => "adding or subtracting two durations",
                    });
                }
            }
        }
        if let Some(e) = self.id_comparison(op)? {
            return Ok(e);
        }
        if let Some(e) = self.rel_id_comparison(op)? {
            return Ok(e);
        }
        // `id(a) = id(b)` / `<>` (S11l): ids are equal exactly when the
        // elements are (each endpoint's ids are unique per element).
        if let (O::Equal | O::NotEqual, [a, b]) = (op.operator, op.operands.as_slice()) {
            let id_of = |e: &LogicalExpr| match e {
                LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("id") => {
                    self.entity_arg(&f.args)
                }
                _ => None,
            };
            if let (Some(a), Some(b)) = (id_of(a), id_of(b)) {
                return self.identity_comparison(a, b, op.operator == O::Equal);
            }
        }
        // A composite node's `id()` is a text (I5a): compared with a number
        // (Bolt's, which `id_comparison` above decodes when it is a literal),
        // with another label's text, or with anything else, it would match
        // nothing or the wrong node. Only `id(a) = id(b)` compares it.
        if matches!(
            op.operator,
            O::Equal
                | O::NotEqual
                | O::LessThan
                | O::LessThanEqual
                | O::GreaterThan
                | O::GreaterThanEqual
                | O::In
                | O::NotIn
        ) {
            let listed = op.operands.iter().flat_map(|e| match e {
                LogicalExpr::List(xs) => xs.iter().collect::<Vec<_>>(),
                e => vec![e],
            });
            for e in listed {
                if self.composite_id_item(e) {
                    return unsupported(
                        "id() of a node with a composite id compared with a value other than \
                         another id()",
                    );
                }
            }
        }
        // `p IS [NOT] NULL` of a path of the relation: NULL where an
        // OPTIONAL MATCH left it so, exactly where a node of it is (LDBC
        // IC 13: `CASE path IS NULL WHEN true THEN -1 …`).
        if let (O::IsNull | O::IsNotNull, [LogicalExpr::TableAlias(lx::TableAlias(n))]) =
            (op.operator, op.operands.as_slice())
        {
            let path = parse_var(n)
                .filter(|v| matches!(self.binding(*v).kind, BindingKind::Path))
                .and_then(|v| self.paths.get(&v));
            if let Some(path) = path {
                let null = op.operator == O::IsNull;
                let mut tests = Vec::new();
                for v in &path.nodes {
                    tests.push(match self.identity(*v)? {
                        Some(id) => super::null_test(&self.presence(*v, &id), null),
                        // A node that matches nothing: always NULL.
                        None => RenderExpr::Literal(Literal::Boolean(null)),
                    });
                }
                return Ok(match null {
                    true => super::or_all(tests),
                    false => {
                        super::and_all(tests).unwrap_or(RenderExpr::Literal(Literal::Boolean(true)))
                    }
                });
            }
        }
        // `x IN …` of nodes or relationships, by identity.
        if let (O::In | O::NotIn, [x, list]) = (op.operator, op.operands.as_slice()) {
            let negated = op.operator == O::NotIn;
            if let Some((sq, m)) = self.members_subquery(list) {
                if negated {
                    return unsupported("internal: NOT IN of a pattern predicate's nodes");
                }
                return self.in_members(x, list, (sq, m), items);
            }
            let element = |e: &LogicalExpr| {
                self.entity(e).is_some() || matches!(self.kind(e), Kind::Element(_))
            };
            // IN of a mixed-label list (S15a, #1380): loud, as it was.
            if element(x) && self.is_mixed_element_list(list) {
                return unsupported("IN of a list of nodes or relationships of several labels");
            }
            match list {
                LogicalExpr::List(xs) if element(x) || xs.iter().any(element) => {
                    return self.in_listed(x, xs, negated, items);
                }
                _ if element(x)
                    && matches!(self.kind(list), Kind::List(k) if matches!(*k, Kind::Element(_))) =>
                {
                    return self.in_elements(x, list, negated, items);
                }
                _ => {}
            }
        }
        // A list's node or relationship (`elements.rs`) by its identity.
        let element_operands = op.operands.iter().any(|o| {
            matches!(o, LogicalExpr::TableAlias(_))
                && self.entity(o).is_none()
                && matches!(self.kind(o), Kind::Element(_))
        });
        if element_operands {
            return self.element_operator(op, items);
        }
        let entities: Vec<VarId> = op.operands.iter().filter_map(|o| self.entity(o)).collect();
        if !entities.is_empty() {
            return match (op.operator, op.operands.len(), entities.as_slice()) {
                (O::Equal | O::NotEqual, 2, [a, b]) => {
                    self.identity_comparison(*a, *b, op.operator == O::Equal)
                }
                // NULL exactly where its identity is (`null_test`).
                (O::IsNull | O::IsNotNull, 1, [a]) => {
                    let cols = match self.identity(*a)? {
                        Some(cols) => self.presence(*a, &cols),
                        None => vec![RenderExpr::Literal(Literal::Null)],
                    };
                    Ok(super::null_test(&cols, op.operator == O::IsNull))
                }
                _ => unsupported("a node or relationship as an operand (needs its value)"),
            };
        }
        // Written-out lists where one is, or holds, a bool-and-number list
        // (#1573): spelled `Dynamic`, which in an array equals only a value of
        // its own ClickHouse type (an `Int64` column's `1` is no `UInt8` `1`).
        if let (O::Equal | O::NotEqual, [a, b]) = (op.operator, op.operands.as_slice()) {
            let written = |e: &LogicalExpr| matches!(e, LogicalExpr::List(_));
            let dynamic = |e: &LogicalExpr| self.holds_dynamic_bool_number_list(e);
            let sides = match (dynamic(a), dynamic(b)) {
                // Two of them by their keys (`CypherUnion::distinct_key`).
                (true, true) => match current_function_mapper().cypher_union() {
                    Some(union) => {
                        let key = |e: &LogicalExpr| {
                            let sql = match regular_list_depth(e) {
                                Some(1..) => self.dynamic_list(e, items)?,
                                _ => render_expr_to_sql_plain(&self.expr(e, items)?),
                            };
                            Ok::<_, LowerError>(RenderExpr::Raw((union.distinct_key)(&sql)))
                        };
                        Some((key(a)?, key(b)?))
                    }
                    None => None,
                },
                // Beside a list of unproved element types the pair keeps the
                // plain spelling: the other list is not spelled `Dynamic`.
                (true, false) if written(a) && self.holds_unproved_element(b) => {
                    Some((self.plain_list(a, items)?, self.expr(b, items)?))
                }
                (false, true) if written(b) && self.holds_unproved_element(a) => {
                    Some((self.expr(a, items)?, self.plain_list(b, items)?))
                }
                _ => None,
            };
            if let Some((left, right)) = sides {
                return Ok(RenderExpr::OperatorApplicationExp(OperatorApplication {
                    operator: op.operator,
                    operands: vec![left, right],
                }));
            }
        }
        // `IN` of written-out lists, one of them such a list: the equality
        // above, over each.
        if let (O::In | O::NotIn, [x, LogicalExpr::List(ys)]) =
            (op.operator, op.operands.as_slice())
        {
            if !ys.is_empty()
                && ys.iter().all(|y| matches!(y, LogicalExpr::List(_)))
                && std::iter::once(x)
                    .chain(ys)
                    .any(|e| self.holds_dynamic_bool_number_list(e))
            {
                let op_of = |operator, operands| {
                    LogicalExpr::OperatorApplicationExp(LOp { operator, operands })
                };
                let any = ys
                    .iter()
                    .map(|y| op_of(O::Equal, vec![x.clone(), y.clone()]))
                    .reduce(|a, b| op_of(O::Or, vec![a, b]));
                if let Some(any) = any {
                    return self.expr(
                        &match op.operator {
                            O::NotIn => op_of(O::Not, vec![any]),
                            _ => any,
                        },
                        items,
                    );
                }
            }
        }
        if let (O::Addition, [a, b]) = (op.operator, op.operands.as_slice()) {
            if let Some(e) = self.list_addition(a, b, items, false)? {
                return Ok(e);
            }
        }
        if op.operands.iter().any(|o| self.holds_elements(o)) {
            return unsupported("an operator over nodes or relationships of a list");
        }
        // A map's values are held as values of any type (`Dynamic`): their
        // comparison tells `1` from `1.0`, and they have no order.
        if !matches!(op.operator, O::IsNull | O::IsNotNull)
            && op.operands.iter().any(|o| self.holds_maps(o))
        {
            return unsupported("a comparison or operator over maps");
        }
        if let Some(e) = self.boolean_operator(op, items)? {
            return Ok(e);
        }
        // Lists compared: three-valued, by the mapper (#1478).
        if let Some(e) = self.list_comparison_expr(op, items)? {
            return Ok(e);
        }
        // `x IN …` of values.
        if let (O::In | O::NotIn, [x, list]) = (op.operator, op.operands.as_slice()) {
            let negated = op.operator == O::NotIn;
            let null = |e: &LogicalExpr| {
                matches!(e, LogicalExpr::Literal(lx::Literal::Null)) || self.kind(e) == Kind::Null
            };
            match list {
                // `null IN []` is false.
                LogicalExpr::List(xs) if xs.is_empty() => {
                    // Still lowered: what is refused in it stays refused.
                    self.expr(x, items)?;
                    return Ok(RenderExpr::Literal(Literal::Boolean(negated)));
                }
                _ if null(list) => {
                    self.expr(x, items)?;
                    return Ok(RenderExpr::Literal(Literal::Null));
                }
                // A list-typed `x` in a list of items: the three-valued
                // per-element test of `in_values` (#1478), not the SQL
                // printer's one-element equality.
                LogicalExpr::List(_) if self.list_in_lists(x, list).is_some() => {
                    return self.in_values(x, list, negated, items);
                }
                // A list of items: `x = a OR x = b …` (the SQL printer).
                LogicalExpr::List(_) => {}
                // A filter's: as it is (NULL and false drop the row alike)
                // — except a list-typed `x` (#1478), whose dialect `IN`
                // is true where Cypher's is NULL.
                _ if filter && !negated && !null(x) && self.list_in_lists(x, list).is_none() => {}
                _ => return self.in_values(x, list, negated, items),
            }
        }
        // A filter's AND: of conditions.
        if filter && op.operator == O::And {
            let operands: Result<Vec<RenderExpr>, LowerError> = op
                .operands
                .iter()
                .map(|o| self.condition(o, items))
                .collect();
            return Ok(RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: O::And,
                operands: operands?,
            }));
        }
        // A filter's `x IN l`: the list held (a NULL one as `[]`: no row
        // either way, `null_list.rs`).
        if let (O::In | O::NotIn, [x, list]) = (op.operator, op.operands.as_slice()) {
            return Ok(RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: op.operator,
                operands: vec![self.expr(x, items)?, self.held_list(list, items)?],
            }));
        }
        // #1605: Cypher `int / int` truncates; the dialect's `/` never
        // does. Both proved integers go through the mapper's integer
        // division (byte-identical to the render classifier's constants
        // form); a proved float keeps `/`; anything unproved keeps
        // today's plain `/` (VALUE_TYPES.md §1: an unknown type keeps
        // today's SQL exactly).
        if let (O::Division, [a, b]) = (op.operator, op.operands.as_slice()) {
            // A discovered `UInt8` divides as an integer (#1605 review
            // round 2) even though it proves no family against a boolean.
            let int_like = |c: Option<Class>| matches!(c, Some(Class::Int | Class::UInt8));
            if int_like(self.operand_class(a)) && int_like(self.operand_class(b)) {
                let a_sql = render_expr_to_sql_plain(&self.expr(a, items)?);
                let b_sql = render_expr_to_sql_plain(&self.expr(b, items)?);
                return Ok(RenderExpr::Raw(format!(
                    "{}({a_sql}, {b_sql})",
                    current_function_mapper().integer_division()
                )));
            }
        }
        Ok(RenderExpr::OperatorApplicationExp(OperatorApplication {
            operator: op.operator,
            operands: self.all(&op.operands, items)?,
        }))
    }

    /// Whether `a` and `b` are a boolean and a number or a string (in either
    /// order): never equal, of no order (#1470).
    pub(super) fn apart(&self, a: &LogicalExpr, b: &LogicalExpr) -> bool {
        let boolean = |e: &LogicalExpr| self.kind(e) == Kind::Boolean;
        (boolean(a) && self.never_boolean(b)) || (self.never_boolean(a) && boolean(b))
    }

    /// The depth at which `a` and `b` compare as lists (#1478): both proved
    /// lists of the same plain values ([`Lowerer::plain_value`]), nested at
    /// most `LIST_EQUAL_MAX_DEPTH`. `None`: anything else, which keeps
    /// today's SQL — and in the body of a `reduce`, whose accumulator takes
    /// its type from its first value and cannot be made NULL.
    pub(super) fn list_comparison(&self, a: &LogicalExpr, b: &LogicalExpr) -> Option<usize> {
        if self.in_reduce.get() || (literal_only(a) && literal_only(b)) {
            return None;
        }
        if let Some(plain) = self.plain_value(a) {
            let depth = plain.list_depth();
            if (1..=LIST_EQUAL_MAX_DEPTH).contains(&depth)
                && self.plain_value(b).as_ref() == Some(&plain)
            {
                return Some(depth);
            }
        }
        // #1664: a literal list of NULLs, at least one a null-valued
        // parameter (`[$i]`, `i = null`): its elements are NULL whatever
        // the other side holds, so it pairs with a depth-1 list of
        // numbers or strings (the CASE's NULL-pair arm; lengths differ
        // first), and with another such list. A pure `[null]` is #1478's,
        // unchanged.
        if (self.param_null_list(a) && self.depth1_plain(b))
            || (self.param_null_list(b) && self.depth1_plain(a))
            || (self.param_null_list(a) && self.param_null_list(b))
        {
            return Some(1);
        }
        None
    }

    /// The depth at which list `x` compares with the elements of `list`
    /// (`x IN list`, #1478), as [`Lowerer::list_comparison`].
    fn list_in_lists(&self, x: &LogicalExpr, list: &LogicalExpr) -> Option<usize> {
        if self.in_reduce.get() || (literal_only(x) && literal_only(list)) {
            return None;
        }
        if let Some(plain) = self.plain_value(x) {
            let depth = plain.list_depth();
            if (1..=LIST_EQUAL_MAX_DEPTH).contains(&depth)
                && self.plain_value(list).as_ref() == Some(&Plain::List(Box::new(plain)))
            {
                return Some(depth);
            }
        }
        // #1664: `[$i] IN [[...]]` (`i = null`), as in `list_comparison`.
        if self.param_null_list(x) {
            if let Some(Plain::List(inner)) = self.plain_value(list) {
                if matches!(*inner, Plain::List(ref e) if matches!(**e, Plain::Num | Plain::Str)) {
                    return Some(1);
                }
            }
        }
        None
    }

    /// Whether `e` is a non-empty literal list of NULLs with at least one
    /// null-valued parameter element (`[$i]`, `i = null`, #1664): every
    /// element its substitution spells NULL.
    fn param_null_list(&self, e: &LogicalExpr) -> bool {
        let is_null_param = |x: &LogicalExpr| matches!(x, LogicalExpr::Parameter(p) if self.options.parameter_kinds.get(p) == Some(&ParamKind::Null));
        match e {
            LogicalExpr::List(xs) => {
                !xs.is_empty()
                    && xs.iter().all(|x| {
                        matches!(x, LogicalExpr::Literal(lx::Literal::Null)) || is_null_param(x)
                    })
                    && xs.iter().any(is_null_param)
            }
            _ => false,
        }
    }

    /// Whether `e` is proved a depth-1 list of numbers or of strings
    /// ([`Lowerer::plain_value`], #1664's NULL-element pairing).
    fn depth1_plain(&self, e: &LogicalExpr) -> bool {
        matches!(self.plain_value(e), Some(Plain::List(ref inner)) if matches!(**inner, Plain::Num | Plain::Str))
    }

    /// `a = b` / `a <> b` of lists (#1478): the mapper's three-valued
    /// CASE, NULL where a whole list is NULL by its source condition.
    /// `None`: not such a comparison.
    fn list_comparison_expr(
        &self,
        op: &LOp,
        items: &Items,
    ) -> Result<Option<RenderExpr>, LowerError> {
        use lx::Operator as O;
        let [a, b] = op.operands.as_slice() else {
            return Ok(None);
        };
        if !matches!(op.operator, O::Equal | O::NotEqual) {
            return Ok(None);
        }
        let Some(depth) = self.list_comparison(a, b) else {
            return Ok(None);
        };
        let (a_list, b_list) = (self.held_list(a, items)?, self.held_list(b, items)?);
        // (A WITH item that is a literal list lowers as the list.)
        if literal_list(&a_list) && literal_list(&b_list) {
            return Ok(None);
        }
        let a_sql = render_expr_to_sql_plain(&a_list);
        let b_sql = render_expr_to_sql_plain(&b_list);
        let m = current_function_mapper();
        let equal = match op.operator {
            O::Equal => m.list_equal(&a_sql, &b_sql, depth),
            _ => m.list_not_equal(&a_sql, &b_sql, depth),
        };
        // A NULL list is held as `[]` (`null_list.rs`): NULL where its
        // source is, as `in_values` spells it.
        let mut conds = Vec::new();
        for (e, sql) in [(a, &a_sql), (b, &b_sql)] {
            match self.list_null(e, items)?.condition() {
                Some(RenderExpr::Literal(Literal::Boolean(false))) => {}
                Some(c) => conds.push(render_expr_to_sql_plain(&c)),
                None => conds.push(format!("({sql}) IS NULL")),
            }
        }
        let value = match conds.is_empty() {
            true => equal,
            false => format!(
                "CASE WHEN ({}) THEN NULL ELSE {equal} END",
                conds.join(") OR (")
            ),
        };
        Ok(Some(RenderExpr::Raw(m.cast_bool(&value))))
    }

    /// Whether list `e` may hold a boolean, and whether it may hold a
    /// number or a string (`never_boolean`), as far as known here.
    fn list_elements(&self, e: &LogicalExpr) -> (bool, bool) {
        match e {
            LogicalExpr::List(xs) => (
                xs.iter().any(|x| self.kind(x) == Kind::Boolean),
                xs.iter().any(|x| self.never_boolean(x)),
            ),
            _ => (
                matches!(self.kind(e), Kind::List(k) if *k == Kind::Boolean),
                self.never_boolean_elements(e),
            ),
        }
    }

    /// Whether list `e` holds numbers or strings only (`never_boolean`).
    fn never_boolean_elements(&self, e: &LogicalExpr) -> bool {
        match e {
            LogicalExpr::ScalarFnCall(f) => matches!(
                f.name.to_ascii_lowercase().as_str(),
                "range" | "split" | "keys"
            ),
            LogicalExpr::AggregateFnCall(f) if f.name.eq_ignore_ascii_case("collect") => {
                f.args.first().is_some_and(|x| self.never_boolean(x))
            }
            _ => false,
        }
    }

    /// An operator over a boolean and a number or a string (#1470), which
    /// ClickHouse would read as a number (it holds a boolean as `UInt8`).
    /// Cypher: they are not equal (`=` false, `<>` true), have no order
    /// (`<` … NULL), and are NULL when either is; `x IN [ … ]` is an `=` per
    /// element; `+` is a type error. `None`: not such an operator.
    ///
    /// #1605 generalises the `apart` arms to proved operand classes
    /// (`disjoint`): proved-disjoint classes are never equal and have no
    /// order. Where a class is unproved on either side the operator
    /// keeps today's SQL exactly (VALUE_TYPES.md §1).
    pub(super) fn boolean_operator(
        &self,
        op: &LOp,
        items: &Items,
    ) -> Result<Option<RenderExpr>, LowerError> {
        use lx::Operator as O;
        let boolean = |e: &LogicalExpr| self.kind(e) == Kind::Boolean;
        let apart = |a: &LogicalExpr, b: &LogicalExpr| self.apart(a, b);
        let [a, b] = op.operands.as_slice() else {
            return Ok(None);
        };
        // #1605: the proved classes of `a` and `b` (`operand_class`).
        let class = |e: &LogicalExpr| self.operand_class(e);
        let disjoint = |x: &LogicalExpr, y: &LogicalExpr| matches!((class(x), class(y)), (Some(cx), Some(cy)) if cx.disjoint(&cy));
        // Always NULL (a literal `NULL`, or known to be one): exempt from
        // the typed arms, as `x = NULL` keeps its always-NULL lowering.
        let nullish = |e: &LogicalExpr| {
            matches!(e, LogicalExpr::Literal(lx::Literal::Null)) || self.kind(e) == Kind::Null
        };
        // Lists of which one may hold a boolean where the other holds a
        // number or a string: ClickHouse compares them as numbers. Lists of
        // different lengths are not equal whatever they hold.
        let may_pair = || {
            let (ea, eb) = (self.list_elements(a), self.list_elements(b));
            (ea.0 && eb.1) || (ea.1 && eb.0)
        };
        let lists_apart = match (op.operator, a, b) {
            (O::Equal | O::NotEqual, LogicalExpr::List(xs), LogicalExpr::List(ys)) => {
                xs.len() == ys.len() && xs.iter().zip(ys).any(|(x, y)| apart(x, y))
            }
            (O::Equal | O::NotEqual, _, _) => may_pair(),
            (O::LessThan | O::GreaterThan | O::LessThanEqual | O::GreaterThanEqual, _, _) => {
                may_pair()
            }
            _ => false,
        };
        if lists_apart {
            return unsupported("a list of booleans compared with a list of other values");
        }
        match op.operator {
            O::Equal | O::NotEqual if apart(a, b) || disjoint(a, b) => {
                let operands = [self.expr(a, items)?, self.expr(b, items)?];
                let nulls: Vec<RenderExpr> = operands
                    .into_iter()
                    .filter(|e| !matches!(e, RenderExpr::Literal(l) if *l != Literal::Null))
                    .map(|e| {
                        RenderExpr::OperatorApplicationExp(OperatorApplication {
                            operator: O::IsNull,
                            operands: vec![e],
                        })
                    })
                    .collect();
                let value = RenderExpr::Literal(Literal::Boolean(op.operator == O::NotEqual));
                if nulls.is_empty() {
                    return Ok(Some(value));
                }
                Ok(Some(RenderExpr::Case(RenderCase {
                    expr: None,
                    when_then: vec![(super::or_all(nulls), RenderExpr::Literal(Literal::Null))],
                    else_expr: Some(Box::new(value)),
                })))
            }
            O::LessThan | O::GreaterThan | O::LessThanEqual | O::GreaterThanEqual
                if apart(a, b) || disjoint(a, b) =>
            {
                // Still lowered: what is refused in them stays refused.
                self.expr(a, items)?;
                self.expr(b, items)?;
                Ok(Some(RenderExpr::Literal(Literal::Null)))
            }
            O::In | O::NotIn => {
                // #1605: an element proved disjoint from `a` routes through
                // the per-element equalities as an `apart` element does.
                // An element whose class is unproved keeps today's `IN`.
                let mixed = match b {
                    LogicalExpr::List(xs) => xs.iter().any(|x| apart(a, x) || disjoint(a, x)),
                    _ => false,
                };
                if mixed {
                    let LogicalExpr::List(xs) = b else {
                        return Ok(None);
                    };
                    // `x IN [e, …]` is `x = e OR …` (NULL where none is
                    // equal and one is NULL).
                    let any = xs
                        .iter()
                        .map(|x| {
                            LogicalExpr::OperatorApplicationExp(LOp {
                                operator: O::Equal,
                                operands: vec![a.clone(), x.clone()],
                            })
                        })
                        .reduce(|l, r| {
                            LogicalExpr::OperatorApplicationExp(LOp {
                                operator: O::Or,
                                operands: vec![l, r],
                            })
                        });
                    let Some(any) = any else {
                        return Ok(None);
                    };
                    let any = match op.operator {
                        O::NotIn => LogicalExpr::OperatorApplicationExp(LOp {
                            operator: O::Not,
                            operands: vec![any],
                        }),
                        _ => any,
                    };
                    return self.expr(&any, items).map(Some);
                }
                // Another list known to hold the other kind of values.
                let booleans = matches!(self.kind(b), Kind::List(k) if *k == Kind::Boolean);
                if (boolean(a) && self.never_boolean_elements(b))
                    || (self.never_boolean(a) && booleans)
                {
                    return unsupported("a boolean looked up in a list of other values (IN)");
                }
                // #1605: a proved class against a list of a proved-disjoint
                // element class is never found. A literal list took the
                // per-element route or is empty; anything unproved keeps
                // today's `IN` (the fallthrough below).
                if !matches!(b, LogicalExpr::List(_)) && !nullish(a) {
                    if let (Some(cx), Some(Class::List(elem))) = (class(a), class(b)) {
                        if cx.disjoint(&elem) {
                            let negated = op.operator == O::NotIn;
                            let m = current_function_mapper();
                            let x_sql = render_expr_to_sql_plain(&self.expr(a, items)?);
                            let held_sql = render_expr_to_sql_plain(&self.held_list(b, items)?);
                            let list_null = match self.list_null(b, items)?.condition() {
                                Some(RenderExpr::Literal(Literal::Boolean(false))) => String::new(),
                                Some(c) => {
                                    format!("WHEN {} THEN NULL ", render_expr_to_sql_plain(&c))
                                }
                                None => format!("WHEN ({held_sql}) IS NULL THEN NULL "),
                            };
                            let not_found = if negated { "true" } else { "false" };
                            return Ok(Some(RenderExpr::Raw(m.cast_bool(&format!(
                                "CASE {list_null}WHEN {} = 0 THEN {not_found} \
                                 WHEN ({x_sql}) IS NULL THEN NULL ELSE {not_found} END",
                                m.list_size(&held_sql),
                            )))));
                        }
                    }
                }
                Ok(None)
            }
            // A list's `+` was lowered before (`list_addition`); with NULL
            // it is NULL.
            O::Addition
            | O::Subtraction
            | O::Multiplication
            | O::Division
            | O::ModuloDivision
            | O::Exponentiation
                if (boolean(a) && (boolean(b) || self.never_boolean(b)))
                    || (boolean(b) && self.never_boolean(a)) =>
            {
                unsupported("arithmetic of a boolean (Neo4j: a type error)")
            }
            _ => Ok(None),
        }
    }

    /// `id(n) = N`, `id(n) <> N`, `id(n) [NOT] IN [N, …]` of a node `n` and
    /// integer literals (Neo4j Browser's expand and fetch queries; Bolt
    /// inlines their parameters). On the server an `N` is one of its ids
    /// (`LowerOptions::id_lookup`, as the `id()` rewrite reads them): the
    /// node of that label and key, or none. Without the server (library,
    /// `cg`) `id(n)` is the node's key, as an `id(n)` RETURN item is there.
    /// `None`: not such a comparison.
    fn id_comparison(&self, op: &LOp) -> Result<Option<RenderExpr>, LowerError> {
        use lx::Operator as O;
        let node_id = |e: &LogicalExpr| match e {
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("id") => self
                .entity_arg(&f.args)
                .filter(|v| matches!(self.binding(*v).kind, BindingKind::Node { .. })),
            _ => None,
        };
        let integer = |e: &LogicalExpr| match e {
            LogicalExpr::Literal(lx::Literal::Integer(i)) => Some(*i),
            _ => None,
        };
        let (v, ids, negated) = match (op.operator, op.operands.as_slice()) {
            (O::Equal | O::NotEqual, [a, b]) => {
                let (v, id) = match (node_id(a), integer(b), node_id(b), integer(a)) {
                    (Some(v), Some(id), _, _) | (_, _, Some(v), Some(id)) => (v, id),
                    _ => return Ok(None),
                };
                (v, vec![id], op.operator == O::NotEqual)
            }
            (O::In | O::NotIn, [a, LogicalExpr::List(xs)]) => {
                let (Some(v), Some(ids)) = (
                    node_id(a),
                    xs.iter().map(integer).collect::<Option<Vec<_>>>(),
                ) else {
                    return Ok(None);
                };
                (v, ids, op.operator == O::NotIn)
            }
            _ => return Ok(None),
        };
        let boolean = |b: bool| RenderExpr::Literal(Literal::Boolean(b));
        // `x IN []` is false, NULL `x` included.
        if ids.is_empty() {
            return Ok(Some(boolean(negated)));
        }
        let cols = match self.scans.get(&v) {
            // NULL on every row.
            Some(Scan::Impossible) => return Ok(Some(RenderExpr::Literal(Literal::Null))),
            Some(Scan::Node { .. } | Scan::Labels { .. }) => match self.identity(v)? {
                Some(cols) => cols,
                None => return Ok(Some(RenderExpr::Literal(Literal::Null))),
            },
            _ => return Ok(None),
        };
        // The node's labels, and where its key columns are in `cols`.
        let (labels, key): (Vec<&str>, &[RenderExpr]) = match self.scans.get(&v) {
            Some(Scan::Node { label, .. }) => (vec![label.as_str()], &cols[..]),
            Some(Scan::Labels { arms, .. }) => {
                (arms.iter().map(|(l, _)| l.as_str()).collect(), &cols[1..])
            }
            _ => return Ok(None),
        };
        // Its key's texts as its label's (I2).
        let own = self.own_texts(v, key.to_vec())?;
        let key: &[RenderExpr] = &own;
        let equal = |a: RenderExpr, b: RenderExpr| {
            RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: O::Equal,
                operands: vec![a, b],
            })
        };
        // A key compared with an id's text: a node of one label's column as
        // the `id()` rewrite compares it, the text read as the column's type
        // (ClickHouse; its key index still applies); a node of several
        // labels' as text, its labels' keys being of different types (a
        // `Variant`, which cannot read one text as all of them).
        let key_is = |k: &RenderExpr, text: &str| {
            // The id's text is a value: as a literal's raw body (a `\\` in it
            // is no escape).
            let text = RenderExpr::Literal(Literal::String(
                crate::utils::sql_literal::value_as_cypher_text(text),
            ));
            if labels.len() > 1 {
                let k = RenderExpr::Raw(format!(
                    "{}({})",
                    current_function_mapper().cast_string(),
                    render_expr_to_sql_plain(k)
                ));
                equal(k, text)
            } else {
                equal(k.clone(), text)
            }
        };
        let mut matches = Vec::new();
        for id in ids {
            let Some(lookup) = &self.options.id_lookup else {
                // The library's `id(n)`: its key, of whichever label.
                let [k] = key else {
                    return unsupported("id() of a node with a composite id compared with an id");
                };
                matches.push(key_is(k, &id.to_string()));
                continue;
            };
            let Some((label, value)) = (lookup.node)(id) else {
                continue;
            };
            // A composite key's parts escaped and joined by `|`, a NULL one
            // `\\N`; a key of one column is the whole text (which can hold
            // a `|`): `element_id::node_id_parts`.
            if !labels.contains(&label.as_str()) {
                continue;
            }
            let Some(parts) = crate::graph_catalog::element_id::node_id_parts(&value, key.len())
            else {
                continue;
            };
            // A part a node's may hold NULL in (I6c): false, not NULL, where
            // it is NULL and the id's is not.
            let nullable = match self.scans.get(&v) {
                Some(Scan::Labels { .. }) => {
                    self.identity_nullable(v).into_iter().skip(1).collect()
                }
                _ => self.identity_nullable(v),
            };
            let mut conds: Vec<RenderExpr> = key
                .iter()
                .zip(&parts)
                .enumerate()
                .map(|(i, (k, p))| match p {
                    Some(p) if nullable.get(i) == Some(&true) => {
                        RenderExpr::ScalarFnCall(ScalarFnCall {
                            name: "coalesce".to_string(),
                            args: vec![key_is(k, p), RenderExpr::Literal(Literal::Boolean(false))],
                        })
                    }
                    Some(p) => key_is(k, p),
                    // The node's own NULL part (ELEMENT_IDENTITY.md I6b).
                    None => RenderExpr::Raw(format!("{} IS NULL", render_expr_to_sql_plain(k))),
                })
                .collect();
            if labels.len() > 1 {
                conds.insert(
                    0,
                    equal(
                        cols[0].clone(),
                        RenderExpr::Literal(Literal::String(
                            crate::utils::sql_literal::value_as_cypher_text(&label),
                        )),
                    ),
                );
            }
            matches.extend(super::and_all(conds));
        }
        let holds = if matches.is_empty() {
            // NULL where the node is.
            return Ok(Some(self.unless_null(&[v], boolean(negated))?));
        } else {
            super::or_all(matches)
        };
        Ok(Some(if negated {
            RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: O::Not,
                operands: vec![holds],
            })
        } else {
            holds
        }))
    }

    /// `id(r) = N`, `id(r) <> N`, `id(r) [NOT] IN [N, …]` of a relationship
    /// `r` and integer literals, on the server (#1410, ELEMENT_IDENTITY.md
    /// I3b): an `N` is an id the server gave (`LowerOptions::id_lookup`'s
    /// `element`), the relationship of that element id, compared with `r`'s
    /// as its value spells it (`Lowerer::rel_element_id_sql`); an id it did
    /// not give, or of another type, names none. `None`: not such a
    /// comparison, or no server (the number is the server's).
    fn rel_id_comparison(&self, op: &LOp) -> Result<Option<RenderExpr>, LowerError> {
        use lx::Operator as O;
        let Some(lookup) = &self.options.id_lookup else {
            return Ok(None);
        };
        let rel_id = |e: &LogicalExpr| match e {
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("id") => {
                self.entity_arg(&f.args).filter(|v| {
                    matches!(
                        self.scans.get(v),
                        Some(Scan::Rel { .. } | Scan::Rels { .. } | Scan::Impossible)
                    ) && !matches!(self.binding(*v).kind, BindingKind::Node { .. })
                })
            }
            _ => None,
        };
        let integer = |e: &LogicalExpr| match e {
            LogicalExpr::Literal(lx::Literal::Integer(i)) => Some(*i),
            _ => None,
        };
        let (v, ids, negated) = match (op.operator, op.operands.as_slice()) {
            (O::Equal | O::NotEqual, [a, b]) => {
                let (v, id) = match (rel_id(a), integer(b), rel_id(b), integer(a)) {
                    (Some(v), Some(id), _, _) | (_, _, Some(v), Some(id)) => (v, id),
                    _ => return Ok(None),
                };
                (v, vec![id], op.operator == O::NotEqual)
            }
            (O::In | O::NotIn, [a, LogicalExpr::List(xs)]) => {
                let (Some(v), Some(ids)) = (
                    rel_id(a),
                    xs.iter().map(integer).collect::<Option<Vec<_>>>(),
                ) else {
                    return Ok(None);
                };
                (v, ids, op.operator == O::NotIn)
            }
            _ => return Ok(None),
        };
        let boolean = |b: bool| RenderExpr::Literal(Literal::Boolean(b));
        // `x IN []` is false, NULL `x` included.
        if ids.is_empty() {
            return Ok(Some(boolean(negated)));
        }
        let types: Vec<&str> = match self.scans.get(&v) {
            Some(Scan::Rel { rel_type, .. }) => vec![rel_type.as_str()],
            Some(Scan::Rels { arms, .. }) => arms.iter().map(|a| a.rel_type.as_str()).collect(),
            // NULL on every row.
            _ => return Ok(Some(RenderExpr::Literal(Literal::Null))),
        };
        let g = super::value::spelling()?;
        let Some(text) = self.rel_element_id_sql(v, &g)? else {
            return Ok(None);
        };
        let mut named: Vec<String> = Vec::new();
        for id in ids {
            let Some(element) = (lookup.element)(id) else {
                continue;
            };
            // Of one of its types: an element id starts `TYPE:`.
            let of_its_types = element
                .split_once(':')
                .is_some_and(|(t, _)| types.contains(&t));
            if of_its_types && !named.contains(&element) {
                named.push(element);
            }
        }
        if named.is_empty() {
            // NULL where the relationship is.
            return Ok(Some(self.unless_null(&[v], boolean(negated))?));
        }
        // Comparisons, so a RETURN item of one is a boolean (as a node's).
        // An element id's text as a literal's body, where `\` escapes.
        let holds = super::or_all(
            named
                .iter()
                .map(|e| {
                    RenderExpr::OperatorApplicationExp(OperatorApplication {
                        operator: O::Equal,
                        operands: vec![
                            RenderExpr::Raw(text.clone()),
                            RenderExpr::Literal(Literal::String(
                                crate::utils::sql_literal::value_as_cypher_text(e),
                            )),
                        ],
                    })
                })
                .collect(),
        );
        Ok(Some(if negated {
            RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: O::Not,
                operands: vec![holds],
            })
        } else {
            holds
        }))
    }

    /// `x [NOT] IN [a, b, …]` of nodes or relationships: `x = a OR x = b …`
    /// (Cypher's `IN` is equality, three-valued as `OR` is: NULL where no
    /// item is `x` and one is NULL); of no item, false.
    fn in_listed(
        &self,
        x: &LogicalExpr,
        xs: &[LogicalExpr],
        negated: bool,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let op = |operator, operands| {
            LogicalExpr::OperatorApplicationExp(lx::OperatorApplication { operator, operands })
        };
        let equalities: Vec<LogicalExpr> = xs
            .iter()
            .map(|item| match item {
                LogicalExpr::Literal(lx::Literal::Null) => item.clone(),
                _ => op(lx::Operator::Equal, vec![x.clone(), item.clone()]),
            })
            .collect();
        let found = match equalities.len() {
            0 => LogicalExpr::Literal(lx::Literal::Boolean(false)),
            1 => equalities
                .into_iter()
                .next()
                .unwrap_or(LogicalExpr::Literal(lx::Literal::Null)),
            _ => op(lx::Operator::Or, equalities),
        };
        let e = match negated {
            true => op(lx::Operator::Not, vec![found]),
            false => found,
        };
        self.expr(&e, items)
    }

    /// `x [NOT] IN l` of a node or relationship `x` and a list `l` of them
    /// (`collect(n)`: element tuples, `elements.rs`): whether an element of
    /// `l` has `x`'s identity; NULL where `x` or `l` is (a collected list
    /// holds no NULL).
    fn in_elements(
        &self,
        x: &LogicalExpr,
        list: &LogicalExpr,
        negated: bool,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let (Kind::Element(x_elem), Kind::List(inner)) = (self.kind(x), self.kind(list)) else {
            return unsupported(
                "IN of a list of nodes or relationships, of a node of several labels",
            );
        };
        let Kind::Element(elem) = *inner else {
            return unsupported("IN of a list of nodes or relationships of several labels");
        };
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list of nodes or relationships in this SQL dialect");
        };
        let x_id = match self.entity(x).map(|v| self.identity(v)).transpose()? {
            Some(Some(id)) => id,
            Some(None) => vec![RenderExpr::Literal(Literal::Null)],
            None => self.elem_identity(&self.expr(x, items)?, &x_elem)?,
        };
        let list_sql = render_expr_to_sql_plain(&self.expr(list, items)?);
        // Elements of other labels or types are never `x`.
        let found = if x_elem != elem {
            "false".to_string()
        } else {
            const T: &str = "__cg_in";
            let t_id = self.elem_identity(&RenderExpr::Raw(T.to_string()), &elem)?;
            // A composite id's part that may be NULL compared NULL-safely
            // (I6c).
            let same = super::same_identity(t_id, x_id.clone(), &self.elem_nullable(&elem), true)
                .unwrap_or(RenderExpr::Literal(Literal::Boolean(false)));
            let matching = (spelling.filter)(T, &render_expr_to_sql_plain(&same), &list_sql);
            format!("{} > 0", current_function_mapper().list_size(&matching))
        };
        let found = match negated {
            true => format!("NOT ({found})"),
            false => found,
        };
        // Of an empty list, false (`null IN []` too); else NULL where `x` is:
        // where every column of its presence is where a composite id's part
        // can be NULL in a node (I6c; else any, the SQL as before).
        let x_absent: Vec<String> = elem_presence(&x_id, &x_elem)
            .iter()
            .map(|c| format!("{} IS NULL", render_expr_to_sql_plain(c)))
            .collect();
        let m = current_function_mapper();
        // (A NULL list held as `[]`: by its condition, `null_list.rs`.)
        let list_null = match self.list_null(list, items)? {
            null_list::ListNull::When(c) => render_expr_to_sql_plain(&c),
            _ => format!("{list_sql} IS NULL"),
        };
        Ok(RenderExpr::Raw(m.cast_bool(&format!(
            "CASE WHEN {list_null} THEN NULL WHEN {} = 0 THEN {} WHEN {} THEN NULL \
             ELSE {found} END",
            m.list_size(&list_sql),
            if negated { "true" } else { "false" },
            x_absent.join(match self.elem_nullable(&x_elem).contains(&true) {
                true => " AND ",
                false => " OR ",
            })
        ))))
    }

    /// `x [NOT] IN l` of a value `x` and a list expression `l` (not a list of
    /// items): Cypher's three-valued `IN`. NULL where `l` is; of an empty
    /// `l`, false (`null IN []` too); else NULL where `x` is; true where an
    /// element is `x`; NULL where an element is NULL; else false.
    /// (ClickHouse's `x IN l` is false where an element is NULL, #1423.)
    fn in_values(
        &self,
        x: &LogicalExpr,
        list: &LogicalExpr,
        negated: bool,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let m = current_function_mapper();
        let Some(spelling) = m.lists() else {
            return unsupported("IN of a list expression in this SQL dialect");
        };
        let x_sql = render_expr_to_sql_plain(&self.expr(x, items)?);
        let list_sql = render_expr_to_sql_plain(&self.held_list(list, items)?);
        // A NULL list is held as `[]` (`null_list.rs`): NULL where its
        // source is.
        let list_null = match self.list_null(list, items)?.condition() {
            Some(RenderExpr::Literal(Literal::Boolean(false))) => String::new(),
            Some(c) => format!("WHEN {} THEN NULL ", render_expr_to_sql_plain(&c)),
            None => format!("WHEN ({list_sql}) IS NULL THEN NULL "),
        };
        let (found, not_found) = match negated {
            true => ("false", "true"),
            false => ("true", "false"),
        };
        // A NULL `x`: not looked up (Spark refuses a NULL-typed one).
        if matches!(x, LogicalExpr::Literal(lx::Literal::Null)) || self.kind(x) == Kind::Null {
            return Ok(RenderExpr::Raw(m.cast_bool(&format!(
                "CASE {list_null}WHEN {} = 0 THEN {not_found} ELSE NULL END",
                m.list_size(&list_sql),
            ))));
        }
        const T: &str = "__cg_in";
        // A list-typed `x` (#1478): found where an element's
        // `list_equal` is true, NULL where one's is NULL — never
        // `has(list, x)`, whose equality takes NULL elements for equal.
        // (Not proved to compare so: `has`, as before.)
        if let Some(depth) = self.list_in_lists(x, list) {
            let x_sql = render_expr_to_sql_plain(&self.held_list(x, items)?);
            // A NULL `x` list (held as `[]`): NULL by its source, as
            // `list_sql` above; unknown here, read as it is.
            let x_null = match self.list_null(x, items)?.condition() {
                Some(RenderExpr::Literal(Literal::Boolean(false))) => String::new(),
                Some(c) => format!("WHEN ({}) THEN NULL ", render_expr_to_sql_plain(&c)),
                None => format!("WHEN ({x_sql}) IS NULL THEN NULL "),
            };
            let equal = m.list_equal(T, &x_sql, depth);
            let found_list = (spelling.filter)(T, &format!("({equal})"), &list_sql);
            let null_elements = (spelling.filter)(T, &format!("({equal}) IS NULL"), &list_sql);
            return Ok(RenderExpr::Raw(m.cast_bool(&format!(
                "CASE {list_null}WHEN {} = 0 THEN {not_found} {x_null}WHEN {} > 0 THEN {found} \
                 WHEN {} > 0 THEN NULL ELSE {not_found} END",
                m.list_size(&list_sql),
                m.list_size(&found_list),
                m.list_size(&null_elements),
            ))));
        }
        let nulls = (spelling.filter)(T, &format!("{T} IS NULL"), &list_sql);
        Ok(RenderExpr::Raw(m.cast_bool(&format!(
            "CASE {list_null}WHEN {} = 0 THEN {not_found} \
             WHEN ({x_sql}) IS NULL THEN NULL WHEN {}({list_sql}, {x_sql}) THEN {found} \
             WHEN {} > 0 THEN NULL ELSE {not_found} END",
            m.list_size(&list_sql),
            m.array_contains(),
            m.list_size(&nulls),
        ))))
    }

    /// The subquery `list` reads the value of when it is one of the nodes of
    /// a pattern predicate's matches ([`SubqueryKind::Members`]), and its
    /// node.
    fn members_subquery(&self, list: &LogicalExpr) -> Option<(VarId, VarId)> {
        let v = subquery_var(list)?;
        match self.subqueries.iter().find(|s| s.var == v)?.kind {
            SubqueryKind::Members { node, .. } => Some((v, node)),
            _ => None,
        }
    }

    /// `x IN` the nodes `m` of subquery `sq`'s matches (S11o9: a pattern
    /// predicate of a list comprehension's element `x`): whether `x`, a node
    /// of one label, is one of them, by its label and key. False for a NULL
    /// `x` (Neo4j: the predicate of a NULL node is false) and of no match.
    fn in_members(
        &self,
        x: &LogicalExpr,
        list: &LogicalExpr,
        (sq, m): (VarId, VarId),
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let never = || Ok(RenderExpr::Literal(Literal::Boolean(false)));
        // Its label, identity and the columns NULL when it is.
        let (label, x_id, absent) =
            match self.entity(x) {
                Some(v) => match self.scans.get(&v) {
                    Some(Scan::Node { label, .. }) => {
                        let Some(id) = self.identity(v)? else {
                            return never();
                        };
                        let absent = self.presence(v, &id);
                        (label.clone(), id, absent)
                    }
                    Some(Scan::Impossible) => return never(),
                    _ => return unsupported(
                        "a pattern predicate in a list comprehension of a node of several labels",
                    ),
                },
                None => match self.kind(x) {
                    Kind::Element(elem @ Elem::Node(_)) => {
                        let Elem::Node(label) = &elem else {
                            return unsupported("internal: not a node");
                        };
                        let id = self.elem_identity(&self.expr(x, items)?, &elem)?;
                        let absent = elem_presence(&id, &elem);
                        (label.clone(), id, absent)
                    }
                    _ => return unsupported(
                        "a pattern predicate in a list comprehension of an element that is not \
                         a node of one label",
                    ),
                },
            };
        if matches!(self.values.get(&sq), Some(RenderExpr::List(v)) if v.is_empty()) {
            return never();
        }
        let BindingKind::Node { labels } = &self.binding(m).kind else {
            return unsupported("internal: a pattern predicate's element that is not a node");
        };
        if !labels.contains(&label) {
            return never();
        }
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a pattern predicate in a list comprehension in this SQL dialect");
        };
        // A match's tuple: its label, then its identity.
        let probe = |id: &[RenderExpr]| {
            let mut fields = vec![render_expr_to_sql_plain(&RenderExpr::Literal(
                Literal::String(crate::utils::sql_literal::value_as_cypher_text(&label)),
            ))];
            fields.extend(id.iter().map(render_expr_to_sql_plain));
            (spelling.tuple)(&fields)
        };
        let mut members = render_expr_to_sql_plain(&self.expr(list, items)?);
        // Of a comprehension's element: those of its list's elements, once
        // per row (rather than each element searching every match).
        let local = match x {
            LogicalExpr::TableAlias(a) => parse_var(&a.0),
            _ => None,
        };
        if let (Some(elements), Kind::Element(elem)) = (
            local.and_then(|v| self.local_lists.borrow().get(&v).cloned()),
            self.kind(x),
        ) {
            const E: &str = "__cg_e";
            let id = self.elem_identity(&RenderExpr::Raw(E.to_string()), &elem)?;
            let probes = (spelling.map)(E, &probe(&id), &elements);
            members = (spelling.intersect)(&members, &probes);
        }
        let found = (spelling.contains)(&members, &probe(&x_id));
        let absent: Vec<String> = absent
            .iter()
            .map(|c| format!("{} IS NULL", render_expr_to_sql_plain(c)))
            .collect();
        let m = current_function_mapper();
        Ok(RenderExpr::Raw(m.cast_bool(&format!(
            "CASE WHEN {} THEN false WHEN {found} THEN true ELSE false END",
            absent.join(" OR ")
        ))))
    }

    /// `a IS [NOT] NULL`, `a = b`, `a <> b` where an operand is a list's node
    /// or relationship: by its identity (elements of different labels or
    /// types are never equal).
    fn element_operator(&self, op: &LOp, items: &Items) -> Result<RenderExpr, LowerError> {
        use lx::Operator as O;
        let mut els = Vec::new();
        for o in &op.operands {
            let Kind::Element(elem) = self.kind(o) else {
                return unsupported("a node or relationship of a list compared with a value");
            };
            // A node or relationship of the relation: its own columns.
            let id = match self.entity(o).map(|v| self.identity(v)).transpose()? {
                Some(Some(id)) => id,
                Some(None) => vec![RenderExpr::Literal(Literal::Null)],
                None => self.elem_identity(&self.expr(o, items)?, &elem)?,
            };
            els.push((id, elem));
        }
        let is_null = |id: &RenderExpr| {
            RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: O::IsNull,
                operands: vec![id.clone()],
            })
        };
        match (op.operator, els.as_slice()) {
            (O::IsNull | O::IsNotNull, [(id, elem)]) => Ok(super::null_test(
                &elem_presence(id, elem),
                op.operator == O::IsNull,
            )),
            (O::Equal | O::NotEqual, [(a, ea), (b, eb)]) => {
                let equal = op.operator == O::Equal;
                if ea != eb {
                    // NULL when either is NULL: where a composite id's part
                    // can be NULL in a node, every column of its presence
                    // (I6c), else its first (the SQL as before).
                    let absent =
                        |id: &[RenderExpr], e: &Elem| match self.elem_nullable(e).contains(&true) {
                            true => super::null_test(&elem_presence(id, e), true),
                            false => is_null(&id[0]),
                        };
                    return Ok(RenderExpr::Case(RenderCase {
                        expr: None,
                        when_then: vec![(
                            super::or_all(vec![absent(a, ea), absent(b, eb)]),
                            RenderExpr::Literal(Literal::Null),
                        )],
                        else_expr: Some(Box::new(RenderExpr::Literal(Literal::Boolean(!equal)))),
                    }));
                }
                // A composite id's part that may be NULL compared NULL-safely
                // (I6c): then NULL only where an element is.
                let nullable = self.elem_nullable(ea);
                let same = super::same_identity(a.clone(), b.clone(), &nullable, equal)
                    .expect("an identity has columns");
                if !nullable.contains(&true) {
                    return Ok(same);
                }
                let absent = super::or_all(vec![
                    super::null_test(&elem_presence(a, ea), true),
                    super::null_test(&elem_presence(b, eb), true),
                ]);
                Ok(RenderExpr::Case(RenderCase {
                    expr: None,
                    when_then: vec![(absent, RenderExpr::Literal(Literal::Null))],
                    else_expr: Some(Box::new(same)),
                }))
            }
            _ => unsupported("an operator over nodes or relationships of a list"),
        }
    }

    /// Whether `e` is a map, or a list holding maps (S7e3).
    pub(super) fn holds_maps(&self, e: &LogicalExpr) -> bool {
        fn holds(k: &Kind) -> bool {
            match k {
                Kind::Map(_) => true,
                Kind::List(k) => holds(k),
                _ => false,
            }
        }
        holds(&self.kind(e))
    }

    /// Whether `e` is a list's node or relationship, or a list holding them.
    pub(super) fn holds_elements(&self, e: &LogicalExpr) -> bool {
        fn holds(k: &Kind) -> bool {
            match k {
                Kind::Element(_) => true,
                Kind::List(k) => holds(k),
                _ => false,
            }
        }
        holds(&self.kind(e))
    }

    /// Whether `e` itself is a map, or a list of them (at any list
    /// depth), one of whose entries holds a node or relationship
    /// (`Kind::Element` recursion, #1378c): returned whole where no
    /// rendering seam reaches it (`collect({n: a})`, `ms[0]`,
    /// `head(collect({n: a}))`: its tuples would print), so the final
    /// RETURN refuses it loudly. A map nested inside a scalar (a
    /// `keys()` of it) is not this shape.
    pub(super) fn is_map_holding_elements_whole(&self, e: &LogicalExpr) -> bool {
        fn entry(k: &Kind) -> bool {
            match k {
                Kind::Element(_) => true,
                Kind::List(inner) => entry(inner),
                Kind::Map(entries) => entries.iter().any(|(_, v)| entry(v)),
                _ => false,
            }
        }
        fn whole(k: &Kind) -> bool {
            match k {
                Kind::Map(entries) => entries.iter().any(|(_, v)| entry(v)),
                Kind::List(inner) => whole(inner),
                _ => false,
            }
        }
        whole(&self.kind(e))
    }

    /// Whether `e` contains a map holding a node list (#1378b), at any
    /// depth: a map literal, or a carried map, one of whose entries is a
    /// list of nodes or relationships. With `any_element`, a map holding
    /// any node or relationship in one (a direct value included). Such a
    /// map read whole anywhere other than a RETURN item loses its
    /// elements' kind (its tuples would print), so its other consumers
    /// refuse it loudly (never silent wrong).
    pub(super) fn contains_map_holding_elements(&self, e: &LogicalExpr, any_element: bool) -> bool {
        fn holds(k: &Kind) -> bool {
            match k {
                Kind::Element(_) => true,
                Kind::List(inner) => holds(inner),
                Kind::Map(entries) => entries.iter().any(|(_, v)| holds(v)),
                _ => false,
            }
        }
        fn is_list_of_elements(k: &Kind) -> bool {
            match k {
                Kind::List(inner) => holds(inner),
                _ => false,
            }
        }
        let mut found = false;
        crate::bound_plan::expr::visit(e, &mut |x| {
            if found {
                return;
            }
            let Kind::Map(entries) = self.kind(x) else {
                return;
            };
            found = if any_element {
                entries.iter().any(|(_, k)| holds(k))
            } else {
                entries.iter().any(|(_, k)| is_list_of_elements(k))
            };
        });
        found
    }

    /// Why a map literal's entries must be refused (#1378b, #1378c), or
    /// `None`: a node list that may be NULL (its held `[]` would read
    /// as the empty list in the map), or a map inside the value holding
    /// elements (its key read back would lose their kind). A node list
    /// of one shape, never NULL, and a direct node or relationship of
    /// one shape are allowed: the map holds its tuples internally and
    /// renders their values at the final RETURN (and a read-back
    /// `m.k` is typed by the entry's kind, `lower/mod.rs`
    /// `map_rendered_value`).
    pub(super) fn map_entries_refusal(
        &self,
        entries: &[(String, LogicalExpr)],
        items: &Items,
    ) -> Result<Option<String>, LowerError> {
        for (_, v) in entries {
            if self.contains_map_holding_elements(v, true) {
                return Ok(Some(
                    "a map of nodes or relationships of a list".to_string(),
                ));
            }
            match self.kind(v) {
                Kind::List(_) if self.holds_elements(v) => {
                    if null_list::null_as_empty() {
                        let may_null = match self.list_null(v, items)? {
                            null_list::ListNull::Never => false,
                            null_list::ListNull::When(_) => true,
                            null_list::ListNull::Unknown => !self.never_null_element_list(v),
                        };
                        if may_null {
                            return Ok(Some(
                                "a list of nodes or relationships that may be NULL as a map value"
                                    .to_string(),
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(None)
    }

    /// `value` for an element, NULL where the element tuple `t` is NULL.
    fn elem_unless_null(
        &self,
        t: &RenderExpr,
        elem: &Elem,
        value: Literal,
    ) -> Result<RenderExpr, LowerError> {
        self.elem_unless_null_expr(t, elem, RenderExpr::Literal(value))
    }

    /// `value` for an element, NULL where the element tuple `t` is NULL.
    fn elem_unless_null_expr(
        &self,
        t: &RenderExpr,
        elem: &Elem,
        value: RenderExpr,
    ) -> Result<RenderExpr, LowerError> {
        let id = self.elem_identity(t, elem)?;
        Ok(RenderExpr::Case(RenderCase {
            expr: None,
            when_then: vec![(
                super::null_test(&elem_presence(&id, elem), true),
                RenderExpr::Literal(Literal::Null),
            )],
            else_expr: Some(Box::new(value)),
        }))
    }

    /// `a + b` where one side is a list: the lists concatenated, a value
    /// appended or prepended as a list of itself; NULL with NULL. `None`
    /// when neither side is known to be a list (the emitter decides).
    /// ClickHouse's `plus` of arrays adds them element by element.
    /// `held`: as an operation that knows its NULL takes it, its lists
    /// held, NULL (`[]`) where either is (`null_list.rs`).
    pub(super) fn list_addition(
        &self,
        a: &LogicalExpr,
        b: &LogicalExpr,
        items: &Items,
        held: bool,
    ) -> Result<Option<RenderExpr>, LowerError> {
        let (ka, kb) = (self.kind(a), self.kind(b));
        if !matches!(ka, Kind::List(_)) && !matches!(kb, Kind::List(_)) {
            return Ok(None);
        }
        if ka == Kind::Null || kb == Kind::Null {
            return Ok(Some(RenderExpr::Literal(Literal::Null)));
        }
        // Lists of elements of one label or definition only (their tuples
        // are of one type); a node appended is NULL when it is NULL.
        if (self.holds_elements(a) || self.holds_elements(b)) && !(one_shape(&ka) && ka == kb) {
            return unsupported(
                "`+` of lists of nodes or relationships of different labels or types, \
                 or with a value",
            );
        }
        let mut args = Vec::new();
        for (e, k) in [(a, ka), (b, kb)] {
            args.push(match k {
                // `[1] + NULL` is NULL, and a ClickHouse array cannot be:
                // only a value that is never NULL is appended.
                Kind::Scalar | Kind::Boolean
                    if !matches!(e, LogicalExpr::Literal(l) if *l != lx::Literal::Null) =>
                {
                    return unsupported("`+` of a list and a value that may be NULL");
                }
                Kind::Scalar | Kind::Boolean => RenderExpr::List(vec![self.element(e, items)?]),
                // A list, or a value that must be one (ClickHouse refuses
                // to concatenate anything else).
                _ if held => self.held_list(e, items)?,
                _ => self.expr(e, items)?,
            });
        }
        let concat = RenderExpr::ScalarFnCall(ScalarFnCall {
            name: current_function_mapper().array_concat().to_string(),
            args,
        });
        if !held {
            return Ok(Some(concat));
        }
        // NULL (held as `[]`, `null_list.rs`) where either list is.
        let mut parts = Vec::new();
        for x in [a, b] {
            if matches!(self.kind(x), Kind::List(_)) {
                parts.push(self.list_null(x, items)?);
            }
        }
        if parts
            .iter()
            .any(|p| matches!(p, null_list::ListNull::When(_)))
            && parts.contains(&null_list::ListNull::Unknown)
        {
            return unsupported(
                "`+` of a list that may be NULL and a list not known to be NULL or not",
            );
        }
        Ok(Some(match null_list::ListNull::any(parts) {
            null_list::ListNull::When(c) => null_list::empty_unless(c, concat),
            _ => concat,
        }))
    }

    /// `a = b` / `a <> b` between two nodes or two relationships: equal only
    /// when they have the same label (type) and identity.
    fn identity_comparison(
        &self,
        a: VarId,
        b: VarId,
        equal: bool,
    ) -> Result<RenderExpr, LowerError> {
        let labels = |v: VarId| match self.scans.get(&v) {
            Some(Scan::Node { label, .. }) => Some(vec![label.clone()]),
            Some(Scan::Labels { arms, .. }) => Some(arms.iter().map(|(l, _)| l.clone()).collect()),
            _ => None,
        };
        if let (Some(la), Some(lb)) = (labels(a), labels(b)) {
            if la.len() > 1 || lb.len() > 1 {
                return self.labeled_identity_comparison(a, b, &la, &lb, equal);
            }
        }
        let same_kind = match (self.scans.get(&a), self.scans.get(&b)) {
            // An element that matches nothing: the relation has no rows.
            (Some(Scan::Impossible), _) | (_, Some(Scan::Impossible)) => {
                return Ok(RenderExpr::Literal(Literal::Null))
            }
            (Some(Scan::Rels { .. }), Some(Scan::Rel { .. } | Scan::Rels { .. }))
            | (Some(Scan::Rel { .. }), Some(Scan::Rels { .. })) => {
                return self.defined_identity_comparison(a, b, equal)
            }
            (Some(Scan::Node { label: x, .. }), Some(Scan::Node { label: y, .. })) => x == y,
            // One type can have several edge definitions (one per endpoint
            // label pair, each its own table): only rows of the same
            // definition can be the same relationship.
            (Some(Scan::Rel { schema: x, .. }), Some(Scan::Rel { schema: y, .. })) => {
                std::ptr::eq(*x, *y)
            }
            _ => false,
        };
        if !same_kind {
            return self.unless_null(&[a, b], RenderExpr::Literal(Literal::Boolean(!equal)));
        }
        let (Some(ca), Some(cb)) = (self.identity(a)?, self.identity(b)?) else {
            return Ok(RenderExpr::Literal(Literal::Null));
        };
        // A composite id's part that may be NULL compared NULL-safely (I6c):
        // then NULL only where an element is.
        let nullable = self.identity_nullable(a);
        let same = super::same_identity(ca, cb, &nullable, equal).expect("an identity has columns");
        match nullable.contains(&true) {
            true => self.unless_null(&[a, b], same),
            false => Ok(same),
        }
    }

    /// `a = b` / `a <> b` between relationships, one of several possible
    /// types or label pairs: equal when they have the same definition (type,
    /// labels of the stored ends) and identity. Past a definition's own arity
    /// a union's identity is NULL in both, so it compares NULL-safely.
    fn defined_identity_comparison(
        &self,
        a: VarId,
        b: VarId,
        equal: bool,
    ) -> Result<RenderExpr, LowerError> {
        let texts = self.definition_texts(a, b);
        let (ia, ib) = (
            self.definition_identity(a, &texts)?,
            self.definition_identity(b, &texts)?,
        );
        // Where an `edge_id` part may be NULL in a relationship, two-valued
        // (I6d: a NULL part against a value is not NULL).
        let nullable = self.nullable_edge_id(a, b);
        let same: Vec<RenderExpr> = ia
            .into_iter()
            .zip(ib)
            .enumerate()
            .map(|(i, (x, y))| match (i < 3, nullable) {
                (true, _) => RenderExpr::OperatorApplicationExp(super::eq(x, y)),
                (false, true) => super::same_part(x, y, true),
                (false, false) => RenderExpr::OperatorApplicationExp(super::not_distinct(x, y)),
            })
            .collect();
        let same = super::and_all(same).expect("a definition has columns");
        let value = if equal {
            same
        } else {
            RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: lx::Operator::Not,
                operands: vec![same],
            })
        };
        self.unless_null(&[a, b], value)
    }

    /// `a = b` / `a <> b` between nodes, one of several possible labels:
    /// equal when they have the same label and id. A label column and a
    /// table's constant label compare as values, so an OPTIONAL MATCH's
    /// NULL node compares as NULL.
    fn labeled_identity_comparison(
        &self,
        a: VarId,
        b: VarId,
        la: &[String],
        lb: &[String],
        equal: bool,
    ) -> Result<RenderExpr, LowerError> {
        if !la.iter().any(|l| lb.contains(l)) {
            return self.unless_null(&[a, b], RenderExpr::Literal(Literal::Boolean(!equal)));
        }
        let label = |v: VarId, labels: &[String]| -> Result<RenderExpr, LowerError> {
            match labels {
                [one] => self.unless_null(
                    &[v],
                    RenderExpr::Literal(Literal::String(
                        crate::utils::sql_literal::value_as_cypher_text(one),
                    )),
                ),
                _ => self.physical(v, super::LABEL_COLUMN),
            }
        };
        let (Some(ia), Some(ib)) = (self.id_columns(a)?, self.id_columns(b)?) else {
            return Ok(RenderExpr::Literal(Literal::Null));
        };
        if ia.len() != ib.len() {
            return unsupported("comparing nodes whose ids have different arities (S8)");
        }
        // A node of one label compared with one of several: its id as theirs
        // holds it (I2).
        let mixed = |v: VarId| matches!(self.scans.get(&v), Some(Scan::Labels { .. }));
        let held = |labels: &[String], ids: Vec<RenderExpr>, other: VarId| match labels {
            [one] if mixed(other) => ids
                .into_iter()
                .enumerate()
                .map(|(i, id)| self.as_held(one, i, id))
                .collect(),
            _ => ids,
        };
        let (ia, ib) = (held(la, ia, b), held(lb, ib, a));
        // The id parts that may be NULL on either side compared NULL-safely
        // (I6c), its label not.
        let parts = |v: VarId| -> Vec<bool> {
            let n = self.identity_nullable(v);
            match self.scans.get(&v) {
                Some(Scan::Labels { .. }) => n.into_iter().skip(1).collect(),
                _ => n,
            }
        };
        let (na, nb) = (parts(a), parts(b));
        let nullable: Vec<bool> = std::iter::once(false)
            .chain((0..ia.len()).map(|i| na.get(i) == Some(&true) || nb.get(i) == Some(&true)))
            .collect();
        let mut left = vec![label(a, la)?];
        left.extend(ia);
        let mut right = vec![label(b, lb)?];
        right.extend(ib);
        let same =
            super::same_identity(left, right, &nullable, equal).expect("an identity has columns");
        match nullable.contains(&true) {
            true => self.unless_null(&[a, b], same),
            false => Ok(same),
        }
    }

    /// The condition of each `WHEN` of `c` (`None`: it never matches). Of a
    /// simple CASE, `CASE x WHEN w …` is `CASE WHEN x = w …`: three-valued,
    /// a NULL never matches (ClickHouse's `caseWithExpression` takes NULL for
    /// equal to NULL, #1412).
    pub(super) fn case_conditions(
        &self,
        c: &LogicalCase,
        items: &Items,
    ) -> Result<Vec<Option<RenderExpr>>, LowerError> {
        let null = |e: &LogicalExpr| matches!(e, LogicalExpr::Literal(lx::Literal::Null));
        c.when_then
            .iter()
            .map(|(w, _)| match c.expr.as_deref() {
                None => self.expr(w, items).map(Some),
                Some(x) if null(x) || null(w) => Ok(None),
                // `CASE b WHEN 1 …` of a boolean and a number or a string
                // (or the other way): never equal (ClickHouse would compare
                // them as numbers, #1470).
                Some(x) if self.apart(x, w) => {
                    // Still lowered: what is refused in it stays refused.
                    self.expr(w, items)?;
                    Ok(None)
                }
                Some(x) => self
                    .expr(
                        &LogicalExpr::OperatorApplicationExp(LOp {
                            operator: lx::Operator::Equal,
                            operands: vec![x.clone(), w.clone()],
                        }),
                        items,
                    )
                    .map(Some),
            })
            .collect()
    }

    fn case(&self, c: &LogicalCase, items: &Items) -> Result<RenderExpr, LowerError> {
        self.case_held(c, false, items)
    }

    /// A CASE; `held`: of lists whose NULL travels beside it (a WITH's
    /// `{v}__null`, a reader of its source: `null_list.rs`), its NULL results
    /// the empty list, as ClickHouse holds a NULL list (an array is never
    /// NULL; a `Variant` of one no array function takes). Elsewhere a NULL
    /// stays NULL (a list of them, a map's value, …).
    pub(super) fn case_held(
        &self,
        c: &LogicalCase,
        held: bool,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let lists = held
            && c.when_then
                .iter()
                .map(|(_, t)| t)
                .chain(c.else_expr.as_deref())
                .any(|t| matches!(self.kind(t), Kind::List(_)));
        // A list literal of several items may be of several types (a
        // `Variant`), which ClickHouse converts no `[]` to: then the empty
        // list of its type.
        let empty = match c
            .when_then
            .iter()
            .map(|(_, t)| t)
            .chain(c.else_expr.as_deref())
            .find(|t| matches!(t, LogicalExpr::List(xs) if xs.len() > 1))
        {
            Some(t) if lists => null_list::empty_like(&self.expr(t, items)?),
            _ => RenderExpr::List(Vec::new()),
        };
        let result = |t: &LogicalExpr| -> Result<RenderExpr, LowerError> {
            match t {
                LogicalExpr::Literal(lx::Literal::Null) if lists => Ok(empty.clone()),
                // A list result held too (a NULL one as `[]`).
                t if lists && matches!(self.kind(t), Kind::List(_)) => self.held_list(t, items),
                t => self.expr(t, items),
            }
        };
        let mut when_then = Vec::new();
        for (condition, (_, t)) in self
            .case_conditions(c, items)?
            .into_iter()
            .zip(&c.when_then)
        {
            let t_sql = result(t)?;
            if let Some(w_sql) = condition {
                when_then.push((w_sql, t_sql));
            }
        }
        let else_expr = match &c.else_expr {
            Some(e) => Some(Box::new(result(e)?)),
            None if lists => Some(Box::new(empty.clone())),
            None => None,
        };
        if when_then.is_empty() {
            return Ok(else_expr.map_or(RenderExpr::Literal(Literal::Null), |e| *e));
        }
        Ok(RenderExpr::Case(RenderCase {
            expr: None,
            when_then,
            else_expr,
        }))
    }

    /// A bare variable: a projected item, a node / relationship identity, or
    /// a comprehension / reduce variable (printed by its generated name).
    pub(super) fn variable(&self, name: &str, items: &Items) -> Result<RenderExpr, LowerError> {
        let Some(v) = parse_var(name) else {
            return unsupported("an unbound variable");
        };
        if let Some(item) = items.get(&v) {
            return Ok(item.clone());
        }
        let b = self.binding(v);
        match (&b.kind, &b.source) {
            // A walk's relationships as a list's elements (`elements.rs`).
            (
                BindingKind::Rel {
                    length: Some(_), ..
                },
                _,
            ) if self.walk_rel_elem(v).is_some() => {
                let Some(Scan::Path { reversed, .. }) = self.scans.get(&v) else {
                    return unsupported(format!("internal: {v} is not a path relation"));
                };
                Ok(RenderExpr::Raw(self.walk_tuples_of(v, false, *reversed)?))
            }
            (
                BindingKind::Rel {
                    length: Some(_), ..
                },
                _,
            ) => unsupported(
                "a variable-length relationship's list other than as a RETURN / WITH item or in \
                 size() (S7 lists)",
            ),
            // As a list's element (`elements.rs`): where an element is
            // read is decided by its kind (`holds_elements`).
            (BindingKind::Node { .. } | BindingKind::Rel { .. }, _)
                if self.elem_of(v).is_some() =>
            {
                self.elem_tuple(v)
            }
            (BindingKind::Node { .. } | BindingKind::Rel { .. }, _) => {
                unsupported("a node or relationship as a value (in a list, collect(), CASE …)")
            }
            // A comprehension's parameter: its name as written, which the
            // emitter does not read as a node (a bare `TableAlias` compared
            // with another is taken as a node identity, `x.id = y.id`).
            (BindingKind::Value, BindingSource::Local)
                if self.local_kinds.borrow().contains_key(&v) =>
            {
                Ok(RenderExpr::Raw(name.to_string()))
            }
            (BindingKind::Value, BindingSource::Local) => {
                Ok(RenderExpr::TableAlias(TableAlias(name.to_string())))
            }
            (BindingKind::Path, _) => {
                unsupported("a path other than as a RETURN / WITH item or in length() (S7 lists)")
            }
            (BindingKind::Value, _) if self.graph_values.contains_key(&v) => unsupported(
                "a carried list of nodes or relationships other than as an item or in size() \
                 (S7 lists)",
            ),
            (BindingKind::Value, _) => match self.values.get(&v) {
                Some(e) => Ok(e.clone()),
                // `head(collect({…}))`: its keys only (S11o8).
                None if self.map_keys.contains_key(&v) => {
                    unsupported("a collected map other than by its keys")
                }
                None => unsupported("an UNWIND value (S7)"),
            },
        }
    }

    /// The node or relationship a bare variable expression names (not a
    /// variable-length relationship: that is a list).
    pub(super) fn entity(&self, e: &LogicalExpr) -> Option<VarId> {
        match e {
            LogicalExpr::TableAlias(lx::TableAlias(n)) => parse_var(n).filter(|v| {
                matches!(
                    self.binding(*v).kind,
                    BindingKind::Node { .. } | BindingKind::Rel { length: None, .. }
                )
            }),
            _ => None,
        }
    }

    /// The path a bare variable expression names.
    fn path_var(&self, args: &[LogicalExpr]) -> Option<VarId> {
        match args {
            [LogicalExpr::TableAlias(lx::TableAlias(n))] => {
                parse_var(n).filter(|v| matches!(self.binding(*v).kind, BindingKind::Path))
            }
            _ => None,
        }
    }

    /// `length(p)`: the path's fixed relationships, plus the hops of each
    /// variable-length one. NULL for a path an OPTIONAL MATCH did not match.
    pub(super) fn path_length(&self, p: VarId) -> Result<RenderExpr, LowerError> {
        let length = self.ungrouped_path_length(p)?;
        // A path a grouping RETURN returns: any of its group's (the path,
        // the group's key, determines it), all of it one aggregate.
        Ok(match self.grouped_paths.contains(&p) {
            true => RenderExpr::Raw(
                current_function_mapper().any_non_null(&render_expr_to_sql_plain(&length), false),
            ),
            false => length,
        })
    }

    /// Refuses reading the nodes or relationships of a path a grouping
    /// RETURN returns (its ORDER BY): their columns are not the group's.
    pub(super) fn ungrouped_elements(&self, p: VarId) -> Result<(), LowerError> {
        if self.grouped_paths.contains(&p) {
            return unsupported(
                "the nodes or relationships of a path a DISTINCT or aggregating RETURN \
                 returns, in its ORDER BY",
            );
        }
        Ok(())
    }

    fn ungrouped_path_length(&self, p: VarId) -> Result<RenderExpr, LowerError> {
        let Some(elements) = self.paths.get(&p) else {
            return unsupported(format!("internal: path {p} has no elements"));
        };
        let mut fixed = 0;
        let mut terms = Vec::new();
        for r in &elements.rels {
            match self.scans.get(r) {
                Some(Scan::Rel { .. } | Scan::Rels { .. }) => fixed += 1,
                Some(Scan::Path { .. }) => terms.push(self.physical(*r, "hop_count")?),
                // The relation has no rows (or the OPTIONAL MATCH no match).
                Some(Scan::Impossible) => return Ok(RenderExpr::Literal(Literal::Null)),
                _ => return unsupported(format!("internal: {r} is not a relationship scan")),
            }
        }
        if fixed > 0 || terms.is_empty() {
            terms.push(RenderExpr::Literal(Literal::Integer(fixed)));
        }
        let length = terms
            .into_iter()
            .reduce(|a, b| {
                RenderExpr::OperatorApplicationExp(OperatorApplication {
                    operator: lx::Operator::Addition,
                    operands: vec![a, b],
                })
            })
            .expect("a term");
        if !self.binding(p).nullable {
            return Ok(length);
        }
        let nullable: Vec<VarId> = elements
            .nodes
            .iter()
            .chain(&elements.rels)
            .copied()
            .filter(|v| self.binding(*v).nullable)
            .collect();
        if nullable.is_empty() {
            // Every element is bound before; whether the path matched is not
            // in any column.
            return unsupported("the length of an OPTIONAL path of bound elements");
        }
        self.unless_null(&nullable, length)
    }

    /// A list of nodes or relationships built so that it is never NULL: a
    /// path's nodes / relationships (of a path no OPTIONAL MATCH leaves
    /// NULL), a variable-length relationship's list, `collect()`, a list
    /// literal, their concatenation, or a WITH item of one. (A
    /// comprehension over a list that may be NULL, `split(NULL)`, is NULL in
    /// Cypher but an array here: S11b review.)
    fn never_null_element_list(&self, e: &LogicalExpr) -> bool {
        match e {
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let Some(v) = parse_var(n) else {
                    return false;
                };
                match &self.binding(v).kind {
                    BindingKind::Rel {
                        length: Some(_), ..
                    } => !self.binding(v).nullable,
                    _ => self
                        .projected
                        .get(&v)
                        .is_some_and(|x| self.never_null_element_list(x)),
                }
            }
            LogicalExpr::ScalarFnCall(f) => {
                self.path_part(f).is_some()
                    || subquery_var(e).is_some_and(|v| {
                        self.subqueries
                            .iter()
                            .any(|s| s.var == v && matches!(s.kind, SubqueryKind::Collect(_)))
                    })
            }
            LogicalExpr::AggregateFnCall(f) => f.name.eq_ignore_ascii_case("collect"),
            LogicalExpr::List(_) => true,
            // A CASE of them: never NULL only where every branch is (a
            // NULL or missing branch makes it NULL).
            LogicalExpr::Case(c) => {
                c.when_then
                    .iter()
                    .all(|(_, t)| self.never_null_element_list(t))
                    && c.else_expr
                        .as_deref()
                        .is_some_and(|x| self.never_null_element_list(x))
            }
            // A slice of one: never NULL where its list and bounds are.
            LogicalExpr::ArraySlicing { array, from, to } => {
                self.never_null_element_list(array)
                    && [from.as_deref(), to.as_deref()]
                        .into_iter()
                        .flatten()
                        .all(|b| {
                            matches!(
                                self.scalar_null(b, &HashMap::new()),
                                Ok(null_list::ListNull::Never)
                            )
                        })
            }
            LogicalExpr::OperatorApplicationExp(op) | LogicalExpr::Operator(op)
                if op.operator == lx::Operator::Addition =>
            {
                op.operands.iter().all(|o| {
                    matches!(self.kind(o), Kind::Element(_)) || self.never_null_element_list(o)
                })
            }
            _ => false,
        }
    }

    pub(super) fn entity_arg(&self, args: &[LogicalExpr]) -> Option<VarId> {
        match args {
            [only] => self.entity(only),
            _ => None,
        }
    }

    pub(super) fn scalar_fn(&self, f: &LScalar, items: &Items) -> Result<RenderExpr, LowerError> {
        // A value used as a node: of a node, its identity; of anything else,
        // Neo4j's type error (a relationship is no node).
        if f.name == crate::bound_plan::expr::NODE_TIE {
            let [_, value] = f.args.as_slice() else {
                return unsupported("internal: a node tie of other than two operands");
            };
            if !matches!(self.kind(value), Kind::Element(Elem::Node(_))) {
                return unsupported("a value not known to be a node used as a node");
            }
            return self.operator(
                &LOp {
                    operator: lx::Operator::Equal,
                    operands: f.args.clone(),
                },
                items,
                false,
            );
        }
        // `ch.arrayMap` / `ch.arrayFilter` (S11n): seed the lambda
        // parameters' classes from their lists (#1605), as a
        // comprehension's parameter is seeded where `kind` reads it.
        {
            let lname = f.name.to_ascii_lowercase();
            let lname = lname.strip_prefix("ch.").unwrap_or(&lname);
            if matches!(lname, "arraymap" | "arrayfilter") {
                if let [LogicalExpr::Lambda(l), lists @ ..] = f.args.as_slice() {
                    for (param, list) in l.params.iter().zip(lists.iter()) {
                        if let Some(x) = parse_var(param) {
                            self.seed_binder_class(x, list);
                        }
                    }
                }
            }
        }
        // `nodes()` of a host segment's re-exported node-id list (#1585
        // slice 2) is the list itself.
        if f.name.eq_ignore_ascii_case("nodes") {
            if let [arg @ LogicalExpr::TableAlias(lx::TableAlias(n))] = f.args.as_slice() {
                if parse_var(n).is_some_and(|v| {
                    self.segment_types.get(&v)
                        == Some(&crate::bound_plan::types::SegType::List(Box::new(
                            crate::bound_plan::types::SegType::Int,
                        )))
                }) {
                    return self.expr(arg, items);
                }
            }
        }
        if let Some((how, x, body, list)) = comprehension(f) {
            return self.comprehension(how, x, body, list, items, false);
        }
        // `size()` of a path's list: from the path's structure (`value.rs`).
        // `length()` of a path's nodes / relationships is their size: Neo4j
        // 4 read it so and the legacy pipeline answers it (Neo4j 5 refuses
        // it). Of a variable-length relationship's list both refuse it.
        if let [arg] = f.args.as_slice() {
            let size = f.name.eq_ignore_ascii_case("size");
            if size || f.name.eq_ignore_ascii_case("length") {
                if let Some(g) = self.graph_ref(arg) {
                    use super::value::GraphRef;
                    if size || matches!(g, GraphRef::Nodes(_) | GraphRef::Rels(_)) {
                        return self.graph_size(g);
                    }
                }
            }
        }
        if self.path_elem(f).is_some() {
            return self.path_tuples(f);
        }
        if let [arg] = f.args.as_slice() {
            if let (Kind::Element(elem), false) = (self.kind(arg), self.entity(arg).is_some()) {
                let t = self.expr(arg, items)?;
                return match (f.name.to_ascii_lowercase().as_str(), &elem) {
                    // `labels()` of a NULL element is NULL, and a ClickHouse
                    // array cannot be.
                    ("type", Elem::Rel { rel_type, .. }) => self.elem_unless_null(
                        &t,
                        &elem,
                        Literal::String(crate::utils::sql_literal::value_as_cypher_text(rel_type)),
                    ),
                    ("label", Elem::Node(label)) => self.elem_unless_null(
                        &t,
                        &elem,
                        Literal::String(crate::utils::sql_literal::value_as_cypher_text(label)),
                    ),
                    ("labels", Elem::Node(label)) => {
                        self.elem_unless_null_expr(&t, &elem, self.node_labels(label))
                    }
                    _ => unsupported(format!("{}() of a node or relationship of a list", f.name)),
                };
            }
        }
        if let Some(p) = self.path_var(&f.args) {
            return match f.name.to_ascii_lowercase().as_str() {
                "length" => self.path_length(p),
                _ => unsupported(format!(
                    "{}() of a path other than as a RETURN / WITH item or in size() (S7 lists)",
                    f.name
                )),
            };
        }
        if let Some(v) = self.entity_arg(&f.args) {
            let lower = f.name.to_ascii_lowercase();
            return match (lower.as_str(), self.scans.get(&v)) {
                // An element that matches nothing is NULL (a MATCH of it has
                // no rows; an OPTIONAL MATCH leaves it NULL): so is any
                // function of it, but its value type, which is "NULL".
                ("valuetype", Some(Scan::Impossible)) => {
                    Ok(RenderExpr::Literal(Literal::String("NULL".to_string())))
                }
                (_, Some(Scan::Impossible)) => Ok(RenderExpr::Literal(Literal::Null)),
                // `id(n)` of a node as a value is its key (S11l, user
                // 2026-10-11), as an `id(n)` RETURN item is over HTTP and in
                // the library (Bolt encodes a RETURN item's: the result
                // shape). Compared with another `id()`, the elements are
                // (`Self::operator`).
                ("id", Some(Scan::Node { .. })) => self.identity_value(v),
                // A relationship's id is Bolt's number for it (user
                // 2026-10-11), which only the server computes: an `id(r)`
                // RETURN item (`ResultKind::ElementIdNumber`), or compared
                // with another `id()`.
                ("id", Some(Scan::Rels { .. })) => {
                    unsupported("id() of a relationship of several types or definitions")
                }
                ("id", Some(Scan::Rel { .. })) => unsupported(
                    "id() of a relationship other than as a RETURN item or compared with another \
                     id()",
                ),
                // Bolt's number for it too (I5b): the element id, which only
                // the server computes the number of.
                ("id", _) => unsupported(
                    "id() of a node of several labels other than as a RETURN item, in ORDER BY \
                     or in a comparison",
                ),
                ("elementid", _) => unsupported("elementId()"),
                ("type", Some(Scan::Rel { rel_type, .. })) => self.unless_null(
                    &[v],
                    RenderExpr::Literal(Literal::String(
                        crate::utils::sql_literal::value_as_cypher_text(rel_type),
                    )),
                ),
                // NULL where an OPTIONAL MATCH left it NULL.
                ("type", Some(Scan::Rels { .. })) => self.physical(v, super::REL_TYPE),
                // NULL for an unmatched node, and a ClickHouse array cannot
                // be NULL.
                ("labels", Some(Scan::Node { .. } | Scan::Labels { .. }))
                    if self.binding(v).nullable =>
                {
                    unsupported("labels() of a node an OPTIONAL MATCH may leave NULL")
                }
                // A node's label, then the union labels it carries.
                ("labels", Some(Scan::Labels { arms, .. })) => {
                    let column = self.physical(v, super::LABEL_COLUMN)?;
                    let when_then: Vec<(RenderExpr, RenderExpr)> = arms
                        .iter()
                        .filter(|(l, _)| !self.schema.union_labels_of(l).is_empty())
                        .map(|(l, _)| {
                            (
                                RenderExpr::Literal(Literal::String(
                                    crate::utils::sql_literal::value_as_cypher_text(l),
                                )),
                                self.node_labels(l),
                            )
                        })
                        .collect();
                    let own = RenderExpr::List(vec![column.clone()]);
                    Ok(match when_then.is_empty() {
                        true => own,
                        false => RenderExpr::Case(RenderCase {
                            expr: Some(Box::new(column)),
                            when_then,
                            else_expr: Some(Box::new(own)),
                        }),
                    })
                }
                ("labels", Some(Scan::Node { label, .. })) => Ok(self.node_labels(label)),
                // `label(n)` (a ClickGraph function, as the legacy pipeline
                // reads it): a node's one label as a string, NULL where an
                // OPTIONAL MATCH left it NULL (P-4c S11d).
                ("label", Some(Scan::Labels { .. })) => self.physical(v, super::LABEL_COLUMN),
                ("label", Some(Scan::Node { label, .. })) => self.unless_null(
                    &[v],
                    RenderExpr::Literal(Literal::String(
                        crate::utils::sql_literal::value_as_cypher_text(label),
                    )),
                ),
                _ => unsupported(format!("{}() of a node or relationship", f.name)),
            };
        }
        // `head` / `last` / `tail` / `reverse` of a list of nodes or
        // relationships, at any depth (#1378 residual, `reverse` #1378b):
        // the held list read as a subscript / slice of it is (S15b). Of one
        // element, `bs[0]`'s bounds-checked tuple-or-NULLs
        // (`arrayElementOrNull` of an empty tuple list reads slot
        // defaults); of a list of them, the held list's element (NULL out
        // of range held as `[]`, told by `list_null`); `tail` the slice
        // from the second element, `reverse` the held list reversed.
        // Both spellings are the emitter's (`head`/`last`/`tail`/`reverse`
        // map to them in every dialect).
        if let [arg] = f.args.as_slice() {
            let lower = f.name.to_ascii_lowercase();
            if matches!(lower.as_str(), "head" | "last" | "tail" | "reverse")
                && matches!(self.kind(arg), Kind::List(_))
                && self.holds_elements(arg)
            {
                let held = self.held_list(arg, items)?;
                let element = matches!(
                    self.kind(arg),
                    Kind::List(inner) if matches!(*inner, Kind::Element(_))
                );
                if lower == "tail" || lower == "reverse" || !element {
                    return Ok(RenderExpr::ScalarFnCall(ScalarFnCall {
                        name: f.name.clone(),
                        args: vec![held],
                    }));
                }
                let Kind::List(inner) = self.kind(arg) else {
                    unreachable!("guarded by kind")
                };
                let Kind::Element(elem) = *inner else {
                    unreachable!("guarded by kind")
                };
                let layout = self.layout(&elem)?;
                let Some(spelling) = current_function_mapper().lists() else {
                    return unsupported("a list of nodes or relationships in this SQL dialect");
                };
                let held_sql = render_expr_to_sql_plain(&held);
                // Cypher indices: the emitter's subscript is 0-based
                // (`bs[0]` reads element 1; `-1` already reads the last).
                let index = if lower == "head" { 0 } else { -1 };
                let elem_sql = render_expr_to_sql_plain(&RenderExpr::ArraySubscript {
                    array: Box::new(held),
                    index: Box::new(RenderExpr::Literal(Literal::Integer(index))),
                });
                let nulls = (spelling.tuple)(&vec!["NULL".to_string(); layout.count()]);
                let len = current_function_mapper().list_size(&held_sql);
                return Ok(RenderExpr::Raw(format!(
                    "CASE WHEN {len} = 0 THEN {nulls} ELSE {elem_sql} END"
                )));
            }
        }
        // (`length()` takes a path only: Neo4j refuses a list.)
        let size = f.name.eq_ignore_ascii_case("size");
        if !size && f.args.iter().any(|a| self.holds_elements(a)) {
            return unsupported(format!("{}() of nodes or relationships of a list", f.name));
        }
        // `size()` of a map: Neo4j refuses it (a string or a list only).
        if let (true, [arg]) = (f.name.eq_ignore_ascii_case("size"), f.args.as_slice()) {
            match self.kind(arg) {
                Kind::Map(_) => return unsupported("size() of a map"),
                // Of a list, which the dialect may count apart from a
                // string's characters (S12).
                Kind::List(_) => {
                    let list = render_expr_to_sql_plain(&self.held_list(arg, items)?);
                    let size = RenderExpr::Raw(current_function_mapper().list_size(&list));
                    // NULL of a NULL list (held as `[]`, `null_list.rs`).
                    return Ok(match self.list_null(arg, items)? {
                        null_list::ListNull::When(c) => RenderExpr::Case(RenderCase {
                            expr: None,
                            when_then: vec![(c, RenderExpr::Literal(Literal::Null))],
                            else_expr: Some(Box::new(size)),
                        }),
                        _ => size,
                    });
                }
                // Of a proven string: codepoints, not bytes (#1419(b)).
                // ClickHouse `length` of a string counts bytes; a NULL
                // string's `lengthUTF8` is NULL on both versions (live).
                _ if self.proven_string(arg) => {
                    let s = render_expr_to_sql_plain(&self.expr(arg, items)?);
                    return Ok(RenderExpr::Raw(current_function_mapper().string_size(&s)));
                }
                _ => {}
            }
        }
        // A map argument of a temporal or spatial constructor as the
        // emitter reads it (`duration({days: 5})`); any other is a map.
        const CONSTRUCTORS: [&str; 7] = [
            "duration",
            "date",
            "datetime",
            "localdatetime",
            "localtime",
            "time",
            "point",
        ];
        let constructor = CONSTRUCTORS.iter().any(|c| f.name.eq_ignore_ascii_case(c));
        // #1487: a temporal constructor the dialect helper cannot spell is
        // refused here, where the refusal is the pipeline's own
        // `Unsupported` — never a map fed to a parse function, a zone
        // offset silently dropped by `toTime`, or a time value spelled
        // where the dialect has none. The helper's spelling is discarded:
        // an accepted call lowers as the scalar call it was, and the
        // emitter spells its map argument through the same helper.
        {
            let fn_lower = f.name.to_ascii_lowercase();
            let temporal = matches!(
                fn_lower.as_str(),
                "date" | "datetime" | "localdatetime" | "time" | "localtime"
            );
            // `datetime({epochmillis: x})` keeps its identity path.
            let epoch_millis = fn_lower == "datetime"
                && matches!(
                    f.args.as_slice(),
                    [LogicalExpr::MapLiteral(es)]
                        if es.len() == 1 && es[0].0.eq_ignore_ascii_case("epochmillis")
                );
            if temporal && !epoch_millis {
                let time_like = matches!(fn_lower.as_str(), "time" | "localtime");
                let spelling = match f.args.as_slice() {
                    [LogicalExpr::MapLiteral(entries)] => {
                        let pairs = entries
                            .iter()
                            .map(|(k, v)| {
                                Ok((k.clone(), render_expr_to_sql_plain(&self.expr(v, items)?)))
                            })
                            .collect::<Result<Vec<_>, LowerError>>()?;
                        temporal_component_expr(&fn_lower, &pairs, self.options.dialect)
                    }
                    [] if time_like => {
                        temporal_component_expr(&fn_lower, &[], self.options.dialect)
                    }
                    [arg] if time_like => {
                        let pair = vec![(
                            "value".to_string(),
                            render_expr_to_sql_plain(&self.expr(arg, items)?),
                        )];
                        temporal_component_expr(&fn_lower, &pair, self.options.dialect)
                    }
                    _ => Some(String::new()),
                };
                if spelling.is_none() {
                    let what = if matches!(f.args.first(), Some(LogicalExpr::MapLiteral(_))) {
                        format!("{}() of a temporal map in this SQL dialect", f.name)
                    } else {
                        format!("{}() in this SQL dialect", f.name)
                    };
                    return unsupported(what);
                }
            }
        }
        // `keys()` of a map: its keys, in key order (as `main`'s lowering of
        // a map literal gave them).
        if let (true, [arg]) = (f.name.eq_ignore_ascii_case("keys"), f.args.as_slice()) {
            if matches!(self.kind(arg), Kind::Map(_)) {
                let Some(spelling) = current_function_mapper().lists() else {
                    return unsupported("keys() of a map in this SQL dialect");
                };
                let m = render_expr_to_sql_plain(&self.expr(arg, items)?);
                return Ok(RenderExpr::Raw((spelling.map_keys)(&m)));
            }
        }
        // `toString()` of a boolean is `'true'` / `'false'`: ClickHouse holds
        // it as `UInt8` (`'1'`), so it is cast first, as a returned one is
        // (#1470).
        if let (true, [arg]) = (f.name.eq_ignore_ascii_case("tostring"), f.args.as_slice()) {
            // #1068 round 2: `toString()` is an ISO output boundary for a
            // duration written in place; a carried duration there is loud.
            if self.is_duration_expr(arg, 0) {
                return match self.duration_iso_expr(arg, items)? {
                    Some(iso) => Ok(iso),
                    None => unsupported(
                        "toString() of a duration other than as duration({...}), CASE or \
                         coalesce of it (#1068)",
                    ),
                };
            }
            // #1574 option 2: `toString` of a `Variant` NULL is `''`, not
            // NULL (live-proved on 25.8 and 26.7).
            if self.is_variant_unwound(arg) {
                let value = render_expr_to_sql_plain(&self.expr(arg, items)?);
                return Ok(RenderExpr::Raw(
                    current_function_mapper().to_string_or_null(&value),
                ));
            }
            if self.kind(arg) == Kind::Boolean
                && !matches!(arg, LogicalExpr::Literal(lx::Literal::Boolean(_)))
            {
                let value = render_expr_to_sql_plain(&self.expr(arg, items)?);
                return Ok(RenderExpr::ScalarFnCall(ScalarFnCall {
                    name: f.name.clone(),
                    args: vec![RenderExpr::Raw(current_function_mapper().cast_bool(&value))],
                }));
            }
        }
        // #1068 round 2: `duration({...})` production is the interval
        // everywhere inside the query; ISO text is spelled only at the
        // output boundaries (`return_expr`, and `toString()` below).
        if f.name.eq_ignore_ascii_case("duration") {
            if let [LogicalExpr::MapLiteral(entries)] = f.args.as_slice() {
                return Ok(RenderExpr::Raw(self.duration_interval_sql(entries, items)?));
            }
        }
        // A map holding a node list given to a function (#1378b): naming
        // it precisely, before the general map refusal below (`keys()`
        // and the constructors above read such a map by its keys or
        // components, never its values whole).
        if !constructor
            && f.args
                .iter()
                .any(|a| self.contains_map_holding_elements(a, false))
        {
            return unsupported(format!(
                "{}() of a map of nodes or relationships of a list",
                f.name
            ));
        }
        // A map given to another function: its values are held as values of
        // any type.
        let map_arg = |a: &LogicalExpr| !matches!(a, LogicalExpr::MapLiteral(_)) || !constructor;
        if f.args.iter().any(|a| self.holds_maps(a) && map_arg(a)) {
            return unsupported(format!("{}() of a map", f.name));
        }
        // `label()` &co reaching here: refused by name, never passed through
        // as a ClickHouse unknown function (S15h, #1383; fix round 1). Every
        // legitimate arm — an element, an entity scan, a list-element local
        // of element kind — was handled above, and none of the five names
        // exists in either SQL dialect, so nothing reaching this block can
        // execute whatever the argument's kind (scalar, list, parameter, a
        // nested call): all refuse alike.
        let lower_name = f.name.to_ascii_lowercase();
        let non_node = match lower_name.as_str() {
            "label" | "labels" | "id" => Some(format!("{lower_name}() of a non-node")),
            "elementid" => Some("elementId() of a non-node".to_string()),
            "type" => Some("type() of a non-relationship".to_string()),
            _ => None,
        };
        if let Some(why) = non_node {
            return unsupported(why);
        }
        // A list these read is held (a NULL one as `[]`, `null_list.rs`):
        // `head` / `last` of it is NULL; `isEmpty` reads its NULL
        // (`Lowerer::list_fn`).
        let reads_list = matches!(
            f.name.to_ascii_lowercase().as_str(),
            "head" | "last" | "isempty"
        );
        let args = f
            .args
            .iter()
            .map(|a| match a {
                LogicalExpr::MapLiteral(entries) if constructor => self.map_as_is(entries, items),
                a if reads_list && matches!(self.kind(a), Kind::List(_)) => {
                    self.held_list(a, items)
                }
                a => self.expr(a, items),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(RenderExpr::ScalarFnCall(ScalarFnCall {
            name: f.name.clone(),
            args,
        }))
    }

    fn aggregate_fn(&self, f: &LAgg, items: &Items) -> Result<RenderExpr, LowerError> {
        // #1425: inside an aggregate an element tuple is per-row, so its
        // grouped-by-identity slots take no `any()` wrap there (it would
        // nest aggregates); the wrap resumes outside the aggregate.
        let grouped = std::mem::take(&mut *self.grouped_elements.borrow_mut());
        let value = self.aggregate_value(f, items);
        *self.grouped_elements.borrow_mut() = grouped;
        let value = value?;
        // A `collect()` over rows in no order, lowered stable: its values
        // in an order of their own (#1395).
        if f.name.eq_ignore_ascii_case("collect") && self.collect_order.is_none() {
            return self.in_fixed_order(value);
        }
        Ok(value)
    }

    /// The list `l`, collected over rows in no order: in an order fixed by
    /// its values when lowering stable ([`Lowerer::stable`]) a CTE's, as
    /// listed otherwise (the final SELECT is read once).
    pub(super) fn in_fixed_order(&self, l: RenderExpr) -> Result<RenderExpr, LowerError> {
        if !self.stable || self.final_items {
            return Ok(l);
        }
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("collect() read more than once in this SQL dialect");
        };
        Ok(RenderExpr::Raw((spelling.fixed_order)(
            &render_expr_to_sql_plain(&l),
        )))
    }

    fn aggregate_value(&self, f: &LAgg, items: &Items) -> Result<RenderExpr, LowerError> {
        let name = f.name.to_ascii_lowercase();
        // The argument, and whether it is `DISTINCT x`.
        let (arg, distinct) = match f.args.as_slice() {
            [LogicalExpr::OperatorApplicationExp(op) | LogicalExpr::Operator(op)]
                if op.operator == lx::Operator::Distinct && op.operands.len() == 1 =>
            {
                (Some(&op.operands[0]), true)
            }
            [one] => (Some(one), false),
            _ => (None, false),
        };
        // #1397: an eligible per-row collect (`collect_per_row`, completed
        // by `per_row_inner`): the inner segment already holds each
        // source row's list, so this is one `(row, list)` key per source
        // row, flattened once. Covers both plain-collect sites below
        // (generic and element), which eligibility restricted to a
        // direct collect of the UNWIND variable.
        if name == "collect" {
            if let Some(per) = &self.collect_per_row {
                if let (
                    Some(
                        a @ LogicalExpr::TableAlias(crate::query_planner::logical_expr::TableAlias(
                            n,
                        )),
                    ),
                    Some(row),
                    Some(list),
                ) = (arg, &per.outer_row, &per.outer_list)
                {
                    if *n == per.var.name() {
                        let _ = a;
                        let Some(spelling) = current_function_mapper().lists() else {
                            return unsupported("collect() over ordered rows in this SQL dialect");
                        };
                        let sorted = (spelling.ordered_collect)(
                            &render_expr_to_sql_plain(list),
                            &render_expr_to_sql_plain(row),
                            "true",
                        );
                        let flat = format!("arrayFlatten({sorted})");
                        return Ok(RenderExpr::Raw(if distinct {
                            (spelling.distinct)(&flat)
                        } else {
                            flat
                        }));
                    }
                }
            }
        }
        // A nested aggregate in one pipe stage (`collect(collect(bs))`):
        // Cypher refuses it, and inlining the inner aggregate into the
        // outer one's argument emits aggregate-in-aggregate SQL
        // (Code 184). Aggregating over a WITH-carried aggregate result
        // arrives here as a variable reference, not this shape.
        if matches!(arg, Some(LogicalExpr::AggregateFnCall(_))) {
            return unsupported(
                "a nested aggregate (an aggregate function inside another \
                 aggregate's argument in the same query part)",
            );
        }
        // count(p) / count(DISTINCT p) of a path or a path's list
        // (`value.rs`).
        if let (Some(g), "count") = (arg.and_then(|a| self.graph_ref(a)), name.as_str()) {
            return self.count_graph_value(g, distinct);
        }
        // collect() of a mixed path's nodes or relationships, or of a
        // mixed-label list literal (S15a, #1380): the values, never
        // tuples. DISTINCT of them stays loud.
        if let (Some(arg), "collect") = (arg, name.as_str()) {
            if let LogicalExpr::ScalarFnCall(g) = arg {
                if self.path_elem(g).is_none() {
                    if let Some(p) = self.path_part(g) {
                        if distinct {
                            return unsupported(
                                "collect(DISTINCT nodes(p)) or collect(DISTINCT \
                                 relationships(p)) of nodes or relationships of several \
                                 labels or types",
                            );
                        }
                        if !self.binding(p.0).nullable {
                            let g = self
                                .graph_ref(arg)
                                .expect("a path's nodes or relationships");
                            let v = self.graph_value(g)?;
                            // (Of a path nothing matches: no values.)
                            if matches!(v.value, RenderExpr::Literal(Literal::Null)) {
                                return Ok(aggregate_constant(RenderExpr::List(vec![])));
                            }
                            return Ok(RenderExpr::AggregateFnCall(AggregateFnCall {
                                name: f.name.clone(),
                                args: vec![v.value],
                            }));
                        }
                    }
                }
            }
            if matches!(arg, LogicalExpr::List(_)) {
                if let Some((_, value)) = self.mixed_elements_value(arg, items)? {
                    if distinct {
                        return unsupported(
                            "collect(DISTINCT ...) of a list of nodes or relationships \
                             of several labels or types",
                        );
                    }
                    return Ok(RenderExpr::AggregateFnCall(AggregateFnCall {
                        name: f.name.clone(),
                        args: vec![RenderExpr::Raw(value)],
                    }));
                }
            }
        }
        // count(a) / count(DISTINCT a) count identities.
        if let (Some(v), "count") = (arg.and_then(|a| self.entity(a)), name.as_str()) {
            let id = match self.identity(v)? {
                // An element that matches nothing: no values to count.
                None => return Ok(aggregate_constant(RenderExpr::Literal(Literal::Integer(0)))),
                Some(mut cols) if cols.len() == 1 => cols.remove(0),
                // Not DISTINCT: counted where it is not NULL.
                Some(cols) if !distinct && self.presence(v, &cols).len() == 1 => {
                    self.presence(v, &cols).remove(0)
                }
                // Its columns as one value, NULL where the element is (an
                // OPTIONAL MATCH left it NULL: every column, `null_test`):
                // not counted.
                Some(cols) => {
                    let absent = super::null_test(&self.presence(v, &cols), true);
                    let tuple = RenderExpr::ScalarFnCall(ScalarFnCall {
                        name: current_function_mapper().tuple_constructor().to_string(),
                        args: cols,
                    });
                    RenderExpr::Case(RenderCase {
                        expr: None,
                        when_then: vec![(absent, RenderExpr::Literal(Literal::Null))],
                        else_expr: Some(Box::new(tuple)),
                    })
                }
            };
            let arg = if distinct {
                RenderExpr::OperatorApplicationExp(OperatorApplication {
                    operator: lx::Operator::Distinct,
                    operands: vec![id],
                })
            } else {
                id
            };
            return Ok(RenderExpr::AggregateFnCall(AggregateFnCall {
                name: f.name.clone(),
                args: vec![arg],
            }));
        }
        // Aggregating a map that holds a node list (#1378b): a collected
        // such map read whole would print its tuples — loud (a collected
        // map holding a direct element keeps its S11o8 key reads).
        if arg.is_some_and(|a| self.contains_map_holding_elements(a, false)) {
            return unsupported(format!(
                "{}() of a map of nodes or relationships of a list",
                f.name
            ));
        }
        // `min`/`max` of a list of nodes or relationships (#1378b): the
        // least/greatest list by its elements' order keys, present-only
        // (`min_max_list`); held, its NULL told by `list_null` of the
        // aggregate, as a scalar list's is.
        if matches!(name.as_str(), "min" | "max") {
            if let Some(_arg) = arg.filter(|a| self.holds_elements(a)) {
                return match self.min_max_list(f, items)? {
                    Some((_, held)) => Ok(held),
                    None => unsupported(format!("{}() of lists of nodes or relationships", f.name)),
                };
            }
        }
        // A list's node or relationship (`elements.rs`).
        // A map's values are of any type (`Dynamic`): DISTINCT would tell
        // `1` from `1.0`, and they have no order.
        if arg.is_some_and(|a| self.holds_maps(a))
            && (distinct || !matches!(name.as_str(), "collect" | "count"))
        {
            return unsupported(format!("{}() of maps", f.name));
        }
        // (`count(a)` of a node or relationship of the relation counts its
        // identity, below.)
        let mut dialect_count = false;
        if let Some(arg) = arg.filter(|a| name == "collect" || self.entity(a).is_none()) {
            if let Kind::Element(elem) = self.kind(arg) {
                return self.element_aggregate(&name, arg, &elem, distinct, items);
            }
            // count() of a list of nodes or relationships (never NULL: a
            // path an OPTIONAL MATCH may leave NULL carries a value, not
            // tuples): its rows, or its distinct lists by their elements'
            // whole tuples in order, as DISTINCT compares them (P-4c S11b).
            // (Identities alone would merge parallel relationships of a
            // type without `edge_id`, which Neo4j tells apart: review.)
            // (At any depth, #1378 residual: a list of lists of them is
            // present or NULL exactly as a list of them is.)
            if let (Kind::List(_), "count") = (self.kind(arg), name.as_str()) {
                if one_shape(&self.kind(arg)) {
                    // Never NULL (a literal, `collect()`, a pattern
                    // comprehension, a CASE or slice of them): its rows.
                    // NULL where known (a CASE's or slice's NULL branch):
                    // the rows where it is not (S15b, #1378).
                    let null = self.list_null(arg, items)?;
                    // A dialect with NULL lists tells no list's NULL here
                    // (`Unknown`): a list built never NULL counts as one.
                    let never = matches!(null, null_list::ListNull::Never)
                        || (matches!(null, null_list::ListNull::Unknown)
                            && self.never_null_element_list(arg));
                    if never {
                        let list = self.expr(arg, items)?;
                        let value = if distinct {
                            RenderExpr::OperatorApplicationExp(OperatorApplication {
                                operator: lx::Operator::Distinct,
                                operands: vec![list],
                            })
                        } else {
                            list
                        };
                        return Ok(RenderExpr::AggregateFnCall(AggregateFnCall {
                            name: f.name.clone(),
                            args: vec![value],
                        }));
                    }
                    if let null_list::ListNull::When(c) = null {
                        return self.aggregate_present_list(&name, arg, &c, distinct, items);
                    }
                    // A dialect with NULL lists: counted as any other
                    // value below, NULL rows not counted.
                    if !null_list::null_as_empty() {
                        dialect_count = true;
                    }
                }
            }
            // collect() of a list of nodes or relationships that is never
            // NULL: a list of those lists (P-4c S11c, at any depth #1378
            // residual), lowered as any collect() below.
            let collected_list = name == "collect"
                && matches!(self.kind(arg), Kind::List(_))
                && one_shape(&self.kind(arg))
                && self.never_null_element_list(arg);
            // `collect()` of a CASE of element lists or NULL (S15b, any
            // depth): the rows where it is a list, as `collect_list_case`.
            let collected_case = name == "collect"
                && matches!(self.kind(arg), Kind::List(_))
                && one_shape(&self.kind(arg))
                && list_or_null_case(self, arg).is_some();
            if self.holds_elements(arg) && !collected_list && !collected_case && !dialect_count {
                return unsupported(format!("{}() of lists of nodes or relationships", f.name));
            }
        }
        // A list that may be NULL, held as `[]` (`null_list.rs`): its least /
        // greatest of the rows where it is not NULL.
        // (DISTINCT changes no least or greatest.)
        // Of lists that may be NULL (`null_list.rs`): as a value, NULL of a
        // group with no list that is not NULL (a ClickHouse `Variant`); what
        // knows its NULL reads it held (`Lowerer::min_max_list`).
        if let Some((none, held)) = self.min_max_list(f, items)? {
            return Ok(RenderExpr::Case(RenderCase {
                expr: None,
                when_then: vec![(none, RenderExpr::Literal(Literal::Null))],
                else_expr: Some(Box::new(held)),
            }));
        }
        // A list that may be NULL, held as `[]` (`null_list.rs`): counted
        // and collected where its source is not NULL.
        if let (Some(arg), "count" | "collect") = (arg, name.as_str()) {
            // (`collect()` of a CASE of lists or NULL: `collect_list_case`,
            // whose NULL results are of the lists' type.)
            let case = name == "collect" && list_or_null_case(self, arg).is_some();
            if matches!(self.kind(arg), Kind::List(_)) && !self.holds_elements(arg) && !case {
                if let null_list::ListNull::When(c) = self.list_null(arg, items)? {
                    return self.aggregate_present_list(&name, arg, &c, distinct, items);
                }
            }
        }
        // #1574 option 2 (live-proved on 25.8 and 26.7): a `Variant` NULL
        // is counted by `count`/`count(DISTINCT …)` and kept by
        // `groupArray`, so a variant-unwound value is counted present-only
        // and collected present-only. `coalesce`, grouping and DISTINCT
        // read it as NULL already; an ordered `collect()` already
        // conditions on `NOT isNull` below.
        if let (Some(arg), "count" | "collect") = (arg, name.as_str()) {
            if self.is_variant_unwound(arg) {
                let m = current_function_mapper();
                if name == "count" {
                    let value = render_expr_to_sql_plain(&self.expr(arg, items)?);
                    return Ok(RenderExpr::Raw(if distinct {
                        m.count_distinct_non_null(&value)
                    } else {
                        m.count_non_null(&value)
                    }));
                }
                if self.collect_order.is_none() {
                    let Some(spelling) = m.lists() else {
                        return unsupported(
                            "collect() of a variant-unwound value in this SQL dialect",
                        );
                    };
                    let value = render_expr_to_sql_plain(&self.element(arg, items)?);
                    let present = format!("NOT {}", (spelling.is_null)(&value));
                    let list = (spelling.collect_if)(&value, &present);
                    let list = if distinct {
                        (spelling.distinct)(&list)
                    } else {
                        list
                    };
                    return Ok(RenderExpr::ScalarFnCall(ScalarFnCall {
                        name: "coalesce".to_string(),
                        args: vec![RenderExpr::Raw(list), RenderExpr::List(Vec::new())],
                    }));
                }
            }
        }
        let args = match (name.as_str(), arg) {
            // A list of booleans shows them as booleans.
            ("collect", Some(arg)) => {
                let value = self.element(arg, items)?;
                vec![if distinct {
                    RenderExpr::OperatorApplicationExp(OperatorApplication {
                        operator: lx::Operator::Distinct,
                        operands: vec![value],
                    })
                } else {
                    value
                }]
            }
            _ => self.all(&f.args, items)?,
        };
        // An aggregate of the NULL literal (an unmapped property, an element
        // that matches nothing) aggregates no values. ClickHouse types it
        // `Nullable(Nothing)` and returns NULL where Cypher returns [] / 0.
        let null_arg = match args.as_slice() {
            [RenderExpr::Literal(Literal::Null)] => true,
            [RenderExpr::OperatorApplicationExp(op)]
                if op.operator == lx::Operator::Distinct
                    && matches!(op.operands.as_slice(), [RenderExpr::Literal(Literal::Null)]) =>
            {
                true
            }
            _ => false,
        };
        if null_arg {
            let value = match name.as_str() {
                "collect" => RenderExpr::List(Vec::new()),
                "count" | "sum" => RenderExpr::Literal(Literal::Integer(0)),
                "min" | "max" | "avg" => RenderExpr::Literal(Literal::Null),
                _ => return unsupported(format!("{}() of no values", f.name)),
            };
            return Ok(aggregate_constant(value));
        }
        if let (Some(c), "collect") = (arg.and_then(|a| list_or_null_case(self, a)), name.as_str())
        {
            return self.collect_list_case(c, distinct, items);
        }
        // Over rows in an order: the values in the order of the rows'
        // number (`Lowerer::collect_order`); DISTINCT keeps each value where
        // it first occurs.
        if let (Some(key), "collect") = (&self.collect_order, name.as_str()) {
            let Some(spelling) = current_function_mapper().lists() else {
                return unsupported("collect() over ordered rows in this SQL dialect");
            };
            let value = match args.as_slice() {
                [RenderExpr::OperatorApplicationExp(op)]
                    if op.operator == lx::Operator::Distinct && op.operands.len() == 1 =>
                {
                    &op.operands[0]
                }
                [one] => one,
                _ => return unsupported("internal: collect() of other than one value"),
            };
            let value = render_expr_to_sql_plain(value);
            let list = (spelling.ordered_collect)(
                &value,
                &render_expr_to_sql_plain(key),
                &format!("NOT {}", (spelling.is_null)(&value)),
            );
            return Ok(RenderExpr::Raw(if distinct {
                (spelling.distinct)(&list)
            } else {
                list
            }));
        }
        let call = RenderExpr::AggregateFnCall(AggregateFnCall {
            name: f.name.clone(),
            args,
        });
        // Cypher: `sum` of no values is 0, `collect` of none is []. ClickHouse
        // returns NULL when the argument is always NULL (`Nullable(Nothing)`:
        // `sum(a.unmapped + 1)`); with any value the result is unchanged.
        let empty = match name.as_str() {
            "sum" => Some(RenderExpr::Literal(Literal::Integer(0))),
            "collect" => Some(RenderExpr::List(Vec::new())),
            _ => None,
        };
        Ok(match empty {
            Some(e) => RenderExpr::ScalarFnCall(ScalarFnCall {
                name: "coalesce".to_string(),
                args: vec![call, e],
            }),
            None => call,
        })
    }
}

/// A CASE whose results are lists or the NULL literal (a branch of each):
/// ClickHouse holds no NULL array, so a NULL result reads `[]` there
/// (`to_sql_query`), which `collect()` would keep.
fn list_or_null_case<'e>(l: &Lowerer<'_>, e: &'e LogicalExpr) -> Option<&'e LogicalCase> {
    let LogicalExpr::Case(c) = e else {
        return None;
    };
    let results: Vec<Option<&LogicalExpr>> = c
        .when_then
        .iter()
        .map(|(_, t)| Some(t))
        .chain([c.else_expr.as_deref()])
        .collect();
    let null = |r: &Option<&LogicalExpr>| {
        r.is_none_or(|e| matches!(e, LogicalExpr::Literal(lx::Literal::Null)))
    };
    let list = |r: &Option<&LogicalExpr>| r.is_some_and(|e| matches!(l.kind(e), Kind::List(_)));
    (results.iter().any(null)
        && results.iter().any(list)
        && results.iter().all(|r| null(r) || list(r)))
    .then_some(c)
}

impl Lowerer<'_> {
    /// #1397: the value and present expressions of `collect(var)`, as the
    /// plain-collect sites spell them (the generic site's `NOT isNull(v)`,
    /// the element site's element presence), for the inner per-row
    /// segment's position-sorted list.
    pub(super) fn per_row_value_present(&self, var: VarId) -> Result<(String, String), LowerError> {
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("collect() over ordered rows in this SQL dialect");
        };
        let arg =
            LogicalExpr::TableAlias(crate::query_planner::logical_expr::TableAlias(var.name()));
        match self.kind(&arg) {
            Kind::Element(elem) => {
                let t = self.expr(&arg, &HashMap::new())?;
                let id = match self.entity(&arg) {
                    Some(v) => match self.identity(v)? {
                        Some(id) => id,
                        None => return unsupported("internal: a listed element with no identity"),
                    },
                    None => self.elem_identity(&t, &elem)?,
                };
                let present = match elem_presence(&id, &elem).as_slice() {
                    [one] => {
                        format!("NOT {}", (spelling.is_null)(&render_expr_to_sql_plain(one)))
                    }
                    all => render_expr_to_sql_plain(&super::null_test(all, false)),
                };
                Ok((render_expr_to_sql_plain(&t), present))
            }
            _ => {
                let value = render_expr_to_sql_plain(&self.element(&arg, &HashMap::new())?);
                let present = format!("NOT {}", (spelling.is_null)(&value));
                Ok((value, present))
            }
        }
    }

    /// `collect(CASE … THEN NULL … ELSE [..] END)` ([`list_or_null_case`]):
    /// of the rows whose result is a list, as `collect()` skips NULLs. The
    /// NULL results read the first list result (never collected), so every
    /// result is of one type (an empty array would be of none: ClickHouse
    /// converts it to no `Variant`).
    fn collect_list_case(
        &self,
        c: &LogicalCase,
        distinct: bool,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("collect() of a CASE of lists in this SQL dialect");
        };
        let is_null = |e: Option<&LogicalExpr>| {
            e.is_none_or(|e| matches!(e, LogicalExpr::Literal(lx::Literal::Null)))
        };
        let Some(first) = c
            .when_then
            .iter()
            .map(|(_, t)| Some(t))
            .chain([c.else_expr.as_deref()])
            .find(|r| !is_null(*r))
            .flatten()
        else {
            return unsupported("internal: a CASE of lists without one");
        };
        let first = self.expr(first, items)?;
        let result = |e: Option<&LogicalExpr>| -> Result<RenderExpr, LowerError> {
            match e {
                Some(e) if !is_null(Some(e)) => self.expr(e, items),
                _ => Ok(first.clone()),
            }
        };
        let flag = |e: Option<&LogicalExpr>| RenderExpr::Literal(Literal::Boolean(!is_null(e)));
        let mut value = RenderCase {
            expr: None,
            when_then: Vec::new(),
            else_expr: Some(Box::new(result(c.else_expr.as_deref())?)),
        };
        let mut present = RenderCase {
            expr: None,
            when_then: Vec::new(),
            else_expr: Some(Box::new(flag(c.else_expr.as_deref()))),
        };
        for (condition, (_, t)) in self
            .case_conditions(c, items)?
            .into_iter()
            .zip(&c.when_then)
        {
            let t_sql = result(Some(t))?;
            if let Some(w) = condition {
                value.when_then.push((w.clone(), t_sql));
                present.when_then.push((w, flag(Some(t))));
            }
        }
        // Of no branch that may match: the ELSE's.
        let case = |c: RenderCase| match (c.when_then.is_empty(), c.else_expr) {
            (true, Some(e)) => render_expr_to_sql_plain(&e),
            (_, else_expr) => {
                render_expr_to_sql_plain(&RenderExpr::Case(RenderCase { else_expr, ..c }))
            }
        };
        let value = case(value);
        let present = case(present);
        // Over rows in an order (`Lowerer::collect_order`): in it.
        let list = match &self.collect_order {
            Some(key) => {
                (spelling.ordered_collect)(&value, &render_expr_to_sql_plain(key), &present)
            }
            None => (spelling.collect_if)(&value, &present),
        };
        let list = match distinct {
            true => (spelling.distinct)(&list),
            false => list,
        };
        Ok(RenderExpr::ScalarFnCall(ScalarFnCall {
            name: "coalesce".to_string(),
            args: vec![RenderExpr::Raw(list), RenderExpr::List(Vec::new())],
        }))
    }

    /// `labels()` of a node of `label`: it, then the union labels it carries
    /// (`GraphSchema::union_labels_of`).
    pub(super) fn node_labels(&self, label: &str) -> RenderExpr {
        RenderExpr::List(
            std::iter::once(label)
                .chain(self.schema.union_labels_of(label))
                .map(|l| {
                    RenderExpr::Literal(Literal::String(
                        crate::utils::sql_literal::value_as_cypher_text(l),
                    ))
                })
                .collect(),
        )
    }

    /// `collect(x)` / `count(x)` of a list's node or relationship `x`: the
    /// tuples (`elements.rs`) whose identity is not NULL; their number.
    fn element_aggregate(
        &self,
        name: &str,
        arg: &LogicalExpr,
        elem: &Elem,
        distinct: bool,
        items: &Items,
    ) -> Result<RenderExpr, LowerError> {
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list of nodes or relationships in this SQL dialect");
        };
        let t = self.expr(arg, items)?;
        // A node or relationship of the relation: its own identity columns.
        let id = match self.entity(arg) {
            Some(v) => match self.identity(v)? {
                Some(id) => id,
                None => return unsupported("internal: a listed element with no identity"),
            },
            None => self.elem_identity(&t, elem)?,
        };
        let present = match elem_presence(&id, elem).as_slice() {
            [one] => format!("NOT {}", (spelling.is_null)(&render_expr_to_sql_plain(one))),
            all => render_expr_to_sql_plain(&super::null_test(all, false)),
        };
        let t_sql = render_expr_to_sql_plain(&t);
        match name {
            "collect" => {
                let list = match &self.collect_order {
                    Some(key) => {
                        (spelling.ordered_collect)(&t_sql, &render_expr_to_sql_plain(key), &present)
                    }
                    None => (spelling.collect_if)(&t_sql, &present),
                };
                Ok(RenderExpr::Raw(if distinct {
                    (spelling.distinct)(&list)
                } else {
                    list
                }))
            }
            "count" => {
                let presence = elem_presence(&id, elem);
                let counted = match (id.as_slice(), presence.as_slice()) {
                    ([one], _) => one.clone(),
                    (_, [first]) if !distinct => first.clone(),
                    // Its identity's columns as one value, NULL where the
                    // element is (`null_test`): not counted (a composite id,
                    // a relationship identified by its ends, S8d2c).
                    _ => RenderExpr::Case(RenderCase {
                        expr: None,
                        when_then: vec![(
                            super::null_test(&presence, true),
                            RenderExpr::Literal(Literal::Null),
                        )],
                        else_expr: Some(Box::new(RenderExpr::ScalarFnCall(ScalarFnCall {
                            name: current_function_mapper().tuple_constructor().to_string(),
                            args: id.clone(),
                        }))),
                    }),
                };
                let arg = if distinct {
                    RenderExpr::OperatorApplicationExp(OperatorApplication {
                        operator: lx::Operator::Distinct,
                        operands: vec![counted],
                    })
                } else {
                    counted
                };
                Ok(RenderExpr::AggregateFnCall(AggregateFnCall {
                    name: "count".to_string(),
                    args: vec![arg],
                }))
            }
            _ => unsupported(format!("{name}() of a node or relationship of a list")),
        }
    }
}

/// The identity slots of a list's element `id` that are all NULL exactly
/// when it is ([`Lowerer::presence`]): a composite node id's, every one;
/// otherwise the first.
fn elem_presence(id: &[RenderExpr], elem: &Elem) -> Vec<RenderExpr> {
    match elem {
        Elem::Node(_) if id.len() > 1 => id.to_vec(),
        _ => id.iter().take(1).cloned().collect(),
    }
}

/// A constant that is still an aggregate: `CASE WHEN count(*) >= 0 THEN c
/// ELSE c END`. The projection stays an aggregation (one row, or one per
/// group, also on an empty input) even when every aggregate in it folded.
pub(super) fn aggregate_constant(value: RenderExpr) -> RenderExpr {
    let count_all = RenderExpr::AggregateFnCall(AggregateFnCall {
        name: "count".to_string(),
        args: vec![RenderExpr::Star],
    });
    RenderExpr::Case(RenderCase {
        expr: None,
        when_then: vec![(
            RenderExpr::OperatorApplicationExp(OperatorApplication {
                operator: lx::Operator::GreaterThanEqual,
                operands: vec![count_all, RenderExpr::Literal(Literal::Integer(0))],
            }),
            value.clone(),
        )],
        else_expr: Some(Box::new(value)),
    })
}

/// Whether `k` is a node or relationship of one label or definition, or a
/// list (of lists) of them: their tuples are of one type.
fn one_shape(k: &Kind) -> bool {
    match k {
        Kind::Element(_) => true,
        Kind::List(k) => one_shape(k),
        _ => false,
    }
}

fn literal(l: &lx::Literal) -> Literal {
    match l {
        lx::Literal::Integer(i) => Literal::Integer(*i),
        lx::Literal::Float(f) => Literal::Float(*f),
        lx::Literal::Boolean(b) => Literal::Boolean(*b),
        lx::Literal::String(s) => Literal::String(s.clone()),
        lx::Literal::Null => Literal::Null,
    }
}

/// Whether `e` is an empty list literal, or a list or map literal holding
/// one (a list of elements of no type).
pub(super) fn holds_empty_list(e: &LogicalExpr) -> bool {
    match e {
        LogicalExpr::List(items) => items.is_empty() || items.iter().any(holds_empty_list),
        LogicalExpr::MapLiteral(entries) => entries.iter().any(|(_, v)| holds_empty_list(v)),
        _ => false,
    }
}
