//! Lists of nodes and relationships (P-4c S7e2a,
//! `docs/design/EXPLICIT_SCOPE.md` §4.4 "Implemented in S7e2a").
//!
//! An element of such a list is a tuple of its columns, typed as its table
//! has them: a node's id and its label's declared properties (in name
//! order), a relationship's stored ends' ids, its `edge_id` (if any) and its
//! type's declared properties ([`Layout`]); a composite id is a slot per
//! column (S8d2c). Every element of one list is of
//! one label, or of one type between one label pair ([`Elem`]), so the list
//! is an array of one tuple type. A property of an element is its slot (it
//! keeps its type: it can be compared, sorted, aggregated); its identity is
//! its id slots; a NULL element (an OPTIONAL MATCH's) has a NULL id.
//! Returned, a list is mapped to the elements' values (`value.rs`), a WITH
//! carries the tuples.

use crate::graph_catalog::graph_schema::{NodeSchema, RelationshipSchema};
use crate::graph_catalog::schema_types::SchemaType;
use crate::render_plan::render_expr::{Literal, RenderExpr};
use crate::sql_generator::emitters::clickhouse::to_sql_query::render_expr_to_sql_plain;
use crate::sql_generator::function_mapper::{current_function_mapper, GraphValues};

use super::unwind::Kind;
use super::value::GraphType;

/// One mixed element's value: its graph type, its SQL, whether it is a
/// node (else a relationship), and its leaves' spelling keys.
type MixedValue = (GraphType, String, bool, Vec<String>);
use super::{is_constant, parse_var, unsupported, LowerError, Lowerer, Scan};
use crate::bound_plan::types::VarId;
use crate::query_planner::logical_expr::LogicalExpr;

/// What the elements of a list are: nodes of one label, or relationships of
/// one type between one label pair (one definition).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Elem {
    Node(String),
    Rel {
        rel_type: String,
        from: String,
        to: String,
    },
}

/// The slots of an element's tuple.
pub(super) struct Layout<'s> {
    pub elem: Elem,
    pub node: Option<&'s NodeSchema>,
    pub rel: Option<&'s RelationshipSchema>,
    /// Its declared properties, in name order, after its id slots.
    pub props: Vec<String>,
    /// The id slots (a slot per column): a node's id; a relationship's from
    /// and to ids and `edge_id` (0 without one).
    id: usize,
    from: usize,
    to: usize,
    edge_id: usize,
    /// Its `edge_id` may be NULL: its identity is its ends and its
    /// `edge_id` (`RelationshipSchema::identity_columns`, I6d).
    edge_nullable: bool,
}

impl Layout<'_> {
    /// The slots before the properties: a node's id; a relationship's from
    /// and to ids, then its `edge_id`.
    fn leading(&self) -> usize {
        match &self.elem {
            Elem::Rel { .. } => self.from + self.to + self.edge_id,
            Elem::Node(_) => self.id,
        }
    }

    /// The slots of its identity (0-based): a node's id; a relationship's
    /// `edge_id`, else its ends (#887); its ends and `edge_id` where that
    /// may be NULL (I6d), in its identity's order.
    pub fn identity_slots(&self) -> Vec<usize> {
        let ends = self.from + self.to;
        match &self.elem {
            Elem::Rel { .. } if self.edge_nullable => (0..ends + self.edge_id).collect(),
            Elem::Rel { .. } if self.edge_id > 0 => (ends..ends + self.edge_id).collect(),
            Elem::Rel { .. } => (0..ends).collect(),
            Elem::Node(_) => (0..self.id).collect(),
        }
    }

    /// The slots of a relationship's `edge_id` (none without one).
    fn edge_slots(&self) -> Vec<usize> {
        let ends = self.from + self.to;
        (ends..ends + self.edge_id).collect()
    }

    /// The slots of a relationship's from and to ids.
    fn end_slots(&self) -> (Vec<usize>, Vec<usize>) {
        (
            (0..self.from).collect(),
            (self.from..self.from + self.to).collect(),
        )
    }

    /// The tuple's slot count: its id slots and its properties.
    pub(super) fn count(&self) -> usize {
        self.leading() + self.props.len()
    }

    pub fn prop_slot(&self, prop: &str) -> Option<usize> {
        self.props
            .iter()
            .position(|p| p == prop)
            .map(|i| i + self.leading())
    }
}

/// The layout of a node of `label` (`schema`).
pub(super) fn node_layout<'s>(
    label: &str,
    schema: &'s NodeSchema,
) -> Result<Layout<'s>, LowerError> {
    let mut props: Vec<String> = schema.property_mappings.keys().cloned().collect();
    props.sort();
    Ok(Layout {
        elem: Elem::Node(label.to_string()),
        node: Some(schema),
        rel: None,
        props,
        id: schema.id_physical_columns().len(),
        from: 0,
        to: 0,
        edge_id: 0,
        edge_nullable: false,
    })
}

/// The layout of a relationship of `rel_type` (definition `schema`).
pub(super) fn rel_layout<'s>(
    rel_type: &str,
    schema: &'s RelationshipSchema,
) -> Result<Layout<'s>, LowerError> {
    let mut props: Vec<String> = schema.property_mappings.keys().cloned().collect();
    props.sort();
    Ok(Layout {
        elem: Elem::Rel {
            rel_type: rel_type.to_string(),
            from: schema.from_node.clone(),
            to: schema.to_node.clone(),
        },
        node: None,
        rel: Some(schema),
        props,
        id: 0,
        from: schema.from_id.columns().len(),
        to: schema.to_id.columns().len(),
        edge_id: schema.edge_id.as_ref().map_or(0, |id| id.columns().len()),
        edge_nullable: schema.edge_id_nullable(),
    })
}

/// Slot `i` (0-based) of the tuple `t`.
pub(super) fn slot(t: &RenderExpr, i: usize) -> Result<RenderExpr, LowerError> {
    let Some(spelling) = current_function_mapper().lists() else {
        return unsupported("a list of nodes or relationships in this SQL dialect");
    };
    Ok(RenderExpr::Raw((spelling.element)(
        &render_expr_to_sql_plain(t),
        i + 1,
    )))
}

/// A table's columns under `alias` as an element tuple of `layout` (inside
/// a walk, `path.rs`): as [`Lowerer::elem_tuple`] builds it from a scan.
fn table_tuple(layout: &Layout, alias: &str) -> Result<String, LowerError> {
    let col = |c: &str| render_expr_to_sql_plain(&super::col_at(alias, c));
    let mut fields = Vec::new();
    let (mappings, types) = match (layout.node, layout.rel) {
        (Some(n), _) => {
            fields.extend(n.id_physical_columns().iter().map(|c| col(c)));
            (&n.property_mappings, &n.property_types)
        }
        (_, Some(r)) => {
            fields.extend(r.from_id.columns().into_iter().map(col));
            fields.extend(r.to_id.columns().into_iter().map(col));
            if let Some(id) = &r.edge_id {
                fields.extend(id.columns().into_iter().map(col));
            }
            (&r.property_mappings, &r.property_types)
        }
        _ => return unsupported("internal: an element layout of no schema"),
    };
    for prop in &layout.props {
        let Some(pv) = mappings.get(prop) else {
            return unsupported(format!("internal: {prop} is not declared"));
        };
        let e = render_expr_to_sql_plain(&RenderExpr::PropertyAccessExp(
            crate::render_plan::render_expr::PropertyAccess {
                table_alias: crate::render_plan::render_expr::TableAlias(alias.to_string()),
                column: pv.clone(),
            },
        ));
        fields.push(if types.get(prop) == Some(&SchemaType::Boolean) {
            current_function_mapper().cast_bool(&e)
        } else {
            e
        });
    }
    let Some(spelling) = current_function_mapper().lists() else {
        return unsupported("a list of nodes or relationships in this SQL dialect");
    };
    Ok((spelling.tuple)(&fields))
}

/// A walk's element tuples (`path.rs`): one over `alias`, and an empty list
/// of them of their type (a recursive CTE's first rows fix its columns'
/// types: `[]` would be `Array(Nothing)`).
#[derive(Clone)]
pub(super) struct WalkTuples {
    pub one: String,
    pub other: Option<String>,
    pub empty: String,
}

/// The tuples of `elem`'s elements over `alias` (and `other_alias`), with
/// the empty list of them, read from `table`.
pub(super) fn walk_tuples(
    layout: &Layout,
    table: &str,
    alias: &str,
    other_alias: Option<&str>,
) -> Result<WalkTuples, LowerError> {
    const NONE: &str = "__cg_none";
    let Some(spelling) = current_function_mapper().lists() else {
        return unsupported("a list of nodes or relationships in this SQL dialect");
    };
    Ok(WalkTuples {
        one: table_tuple(layout, alias)?,
        other: other_alias.map(|a| table_tuple(layout, a)).transpose()?,
        empty: (spelling.empty_of)(&table_tuple(layout, NONE)?, table, NONE),
    })
}

impl<'s> Lowerer<'s> {
    /// What a node or relationship of the current relation is as a list's
    /// element (`None`: of several labels or types, or no table).
    pub(super) fn elem_of(&self, v: VarId) -> Option<Elem> {
        match self.scans.get(&v)? {
            Scan::Node { label, .. } => Some(Elem::Node(label.clone())),
            Scan::Rel {
                schema, rel_type, ..
            } => Some(Elem::Rel {
                rel_type: rel_type.clone(),
                from: schema.from_node.clone(),
                to: schema.to_node.clone(),
            }),
            _ => None,
        }
    }

    /// The tuple layout of `elem`'s elements.
    pub(super) fn layout(&self, elem: &Elem) -> Result<Layout<'s>, LowerError> {
        match elem {
            Elem::Node(label) => match self.schema.node_schema_opt(label) {
                Some(schema) => node_layout(label, schema),
                None => unsupported(format!("label {label} has no node schema")),
            },
            Elem::Rel { rel_type, from, to } => {
                match self
                    .schema
                    .rel_schemas_for_type(rel_type)
                    .into_iter()
                    .find(|s| s.from_node == *from && s.to_node == *to)
                {
                    Some(schema) => rel_layout(rel_type, schema),
                    None => unsupported(format!("type {rel_type} has no schema")),
                }
            }
        }
    }

    /// Node or relationship `v` of the current relation as a list's element:
    /// the tuple of its columns.
    pub(super) fn elem_tuple(&self, v: VarId) -> Result<RenderExpr, LowerError> {
        let Some(elem) = self.elem_of(v) else {
            return unsupported(
                "a node or relationship of several possible labels or types in a list",
            );
        };
        let layout = self.layout(&elem)?;
        let identity = layout.identity_slots();
        let mut fields = Vec::new();
        match (&elem, layout.rel) {
            (Elem::Node(_), _) => {
                let Some(id) = self.identity(v)? else {
                    return Ok(RenderExpr::Literal(Literal::Null));
                };
                fields.extend(id);
            }
            (Elem::Rel { .. }, Some(r)) => {
                let edge_id = r
                    .edge_id
                    .as_ref()
                    .map(|id| id.columns())
                    .unwrap_or_default();
                for c in r
                    .from_id
                    .columns()
                    .into_iter()
                    .chain(r.to_id.columns())
                    .chain(edge_id)
                {
                    fields.push(self.physical(v, c)?);
                }
            }
            (Elem::Rel { .. }, None) => return unsupported("internal: a relationship layout"),
        }
        // A property the schema declares boolean on a column that holds it as
        // an integer is cast, as a returned column is: it shows a boolean.
        let types = layout
            .node
            .map(|n| &n.property_types)
            .or(layout.rel.map(|r| &r.property_types));
        for p in &layout.props {
            let e = self.property(v, p)?;
            let boolean = types.and_then(|t| t.get(p)) == Some(&SchemaType::Boolean);
            fields.push(if boolean && !matches!(e, RenderExpr::Literal(_)) {
                RenderExpr::Raw(current_function_mapper().cast_bool(&render_expr_to_sql_plain(&e)))
            } else {
                e
            });
        }
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list of nodes or relationships in this SQL dialect");
        };
        // #1425: grouped by its identity in this projection
        // (`Lowerer::grouped_elements`), its other slots follow from that
        // identity: each reads as any one of its group's values, at the
        // slot (a select-item wrap cannot reach inside this tuple). Its
        // identity slots stay the GROUP BY keys.
        if self.grouped_elements.borrow().contains(&v) {
            let mapper = current_function_mapper();
            let any = mapper
                .graph_values()
                .map(|g| g.any)
                .or_else(|| mapper.cypher_union().map(|u| u.any));
            if let Some(any) = any {
                for (i, field) in fields.iter_mut().enumerate() {
                    if !identity.contains(&i) && !is_constant(field) {
                        *field = RenderExpr::Raw(any(&render_expr_to_sql_plain(field)));
                    }
                }
            }
        }
        let fields: Vec<String> = fields.iter().map(render_expr_to_sql_plain).collect();
        Ok(RenderExpr::Raw((spelling.tuple)(&fields)))
    }

    /// The identity of the element tuple `t`.
    pub(super) fn elem_identity(
        &self,
        t: &RenderExpr,
        elem: &Elem,
    ) -> Result<Vec<RenderExpr>, LowerError> {
        let layout = self.layout(elem)?;
        layout
            .identity_slots()
            .into_iter()
            .map(|i| slot(t, i))
            .collect()
    }

    /// The canonical identity text of the element tuple `t` (SQL): as
    /// `path_key` spells it (`walk_key_sql` for a node, `rel_key` for a
    /// relationship), from the tuple's `Layout` identity slots (#1362).
    pub(super) fn elem_identity_text(
        &self,
        t: &str,
        elem: &Elem,
        name: &str,
    ) -> Result<String, LowerError> {
        // #1362 review: where this column's plain UNION mixes a built
        // list with a walk arm, these texts meet the walk's, whose
        // columns carry #1360 casts wherever a part's types mix
        // (`Date` against `DateTime` ends: '2024-01-01' against
        // '2024-01-01 00:00:00.000'). The tuple arm cannot spell under
        // that walk's arms, so a text-changing fold is refused loud
        // rather than keying the shared list apart into two rows.
        // Outside such a column the identity is never exported.
        if self.refuse_columns.contains(name) && self.identity_text_cast_applies(elem) {
            return unsupported(
                "plain UNION of a list whose elements' identity texts a walk casts \
                 (mixed id part types): the arms would key the same list apart (#1362)",
            );
        }
        let layout = self.layout(elem)?;
        let g = super::value::spelling()?;
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list of nodes or relationships in this SQL dialect");
        };
        let ids: Vec<String> = layout
            .identity_slots()
            .into_iter()
            .map(|i| (spelling.element)(t, i + 1))
            .collect();
        Ok(match elem {
            Elem::Node(label) => super::walk_key_sql(&g, &super::value::string(label), &ids),
            Elem::Rel { rel_type, from, to } => super::value::rel_key(&g, rel_type, from, to, &ids),
        })
    }

    /// Whether a walk key over `elem`'s identity parts carries a cast that
    /// changes their texts: some part's types fold to another spelling
    /// (`text_spelling` not `Own`, #1360). A node's parts fold with every
    /// relationship end at its label ([`Lowerer::id_part_sets`]); a
    /// relationship's identity parts fold across every definition in the
    /// schema ([`super::identity_part_types`], as a union walk's keys do).
    /// The folds are the schema-wide ones, not a counterpart walk's arms:
    /// a tuple arm cannot know those, so any text-changing fold refuses.
    fn identity_text_cast_applies(&self, elem: &Elem) -> bool {
        use crate::graph_catalog::schema_types::{text_spelling, KeyPartType, TextSpelling};
        let cast = |set: &[KeyPartType]| text_spelling(set) != TextSpelling::Own;
        match elem {
            Elem::Node(label) => self
                .id_part_sets()
                .get(label)
                .is_some_and(|sets| sets.iter().any(|set| cast(set))),
            Elem::Rel { .. } => {
                // Every definition in the schema, as a counterpart walk's
                // arms may fold this type with any other (`[:E1|E2*…]`).
                let arms: Vec<super::RelArm<'_>> = self
                    .schema
                    .get_relationships_schemas()
                    .values()
                    .flat_map(|schema| {
                        [
                            super::RelArm {
                                rel_type: String::new(),
                                schema,
                                reversed: false,
                            },
                            super::RelArm {
                                rel_type: String::new(),
                                schema,
                                reversed: true,
                            },
                        ]
                    })
                    .collect();
                let arity = arms
                    .iter()
                    .map(|a| a.schema.identity_columns().len())
                    .max()
                    .unwrap_or(0);
                (0..arity).any(|i| {
                    let set: Vec<KeyPartType> = super::identity_part_types(&arms, i)
                        .into_iter()
                        .cloned()
                        .collect();
                    cast(&set)
                })
            }
        }
    }

    /// The identity of a list of nodes or relationships lowered to `e`: the
    /// list of its elements' canonical identity texts ([`Self::elem_identity_text`]),
    /// recursing per list depth as [`Self::list_value`] does. `None` for
    /// anything else (a single element keeps its tuple identity).
    pub(super) fn elements_identity(
        &self,
        item: &LogicalExpr,
        e: &RenderExpr,
        name: &str,
    ) -> Result<Option<RenderExpr>, LowerError> {
        // #1362 round 2: only a column mixing a built list with a
        // `nodes(p)` / `relationships(p)` arm takes the canonical texts;
        // an all-built column keeps main's tuple-list identity.
        if !self.text_columns.contains(name) {
            return Ok(None);
        }
        match self.kind(item) {
            Kind::List(k) if self.kinds_hold_elements(&k) => {
                let kind = Kind::List(k);
                let text = self.list_identity(&kind, &render_expr_to_sql_plain(e), 0, name)?;
                Ok(Some(RenderExpr::Raw(text)))
            }
            _ => Ok(None),
        }
    }

    fn list_identity(
        &self,
        kind: &Kind,
        list: &str,
        depth: usize,
        name: &str,
    ) -> Result<String, LowerError> {
        match kind {
            Kind::Element(elem) => self.elem_identity_text(list, elem, name),
            Kind::List(inner) => {
                let Some(spelling) = current_function_mapper().lists() else {
                    return unsupported("a list of nodes or relationships in this SQL dialect");
                };
                let x = match depth {
                    0 => "__cg_e".to_string(),
                    d => format!("__cg_e{d}"),
                };
                let value = self.list_identity(inner, &x, depth + 1, name)?;
                Ok((spelling.map)(&x, &value, list))
            }
            _ => unsupported("internal: a list identity of no nodes or relationships"),
        }
    }

    /// Property `prop` of the element tuple `t`: its slot; an undeclared
    /// property is NULL where the element's properties are complete (or in
    /// Neo4j-compat mode), and otherwise not lowered (the tuple carries
    /// declared properties only).
    pub(super) fn elem_property(
        &self,
        t: &RenderExpr,
        elem: &Elem,
        prop: &str,
    ) -> Result<RenderExpr, LowerError> {
        let layout = self.layout(elem)?;
        if let Some(i) = layout.prop_slot(prop) {
            return slot(t, i);
        }
        let closed = match (layout.node, layout.rel) {
            (Some(n), _) => n.closed_properties,
            (_, Some(r)) => r.closed_properties,
            _ => false,
        };
        if closed || self.options.neo4j_compat {
            return Ok(RenderExpr::Literal(Literal::Null));
        }
        unsupported("an undeclared property of a list's node or relationship")
    }

    /// The value (`value.rs`) of the element tuple whose SQL is `t`: NULL
    /// when its id is.
    pub(super) fn elem_value(
        &self,
        g: &GraphValues,
        t: &str,
        elem: &Elem,
    ) -> Result<String, LowerError> {
        let layout = self.layout(elem)?;
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list of nodes or relationships in this SQL dialect");
        };
        let at = |i: usize| (spelling.element)(t, i + 1);
        let props: Vec<(String, String)> = layout
            .props
            .iter()
            .map(|p| (p.clone(), at(layout.prop_slot(p).unwrap_or_default())))
            .collect();
        // A composite id's element id joins its parts' texts (`value.rs`).
        let id_of = |slots: Vec<usize>| {
            let parts: Vec<String> = slots.into_iter().map(at).collect();
            super::value::element_id_sql(g, &parts)
        };
        let object = match &elem {
            Elem::Node(label) => super::value::node_object(
                g,
                self.schema,
                label,
                &id_of(layout.identity_slots()),
                &props,
            ),
            Elem::Rel { rel_type, from, to } => {
                let (from_slots, to_slots) = layout.end_slots();
                // Its ends' ids as their nodes spell theirs, its edge id's
                // text (`value.rs`).
                let ends = match layout.rel {
                    Some(rs) => self.end_spellings(rs),
                    None => Default::default(),
                };
                let end = |slots: Vec<usize>, targets: &[super::value::EndSpell]| {
                    let parts: Vec<String> = slots.into_iter().map(at).collect();
                    super::value::element_id_sql(g, &super::value::spelled_end(parts, targets))
                };
                let edge = (layout.edge_id > 0).then(|| {
                    let parts: Vec<String> = layout.edge_slots().into_iter().map(at).collect();
                    super::value::edge_id_sql(g, &parts)
                });
                super::value::rel_object(
                    g,
                    rel_type,
                    from,
                    to,
                    edge.as_deref(),
                    &end(from_slots, &ends.0),
                    &end(to_slots, &ends.1),
                    &props,
                )
            }
        };
        // NULL where its identity is: every slot of a composite node id
        // (a part of a real node's can be NULL), else the first.
        let slots = layout.identity_slots();
        let presence = match &elem {
            Elem::Node(_) => slots.as_slice(),
            Elem::Rel { .. } => &slots[..1],
        };
        let absent: Vec<String> = presence
            .iter()
            .map(|i| (spelling.is_null)(&at(*i)))
            .collect();
        Ok((g.null_if)(&absent.join(" AND "), &object))
    }

    /// A list literal of nodes of several labels, or of relationships of
    /// several types (S15a, #1380), as graph values: each element spelled
    /// by its own label's [`Self::elem_value`] map (a node or relationship
    /// of several possible labels or types by its value whole), the list
    /// an array of those maps, at any one nesting. `None`: not such a
    /// list (one shape's tuples, a scalar or mixed-category list: refused
    /// as before).
    pub(super) fn mixed_elements_value(
        &self,
        e: &LogicalExpr,
        items: &std::collections::HashMap<VarId, RenderExpr>,
    ) -> Result<Option<(GraphType, String)>, LowerError> {
        if !matches!(e, LogicalExpr::List(_)) {
            return Ok(None);
        }
        let Some((ty, value, _, keys)) = self.mixed_value(e, items)? else {
            return Ok(None);
        };
        // One label's (one definition's) list keeps the tuple spelling.
        if keys.iter().all(|k| k == &keys[0]) {
            return Ok(None);
        }
        Ok(Some((ty, value)))
    }

    /// `e` as a graph value of its own element spelling, its category
    /// (node or relationship), and its leaves' spelling keys.
    fn mixed_value(
        &self,
        e: &LogicalExpr,
        items: &std::collections::HashMap<VarId, RenderExpr>,
    ) -> Result<Option<MixedValue>, LowerError> {
        match e {
            LogicalExpr::List(xs) if !xs.is_empty() => {
                let mut parts: Vec<MixedValue> = Vec::new();
                let mut keys = Vec::new();
                for x in xs {
                    let Some((ty, value, node, ks)) = self.mixed_value(x, items)? else {
                        return Ok(None);
                    };
                    if let Some((first_ty, _, first_node, _)) = parts.first() {
                        if ty != *first_ty || node != *first_node {
                            return Ok(None);
                        }
                    }
                    keys.extend(ks);
                    parts.push((ty, value, node, Vec::new()));
                }
                let (ty, _, node, _) = parts[0].clone();
                let g = super::value::spelling()?;
                let values: Vec<String> = parts.into_iter().map(|p| p.1).collect();
                Ok(Some((
                    GraphType::List(Box::new(ty)),
                    (g.list)(&values),
                    node,
                    keys,
                )))
            }
            LogicalExpr::TableAlias(crate::query_planner::logical_expr::TableAlias(n)) => {
                let Some(v) = parse_var(n) else {
                    return Ok(None);
                };
                if let Some(elem) = self.elem_of(v) {
                    let g = super::value::spelling()?;
                    let t = self.elem_tuple(v)?;
                    let node = matches!(elem, Elem::Node(_));
                    let ty = if node {
                        GraphType::Node
                    } else {
                        GraphType::Relationship
                    };
                    let value = self.elem_value(&g, &render_expr_to_sql_plain(&t), &elem)?;
                    let key = match &elem {
                        Elem::Node(l) => format!("node:{l}"),
                        Elem::Rel { rel_type, from, to } => format!("rel:{rel_type}:{from}:{to}"),
                    };
                    return Ok(Some((ty, value, node, vec![key])));
                }
                // A node or relationship of several possible labels or
                // types: its value whole, as `RETURN n` spells it.
                match self.scans.get(&v) {
                    Some(Scan::Labels { .. }) => {
                        let value = self.labeled_node(v)?;
                        let sql = render_expr_to_sql_plain(&value.value);
                        Ok(Some((
                            GraphType::Node,
                            sql,
                            true,
                            vec![format!("labeled:{v}")],
                        )))
                    }
                    Some(Scan::Rels { .. }) => {
                        let value = self.labeled_rel(v)?;
                        let sql = render_expr_to_sql_plain(&value.value);
                        Ok(Some((
                            GraphType::Relationship,
                            sql,
                            false,
                            vec![format!("labeled:{v}")],
                        )))
                    }
                    _ => Ok(None),
                }
            }
            _ => match self.kind(e) {
                Kind::Element(elem) => {
                    let g = super::value::spelling()?;
                    let t = self.expr(e, items)?;
                    let node = matches!(elem, Elem::Node(_));
                    let ty = if node {
                        GraphType::Node
                    } else {
                        GraphType::Relationship
                    };
                    let value = self.elem_value(&g, &render_expr_to_sql_plain(&t), &elem)?;
                    let key = match &elem {
                        Elem::Node(l) => format!("node:{l}"),
                        Elem::Rel { rel_type, from, to } => format!("rel:{rel_type}:{from}:{to}"),
                    };
                    Ok(Some((ty, value, node, vec![key])))
                }
                _ => Ok(None),
            },
        }
    }

    /// When `item` (lowered to `e`) is a list's node or relationship, or a
    /// list of them: their graph type, and the SQL of their value.
    pub(super) fn elements_value(
        &self,
        item: &LogicalExpr,
        e: &RenderExpr,
    ) -> Result<Option<(GraphType, String)>, LowerError> {
        let ty = |elem: &Elem| match elem {
            Elem::Node(_) => GraphType::Node,
            Elem::Rel { .. } => GraphType::Relationship,
        };
        match self.kind(item) {
            Kind::Element(elem) => {
                let g = super::value::spelling()?;
                let value = self.elem_value(&g, &render_expr_to_sql_plain(e), &elem)?;
                Ok(Some((ty(&elem), value)))
            }
            Kind::List(k) if self.kinds_hold_elements(&k) => {
                let kind = Kind::List(k);
                let (ty, value) = self.list_value(&kind, &render_expr_to_sql_plain(e), 0)?;
                Ok(Some((ty, value)))
            }
            _ => Ok(None),
        }
    }

    /// A list of `kind` (lists, at any depth, of nodes or relationships of
    /// one label or type) as its elements' values: each level mapped with
    /// its own parameter (P-4c S11c lists of lists).
    fn list_value(
        &self,
        kind: &Kind,
        list: &str,
        depth: usize,
    ) -> Result<(GraphType, String), LowerError> {
        let g = super::value::spelling()?;
        match kind {
            Kind::Element(elem) => {
                let ty = match elem {
                    Elem::Node(_) => GraphType::Node,
                    Elem::Rel { .. } => GraphType::Relationship,
                };
                Ok((ty, self.elem_value(&g, list, elem)?))
            }
            Kind::List(inner) => {
                let Some(spelling) = current_function_mapper().lists() else {
                    return unsupported("a list of nodes or relationships in this SQL dialect");
                };
                // `__cg_e` at the outer level, as a list of one level
                // always was.
                let x = match depth {
                    0 => "__cg_e".to_string(),
                    d => format!("__cg_e{d}"),
                };
                let (ty, value) = self.list_value(inner, &x, depth + 1)?;
                Ok((
                    GraphType::List(Box::new(ty)),
                    (spelling.map)(&x, &value, list),
                ))
            }
            _ => unsupported("internal: a list value of no nodes or relationships"),
        }
    }

    /// The value of a list of `kind` whose SQL is `list` (`list_value` at
    /// depth 0): for a map key's carried tuple list, whose kind is known
    /// but which has no expression of its own here (#1378b).
    pub(super) fn list_kind_value(
        &self,
        kind: &Kind,
        list: &str,
    ) -> Result<(GraphType, String), LowerError> {
        self.list_value(kind, list, 0)
    }

    /// One element's order key for `min`/`max` of an element list (#1378b):
    /// its canonical identity text first (Neo4j orders nodes by elementId,
    /// `EXPLICIT_SCOPE.md` S15b — `elem_identity_text`, the label:id text a
    /// path's identity spells, a relationship's rel key), then its
    /// properties' text, as DISTINCT compares whole tuples. A tuple of the
    /// two, so the identity decides before any property does.
    fn element_order_key(&self, t: &str, elem: &Elem) -> Result<String, LowerError> {
        let layout = self.layout(elem)?;
        let g = super::value::spelling()?;
        let Some(spelling) = current_function_mapper().lists() else {
            return unsupported("a list of nodes or relationships in this SQL dialect");
        };
        let identity = self.elem_identity_text(t, elem, "")?;
        let props: Vec<String> = layout
            .props
            .iter()
            .map(|p| (spelling.element)(t, layout.prop_slot(p).unwrap_or_default() + 1))
            .collect();
        let props_text = (g.tuple_text)(&props);
        Ok((spelling.tuple)(&[identity, props_text]))
    }

    /// The order key of a list of `kind` whose SQL is `list` (#1378b): per
    /// element its [`Self::element_order_key`], recursing per list depth.
    /// ClickHouse (and Spark) compare arrays lexicographically, a shorter
    /// prefix smaller — as Neo4j compares lists.
    pub(super) fn list_order_key(
        &self,
        kind: &Kind,
        list: &str,
        depth: usize,
    ) -> Result<String, LowerError> {
        match kind {
            Kind::Element(elem) => self.element_order_key(list, elem),
            Kind::List(inner) => {
                let Some(spelling) = current_function_mapper().lists() else {
                    return unsupported("a list of nodes or relationships in this SQL dialect");
                };
                let x = match depth {
                    0 => "__cg_e".to_string(),
                    d => format!("__cg_e{d}"),
                };
                let key = self.list_order_key(inner, &x, depth + 1)?;
                Ok((spelling.map)(&x, &key, list))
            }
            _ => unsupported("internal: a list order key of no nodes or relationships"),
        }
    }

    fn kinds_hold_elements(&self, k: &Kind) -> bool {
        match k {
            Kind::Element(_) => true,
            Kind::List(k) => self.kinds_hold_elements(k),
            _ => false,
        }
    }

    /// `nodes(p)` / `relationships(p)` (`f`, [`Lowerer::path_elem`]) as a
    /// list of tuples, in path order: the fixed elements' tuples and the
    /// walks' carried ones.
    pub(super) fn path_tuples(
        &self,
        f: &crate::query_planner::logical_expr::ScalarFnCall,
    ) -> Result<RenderExpr, LowerError> {
        let Some((p, nodes)) = self.path_part(f) else {
            return unsupported("internal: not a path's nodes or relationships");
        };
        self.ungrouped_elements(p)?;
        let Some(elements) = self.paths.get(&p).cloned() else {
            return unsupported(format!("internal: path {p} has no elements"));
        };
        let g = super::value::spelling()?;
        let mut lists: Vec<String> = Vec::new();
        let mut items: Vec<RenderExpr> = Vec::new();
        if nodes {
            items.push(self.elem_tuple(elements.nodes[0])?);
        }
        for (i, r) in elements.rels.iter().enumerate() {
            match self.scans.get(r) {
                Some(Scan::Path { reversed, .. }) => {
                    if !items.is_empty() {
                        lists.push(render_expr_to_sql_plain(&RenderExpr::List(std::mem::take(
                            &mut items,
                        ))));
                    }
                    let mut list = self.walk_tuples_of(*r, nodes, *reversed)?;
                    if nodes {
                        list = (g.tail)(&list);
                    }
                    lists.push(list);
                }
                _ if nodes => items.push(self.elem_tuple(elements.nodes[i + 1])?),
                _ => items.push(self.elem_tuple(*r)?),
            }
        }
        if !items.is_empty() || lists.is_empty() {
            lists.push(render_expr_to_sql_plain(&RenderExpr::List(items)));
        }
        Ok(RenderExpr::Raw((g.concat)(&lists)))
    }

    /// A walk's carried node (`nodes`) or relationship tuples, in path order.
    pub(super) fn walk_tuples_of(
        &self,
        r: VarId,
        nodes: bool,
        reversed: bool,
    ) -> Result<String, LowerError> {
        let column = super::path::TUPLE_COLUMNS[if nodes { 0 } else { 1 }];
        let list = render_expr_to_sql_plain(&self.physical(r, column)?);
        Ok(if reversed {
            (super::value::spelling()?.reverse)(&list)
        } else {
            list
        })
    }
}
