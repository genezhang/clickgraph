//! Nodes embedded in edge tables (P-4c S8b, `docs/design/EXPLICIT_SCOPE.md`
//! §4.6 "Implemented in S8b").
//!
//! A label whose nodes are denormalized into edge tables has no table of its
//! own: its nodes are the distinct ids its roles hold. The lowering reads
//! the schema's view in which such a label is an own-table node over a node
//! relation (`GraphSchema::with_node_relations`), whose table is a CTE of
//! the query: every scan, tie, union, walk and value then reads it as it
//! reads a node table. This module builds that CTE, once per query, when a
//! node of the label is first read ([`Lowerer::node_table`]).

use crate::graph_catalog::graph_schema::{NodeRelation, NodeSchema, RelationshipSchema};
use crate::render_plan::render_expr::{
    Literal, Operator, OperatorApplication, RenderExpr, TableAlias,
};
use crate::render_plan::{
    ArrayJoin, ArrayJoinItem, Cte, CteContent, FilterItems, FromTableItem, GroupByExpressions,
    RenderPlan, SelectItems, Union, UnionItems, UnionType, ViewTableRef,
};
use crate::sql_generator::emitters::clickhouse::to_sql_query::render_expr_to_sql_plain;
use crate::sql_generator::function_mapper::current_function_mapper;

use super::{
    col_at, empty_plan, select, unsupported, At, LowerError, Lowerer, Scan, ALL_PROPERTIES,
};
use crate::bound_plan::types::VarId;

/// The relation's rows, one per row of each source, before grouping.
const ROWS: &str = "__cg_rows";

fn sanitize1698(s: &str) -> String {
    s.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

impl<'s> Lowerer<'s> {
    /// The array-valued identity columns of one end of `rs` (#1698): each
    /// `(property, physical column, element type)` whose end node's
    /// relation declares the column an `Array(…)` and has `rs`'s table as
    /// a source at that end (the same source test [`Self::embed_end`]
    /// elides on). Every read of `rs` at that end expands those columns,
    /// whatever state the end node is in (elided from another
    /// relationship, carried through WITH, read from its relation):
    /// otherwise its tie compares the raw array with an element.
    pub(super) fn array_end_columns(
        &self,
        rs: &RelationshipSchema,
        from_end: bool,
    ) -> Vec<(
        String,
        String,
        crate::graph_catalog::schema_types::KeyPartType,
    )> {
        let (label, end) = if from_end {
            (&rs.from_node, rs.from_id.columns())
        } else {
            (&rs.to_node, rs.to_id.columns())
        };
        let Some(ns) = self.schema.node_schema_opt(label) else {
            return Vec::new();
        };
        let Some(relation) = self.schema.node_relation(&ns.full_table_name()) else {
            return Vec::new();
        };
        let source = relation.sources.iter().find(|s| {
            s.table == rs.full_table_name()
                && s.filter.is_none()
                && s.view_parameters.is_none()
                && s.use_final == rs.should_use_final()
                && relation.id.len() == end.len()
                && relation
                    .id
                    .iter()
                    .zip(&end)
                    .all(|(p, c)| s.columns.iter().any(|(q, col)| q == p && col == c))
        });
        if source.is_none() {
            return Vec::new();
        }
        relation
            .id
            .iter()
            .zip(&end)
            .filter_map(|(p, c)| {
                let ty = relation
                    .column_types
                    .get(*c)
                    .or_else(|| ns.column_types.get(*c))
                    .or_else(|| ns.column_types.get(p.as_str()));
                ty.and_then(|t| t.array_element())
                    .map(|e| (p.clone(), (*c).to_string(), e))
            })
            .collect()
    }

    /// Record the expansion of `rs`'s array-valued end at the scan read
    /// under `alias` (#1698): ARRAY JOINs in this segment's SELECT and
    /// reads of the column as its element thereafter ([`Self::physical`]).
    /// Returns whether the end has such a column.
    pub(super) fn expand_rel_end(
        &mut self,
        rs: &RelationshipSchema,
        alias: &str,
        v: VarId,
        from_end: bool,
    ) -> Result<bool, LowerError> {
        let cols = self.array_end_columns(rs, from_end);
        if cols.is_empty() {
            return Ok(false);
        }
        if current_function_mapper().unwind().is_none() {
            return unsupported("expanding an array-valued embedded end in this SQL dialect");
        }
        for (p, c, element) in &cols {
            let key = (alias.to_string(), c.clone());
            let element_alias = self
                .expanded
                .entry(key)
                .or_insert_with(|| format!("__cg_{}_{}", sanitize1698(alias), sanitize1698(c)))
                .clone();
            if !self
                .array_joins
                .iter()
                .any(|a: &ArrayJoin| a.alias == element_alias)
            {
                self.array_joins.push(ArrayJoin {
                    expression: col_at(alias, c),
                    alias: element_alias,
                    position: None,
                });
            }
            self.expanded_types
                .entry(v)
                .or_default()
                .insert(p.clone(), element.clone());
        }
        Ok(true)
    }

    /// The ARRAY JOINs expanding `rs`'s array-valued ends in a CTE arm
    /// reading its table as `row`, and each expanded column's element
    /// alias (#1698: a relationships union, a both-directions CTE).
    pub(super) fn array_arm(
        &self,
        rs: &RelationshipSchema,
        row: &str,
    ) -> Result<(Vec<ArrayJoin>, std::collections::HashMap<String, String>), LowerError> {
        let mut joins = Vec::new();
        let mut element_of: std::collections::HashMap<String, String> = Default::default();
        for from_end in [true, false] {
            for (_, c, _) in self.array_end_columns(rs, from_end) {
                if element_of.contains_key(&c) {
                    continue;
                }
                if current_function_mapper().unwind().is_none() {
                    return unsupported(
                        "expanding an array-valued embedded end in this SQL dialect",
                    );
                }
                let alias = format!("__cg_{}_{}", sanitize1698(row), sanitize1698(&c));
                joins.push(ArrayJoin {
                    expression: col_at(row, &c),
                    alias: alias.clone(),
                    position: None,
                });
                element_of.insert(c, alias);
            }
        }
        Ok((joins, element_of))
    }

    /// Read node `v`, an end of relationship `r` (its `from` end when
    /// `from_end`), from `r`'s row when its label is embedded there
    /// (EXPLICIT_SCOPE §4.6 node-scan elision): its identity is the row's
    /// end columns and each property it is read for the row's column of it,
    /// so its node relation is not joined. That holds when
    ///
    /// * `v` is a node of the clause read from its relation (not one from an
    ///   earlier clause, nor one already read from another relationship's
    ///   row, nor an end of a variable-length relationship of the clause;
    ///   only the first relationship of the clause it is an end of, whose
    ///   tie reads it first: the caller checks these), and `r` one
    ///   definition read from its table;
    /// * a source of the relation is `r`'s table at that end: the same id
    ///   columns, no `filter:` or view parameters, `r`'s FINAL. Its row then
    ///   holds a node there is, whose properties (a node's, the schema says)
    ///   are its columns;
    /// * `v` is read for properties that source holds only; a whole node
    ///   whose identity is scalar, or whose properties another source
    ///   holds, reads the relation (expanded, #504 below, when its
    ///   identity is an array).
    ///
    /// A row whose end is NULL is no relationship (and holds no node): such
    /// rows are filtered out, as the join to the relation would drop them.
    ///
    /// #504: an identity column declared/discovered `Array(…)` (the
    /// relation's `column_types`) instead expands at this scan: the scan
    /// ARRAY JOINs it (one row per element; none for an empty or NULL
    /// array) and the element is read thereafter, so a count over the end
    /// sums array lengths and `collect` flattens by construction. An
    /// identity column of unknown type keeps the scalar embed.
    pub(super) fn embed_end(
        &mut self,
        r: VarId,
        v: VarId,
        from_end: bool,
    ) -> Result<(), LowerError> {
        if self.elided.contains_key(&v) {
            return Ok(());
        }
        let Some(Scan::Node {
            schema: ns,
            label,
            at: At::Table(alias),
        }) = self.scans.get(&v)
        else {
            return Ok(());
        };
        if *alias != v.name() {
            return Ok(());
        }
        let Some(relation) = self.schema.node_relation(&ns.full_table_name()) else {
            return Ok(());
        };
        let Some(Scan::Rel {
            schema: rs,
            at: At::Table(r_alias),
            both: None,
            ..
        }) = self.scans.get(&r)
        else {
            return Ok(());
        };
        let end = if from_end { &rs.from_id } else { &rs.to_id };
        let end: Vec<&str> = end.columns();
        let Some(source) = relation.sources.iter().find(|s| {
            s.table == rs.full_table_name()
                && s.filter.is_none()
                && s.view_parameters.is_none()
                && s.use_final == rs.should_use_final()
                && relation.id.len() == end.len()
                && relation
                    .id
                    .iter()
                    .zip(&end)
                    .all(|(p, c)| s.columns.iter().any(|(q, col)| q == p && col == c))
        }) else {
            return Ok(());
        };
        let held = |p: &str| source.columns.iter().find(|(q, _)| q == p).map(|(_, c)| c);
        let read = self.demand.get(&v).cloned().unwrap_or_default();
        let r_alias = r_alias.clone();
        let end: Vec<String> = end.iter().map(|c| c.to_string()).collect();
        // #504: decide over the identity (end-id) columns only, from the
        // end node's declared/discovered column types (the relation's,
        // merged over its definitions by physical column; `ns` is the
        // relation's synthesized schema, whose are empty). No types at
        // all (a YAML-only schema): scalar embed, exactly as before.
        // The same where some types are known, not an identity column's: an
        // unknown type keeps its SQL (`VALUE_TYPES.md` §1). An `Array(…)`
        // identity
        // column expands at this scan (an ARRAY JOIN), and the element is
        // read thereafter (`Lowerer::physical`).
        //
        // The decision comes before the elision bail below (fix round 1):
        // a whole-node demand (`*`: `RETURN rip`, `collect(rip)`, a list's
        // element) or a property another source holds must not bypass it —
        // those reads join the node relation on this identity, grouped by
        // the whole array if it is one.
        let type_of = |p: &str, c: &str| {
            relation
                .column_types
                .get(c)
                .or_else(|| ns.column_types.get(c))
                .or_else(|| ns.column_types.get(p))
        };
        let array_ids: Vec<(
            String,
            String,
            crate::graph_catalog::schema_types::KeyPartType,
        )> = relation
            .id
            .iter()
            .zip(&end)
            .filter_map(|(p, c)| {
                type_of(p, c)
                    .and_then(|t| t.array_element())
                    .map(|e| (p.clone(), c.clone(), e))
            })
            .collect();
        // Elide (read the node from this row) when the row holds what is
        // read: the demanded properties, or — whole-node reads of an
        // array-valued end — every property of the relation. Otherwise
        // the node reads its (expanded, `node_relation_ctes`) relation and
        // this scan still expands, so the tie reads the element.
        let whole = read.contains(ALL_PROPERTIES);
        let elide = if whole {
            !array_ids.is_empty() && relation.properties.iter().all(|p| held(p).is_some())
        } else {
            !read.iter().any(|p| held(p).is_none())
        };
        // Record the expansions (inline: `ns` borrows `self.scans`).
        {
            let sanitize = |s: &str| -> String {
                s.chars()
                    .map(|ch| {
                        if ch.is_ascii_alphanumeric() || ch == '_' {
                            ch
                        } else {
                            '_'
                        }
                    })
                    .collect()
            };
            for (p, c, element) in &array_ids {
                if current_function_mapper().unwind().is_none() {
                    return unsupported(
                        "expanding an array-valued embedded end in this SQL dialect",
                    );
                }
                let key = (r_alias.clone(), c.clone());
                let alias = self
                    .expanded
                    .entry(key)
                    .or_insert_with(|| format!("__cg_{}_{}", sanitize(&r_alias), sanitize(c)))
                    .clone();
                if !self
                    .array_joins
                    .iter()
                    .any(|a: &ArrayJoin| a.alias == alias)
                {
                    self.array_joins.push(ArrayJoin {
                        expression: col_at(&r_alias, c),
                        alias: alias.clone(),
                        position: None,
                    });
                }
                self.expanded_types
                    .entry(v)
                    .or_default()
                    .insert(p.clone(), element.clone());
            }
        }
        if !elide {
            return Ok(()); // a whole node read from the relation, or another source's property
        }
        let element_of = |c: &str| {
            self.expanded
                .get(&(r_alias.clone(), c.to_string()))
                .cloned()
        };
        let physical = relation
            .id
            .iter()
            .zip(&end)
            .map(|(p, c)| (p.clone(), c.clone()))
            .collect();
        let props = if whole {
            // Every property this source holds, as a whole node's value reads them.
            source
                .columns
                .iter()
                .map(|(p, c)| {
                    let e = match element_of(c) {
                        Some(alias) => RenderExpr::TableAlias(TableAlias(alias)),
                        None => col_at(&r_alias, c),
                    };
                    (p.clone(), e)
                })
                .collect()
        } else {
            read.iter()
                .filter_map(|p| {
                    held(p).map(|c| {
                        let e = match element_of(c) {
                            Some(alias) => RenderExpr::TableAlias(TableAlias(alias)),
                            None => col_at(&r_alias, c),
                        };
                        (p.clone(), e)
                    })
                })
                .collect()
        };
        let scan = Scan::Node {
            schema: ns,
            label: label.clone(),
            at: At::Exported {
                alias: r_alias.clone(),
                physical,
                props,
            },
        };
        for c in &end {
            // An expanded column's element must not be NULL (no node);
            // the ARRAY JOIN itself drops an empty array (#504).
            let column = match element_of(c) {
                Some(alias) => RenderExpr::TableAlias(TableAlias(alias)),
                None => col_at(&r_alias, c),
            };
            self.filters
                .push(RenderExpr::OperatorApplicationExp(OperatorApplication {
                    operator: Operator::IsNotNull,
                    operands: vec![column],
                }));
        }
        self.scans.insert(v, scan);
        self.elided.insert(v, r);
        Ok(())
    }

    /// The table `ns`'s nodes are read from (its own, or its node relation's
    /// CTE, added to the query's CTEs when first read).
    pub(super) fn node_table(&mut self, ns: &NodeSchema) -> Result<String, LowerError> {
        let name = ns.full_table_name();
        if let Some(relation) = self.schema.node_relation(&name) {
            if !self.ctes.iter().any(|c| c.cte_name == name) {
                self.node_relation_ctes(&name, relation)?;
            }
        }
        Ok(name)
    }

    /// The CTEs of `relation`, read as `name`:
    ///
    /// * `{name}__cg_rows`: one row per row of each source (its table with
    ///   its view parameters, FINAL and `filter:`), its id under the id's
    ///   property names, and each other property `p` its source holds as
    ///   `p__cg{k}` (source `k`; NULL in other sources' rows), so that each
    ///   source's column keeps its own type;
    /// * `{name}`: one row per non-NULL id, each property the value of its
    ///   sources' columns (`any`: the rows of one id hold one value; checked
    ///   with `FunctionMapper::one_value` when `check_node_properties`: an
    ///   error when they hold several, #531), read through
    ///   `FunctionMapper::one_type_guard` when several sources hold it (on
    ///   each row, before the aggregate): an error unless their types
    ///   differ only in what changes no value.
    ///
    /// An identity column known to be an `Array` (#504) expands in its
    /// source arm: one row per element, and the grouping is by element.
    fn node_relation_ctes(
        &mut self,
        name: &str,
        relation: &NodeRelation,
    ) -> Result<(), LowerError> {
        const ROW: &str = "e";
        let rows = format!("{name}{ROWS}");
        let held = |p: &str| -> Vec<usize> {
            relation
                .sources
                .iter()
                .enumerate()
                .filter(|(_, s)| s.columns.iter().any(|(q, _)| q == p))
                .map(|(k, _)| k)
                .collect()
        };
        let others: Vec<&String> = relation
            .properties
            .iter()
            .filter(|p| !relation.id.contains(p))
            .collect();
        let mut input = Vec::new();
        for (k, source) in relation.sources.iter().enumerate() {
            let column = |p: &str| {
                source
                    .columns
                    .iter()
                    .find(|(q, _)| q == p)
                    .map(|(_, c)| col_at(ROW, c))
            };
            let physical_of = |p: &str| {
                source
                    .columns
                    .iter()
                    .find(|(q, _)| q == p)
                    .map(|(_, c)| c.clone())
            };
            // #504 (fix round 1): an identity column whose type is known
            // to be an array expands in this arm (one row per element, so
            // the relation groups by the element, not the whole array).
            let mut arm_joins: Vec<ArrayJoin> = Vec::new();
            let mut element_of: std::collections::HashMap<String, String> = Default::default();
            for p in &relation.id {
                let Some(c) = physical_of(p) else {
                    return unsupported(format!("internal: a source of {name} without its id"));
                };
                let Some(ty) = relation.column_types.get(&c) else {
                    continue;
                };
                if ty.array_element().is_some() {
                    if current_function_mapper().unwind().is_none() {
                        return unsupported(
                            "expanding an array-valued embedded end in this SQL dialect",
                        );
                    }
                    let sanitize = |s: &str| -> String {
                        s.chars()
                            .map(|ch| {
                                if ch.is_ascii_alphanumeric() || ch == '_' {
                                    ch
                                } else {
                                    '_'
                                }
                            })
                            .collect()
                    };
                    let alias = format!("__cg_id_{}", sanitize(p));
                    arm_joins.push(ArrayJoin {
                        expression: col_at(ROW, &c),
                        alias: alias.clone(),
                        position: None,
                    });
                    element_of.insert(p.clone(), alias);
                }
            }
            let mut items = Vec::new();
            // Each source's id as the label's ids are compared (I1): the
            // sources' columns meet in this union.
            for (i, p) in relation.id.iter().enumerate() {
                let Some(c) = column(p) else {
                    return unsupported(format!("internal: a source of {name} without its id"));
                };
                let c = match element_of.get(p) {
                    Some(alias) => RenderExpr::TableAlias(TableAlias(alias.clone())),
                    None => c,
                };
                items.push(select(self.comparable(&relation.label, i, c), p));
            }
            for p in &others {
                for j in held(p) {
                    let value = match j == k {
                        true => column(p).unwrap_or(RenderExpr::Literal(Literal::Null)),
                        false => RenderExpr::Literal(Literal::Null),
                    };
                    items.push(select(value, &format!("{p}__cg{j}")));
                }
            }
            let filters = match &source.filter {
                Some(f) => match f.to_sql(ROW) {
                    Ok(sql) => Some(RenderExpr::Raw(format!("({sql})"))),
                    Err(e) => return unsupported(format!("schema filter: {e}")),
                },
                None => None,
            };
            let table = ViewTableRef::parameterized_name(
                &source.table,
                source.view_parameters.as_deref(),
                self.options.view_parameter_values.as_ref(),
            );
            let mut arm = RenderPlan {
                select: SelectItems {
                    items,
                    distinct: false,
                },
                from: FromTableItem(Some(ViewTableRef {
                    name: table,
                    alias: Some(ROW.to_string()),
                    use_final: source.use_final,
                })),
                filters: FilterItems(filters),
                ..empty_plan()
            };
            arm.array_join = ArrayJoinItem(arm_joins);
            input.push(arm);
        }
        if self.ctes.iter().any(|c| c.cte_name == rows) {
            return unsupported(format!("internal: {rows} without {name}"));
        }
        self.ctes.push(Cte::new(
            rows.clone(),
            CteContent::Structured(Box::new(RenderPlan {
                union: UnionItems(Some(Union {
                    input,
                    union_type: UnionType::All,
                })),
                ..empty_plan()
            })),
            false,
        ));

        let mapper = current_function_mapper();
        let Some(spelling) = mapper.unwind() else {
            return unsupported("a node embedded in edge tables in this SQL dialect");
        };
        let ids: Vec<RenderExpr> = relation.id.iter().map(|p| col_at(ROW, p)).collect();
        let mut items: Vec<_> = relation
            .id
            .iter()
            .zip(&ids)
            .map(|(p, c)| select(c.clone(), p))
            .collect();
        for p in &others {
            let columns: Vec<String> = held(p)
                .into_iter()
                .map(|j| render_expr_to_sql_plain(&col_at(ROW, &format!("{p}__cg{j}"))))
                .collect();
            // The guard reads the columns' types (constant over a column, not
            // over an aggregate), so it is applied before `any`.
            let value =
                match columns.as_slice() {
                    [one] => one.clone(),
                    _ => match mapper.one_type_guard(&columns) {
                        Some(v) => v,
                        None => return unsupported(
                            "a property of a node embedded in several sources in this SQL dialect",
                        ),
                    },
                };
            // A node has one value of a property. Rows of one id that hold
            // several are no node's: any of them is read, or, checked
            // (`check_node_properties`), they are an error (#531).
            let value = match self.options.check_node_properties {
                true => {
                    let message = format!(
                        "ClickGraph: rows of one :{} node hold several values of its property \
                         {p}: the property is not the node's, or its id columns do not identify it",
                        relation.label
                    );
                    match mapper.one_value(&value, &message) {
                        Some(v) => v,
                        None => {
                            return unsupported(
                                "checking a node property's values in this SQL dialect",
                            )
                        }
                    }
                }
                false => {
                    // Array/Map/Tuple/Dynamic cannot be inside Nullable on
                    // ClickHouse 25.8: `anyIf`, not `anyIfOrNull`. (#1490)
                    let is_complex = relation
                        .sources
                        .iter()
                        .flat_map(|s| s.columns.iter())
                        .filter(|(prop, _)| prop.as_str() == p.as_str())
                        .any(|(_, column)| {
                            relation.column_types.get(column).is_some_and(
                                crate::graph_catalog::schema_types::KeyPartType::is_complex,
                            )
                        });
                    mapper.any_non_null(&value, is_complex)
                }
            };
            items.push(select(RenderExpr::Raw(value), p));
        }
        let not_null: Vec<String> = ids
            .iter()
            .map(|c| format!("NOT {}", (spelling.is_null)(&render_expr_to_sql_plain(c))))
            .collect();
        self.ctes.push(Cte::new(
            name.to_string(),
            CteContent::Structured(Box::new(RenderPlan {
                select: SelectItems {
                    items,
                    distinct: false,
                },
                from: FromTableItem(Some(ViewTableRef {
                    name: rows,
                    alias: Some(ROW.to_string()),
                    use_final: false,
                })),
                filters: FilterItems(Some(RenderExpr::Raw(not_null.join(" AND ")))),
                group_by: GroupByExpressions(ids),
                ..empty_plan()
            })),
            false,
        ));
        Ok(())
    }
}
