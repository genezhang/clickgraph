//! UNWIND (P-4c S7c, `docs/design/EXPLICIT_SCOPE.md` §3, §4.4): one record
//! per element of a list; an empty list or NULL gives none, and a value that
//! is not a list gives one record of itself.
//!
//! The rows so far become a CTE whose SELECT repeats each of them once per
//! element (`ARRAY JOIN`, `FunctionMapper::unwind`) and exports the scope
//! plus the element as a value, and a new segment reads from it (as after a
//! SKIP / LIMIT).
//!
//! Whether the expression is a list is decided here, from the expression
//! ([`Kind`]): a list literal, `collect()`, `range()`, … is a list; a
//! literal, an arithmetic or comparison, a property whose type the schema
//! declares is not (UNWIND reads it as the list of itself, or of nothing
//! when NULL); a value of unknown type (a parameter, an undeclared property,
//! …) is read as a list and fails the query when it is not one, rather than
//! repeating a row per entry of a map.
//!
//! Rows in an order (after an ORDER BY) keep it, and each row's elements
//! follow it in list order: the rows are numbered in their order first (a
//! CTE), and the next rows are ordered by that number, then by the
//! element's position.
//!
//! A node, relationship or path in the list is `Unsupported` (S7e lists);
//! a map's keys are carried where the list says what each key's value is
//! (literals, aggregates and arithmetic of proven values, or properties
//! of a plain column type), so `m.k` reads its
//! value as that type; a list that does not (a parameter, a mix of types
//! under one key) leaves `m.k` refused, as a `Dynamic` read joins on no rows
//! on ClickHouse 25.8 and has no order, group or sum anywhere.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::graph_catalog::expression_parser::PropertyValue;
use crate::graph_catalog::schema_types::{KeyPartType, SchemaType};
use crate::query_planner::logical_expr::{self as lx, LogicalExpr};
use crate::render_plan::render_expr::{Literal, RenderCase, RenderExpr, TableAlias};
use crate::render_plan::RenderPlan;
use crate::render_plan::{ArrayJoin, OrderByItem, OrderByOrder};
use crate::sql_generator::emitters::clickhouse::function_registry::{
    function_return_kind, FnReturnKind,
};
use crate::sql_generator::emitters::clickhouse::to_sql_query::{
    order_keys_to_sql_plain, render_expr_to_sql_plain, render_plan_parts_plain, PlainCte,
};
use crate::sql_generator::function_mapper::{current_function_mapper, Unwind};

use super::elements::Elem;
use super::{
    col_at, parse_var, select, table_ref, unsupported, Body, Exports, LowerError, Lowerer, MapKeys,
    ParamKind, RowOrder, Scan,
};
use crate::bound_plan::types::{BindingKind, VarId};

/// The element a SELECT's `ARRAY JOIN` repeats its row for, and its position
/// in the list.
const ELEMENT: &str = "__cg_element";
const POSITION: &str = "__cg_position";
/// A row's number in the order of the rows ([`Lowerer::number_rows`]).
const ROW_NUMBER: &str = "__cg_row";
/// The alias of the table of one row (`Unwind::one_row`).
const ONE_ROW: &str = "__cg_one";

impl Lowerer<'_> {
    /// What a projected, unwound or comprehension variable is.
    pub(super) fn var_kind(&self, v: VarId) -> Option<Kind> {
        let before = self
            .no_column_kinds
            .get()
            .then(|| self.kinds_before.get(&v).cloned())
            .flatten();
        before
            .or_else(|| self.kinds.get(&v).cloned())
            .or_else(|| self.local_kinds.borrow().get(&v).cloned())
    }

    /// Record `kind`, the kind of `expr`, as variable `v`'s
    /// ([`Self::set_kind`]).
    pub(super) fn record_kind(&mut self, v: VarId, expr: &LogicalExpr, kind: Kind) {
        let before = self.kind_before_column_types(expr);
        self.set_kind(v, kind, before);
    }

    /// Variable `v` is of `kind`, and of `before` with properties' column
    /// types left unread (`kind_before_column_types`). Every variable's kind
    /// is set here, so the two never disagree on which variables they know.
    pub(super) fn set_kind(&mut self, v: VarId, kind: Kind, before: Kind) {
        match before != kind {
            true => self.kinds_before.insert(v, before),
            false => self.kinds_before.remove(&v),
        };
        self.kinds.insert(v, kind);
    }

    /// `nodes(p)` / `relationships(p)` (`f`) whose elements are all of one
    /// label (one definition): what they are. A variable-length part must
    /// carry them as tuples (the demand pass) and walk one definition. A
    /// path an OPTIONAL MATCH may leave NULL is not: its list would be NULL.
    pub(super) fn path_elem(&self, f: &lx::ScalarFnCall) -> Option<Elem> {
        let (p, nodes) = self.path_part(f)?;
        if self.grouped_paths.contains(&p) {
            return None;
        }
        let elements = self.paths.get(&p)?;
        let mut elem: Option<Elem> = None;
        let mut agree = |e: Elem| -> Option<()> {
            match &elem {
                Some(x) if *x != e => None,
                _ => {
                    elem = Some(e);
                    Some(())
                }
            }
        };
        if nodes {
            for v in &elements.nodes {
                agree(self.elem_of(*v)?)?;
            }
        }
        for r in &elements.rels {
            match self.scans.get(r)? {
                Scan::Path {
                    walked: super::Walked::One { schema, rel_type },
                    node_tuples,
                    rel_tuples,
                    ..
                } => {
                    if nodes && *node_tuples && schema.from_node == schema.to_node {
                        agree(Elem::Node(schema.from_node.clone()))?;
                    } else if !nodes && *rel_tuples {
                        agree(Elem::Rel {
                            rel_type: rel_type.clone(),
                            from: schema.from_node.clone(),
                            to: schema.to_node.clone(),
                        })?;
                    } else {
                        return None;
                    }
                }
                Scan::Path { .. } => return None,
                _ if !nodes => agree(self.elem_of(*r)?)?,
                _ => {}
            }
        }
        elem
    }

    /// The path and whether `f` is its `nodes()` (else `relationships()`).
    pub(super) fn path_part(&self, f: &lx::ScalarFnCall) -> Option<(VarId, bool)> {
        let [LogicalExpr::TableAlias(lx::TableAlias(n))] = f.args.as_slice() else {
            return None;
        };
        let p = parse_var(n).filter(|p| matches!(self.binding(*p).kind, BindingKind::Path))?;
        if self.binding(p).nullable {
            return None;
        }
        match f.name.to_ascii_lowercase().as_str() {
            "nodes" => Some((p, true)),
            "relationships" => Some((p, false)),
            _ => None,
        }
    }

    /// A variable-length relationship's list as a list's elements: what
    /// they are, when its walk carries them (one definition).
    pub(super) fn walk_rel_elem(&self, r: VarId) -> Option<Elem> {
        match self.scans.get(&r)? {
            Scan::Path {
                walked: super::Walked::One { schema, rel_type },
                rel_tuples: true,
                ..
            } if !self.binding(r).nullable => Some(Elem::Rel {
                rel_type: rel_type.clone(),
                from: schema.from_node.clone(),
                to: schema.to_node.clone(),
            }),
            _ => None,
        }
    }
}

/// What list `e`'s elements are, as far as ClickHouse's order of a list is
/// concerned (`Lowerer::scalar_list_one_class`).
#[derive(Debug, Clone, PartialEq)]
enum Shape {
    /// NULL, or an element of `[]`: meets any shape.
    Any,
    /// A number literal or a numeric function: integers and floats have a
    /// common type.
    Num,
    Str,
    Bool,
    List(Box<Shape>),
    /// A property whose column is of this one type in every label / type
    /// (`Dynamic` / `Variant` / `JSON` excluded): a type is its own meet only.
    Typed(String),
    /// Not known to be one shape.
    Mixed,
}

/// What every value of an expression is ([`Lowerer::plain_value`]):
/// numbers compare across their types, so they are one.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Plain {
    Num,
    Str,
    Bool,
    List(Box<Plain>),
}

impl Plain {
    /// Of a column of ClickHouse type `raw` (lowercase); `None`: a type
    /// whose values ClickHouse would compare as another's (`Date`, `Enum`).
    fn of_type(raw: &str) -> Option<Plain> {
        let inner = |outer: &str| raw.strip_prefix(outer)?.strip_suffix(')');
        if let Some(element) = inner("array(") {
            return Plain::of_type(element).map(|p| Plain::List(Box::new(p)));
        }
        if let Some(value) = inner("nullable(").or_else(|| inner("lowcardinality(")) {
            return Plain::of_type(value);
        }
        let number = |name: &str| {
            raw.strip_prefix(name)
                .is_some_and(|bits| bits.bytes().all(|b| b.is_ascii_digit()))
        };
        match raw {
            "bool" => Some(Plain::Bool),
            "string" => Some(Plain::Str),
            _ if number("int") || number("uint") || number("float") => Some(Plain::Num),
            _ => None,
        }
    }

    fn element(self) -> Option<Plain> {
        match self {
            Plain::List(element) => Some(*element),
            _ => None,
        }
    }

    /// How deep a list of lists it is (0: not a list).
    pub(super) fn list_depth(&self) -> usize {
        match self {
            Plain::List(element) => 1 + element.list_depth(),
            _ => 0,
        }
    }
}

impl Shape {
    fn meet(self, other: Shape) -> Shape {
        match (self, other) {
            (Shape::Any, s) | (s, Shape::Any) => s,
            (Shape::List(a), Shape::List(b)) => Shape::List(Box::new(a.meet(*b))),
            (a, b) if a == b && a != Shape::Mixed => a,
            _ => Shape::Mixed,
        }
    }
}

/// Whether `t` is, at any nesting depth, a float type.
fn type_has_float(t: &KeyPartType) -> bool {
    t.schema == SchemaType::Float || t.array_element().is_some_and(|e| type_has_float(&e))
}

/// A literal element's type for the bool-and-number detection (#1573
/// review): a `NULL` meets any type here, so `[true, null, 1]` and
/// `[[true], [1]]` are detected. `None`: not a literal list element.
fn literal_bool_number_type(
    e: &LogicalExpr,
) -> Option<Option<crate::sql_generator::literal_list::LiteralType>> {
    use crate::sql_generator::literal_list::LiteralType;
    Some(Some(match e {
        LogicalExpr::Literal(lx::Literal::Null) => LiteralType::Any,
        LogicalExpr::Literal(lx::Literal::Integer(_) | lx::Literal::Float(_)) => {
            LiteralType::Number
        }
        LogicalExpr::Literal(lx::Literal::Boolean(_)) => LiteralType::Boolean,
        LogicalExpr::Literal(lx::Literal::String(_)) => LiteralType::String,
        LogicalExpr::List(xs) => {
            match crate::sql_generator::literal_list::meeting_type(xs, &literal_bool_number_type)? {
                Some(t) => LiteralType::List(Box::new(t)),
                None => return None,
            }
        }
        _ => return None,
    }))
}

impl Lowerer<'_> {
    /// Whether the elements of list `e` are provably of one type that
    /// ClickHouse orders natively and Cypher orders the same way: literals of
    /// numbers, of strings or of booleans, a `range()` / `split()` /
    /// `keys()`, a `collect` of such, a property of one declared type, and
    /// the variables that are one of those (a `WITH` item, an unwound
    /// element). `false`: the elements may be of several types, and the list
    /// is ordered by the element key (`mixed_order`).
    pub(super) fn scalar_list_one_class(&self, e: &LogicalExpr) -> bool {
        matches!(
            self.shape(e, 8),
            Shape::List(s) if !matches!(*s, Shape::Mixed | Shape::List(_))
        )
    }

    /// What every value of `e` is, where that is proved (#1478): the one
    /// condition on which the mapper's three-valued list comparison pairs
    /// elements. `None` keeps today's SQL (`VALUE_TYPES.md` §1): a value
    /// not known here (an unbound parameter, an undeclared property, a
    /// map's key), `[]` and a list of NULLs (no element type), values of
    /// several types (a `Variant`), a date or a duration, and a list that
    /// may hold a NULL list. A NULL among scalars is what the comparison
    /// is for. A bound parameter is known by its kind (#1664,
    /// [`ParamKind`]): the server computed it from the value it
    /// substitutes; a NULL-valued parameter is a NULL element here (its
    /// list's plain value is read by skipping it, as a NULL literal).
    pub(super) fn plain_value(&self, e: &LogicalExpr) -> Option<Plain> {
        self.plain_value_of(e, &[], 8)
    }

    /// `params`: the comprehension parameters `e` is inside of.
    fn plain_value_of(
        &self,
        e: &LogicalExpr,
        params: &[(VarId, Plain)],
        depth: usize,
    ) -> Option<Plain> {
        use lx::Operator as O;
        if depth == 0 {
            return None;
        }
        let plain = |x: &LogicalExpr| self.plain_value_of(x, params, depth - 1);
        // A NULL element: the literal, or a parameter bound to NULL
        // (#1664, `[$i]` with `i = null`): both substitute to NULL.
        let null = |x: &LogicalExpr| {
            matches!(x, LogicalExpr::Literal(lx::Literal::Null))
                || matches!(x, LogicalExpr::Parameter(p) if self.options.parameter_kinds.get(p) == Some(&ParamKind::Null))
        };
        let list = |x: Plain| Plain::List(Box::new(x));
        match e {
            LogicalExpr::List(xs) => {
                let mut values = xs.iter().filter(|x| !null(x));
                let first = plain(values.next()?)?;
                let one = values.all(|x| plain(x).as_ref() == Some(&first));
                let null_list = matches!(first, Plain::List(_)) && xs.iter().any(null);
                (one && !null_list).then(|| list(first))
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let v = parse_var(n)?;
                if let Some((_, p)) = params.iter().find(|(x, _)| *x == v) {
                    return Some(p.clone());
                }
                match self.unwound_lists.get(&v) {
                    Some(source) => plain(source)?.element(),
                    None => plain(self.projected.get(&v)?),
                }
            }
            LogicalExpr::PropertyAccessExp(_) => match self.shape(e, 1) {
                Shape::Typed(raw) => Plain::of_type(&raw),
                _ => None,
            },
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                let numbers = || op.operands.iter().all(|x| plain(x) == Some(Plain::Num));
                match op.operator {
                    O::Addition => {
                        let first = plain(op.operands.first()?)?;
                        (op.operands
                            .iter()
                            .all(|x| plain(x).as_ref() == Some(&first)))
                        .then_some(first)
                        .filter(|p| *p != Plain::Bool)
                    }
                    O::Subtraction
                    | O::Multiplication
                    | O::Division
                    | O::ModuloDivision
                    | O::Exponentiation => numbers().then_some(Plain::Num),
                    _ => None,
                }
            }
            LogicalExpr::ScalarFnCall(f) => {
                if let Some((how, x, body, source)) = comprehension(f) {
                    let source = plain(source)?;
                    if how == Comprehension::Filter {
                        return Some(source);
                    }
                    let mut params = params.to_vec();
                    params.push((x, source.element()?));
                    return self.plain_value_of(body, &params, depth - 1).map(list);
                }
                match self.shape(e, 1) {
                    Shape::Num => Some(Plain::Num),
                    Shape::Str => Some(Plain::Str),
                    Shape::List(element) if *element == Shape::Num => Some(list(Plain::Num)),
                    Shape::List(element) if *element == Shape::Str => Some(list(Plain::Str)),
                    _ => None,
                }
            }
            LogicalExpr::AggregateFnCall(f) => match f.name.to_ascii_lowercase().as_str() {
                "collect" => plain(f.args.first()?).map(list),
                "count" => Some(Plain::Num),
                _ => None,
            },
            LogicalExpr::ArraySlicing { array, .. } => plain(array),
            LogicalExpr::Literal(_) => match self.shape(e, 1) {
                Shape::Num => Some(Plain::Num),
                Shape::Str => Some(Plain::Str),
                Shape::Bool => Some(Plain::Bool),
                _ => None,
            },
            // A bound parameter (#1664): its kind, computed by the
            // transports from the value substituted for it. Unbound (or
            // a kind that proves nothing): `None`, today's SQL.
            LogicalExpr::Parameter(p) => match self.options.parameter_kinds.get(p) {
                Some(ParamKind::Num) => Some(Plain::Num),
                Some(ParamKind::Str) => Some(Plain::Str),
                Some(ParamKind::ListNum) => Some(list(Plain::Num)),
                Some(ParamKind::ListStr) => Some(list(Plain::Str)),
                Some(ParamKind::Null) | None => None,
            },
            _ => None,
        }
    }

    /// Whether list `xs` provably holds a boolean beside a number, and
    /// nothing else (#1573): every element is a boolean (`Kind::Boolean`,
    /// `Shape::Bool`, a `Bool`-typed property column) or a number
    /// (`Shape::Num`, a numeric `Shape::Typed` column), with at least one
    /// of each. The printer cannot see column types, so a property list
    /// of this shape is spelled by the lowering as a list of the any-type
    /// value; any unproved element leaves the list as it was.
    pub(super) fn list_is_bool_and_number(&self, xs: &[LogicalExpr]) -> bool {
        // #1573 review: a `NULL` element is neutral here (it meets any
        // type): `[true, null, 1]` is a bool-and-number list whose
        // `NULL` spells `CAST(NULL AS Dynamic)` with the rest.
        let mut boolean = false;
        let mut number = false;
        for x in xs {
            if self.kind(x) == Kind::Null {
                continue;
            }
            match self.element_bool_or_number(x) {
                Some(true) => boolean = true,
                Some(false) => number = true,
                None => return false,
            }
        }
        boolean && number
    }

    /// Whether `x` is provably a boolean (`Some(true)`) or a number
    /// (`Some(false)`), else `None` (#1573 review): a boolean kind, a
    /// boolean shape, a numeric shape, or a property of one declared
    /// or column type. Shared by the bool-and-number list prover and
    /// the join guard's type-disjoint exclusion.
    pub(super) fn element_bool_or_number(&self, x: &LogicalExpr) -> Option<bool> {
        if self.kind(x) == Kind::Boolean {
            return Some(true);
        }
        match self.shape(x, 8) {
            Shape::Bool => Some(true),
            Shape::Num => Some(false),
            Shape::Typed(t) => {
                let t = t
                    .strip_prefix("nullable(")
                    .and_then(|t| t.strip_suffix(')'))
                    .unwrap_or(&t);
                if t == "bool" {
                    Some(true)
                } else if ["int", "uint", "float", "decimal", "bfloat"]
                    .iter()
                    .any(|p| t.starts_with(p))
                {
                    Some(false)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Whether list expression `e` is spelled with `Dynamic` elements
    /// as a bool-and-number list (#1573 review): a literal list meeting
    /// as bool-and-number at any depth, a property list
    /// [`Self::list_is_bool_and_number`] proves, or a variable a
    /// `WITH` projected one. A list parameter is never one (#1573
    /// review round 2): it keeps main's spelling, and a `dynamicType`
    /// guard on its element is Code 43 (the value is not `Dynamic`).
    /// Its element reads are `Dynamic` reads: guarded in a filter join
    /// (#1623 pattern), cast back where an index picks a known type.
    pub(super) fn is_dynamic_bool_number_list(&self, e: &LogicalExpr) -> bool {
        self.is_dynamic_bool_number_list_at(e, 8)
    }

    fn is_dynamic_bool_number_list_at(&self, e: &LogicalExpr, depth: usize) -> bool {
        if depth == 0 {
            return false;
        }
        match e {
            LogicalExpr::Parameter(_) => false,
            LogicalExpr::List(xs) => {
                self.list_is_bool_and_number(xs)
                    || matches!(
                        crate::sql_generator::literal_list::meeting_type(
                            xs,
                            &literal_bool_number_type
                        ),
                        Some(Some(ref t))
                            if crate::sql_generator::literal_list::contains_bool_number(t)
                    )
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => parse_var(n)
                .and_then(|v| self.projected.get(&v))
                .is_some_and(|src| self.is_dynamic_bool_number_list_at(src, depth - 1)),
            _ => false,
        }
    }

    /// Whether `e` is such a list or, written out, holds one at any depth.
    pub(super) fn holds_dynamic_bool_number_list(&self, e: &LogicalExpr) -> bool {
        self.is_dynamic_bool_number_list(e)
            || matches!(e, LogicalExpr::List(xs)
                if xs.iter().any(|x| self.holds_dynamic_bool_number_list(x)))
    }

    /// Whether written-out list `e` (or one a `WITH` projected) holds an
    /// element, at any depth, whose type nothing here proves.
    pub(super) fn holds_unproved_element(&self, e: &LogicalExpr) -> bool {
        self.resolve_list_elements(e, 8).is_some_and(|xs| {
            xs.iter().any(|x| match x {
                LogicalExpr::Literal(_) => false,
                // A list of its own holding a column is spelled in the column's type.
                LogicalExpr::List(ys) => {
                    ys.iter().any(|y| !matches!(y, LogicalExpr::Literal(_)))
                        || self.holds_unproved_element(x)
                }
                // A `UInt8` column proves neither: booleans are stored so.
                _ if matches!(self.shape(x, 8), Shape::Typed(ref t)
                    if matches!(t.as_str(), "uint8" | "nullable(uint8)")) =>
                {
                    true
                }
                _ => self.kind(x) != Kind::Null && self.element_bool_or_number(x).is_none(),
            })
        })
    }

    /// The elements of list expression `e`, following a `WITH` item to
    /// its source list; `None` where `e` is no written-out list.
    fn resolve_list_elements(&self, e: &LogicalExpr, depth: usize) -> Option<Vec<LogicalExpr>> {
        if depth == 0 {
            return None;
        }
        match e {
            LogicalExpr::List(xs) => Some(xs.clone()),
            LogicalExpr::TableAlias(lx::TableAlias(n)) => parse_var(n)
                .and_then(|v| self.projected.get(&v))
                .and_then(|src| self.resolve_list_elements(src, depth - 1)),
            _ => None,
        }
    }

    /// The cast target a subscript read off a bool-and-number list
    /// takes, where the index picks an element of a known type (#1573
    /// review): the read is `Dynamic`, which `sum`, `AND` and a filter
    /// refuse (Codes 43/59), so it casts back to the element's type.
    /// `None`: not such a list, no literal index, out of range, or the
    /// element's type is not proved (the read stays `Dynamic`).
    pub(super) fn bool_number_subscript_target(
        &self,
        array: &LogicalExpr,
        index: &LogicalExpr,
    ) -> Option<KeyPartType> {
        if !self.is_dynamic_bool_number_list(array) {
            return None;
        }
        let xs = self.resolve_list_elements(array, 8)?;
        let LogicalExpr::Literal(lx::Literal::Integer(i)) = index else {
            return None;
        };
        let idx = match *i >= 0 {
            true => *i as usize,
            false => xs.len().checked_sub((*i).unsigned_abs() as usize)?,
        };
        xs.get(idx)
            .and_then(|x| self.bool_number_element_target(x, 8))
    }

    /// The type element `x` of a bool-and-number list is known to be,
    /// where proved: a literal's type, a boolean expression's, a
    /// property's declared or column type, a `WITH` item's source.
    fn bool_number_element_target(&self, x: &LogicalExpr, depth: usize) -> Option<KeyPartType> {
        if depth == 0 {
            return None;
        }
        let typed = |t: &str| Some(KeyPartType::parse(t));
        match x {
            LogicalExpr::Literal(lx::Literal::Integer(_)) => typed("Int64"),
            LogicalExpr::Literal(lx::Literal::Float(_)) => typed("Float64"),
            LogicalExpr::Literal(lx::Literal::Boolean(_)) => typed("Bool"),
            LogicalExpr::Literal(lx::Literal::String(_)) => typed("String"),
            LogicalExpr::Literal(lx::Literal::Null) => None,
            LogicalExpr::PropertyAccessExp(pa) => {
                let (PropertyValue::Column(p), Some(v)) =
                    (&pa.column, parse_var(&pa.table_alias.0))
                else {
                    return None;
                };
                let declared = self.declared_types(v, p);
                if !declared.is_empty() && declared.iter().all(|t| t.is_some()) {
                    let first = declared[0].unwrap();
                    if declared.iter().all(|t| *t == Some(first)) {
                        return match first {
                            SchemaType::Boolean => typed("Bool"),
                            SchemaType::Integer => typed("Int64"),
                            SchemaType::Float => typed("Float64"),
                            SchemaType::String => typed("String"),
                            _ => None,
                        };
                    }
                    return None;
                }
                let columns = self.property_columns(v, p);
                let first = columns.first().copied().flatten()?;
                if columns.iter().any(|t| *t != Some(first)) {
                    return None;
                }
                let raw = first.raw.to_ascii_lowercase();
                let raw = raw
                    .strip_prefix("nullable(")
                    .and_then(|t| t.strip_suffix(')'))
                    .unwrap_or(&raw);
                if raw == "bool" {
                    typed("Bool")
                } else if let Some(n) = raw.strip_prefix("uint") {
                    typed(&format!("UInt{n}"))
                } else if let Some(n) = raw.strip_prefix("int") {
                    typed(&format!("Int{n}"))
                } else if let Some(n) = raw.strip_prefix("float") {
                    typed(&format!("Float{n}"))
                } else if raw == "string" {
                    typed("String")
                } else {
                    None
                }
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => parse_var(n)
                .and_then(|v| self.projected.get(&v))
                .and_then(|src| self.bool_number_element_target(src, depth - 1)),
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("toInteger") => {
                typed("Int64")
            }
            LogicalExpr::ScalarFnCall(f) if f.name.eq_ignore_ascii_case("toFloat") => {
                typed("Float64")
            }
            _ if self.kind(x) == Kind::Boolean => typed("Bool"),
            _ => None,
        }
    }

    fn shape(&self, e: &LogicalExpr, depth: usize) -> Shape {
        use lx::Operator as O;
        if depth == 0 {
            return Shape::Mixed;
        }
        let shape = |x: &LogicalExpr| self.shape(x, depth - 1);
        match e {
            LogicalExpr::Literal(lx::Literal::Null) => Shape::Any,
            LogicalExpr::Literal(lx::Literal::Integer(_) | lx::Literal::Float(_)) => Shape::Num,
            LogicalExpr::Literal(lx::Literal::String(_)) => Shape::Str,
            LogicalExpr::Literal(lx::Literal::Boolean(_)) => Shape::Bool,
            LogicalExpr::List(xs) => Shape::List(Box::new(
                xs.iter()
                    .map(shape)
                    .reduce(Shape::meet)
                    .unwrap_or(Shape::Any),
            )),
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let Some(v) = parse_var(n) else {
                    return Shape::Mixed;
                };
                if let Some(list) = self.unwound_lists.get(&v) {
                    // An unwound element is an element of its list.
                    return match shape(list) {
                        Shape::List(element) => *element,
                        _ => Shape::Mixed,
                    };
                }
                match self.projected.get(&v) {
                    Some(source) => shape(source),
                    None => Shape::Mixed,
                }
            }
            LogicalExpr::PropertyAccessExp(pa) => {
                let (PropertyValue::Column(p), Some(v)) =
                    (&pa.column, parse_var(&pa.table_alias.0))
                else {
                    return Shape::Mixed;
                };
                let types = self.property_columns(v, p);
                let Some(first) = types.first().copied().flatten() else {
                    return Shape::Mixed;
                };
                let raw = first.raw.to_ascii_lowercase();
                let any = ["dynamic", "variant", "json"]
                    .iter()
                    .any(|t| raw.contains(t));
                match types.iter().all(|t| *t == Some(first)) && !any {
                    true => Shape::Typed(raw),
                    false => Shape::Mixed,
                }
            }
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                match (op.operator, op.operands.as_slice()) {
                    (
                        O::Subtraction
                        | O::Multiplication
                        | O::Division
                        | O::ModuloDivision
                        | O::Exponentiation,
                        _,
                    ) => Shape::Num,
                    // `+` is a number's, a string's, or a list's.
                    (O::Addition, [a, b]) => match (shape(a), shape(b)) {
                        (Shape::Num, Shape::Num) => Shape::Num,
                        (Shape::Str, Shape::Str) => Shape::Str,
                        _ => Shape::Mixed,
                    },
                    (O::Addition | O::Distinct, _) => Shape::Mixed,
                    // The rest (comparisons, `AND`, `IN`, `IS NULL` ...) are
                    // booleans, as `Lowerer::kind` has them.
                    _ => Shape::Bool,
                }
            }
            LogicalExpr::ScalarFnCall(f) => match f.name.to_ascii_lowercase().as_str() {
                "range" => Shape::List(Box::new(Shape::Num)),
                "split" | "keys" => Shape::List(Box::new(Shape::Str)),
                "size" | "length" | "tointeger" | "tofloat" | "abs" | "ceil" | "floor"
                | "round" | "sign" | "sqrt" | "exp" | "log" | "log10" | "rand" => Shape::Num,
                "tostring" | "tolower" | "toupper" | "trim" | "ltrim" | "rtrim" | "substring"
                | "replace" | "left" | "right" | "type" => Shape::Str,
                "toboolean" => Shape::Bool,
                _ => Shape::Mixed,
            },
            LogicalExpr::AggregateFnCall(f) => match f.name.to_ascii_lowercase().as_str() {
                "collect" => match f.args.first() {
                    Some(x) => Shape::List(Box::new(shape(x))),
                    None => Shape::Mixed,
                },
                "count" => Shape::Num,
                _ => Shape::Mixed,
            },
            _ => Shape::Mixed,
        }
    }

    /// Whether unwinding `e` may give an element held as a `Variant`
    /// (#1574): `shape(e)` is `List(Mixed)` (a literal mixed list, an
    /// `[x.s, x.n]` element list, a mixed list with a NULL element), or
    /// `Mixed` from a directly-unwound `Array(Variant(...))` column (the
    /// same `Variant` test [`Self::shape`] applies). A WITH variable
    /// projected from such a column is followed to its source.
    fn unwind_may_hold_variant(&self, e: &LogicalExpr) -> bool {
        match self.shape(e, 8) {
            // A list whose elements already meet in one common type
            // (`list_meeting_type`, #1396: `Nullable(Int128)`) holds no
            // `Variant` element, NULL included.
            Shape::List(inner) => {
                matches!(*inner, Shape::Mixed) && !self.list_meets_in_common_type(e)
            }
            Shape::Mixed => self.variant_array_column(e),
            _ => false,
        }
    }

    /// Whether `e` (or the list a WITH variable was projected from) is a
    /// list literal whose elements meet in one common type: a
    /// [`Self::list_meeting_type`] target, or elements of numeric types
    /// only (which meet in a numeric type in either dialect, #1396: a
    /// `UInt64` and an `Int64` column), so no element is a `Variant`.
    fn list_meets_in_common_type(&self, e: &LogicalExpr) -> bool {
        let mut e = e;
        loop {
            match e {
                LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                    let Some(v) = parse_var(n) else { return false };
                    let Some(source) = self.projected.get(&v) else {
                        return false;
                    };
                    e = source;
                }
                LogicalExpr::List(xs) => {
                    if self.list_meeting_type(xs).is_some() {
                        return true;
                    }
                    return xs.iter().all(|x| match self.shape(x, 8) {
                        Shape::Num | Shape::Any => true,
                        Shape::Typed(raw) => {
                            let raw = raw.trim_start_matches("nullable(");
                            ["int", "uint", "float", "decimal", "bfloat"]
                                .iter()
                                .any(|p| raw.starts_with(p))
                        }
                        _ => false,
                    });
                }
                _ => return false,
            }
        }
    }

    /// Whether `e` is a variable UNWIND exported from a list that may
    /// hold a `Variant` element (#1574), following a WITH projection of
    /// it (`WITH e AS f` `count(f)` is `count(e)`).
    pub(super) fn is_variant_unwound(&self, e: &LogicalExpr) -> bool {
        let mut e = e;
        loop {
            match e {
                LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                    let Some(v) = parse_var(n) else { return false };
                    if self.variant_unwound.contains(&v) {
                        return true;
                    }
                    let Some(source) = self.projected.get(&v) else {
                        return false;
                    };
                    e = source;
                }
                _ => return false,
            }
        }
    }

    /// Whether `e` is a property whose column is an `Array` of `Variant`
    /// in *some* label / type of its node or relationship (#1574 review):
    /// the element *may* hold a Variant, as `shape` classes differing
    /// column types `Mixed`. Tracking a non-Variant element instead only
    /// spells its `count`/`collect`/`toString` present-only, which is
    /// correct for it too.
    fn variant_array_column(&self, e: &LogicalExpr) -> bool {
        let mut e = e;
        loop {
            match e {
                LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                    let Some(v) = parse_var(n) else { return false };
                    let Some(source) = self.projected.get(&v) else {
                        return false;
                    };
                    e = source;
                }
                LogicalExpr::PropertyAccessExp(pa) => {
                    let (PropertyValue::Column(p), Some(v)) =
                        (&pa.column, parse_var(&pa.table_alias.0))
                    else {
                        return false;
                    };
                    let columns = self.property_columns(v, p);
                    return columns.iter().any(|t| {
                        t.is_some_and(|t| {
                            let raw = t.raw.to_ascii_lowercase();
                            raw.contains("variant")
                                && (t.array_element().is_some() || raw.contains("array"))
                        })
                    });
                }
                _ => return false,
            }
        }
    }
    /// Whether `e` is proven a string at lowering, for `size()` (#1419):
    /// a variable (an UNWIND element, or one a WITH carried) whose source
    /// shape is `Str`, or a `String`-typed column of one type in every
    /// label / type; or a property declared `String` in every label / type
    /// (`property_types`). Never a guess about a CTE column: `lengthUTF8`
    /// rejects arrays, so an unproven `size()` keeps `length`.
    pub(super) fn proven_string(&self, e: &LogicalExpr) -> bool {
        (match self.shape(e, 8) {
            Shape::Str => true,
            Shape::Typed(t) => t == "string",
            _ => false,
        }) || match e {
            LogicalExpr::PropertyAccessExp(pa) => {
                let (PropertyValue::Column(p), Some(v)) =
                    (&pa.column, parse_var(&pa.table_alias.0))
                else {
                    return false;
                };
                let declared = self.declared_types(v, p);
                !declared.is_empty() && declared.iter().all(|t| *t == Some(&SchemaType::String))
            }
            _ => false,
        }
    }
}

/// The Cypher type family of an operand, where the lowering can prove it
/// (#1605): what division and a comparison decide on when the dialect
/// would otherwise coerce. `None` (no class) is not a family: the type is
/// simply not known here.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Class {
    Bool,
    Int,
    /// A discovered `UInt8` column (#1605 review round 2): a flag stored
    /// as `UInt8` proves no family — against a boolean it is unknown, so
    /// it is never proved disjoint — but division and arithmetic keep
    /// treating it as an integer.
    UInt8,
    Float,
    Str,
    Date,
    DateTime,
    List(Box<Class>),
}

impl Class {
    /// The family: numbers are one family (`1 = 1.0`), lists compare by
    /// their elements, everything else is its own.
    fn family(&self) -> u8 {
        match self {
            Class::Bool => 0,
            Class::Int | Class::UInt8 | Class::Float => 1,
            Class::Str => 2,
            Class::Date => 3,
            Class::DateTime => 4,
            Class::List(_) => 5,
        }
    }

    /// Whether no value of this class equals a value of `other`'s.
    pub(super) fn disjoint(&self, other: &Class) -> bool {
        match (self, other) {
            // Two lists are never proved apart by their elements' classes:
            // both may be empty (`[] = []` is true) or hold a NULL where they
            // differ (`[null] = ['a']` is NULL), which no class shows. The
            // comparison keeps today's SQL, an error where the elements have
            // no common type, rather than a `false` that may be wrong.
            (Class::List(_), Class::List(_)) => false,
            // A discovered `UInt8` proves no family against anything
            // (#1605 review round 2): a `UInt8` flag against a boolean
            // keeps today's SQL, which matches.
            (Class::UInt8, _) | (_, Class::UInt8) => false,
            // A date or datetime against a string keeps today's SQL
            // (#1605 review round 2): the dialect reads the string as
            // the date, as it always has.
            (Class::Date | Class::DateTime, Class::Str)
            | (Class::Str, Class::Date | Class::DateTime) => false,
            _ => self.family() != other.family(),
        }
    }

    /// The class two values of one list (or two `CASE` branches) meet in:
    /// the one, when they agree; `Float` for an int and a float (their
    /// common type); a list of the meet of the elements; else nothing.
    fn meet(a: Class, b: Class) -> Option<Class> {
        match (a, b) {
            (x, y) if x == y => Some(x),
            // The weaker proof wins: a met `UInt8` and integer stays a
            // discovered `UInt8` (#1605 review round 2).
            (Class::UInt8, Class::Int) | (Class::Int, Class::UInt8) => Some(Class::UInt8),
            (Class::Int, Class::Float) | (Class::Float, Class::Int) => Some(Class::Float),
            (Class::List(x), Class::List(y)) => {
                Class::meet(*x, *y).map(|e| Class::List(Box::new(e)))
            }
            _ => None,
        }
    }

    /// The element class of a list class.
    fn element(&self) -> Option<Class> {
        match self {
            Class::List(e) => Some((**e).clone()),
            _ => None,
        }
    }
}

/// What a comprehension parameter or a `reduce` variable is, as a class
/// (#1605): seeded by `Lowerer::seed_binder_class` where `kind` seeds
/// `local_kinds`.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum LocalClass {
    Class(Class),
    /// A parameter over maps: each key's class where the list types it.
    Maps(Vec<(String, Option<Class>)>),
}

/// The class of a discovered column type `t` (#1605): its schema's, a
/// list of its element's for an `Array`, nothing for a `Dynamic` /
/// `Variant` / `JSON` / map / tuple column or an undiscovered spelling.
fn column_class(t: &KeyPartType, depth: usize) -> Option<Class> {
    if depth == 0 || t.raw.is_empty() {
        return None;
    }
    if let Some(elem) = t.array_element() {
        return column_class(&elem, depth - 1).map(|c| Class::List(Box::new(c)));
    }
    let raw = t.raw.to_ascii_lowercase();
    if ["dynamic", "variant", "json", "map(", "tuple("]
        .iter()
        .any(|x| raw.starts_with(x))
    {
        return None;
    }
    // A discovered `UInt8` is the weak class, not a proved integer
    // (#1605 review round 2): booleans are stored as `UInt8`, and
    // nothing declares the column's Cypher type.
    if raw == "uint8" {
        return Some(Class::UInt8);
    }
    match t.schema {
        SchemaType::Integer => Some(Class::Int),
        SchemaType::Float => Some(Class::Float),
        SchemaType::String => Some(Class::Str),
        SchemaType::Boolean => Some(Class::Bool),
        SchemaType::Date => Some(Class::Date),
        SchemaType::DateTime => Some(Class::DateTime),
        SchemaType::Uuid => None,
    }
}

impl Lowerer<'_> {
    /// The class of `e` (#1605), where the lowering can prove it: a
    /// literal (the negation form `0 - x` is `x`'s), a variable followed
    /// to what projected or unwound it, a list literal's meet, a
    /// subscript's or `head`/`last`'s element, arithmetic by the render
    /// classifier's rules, a call by the registry's return kind (a `Num`
    /// call its argument's, `count` always an integer), a property of the
    /// one class its schema declares or discovers in every label / type.
    /// `None`: not proved here (a parameter, an undeclared property, …).
    pub(super) fn operand_class(&self, e: &LogicalExpr) -> Option<Class> {
        self.operand_class_at(e, 8)
    }

    fn operand_class_at(&self, e: &LogicalExpr, depth: usize) -> Option<Class> {
        use lx::Operator as O;
        if depth == 0 {
            return None;
        }
        let class = |x: &LogicalExpr| self.operand_class_at(x, depth - 1);
        match e {
            LogicalExpr::Literal(lx::Literal::Integer(_)) => Some(Class::Int),
            LogicalExpr::Literal(lx::Literal::Float(_)) => Some(Class::Float),
            LogicalExpr::Literal(lx::Literal::Boolean(_)) => Some(Class::Bool),
            LogicalExpr::Literal(lx::Literal::String(_)) => Some(Class::Str),
            LogicalExpr::Literal(lx::Literal::Null) => None,
            LogicalExpr::List(xs) => {
                let mut meet: Option<Class> = None;
                for x in xs
                    .iter()
                    .filter(|x| !matches!(x, LogicalExpr::Literal(lx::Literal::Null)))
                {
                    let c = class(x)?;
                    meet = match meet {
                        None => Some(c),
                        Some(m) => Some(Class::meet(m, c)?),
                    };
                }
                meet.map(|c| Class::List(Box::new(c)))
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let v = parse_var(n)?;
                let local = self.local_classes.borrow().get(&v).cloned();
                if let Some(LocalClass::Class(c)) = local {
                    return Some(c);
                }
                match self.binding(v).kind {
                    BindingKind::Node { .. } | BindingKind::Rel { length: None, .. } => None,
                    _ => match self.unwound_lists.get(&v) {
                        // An unwound element is an element of its list.
                        Some(list) => class(list).and_then(|c| c.element()),
                        None => match self.projected.get(&v) {
                            Some(source) => class(source),
                            None => None,
                        },
                    },
                }
            }
            LogicalExpr::PropertyAccessExp(pa) => match &pa.column {
                PropertyValue::Column(p) => {
                    let v = parse_var(&pa.table_alias.0)?;
                    // A comprehension parameter of maps (`r.k`): the seeded
                    // keys' classes.
                    let local = self.local_classes.borrow().get(&v).cloned();
                    if let Some(LocalClass::Maps(keys)) = local {
                        return keys.into_iter().find(|(k, _)| k == p).and_then(|(_, c)| c);
                    }
                    // A map key read (`m.k`): the class the list gives it.
                    let base = LogicalExpr::TableAlias(pa.table_alias.clone());
                    self.listed_map_key_class(&base, p, depth)
                        .or_else(|| self.map_key_class(v, p, depth))
                        .or_else(|| self.property_class(v, p, depth))
                }
                _ => None,
            },
            LogicalExpr::ArraySubscript { array, .. } => class(array).and_then(|c| c.element()),
            LogicalExpr::ArraySlicing { array, .. } => class(array),
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                // The negation form `0 - x` is `x`'s class.
                if op.operator == O::Subtraction {
                    if let [a, x] = op.operands.as_slice() {
                        if matches!(a, LogicalExpr::Literal(lx::Literal::Integer(0))) {
                            return class(x);
                        }
                    }
                }
                match op.operator {
                    O::Equal
                    | O::NotEqual
                    | O::LessThan
                    | O::GreaterThan
                    | O::LessThanEqual
                    | O::GreaterThanEqual
                    | O::RegexMatch
                    | O::And
                    | O::Or
                    | O::Xor
                    | O::Not
                    | O::In
                    | O::NotIn
                    | O::StartsWith
                    | O::EndsWith
                    | O::Contains
                    | O::IsNull
                    | O::IsNotNull => Some(Class::Bool),
                    O::Distinct => match op.operands.as_slice() {
                        [x] => class(x),
                        _ => None,
                    },
                    O::Addition
                    | O::Subtraction
                    | O::Multiplication
                    | O::Division
                    | O::ModuloDivision
                    | O::Exponentiation => {
                        let [a, b] = op.operands.as_slice() else {
                            return None;
                        };
                        match (class(a)?, class(b)?) {
                            (Class::Str, Class::Str) if op.operator == O::Addition => {
                                Some(Class::Str)
                            }
                            // A discovered `UInt8` operand keeps the weak
                            // class (`u.flag + 0` is still unproved against
                            // a boolean); two proved integers stay proved.
                            (x @ (Class::Int | Class::UInt8), y @ (Class::Int | Class::UInt8))
                                if op.operator != O::Exponentiation =>
                            {
                                Some(if matches!((x, y), (Class::UInt8, _) | (_, Class::UInt8)) {
                                    Class::UInt8
                                } else {
                                    Class::Int
                                })
                            }
                            (
                                Class::Int | Class::UInt8 | Class::Float,
                                Class::Int | Class::UInt8 | Class::Float,
                            ) => Some(Class::Float),
                            _ => None,
                        }
                    }
                }
            }
            LogicalExpr::ScalarFnCall(f) if comprehension(f).is_some() => {
                let (how, x, body, list) = comprehension(f)?;
                self.seed_binder_class(x, list);
                match how {
                    Comprehension::Filter => class(list),
                    Comprehension::Map => class(body).map(|c| Class::List(Box::new(c))),
                }
            }
            LogicalExpr::ReduceExpr(r) => {
                let init = class(&r.initial_value)?;
                if let Some(acc) = parse_var(&r.accumulator) {
                    self.local_classes
                        .borrow_mut()
                        .insert(acc, LocalClass::Class(init.clone()));
                }
                if let Some(elem) = class(&r.list).and_then(|c| c.element()) {
                    if let Some(x) = parse_var(&r.variable) {
                        self.local_classes
                            .borrow_mut()
                            .insert(x, LocalClass::Class(elem));
                    }
                }
                Class::meet(init, class(&r.expression)?)
            }
            // A CASE is its branches' meet (a NULL branch, and a missing
            // `ELSE`, prove nothing).
            LogicalExpr::Case(c) => {
                let mut meet: Option<Class> = None;
                let mut branches: Vec<&LogicalExpr> = c.when_then.iter().map(|(_, t)| t).collect();
                if let Some(e) = &c.else_expr {
                    branches.push(e);
                }
                for b in branches {
                    if matches!(b, LogicalExpr::Literal(lx::Literal::Null)) {
                        continue;
                    }
                    let bc = class(b)?;
                    meet = Some(match meet {
                        None => bc,
                        Some(m) => Class::meet(m, bc)?,
                    });
                }
                meet
            }
            // A pattern comprehension is a list of its projection's class.
            LogicalExpr::PatternComprehension(pc) => {
                class(&pc.projection).map(|c| Class::List(Box::new(c)))
            }
            // A pattern count is a count: an integer, as `count` is.
            LogicalExpr::PatternCount(_) => Some(Class::Int),
            LogicalExpr::ScalarFnCall(f) => {
                // A subquery expression (`subquery.rs`): a pattern count
                // is an integer, an EXISTS a boolean.
                if let Some(v) = crate::bound_plan::expr::subquery_var(e) {
                    let sq = self.subqueries.iter().find(|s| s.var == v);
                    return sq.and_then(|s| match &s.kind {
                        crate::bound_plan::types::SubqueryKind::Count => Some(Class::Int),
                        crate::bound_plan::types::SubqueryKind::Exists => Some(Class::Bool),
                        crate::bound_plan::types::SubqueryKind::Collect(e) => self
                            .operand_class_at(e, depth - 1)
                            .map(|c| Class::List(Box::new(c))),
                        _ => None,
                    });
                }
                self.call_class(&f.name, &f.args, depth)
            }
            LogicalExpr::AggregateFnCall(f) => {
                let name = f.name.to_ascii_lowercase();
                match name.as_str() {
                    // An aggregate count is an integer in every dialect.
                    "count" => Some(Class::Int),
                    "collect" => f
                        .args
                        .first()
                        .and_then(|x| self.operand_class_at(x, depth - 1))
                        .map(|c| Class::List(Box::new(c))),
                    _ => self.call_class(&f.name, &f.args, depth),
                }
            }
            _ => None,
        }
    }

    /// A comprehension parameter's class (#1605), seeded where `kind`
    /// seeds its kind: its map keys' classes where the list is of maps
    /// whose keys are typed, else its element class.
    pub(super) fn seed_binder_class(&self, x: VarId, list: &LogicalExpr) {
        if let Some(maps) = self.listed_maps(list, 8) {
            let mut names: Vec<String> = maps
                .iter()
                .flat_map(|es| es.iter().map(|(k, _)| k.clone()))
                .collect();
            names.sort();
            names.dedup();
            let keys: Vec<(String, Option<Class>)> = names
                .into_iter()
                .map(|k| {
                    let c = self.listed_map_key_class(list, &k, 8);
                    (k, c)
                })
                .collect();
            if keys.iter().any(|(_, c)| c.is_some()) {
                self.local_classes
                    .borrow_mut()
                    .insert(x, LocalClass::Maps(keys));
                return;
            }
        }
        if let Some(elem) = self.operand_class_at(list, 8).and_then(|c| c.element()) {
            self.local_classes
                .borrow_mut()
                .insert(x, LocalClass::Class(elem));
        }
    }

    /// The class of map key `p` in every map of `e` (#1605): what the
    /// written-out values prove, met across the maps (a map without the
    /// key reads NULL there); `None` where they disagree or prove nothing.
    fn listed_map_key_class(&self, e: &LogicalExpr, p: &str, depth: usize) -> Option<Class> {
        let mut meet: Option<Class> = None;
        for entries in self.listed_maps(e, 8)? {
            let Some((_, value)) = entries.iter().find(|(k, _)| k == p) else {
                continue;
            };
            if matches!(value, LogicalExpr::Literal(lx::Literal::Null)) {
                continue;
            }
            let c = self.operand_class_at(value, depth)?;
            meet = Some(match meet {
                None => c,
                Some(m) => Class::meet(m, c)?,
            });
        }
        meet
    }

    /// A map key's class (#1605) where the list `v` was unwound from (or
    /// a WITH carried it from): the class the list gives the key.
    fn map_key_class(&self, v: VarId, p: &str, depth: usize) -> Option<Class> {
        let mut source = Some(v);
        for _ in 0..8 {
            let var = source?;
            if let Some(list) = self.unwound_lists.get(&var) {
                return self.listed_map_key_class(list, p, depth);
            }
            source = match self.projected.get(&var) {
                Some(LogicalExpr::TableAlias(lx::TableAlias(n))) => {
                    parse_var(n).filter(|next| *next != var)
                }
                _ => None,
            };
        }
        None
    }

    /// A call's class by the registry's return kind (#1605); a `Num` call
    /// takes its argument's numeric class, a list call its known element
    /// class (`range`'s bounds' class, `split`/`keys` strings, …).
    fn call_class(&self, name: &str, args: &[LogicalExpr], depth: usize) -> Option<Class> {
        let lower = name.to_ascii_lowercase();
        let arg = |i: usize| {
            args.get(i)
                .and_then(|x| self.operand_class_at(x, depth - 1))
        };
        // `type(r)` is a string in Cypher (the registry classes only
        // `valueType`): lowering-side, so the render classifier is untouched.
        if lower == "type" || lower == "randomuuid" {
            return Some(Class::Str);
        }
        if lower == "current_timestamp" {
            return Some(Class::DateTime);
        }
        match function_return_kind(&lower) {
            FnReturnKind::Str => Some(Class::Str),
            FnReturnKind::Int => Some(Class::Int),
            FnReturnKind::Float => Some(Class::Float),
            FnReturnKind::Bool => Some(Class::Bool),
            FnReturnKind::Date => Some(Class::Date),
            FnReturnKind::DateTime => Some(Class::DateTime),
            FnReturnKind::Num => match arg(0) {
                Some(c @ (Class::Int | Class::UInt8 | Class::Float)) => Some(c),
                // A nullary numeric (`rand()`, `pi()`, `e()`) is a float in Cypher.
                None if args.is_empty() => Some(Class::Float),
                _ => None,
            },
            FnReturnKind::SameAsArg0 => arg(0),
            FnReturnKind::ElementOfArg0 => arg(0).and_then(|c| c.element()),
            FnReturnKind::List => match lower.as_str() {
                "range" => match (arg(0), arg(1)) {
                    (Some(Class::Int), Some(Class::Int)) => Some(Class::List(Box::new(Class::Int))),
                    (Some(Class::Float), _) | (_, Some(Class::Float)) => {
                        Some(Class::List(Box::new(Class::Float)))
                    }
                    _ => None,
                },
                "split" | "keys" | "labels" => Some(Class::List(Box::new(Class::Str))),
                "tail" => arg(0),
                _ => None,
            },
            FnReturnKind::Unknown => None,
        }
    }

    /// A property's class (#1605): the one class its declared type or its
    /// discovered column type gives it in every label / type of `v` that
    /// has the property (elsewhere it reads NULL); mixed, or a label
    /// whose type for it is not known, `None`.
    fn property_class(&self, v: VarId, p: &str, depth: usize) -> Option<Class> {
        let from_schema = |t: &SchemaType| match t {
            SchemaType::Integer => Some(Class::Int),
            SchemaType::Float => Some(Class::Float),
            SchemaType::String => Some(Class::Str),
            SchemaType::Boolean => Some(Class::Bool),
            SchemaType::Date => Some(Class::Date),
            SchemaType::DateTime => Some(Class::DateTime),
            SchemaType::Uuid => None,
        };
        // Per label / type entries: (declared, discovered column, mapped).
        let mut entries: Vec<(Option<&SchemaType>, Option<&KeyPartType>, bool)> = Vec::new();
        match &self.binding(v).kind {
            BindingKind::Node { labels } => {
                let schemas: Vec<_> = if labels.is_empty() {
                    self.schema.all_node_schemas().values().collect()
                } else {
                    labels
                        .iter()
                        .map(|l| self.schema.node_schema_opt(l))
                        .collect::<Option<Vec<_>>>()?
                };
                for s in schemas {
                    entries.push((
                        s.property_types.get(p),
                        s.property_column_type(p),
                        s.property_mappings.contains_key(p),
                    ));
                }
            }
            BindingKind::Rel {
                types,
                length: None,
            } => {
                for t in types {
                    for s in self.schema.rel_schemas_for_type(t) {
                        entries.push((
                            s.property_types.get(p),
                            s.property_column_type(p),
                            s.property_mappings.contains_key(p),
                        ));
                    }
                }
            }
            _ => {}
        }
        if !entries.is_empty() {
            let mut found: Option<Class> = None;
            // An entry whose property is mapped but of no known type
            // proves nothing yet: the denorm arm below may still class
            // it, and must then agree with any found class. An entry
            // that does not have the property at all is absent (NULL
            // there), not unknown.
            let mut saw_unknown = false;
            for (declared, column, mapped) in entries {
                if declared.is_none() && column.is_none() {
                    if mapped {
                        saw_unknown = true;
                    }
                    continue;
                }
                let Some(c) = declared
                    .and_then(from_schema)
                    .or_else(|| column.and_then(|t| column_class(t, depth)))
                else {
                    saw_unknown = true;
                    continue;
                };
                match &found {
                    None => found = Some(c),
                    Some(prev) if *prev == c => {}
                    _ => return None,
                }
            }
            if found.is_some() && !saw_unknown {
                return found;
            }
            // A denormalized (virtual) node's property lives in an edge
            // table's column (its from/to end denorm properties): its class
            // where that column's type is known in every such edge.
            let labels: Vec<String> = match &self.binding(v).kind {
                BindingKind::Node { labels } => labels.iter().cloned().collect(),
                _ => Vec::new(),
            };
            let mut denorm: Option<Class> = None;
            let mut denorm_any = false;
            for rel in self.schema.get_relationships_schemas().values() {
                for (label, col) in rel.denormalized_property_columns(p) {
                    if !labels.is_empty() && !labels.contains(&label) {
                        continue;
                    }
                    denorm_any = true;
                    let c = rel
                        .column_types
                        .get(&col)
                        .and_then(|t| column_class(t, depth))?;
                    match &denorm {
                        None => denorm = Some(c),
                        Some(prev) if *prev == c => {}
                        _ => return None,
                    }
                }
            }
            if denorm_any {
                // The denorm arm classed the unknown entries: it must
                // agree with any class already found.
                let agree = match (&found, &denorm) {
                    (None, Some(_)) => true,
                    (Some(f), Some(d)) => f == d,
                    _ => false,
                };
                return if agree { denorm } else { None };
            }
            return if saw_unknown { None } else { found };
        }
        let declared: Vec<Option<Class>> = self
            .declared_types(v, p)
            .into_iter()
            .map(|t| t.and_then(from_schema))
            .collect();
        if !declared.is_empty() && declared.iter().all(|c| c.is_some()) {
            let first = declared[0].clone();
            if declared.iter().all(|c| *c == first) {
                return first;
            }
            return None;
        }
        if self.no_column_kinds.get() {
            return None;
        }
        let columns: Vec<Option<Class>> = self
            .property_columns(v, p)
            .into_iter()
            .map(|t| t.and_then(|t| column_class(t, depth)))
            .collect();
        if columns.is_empty() || columns.iter().any(|c| c.is_none()) {
            return None;
        }
        let first = columns[0].clone();
        match columns.iter().all(|c| *c == first) {
            true => first,
            false => None,
        }
    }
}

/// What a map key's value is in every map of a list that has the key
/// ([`Lowerer::map_key_values`]).
#[derive(Debug, Clone, PartialEq)]
pub(super) enum KeyValue {
    /// NULL.
    Null,
    /// A value of this type (the column's, or a literal's: `Int64`,
    /// `Float64`, `String`, `Bool`).
    Typed(KeyPartType),
}

impl KeyValue {
    /// What a key is where two maps give it these: the one, when the other
    /// is NULL; the type when they agree; else nothing (no type to read it
    /// as).
    fn meet(self, other: KeyValue) -> Option<KeyValue> {
        match (self, other) {
            (KeyValue::Null, v) | (v, KeyValue::Null) => Some(v),
            (KeyValue::Typed(a), KeyValue::Typed(b)) if a.raw.eq_ignore_ascii_case(&b.raw) => {
                Some(KeyValue::Typed(a))
            }
            _ => None,
        }
    }
}

/// The numeric family of a proven type (#1585 item 3), where `sum` and
/// arithmetic over it are typed: a signed or unsigned integer of up to 64
/// bits, or a float. Anything else (a string, a boolean, a wide integer)
/// has no such proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumFam {
    Signed,
    Unsigned,
    Float,
}

fn num_family(t: &KeyPartType) -> Option<NumFam> {
    match t.raw.to_ascii_lowercase().as_str() {
        "int8" | "int16" | "int32" | "int64" => Some(NumFam::Signed),
        "uint8" | "uint16" | "uint32" | "uint64" => Some(NumFam::Unsigned),
        "float32" | "float64" => Some(NumFam::Float),
        _ => None,
    }
}

/// A list comprehension's part: `[x IN l WHERE p]` keeps elements, `[x IN l
/// | e]` maps them (`[x IN l WHERE p | e]` is a map of a filter).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Comprehension {
    Filter,
    Map,
}

/// The comprehension `f` is (the AST converter spells one as `arrayFilter` /
/// `arrayMap` of a lambda of one parameter): which, its parameter, the
/// predicate or value, and the list.
pub(super) fn comprehension(
    f: &lx::ScalarFnCall,
) -> Option<(Comprehension, VarId, &LogicalExpr, &LogicalExpr)> {
    let how = if f.name.eq_ignore_ascii_case("arrayFilter") {
        Comprehension::Filter
    } else if f.name.eq_ignore_ascii_case("arrayMap") {
        Comprehension::Map
    } else {
        return None;
    };
    let [LogicalExpr::Lambda(l), list] = f.args.as_slice() else {
        return None;
    };
    let [x] = l.params.as_slice() else {
        return None;
    };
    Some((how, parse_var(x)?, &l.body, list))
}

/// What a value is, as far as UNWIND needs to know.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Kind {
    /// Always NULL.
    Null,
    /// Not a list (possibly NULL).
    Scalar,
    /// A boolean (possibly NULL): ClickHouse holds it as `UInt8`, so a
    /// column of it is cast for the result to show `true` / `false`.
    Boolean,
    /// A list, of elements of this kind.
    List(Box<Kind>),
    /// A node or relationship as a list's element (`elements.rs`): possibly
    /// NULL.
    Element(Elem),
    /// A map of these keys (in key order) and values (S7e3).
    Map(Vec<(String, Kind)>),
    /// Not known here.
    Unknown,
}

/// The kind of a value of a column of type `t` (T2): a list of its
/// element's kind, a boolean, a scalar of a known scalar type, else unknown.
fn column_kind(t: &KeyPartType) -> Kind {
    let scalar = |t: &KeyPartType| {
        let raw = t.raw.to_ascii_lowercase();
        [
            "int",
            "uint",
            "float",
            "bfloat",
            "decimal",
            "string",
            "fixedstring",
            "uuid",
            "date",
            "enum",
            "ipv4",
            "ipv6",
        ]
        .iter()
        .any(|p| raw.starts_with(p))
    };
    match t.array_element() {
        Some(e) => Kind::List(Box::new(column_kind(&e))),
        None if t.raw.eq_ignore_ascii_case("Bool") => Kind::Boolean,
        // A value of one scalar type; anything else (a map's or tuple's
        // entries, a `Dynamic` / `Variant` / `JSON`) is not known here
        // (review findings).
        None if scalar(t) => Kind::Scalar,
        None => Kind::Unknown,
    }
}

impl Kind {
    /// A value that is one or the other.
    fn either(self, other: Kind) -> Kind {
        match (self, other) {
            (a, b) if a == b => a,
            (Kind::Null, k @ (Kind::Scalar | Kind::Boolean | Kind::Element(_)))
            | (k @ (Kind::Scalar | Kind::Boolean | Kind::Element(_)), Kind::Null) => k,
            (Kind::Scalar | Kind::Boolean, Kind::Scalar | Kind::Boolean) => Kind::Scalar,
            (Kind::List(a), Kind::List(b)) => Kind::List(Box::new(a.either(*b))),
            // Maps (of one type whatever their keys): the keys either may
            // have, each value either (NULL for a map without the key).
            (Kind::Map(a), Kind::Map(b)) => {
                let mut keys: Vec<String> = a.iter().chain(&b).map(|(k, _)| k.clone()).collect();
                keys.sort();
                keys.dedup();
                let value = |m: &[(String, Kind)], k: &str| {
                    m.iter()
                        .find(|(x, _)| x == k)
                        .map_or(Kind::Null, |(_, v)| v.clone())
                };
                Kind::Map(
                    keys.into_iter()
                        .map(|k| {
                            let v = value(&a, &k).either(value(&b, &k));
                            (k, v)
                        })
                        .collect(),
                )
            }
            // A list of values that may be NULL: on ClickHouse held as `[]`
            // where it is (`null_list.rs`), which what reads it tells by its
            // source. (A dialect with NULL lists reads it as it is.)
            (Kind::Null, Kind::List(k)) | (Kind::List(k), Kind::Null)
                if !matches!(*k, Kind::Element(_)) && super::null_list::null_as_empty() =>
            {
                Kind::List(k)
            }
            // A list of nodes or relationships that may be NULL.
            _ => Kind::Unknown,
        }
    }

    /// The kind of the records `UNWIND` of a value of this kind gives.
    pub(super) fn element(&self) -> Kind {
        match self {
            Kind::List(e) => (**e).clone(),
            k @ (Kind::Scalar
            | Kind::Boolean
            | Kind::Null
            | Kind::Unknown
            | Kind::Element(_)
            | Kind::Map(_)) => k.clone(),
        }
    }
}

/// Whether `k` is a node or relationship, or a list (at any depth) of them.
fn element_list(k: &Kind) -> bool {
    match k {
        Kind::Element(_) => true,
        Kind::List(k) => element_list(k),
        _ => false,
    }
}

impl<'s> Lowerer<'s> {
    /// What `e` is ([`Kind`]).
    pub(super) fn kind(&self, e: &LogicalExpr) -> Kind {
        use lx::Operator as O;
        match e {
            LogicalExpr::Literal(lx::Literal::Null) => Kind::Null,
            LogicalExpr::Literal(lx::Literal::Boolean(_)) => Kind::Boolean,
            LogicalExpr::Literal(_) => Kind::Scalar,
            LogicalExpr::MapLiteral(entries) => {
                let mut kinds: Vec<(String, Kind)> = entries
                    .iter()
                    .map(|(k, v)| (k.clone(), self.kind(v)))
                    .collect();
                kinds.sort_by(|a, b| a.0.cmp(&b.0));
                Kind::Map(kinds)
            }
            LogicalExpr::List(xs) => Kind::List(Box::new(
                xs.iter()
                    .map(|x| self.kind(x))
                    .reduce(Kind::either)
                    .unwrap_or(Kind::Null),
            )),
            LogicalExpr::TableAlias(lx::TableAlias(n)) => parse_var(n)
                .and_then(|v| match self.binding(v).kind {
                    BindingKind::Node { .. } | BindingKind::Rel { length: None, .. } => {
                        self.elem_of(v).map(Kind::Element)
                    }
                    BindingKind::Rel {
                        length: Some(_), ..
                    } => self
                        .walk_rel_elem(v)
                        .map(|e| Kind::List(Box::new(Kind::Element(e)))),
                    _ => self.var_kind(v),
                })
                .unwrap_or(Kind::Unknown),
            LogicalExpr::PropertyAccessExp(pa) => match &pa.column {
                PropertyValue::Column(p) => {
                    parse_var(&pa.table_alias.0).map_or(Kind::Unknown, |v| self.property_kind(v, p))
                }
                _ => Kind::Unknown,
            },
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                match (op.operator, op.operands.as_slice()) {
                    (O::Distinct, [x]) => self.kind(x),
                    // `+` of lists concatenates, and appends a value to a list
                    // (`Lowerer::list_addition`); with NULL it is NULL.
                    (O::Addition, [a, b]) => match (self.kind(a), self.kind(b)) {
                        (Kind::Scalar | Kind::Null, Kind::Scalar | Kind::Null) => Kind::Scalar,
                        (Kind::Null, Kind::List(_)) | (Kind::List(_), Kind::Null) => Kind::Null,
                        (Kind::List(x), Kind::List(y)) => Kind::List(Box::new(x.either(*y))),
                        (Kind::List(x), e @ (Kind::Scalar | Kind::Boolean))
                        | (e @ (Kind::Scalar | Kind::Boolean), Kind::List(x)) => {
                            Kind::List(Box::new(x.either(e)))
                        }
                        _ => Kind::Unknown,
                    },
                    (O::Addition | O::Distinct, _) => Kind::Unknown,
                    (
                        O::Subtraction
                        | O::Multiplication
                        | O::Division
                        | O::ModuloDivision
                        | O::Exponentiation,
                        _,
                    ) => Kind::Scalar,
                    _ => Kind::Boolean,
                }
            }
            LogicalExpr::ScalarFnCall(_)
                if super::subquery::placeholder_kind(self, e).is_some() =>
            {
                super::subquery::placeholder_kind(self, e).unwrap_or(Kind::Unknown)
            }
            LogicalExpr::ScalarFnCall(f) if comprehension(f).is_some() => {
                let Some((how, x, body, list)) = comprehension(f) else {
                    return Kind::Unknown;
                };
                self.seed_binder_class(x, list);
                // Over `nodes()` of a segment node-id list (#1585 slice
                // 2): the parameter's `.id` is the element itself.
                if let LogicalExpr::ScalarFnCall(inner) = list {
                    if inner.name.eq_ignore_ascii_case("nodes") {
                        if let Some(LogicalExpr::TableAlias(lx::TableAlias(n))) = inner.args.first()
                        {
                            if parse_var(n).is_some_and(|v| {
                                self.segment_types.get(&v)
                                    == Some(&crate::bound_plan::types::SegType::List(Box::new(
                                        crate::bound_plan::types::SegType::Int,
                                    )))
                            }) {
                                self.id_list_elems.borrow_mut().insert(x);
                            }
                        }
                    }
                }
                let list = self.kind(list);
                self.local_kinds.borrow_mut().insert(x, list.element());
                // A list (or an error, when the list is not one).
                match (list, how) {
                    (Kind::Null, _) => Kind::Null,
                    (l @ Kind::List(_), Comprehension::Filter) => l,
                    (Kind::Unknown, Comprehension::Filter) => Kind::List(Box::new(Kind::Unknown)),
                    (Kind::List(_) | Kind::Unknown, Comprehension::Map) => {
                        Kind::List(Box::new(self.kind(body)))
                    }
                    _ => Kind::Unknown,
                }
            }
            LogicalExpr::ScalarFnCall(f) => {
                let arg = |i: usize| f.args.get(i).map_or(Kind::Unknown, |a| self.kind(a));
                match f.name.to_ascii_lowercase().as_str() {
                    "nodes" => match self.path_elem(f) {
                        Some(elem) => Kind::List(Box::new(Kind::Element(elem))),
                        // A host segment's re-exported node-id list
                        // (#1585 slice 2): its elements are ids.
                        None => match f.args.first() {
                            Some(LogicalExpr::TableAlias(lx::TableAlias(n)))
                                if parse_var(n).is_some_and(|v| {
                                    self.segment_types.get(&v)
                                        == Some(&crate::bound_plan::types::SegType::List(Box::new(
                                            crate::bound_plan::types::SegType::Int,
                                        )))
                                }) =>
                            {
                                Kind::List(Box::new(Kind::Scalar))
                            }
                            _ => Kind::Unknown,
                        },
                    },
                    "relationships" => self.path_elem(f).map_or(Kind::Unknown, |elem| {
                        Kind::List(Box::new(Kind::Element(elem)))
                    }),
                    "range" | "split" | "keys" => Kind::List(Box::new(Kind::Scalar)),
                    "toboolean" => Kind::Boolean,
                    "size" | "length" | "tostring" | "tointeger" | "tofloat" | "abs" | "ceil"
                    | "floor" | "round" | "sign" | "sqrt" | "exp" | "log" | "log10" | "rand"
                    | "tolower" | "toupper" | "trim" | "ltrim" | "rtrim" | "substring"
                    | "replace" | "left" | "right" | "type" => Kind::Scalar,
                    // (`reverse()` of a string is a string.)
                    "tail" | "reverse" => match arg(0) {
                        l @ Kind::List(_) => l,
                        _ => Kind::Unknown,
                    },
                    // Of a list of lists of nodes or relationships: that
                    // kind, held where it is NULL (as a subscript's,
                    // #1378 residual); of one element list, the element.
                    "head" | "last" => match arg(0) {
                        Kind::List(e) if matches!(&*e, Kind::List(_)) && element_list(&e) => *e,
                        Kind::List(e) => e.either(Kind::Null),
                        _ => Kind::Unknown,
                    },
                    "coalesce" => {
                        let kinds: Vec<Kind> = f
                            .args
                            .iter()
                            .map(|a| self.kind(a))
                            .filter(|k| *k != Kind::Null)
                            .collect();
                        kinds.into_iter().reduce(Kind::either).unwrap_or(Kind::Null)
                    }
                    _ => Kind::Unknown,
                }
            }
            LogicalExpr::AggregateFnCall(f) => {
                let arg = f.args.first().map_or(Kind::Unknown, |a| self.kind(a));
                match f.name.to_ascii_lowercase().as_str() {
                    // NULLs are not collected: an element is never NULL.
                    "collect" => Kind::List(Box::new(arg)),
                    "count" | "sum" | "avg" => Kind::Scalar,
                    "min" | "max" => match arg {
                        Kind::Scalar | Kind::Boolean | Kind::Null => Kind::Scalar,
                        // Of a list of nodes or relationships (#1378b): that
                        // list, held where it is NULL (`null_list.rs`
                        // `min_max_list` tells its consumers when: a group
                        // with no list that is not NULL).
                        l @ Kind::List(_) if element_list(&l) => l,
                        // Of lists of values that may be NULL (ClickHouse,
                        // `null_list.rs`): a list, NULL of a group of none.
                        Kind::List(k)
                            if !matches!(*k, Kind::Element(_))
                                && super::null_list::null_as_empty()
                                && super::null_list::min_max_arg(f).is_some_and(|a| {
                                    matches!(
                                        self.list_null(a, &HashMap::new()),
                                        Ok(super::null_list::ListNull::When(_))
                                    )
                                }) =>
                        {
                            Kind::List(k)
                        }
                        _ => Kind::Unknown,
                    },
                    _ => Kind::Unknown,
                }
            }
            LogicalExpr::Case(c) => {
                let mut kinds: Vec<Kind> = c.when_then.iter().map(|(_, t)| self.kind(t)).collect();
                kinds.push(c.else_expr.as_ref().map_or(Kind::Null, |e| self.kind(e)));
                // Of element lists of one kind (or NULL, S15b #1378): that
                // kind, held where it is NULL (`lower/expr.rs` CASE).
                let non_null: Vec<&Kind> = kinds.iter().filter(|k| **k != Kind::Null).collect();
                if let Some(first) = non_null.first() {
                    if non_null.iter().all(|k| *k == *first)
                        && matches!(*first, Kind::List(_))
                        && element_list(first)
                    {
                        return (*first).clone();
                    }
                }
                kinds.into_iter().reduce(Kind::either).unwrap_or(Kind::Null)
            }
            LogicalExpr::ArraySubscript { array, index } => match self.kind(array) {
                // A list of nodes or relationships of a list of them: that
                // kind, held as `[]` where it is NULL (`null_list.rs`).
                Kind::List(e) if matches!(&*e, Kind::List(_)) && element_list(&e) => *e,
                // NULL out of range.
                Kind::List(e) => e.either(Kind::Null),
                // A map's key by a literal (`m['k']`, #1378b): the entry's
                // kind, as `m.k`'s is (`property_kind`).
                Kind::Map(entries) => match index.as_ref() {
                    LogicalExpr::Literal(lx::Literal::String(k)) => entries
                        .iter()
                        .find(|(key, _)| key == &crate::utils::sql_literal::cypher_string_value(k))
                        .map_or(Kind::Null, |(_, kind)| kind.clone()),
                    _ => Kind::Unknown,
                },
                _ => Kind::Unknown,
            },
            LogicalExpr::ArraySlicing { array, .. } => match self.kind(array) {
                l @ Kind::List(_) => l,
                _ => Kind::Unknown,
            },
            _ => Kind::Unknown,
        }
    }

    /// What property `p` of node or relationship `v` is: a value of the
    /// type every label / type of `v` declares, if they do.
    fn property_kind(&self, v: VarId, p: &str) -> Kind {
        // A map value's key (`m.k`, #1378b): the kind the map's entries
        // record for it (a node list a key holds is typed as it is, so a
        // returned `m.k` renders its elements' values); a key no map has
        // is NULL.
        if let Some(Kind::Map(entries)) = self.var_kind(v) {
            return entries
                .iter()
                .find(|(key, _)| key == p)
                .map_or(Kind::Null, |(_, k)| k.clone());
        }
        match self.declared_types(v, p).as_slice() {
            [] => Kind::Unknown,
            ts if ts.iter().all(|t| t == &Some(&SchemaType::Boolean)) => Kind::Boolean,
            ts if ts.iter().all(Option::is_some) => Kind::Scalar,
            _ => self.column_list_kind(v, p),
        }
    }

    /// What `UNWIND e` spreads (#1419): `kind(e)`, and, where that is `Unknown`,
    /// the kind of a property whose column is a plain value in every label /
    /// type (`plain_column_kind`). Read by `UNWIND` only: a scalar column's
    /// kind anywhere else is a later slice's (`column_list_kind`).
    fn unwind_kind(&self, e: &LogicalExpr) -> Kind {
        match self.kind(e) {
            Kind::Unknown => self.plain_column_kind(e).unwrap_or(Kind::Unknown),
            k => k,
        }
    }

    /// A property not declared typed (so its kind is read from its columns)
    /// whose column in every label / type is a value of one plain type (a
    /// number, text, date, `Bool`...: `column_kind`'s `Scalar` / `Boolean`):
    /// that kind. `None` for anything `column_kind` does not know to be one
    /// (an `Array`, and a `Dynamic` / `Variant` / `JSON` / aggregate-function
    /// column, which can hold one), or when a column type is not known.
    fn plain_column_kind(&self, e: &LogicalExpr) -> Option<Kind> {
        if self.no_column_kinds.get() {
            return None;
        }
        let LogicalExpr::PropertyAccessExp(pa) = e else {
            return None;
        };
        let PropertyValue::Column(p) = &pa.column else {
            return None;
        };
        let v = parse_var(&pa.table_alias.0)?;
        let kinds: Vec<Kind> = self
            .property_columns(v, p)
            .into_iter()
            .map(|t| t.map(column_kind))
            .collect::<Option<_>>()?;
        if kinds.is_empty()
            || !kinds
                .iter()
                .all(|k| matches!(k, Kind::Scalar | Kind::Boolean))
        {
            return None;
        }
        kinds.into_iter().reduce(Kind::either)
    }

    /// Whether `e` is a property whose column is proven `Dynamic` in every
    /// label / type (declared or discovered column types, #1419 review):
    /// narrow by construction — an unknown column type proves nothing, so
    /// an unknown scalar stays on the loud `list_only` spelling. Read by
    /// `UNWIND` only, like [`Self::plain_column_kind`].
    fn proven_dynamic_column(&self, e: &LogicalExpr) -> bool {
        if self.no_column_kinds.get() {
            return false;
        }
        let LogicalExpr::PropertyAccessExp(pa) = e else {
            return false;
        };
        let PropertyValue::Column(p) = &pa.column else {
            return false;
        };
        let Some(v) = parse_var(&pa.table_alias.0) else {
            return false;
        };
        let columns = self.property_columns(v, p);
        !columns.is_empty()
            && columns
                .iter()
                .all(|t| t.is_some_and(|t| t.raw.eq_ignore_ascii_case("Dynamic")))
    }

    /// The kind of `e` with properties' column types left unread: what a
    /// check written before they were read (T2a) decides on.
    pub(super) fn kind_before_column_types(&self, e: &LogicalExpr) -> Kind {
        let before = self.no_column_kinds.replace(true);
        let kind = self.kind(e);
        self.no_column_kinds.set(before);
        kind
    }

    /// VALUE_TYPES.md T2 (#1485): a property not declared typed whose
    /// column is an `Array(T)` in every label / type of `v` is a list of
    /// `T`'s kind; else `Unknown`, as before. Only a list: what a scalar
    /// column's kind would change is a later slice's.
    fn column_list_kind(&self, v: VarId, p: &str) -> Kind {
        if self.no_column_kinds.get() {
            return Kind::Unknown;
        }
        let columns = self.property_columns(v, p);
        let elements: Option<Vec<Kind>> = columns
            .iter()
            .map(|t| {
                t.and_then(KeyPartType::array_element)
                    .map(|e| column_kind(&e))
            })
            .collect();
        match elements {
            Some(kinds) if !kinds.is_empty() => {
                let first = kinds[0].clone();
                let element = match kinds.iter().all(|k| *k == first) {
                    true => first,
                    false => Kind::Unknown,
                };
                Kind::List(Box::new(element))
            }
            _ => Kind::Unknown,
        }
    }

    /// The column type of property `p` in each label / type of node or
    /// relationship `v` (`None`: not known there,
    /// `NodeSchema::property_column_type`).
    pub(super) fn property_columns(&self, v: VarId, p: &str) -> Vec<Option<&KeyPartType>> {
        match &self.binding(v).kind {
            BindingKind::Node { labels } => {
                match self.expanded_types.get(&v).and_then(|m| m.get(p)) {
                    // #504: an expanded array-valued end reads its element type.
                    Some(element) => labels.iter().map(|_| Some(element)).collect(),
                    None => labels
                        .iter()
                        .map(|l| {
                            self.schema
                                .node_schema_opt(l)
                                .and_then(|s| s.property_column_type(p))
                        })
                        .collect(),
                }
            }
            BindingKind::Rel {
                types,
                length: None,
            } => types
                .iter()
                .flat_map(|t| {
                    let defs = self.schema.rel_schemas_for_type(t);
                    if defs.is_empty() {
                        vec![None]
                    } else {
                        defs.iter().map(|s| s.property_column_type(p)).collect()
                    }
                })
                .collect(),
            _ => vec![None],
        }
    }

    /// Whether every declaring type of property `p` of `v` is an integer of
    /// more than 64 bits (#1536). ClickHouse writes one as a JSON number that
    /// the server reads as a double, so the final RETURN spells it with
    /// `toString` to keep every digit.
    pub(super) fn wide_integer(&self, v: VarId, p: &str) -> bool {
        let declared: Vec<&KeyPartType> =
            self.property_columns(v, p).into_iter().flatten().collect();
        !declared.is_empty() && declared.iter().all(|t| t.is_wider_than_64_bits())
    }

    /// VALUE_TYPES.md T4a (#1396): the CAST target of the elements of list
    /// literal `xs` where the backend has no common type for them
    /// (the dialect's `common_type_where_none`: a `UInt64` and a signed column,
    /// whose list is otherwise a `Variant` in which equal integers are two
    /// values). `None` unless every element's type is known (a property of a
    /// known column type, an integer or NULL literal), and where they have
    /// one: the SQL as before. The target is Nullable.
    ///
    /// #1419(a): a list-literal element's type is `Array(inner)`, computed
    /// the same way recursively, so lists of lists meet as scalars do
    /// (`[[n.id], [-1]]` at `Array(Nullable(Int128))`). A NULL element
    /// beside list elements (`[[1, 2], [3], null]`) has no such cast on
    /// ClickHouse: `CAST(NULL AS Array(...))` is refused (Code 70) and
    /// `Nullable(Array(...))` is not a type (Code 43), on 25.8 and 26.7
    /// alike (live oracle), and a typed empty array in the NULL slot reads
    /// back as `[]` wherever no row condition carries it (RETURN, WITH).
    /// So the elements are spelled as `Dynamic`, which holds a NULL list
    /// beside lists on both versions — but only for the list `UNWIND`
    /// spreads (#1419 review round 2): spelling a returned, compared or
    /// WITH-carried list so breaks comparisons main answers (Code 53,
    /// and a literal equality the printer folds plain is answered true
    /// where Cypher's is NULL). Elsewhere the `Dynamic` target is
    /// suppressed in `expr.rs` and the list stands as main spells it.
    /// ClickHouse only: another dialect
    /// has no meeting type (`common_type_where_none` is `None` there, as
    /// before) and holds NULL arrays natively.
    pub(super) fn list_meeting_type(&self, xs: &[LogicalExpr]) -> Option<String> {
        if xs.is_empty() || !self.options.dialect.is_clickhouse() {
            return None;
        }
        // The T4a known set, as before: negative integers and properties of
        // a known column type (positive literals are left to the backend's
        // own common type unless a signed partner leaves a gap).
        let mut known = Vec::new();
        let mut present: Vec<KeyPartType> = Vec::new();
        let mut null_element = false;
        for x in xs {
            match x {
                LogicalExpr::Literal(lx::Literal::Integer(n)) if *n < 0 => {
                    known.push(KeyPartType::parse("Int64"))
                }
                LogicalExpr::Literal(lx::Literal::Integer(_)) => {}
                // `-1` is `0 - 1`: of integer literals, a signed integer.
                LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)
                    if op.operator == lx::Operator::Subtraction
                        && op.operands.iter().all(|o| {
                            matches!(o, LogicalExpr::Literal(lx::Literal::Integer(_)))
                        }) =>
                {
                    known.push(KeyPartType::parse("Int64"))
                }
                LogicalExpr::Literal(lx::Literal::Null) => null_element = true,
                LogicalExpr::PropertyAccessExp(pa) => {
                    let (PropertyValue::Column(p), Some(v)) =
                        (&pa.column, parse_var(&pa.table_alias.0))
                    else {
                        return None;
                    };
                    let types = self.property_columns(v, p);
                    let first = types.first().copied().flatten()?;
                    if types.iter().any(|t| *t != Some(first)) {
                        return None;
                    }
                    known.push(first.clone());
                }
                _ => {}
            }
            match self.literal_element_type(x)? {
                Some(t) => present.push(t),
                None => null_element = true,
            }
        }
        let complex = present.iter().any(KeyPartType::is_complex);
        if null_element && complex {
            return Some(
                self.options
                    .dialect
                    .cast_target(&KeyPartType::parse("Dynamic")),
            );
        }
        let gap = self
            .options
            .dialect
            .common_type_where_none(&known)
            .is_some();
        // A cast is owed only where the backend has no common type: the
        // scalar gap above, or a nested pair meeting in one (a `UInt64`
        // beside a signed integer, inside lists). Where it has one
        // (`Float64` for an integer and a float, a wider integer), the
        // literal stands as before.
        let mut meeting: Option<KeyPartType> = None;
        let mut nested_gap = false;
        for t in &present {
            meeting = Some(match meeting {
                None => t.clone(),
                Some(m) => {
                    nested_gap |= self.element_needs_cast(&m, t);
                    self.meet_element_types(&m, t)?
                }
            });
        }
        if !(gap || nested_gap) {
            return None;
        }
        // A float anywhere beside the gap: folding the float in first
        // meets every integer in Float64, in whatever order the elements
        // stand, and a UInt64 above 2^53 cast to Float64 loses digits
        // silently (live: 9007199254740993 → ...992). No cast: the list
        // stands as before, loud or in the backend's exact type.
        if present.iter().any(type_has_float) {
            return None;
        }
        let meeting = meeting?;
        match meeting.array_element() {
            // `Array(Nullable(inner))`: the array itself is never Nullable
            // (not a ClickHouse type); its elements are.
            Some(inner) if meeting.is_complex() => {
                let mut inner = inner;
                if !inner.is_complex() {
                    inner.nullable = true;
                }
                let target = self.array_of(&inner);
                Some(self.options.dialect.cast_target(&target))
            }
            _ => {
                // Nullable always: a column element may be NULL whatever
                // its declared type says, and NULL literals join.
                let mut target = meeting;
                target.nullable = true;
                Some(self.options.dialect.cast_target(&target))
            }
        }
    }

    /// Whether list literal `xs` meets only as `Dynamic`
    /// ([`Self::list_meeting_type`], #1419(a)).
    pub(super) fn list_meets_as_dynamic(&self, xs: &[LogicalExpr]) -> bool {
        let dynamic = self
            .options
            .dialect
            .cast_target(&KeyPartType::parse("Dynamic"));
        self.list_meeting_type(xs)
            .is_some_and(|t| t.eq_ignore_ascii_case(&dynamic))
    }

    /// Whether `e` is a list literal `UNWIND` spreads spelled `Dynamic`
    /// (#1419(a), review round 2): its element may read back NULL as a
    /// `Dynamic` NULL, which `count` must skip (#1624 present-only).
    fn unwind_spreads_dynamic(&self, e: &LogicalExpr) -> bool {
        matches!(e, LogicalExpr::List(xs) if self.list_meets_as_dynamic(xs))
    }

    /// Whether `e` reads an element off such a list's element (`l[0]` where
    /// `UNWIND [[1, 2], [3], null] AS l`, or a variable a WITH carried it as):
    /// a `Dynamic` read, which 25.8 joins on without an error and matches
    /// nothing. Guarded in a filter as an unproved map-key read is (#1607).
    pub(super) fn reads_dynamic_spread_element(&self, e: &LogicalExpr) -> bool {
        let mut found = false;
        crate::bound_plan::expr::visit(e, &mut |x| {
            let LogicalExpr::ArraySubscript { array, .. } = x else {
                return;
            };
            let mut at: &LogicalExpr = array;
            while !found {
                let LogicalExpr::TableAlias(lx::TableAlias(n)) = at else {
                    return;
                };
                let Some(v) = parse_var(n) else {
                    return;
                };
                if let Some(list) = self.unwound_lists.get(&v) {
                    found = self.unwind_spreads_dynamic(list);
                    return;
                }
                match self.projected.get(&v) {
                    Some(source) => at = source,
                    None => return,
                }
            }
        });
        found
    }

    /// The concrete type of list element `x` (`None` inside: the NULL
    /// literal, of no type; `None` outside: not known here, so the whole
    /// literal is left uncast, as before). A positive integer literal is a
    /// `UInt64` here: only a meeting that needs a cast reads it.
    fn literal_element_type(&self, x: &LogicalExpr) -> Option<Option<KeyPartType>> {
        let some = |raw: &str| Some(Some(KeyPartType::parse(raw)));
        match x {
            LogicalExpr::Literal(lx::Literal::Null) => Some(None),
            LogicalExpr::Literal(lx::Literal::Integer(n)) => {
                some(if *n < 0 { "Int64" } else { "UInt64" })
            }
            LogicalExpr::Literal(lx::Literal::Float(_)) => some("Float64"),
            LogicalExpr::Literal(lx::Literal::String(_)) => some("String"),
            LogicalExpr::Literal(lx::Literal::Boolean(_)) => some("Bool"),
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)
                if op.operator == lx::Operator::Subtraction
                    && op
                        .operands
                        .iter()
                        .all(|o| matches!(o, LogicalExpr::Literal(lx::Literal::Integer(_)))) =>
            {
                some("Int64")
            }
            LogicalExpr::PropertyAccessExp(pa) => {
                let (PropertyValue::Column(p), Some(v)) =
                    (&pa.column, parse_var(&pa.table_alias.0))
                else {
                    return None;
                };
                let types = self.property_columns(v, p);
                let first = types.first().copied().flatten()?;
                if types.iter().any(|t| *t != Some(first)) {
                    return None;
                }
                Some(Some(first.clone()))
            }
            LogicalExpr::List(ys) => {
                let has_null = ys
                    .iter()
                    .any(|y| matches!(y, LogicalExpr::Literal(lx::Literal::Null)));
                let has_list = ys.iter().any(|y| matches!(y, LogicalExpr::List(_)));
                if has_null && has_list {
                    // Spelled `Array(Dynamic)` by its own literal arm.
                    for y in ys {
                        self.literal_element_type(y)?;
                    }
                    return some("Array(Dynamic)");
                }
                Some(Some(self.array_of(&self.literal_meeting(ys)?)))
            }
            _ => None,
        }
    }

    /// The type the elements of list literal `xs` meet in, concretely
    /// (`None`: none of them is of a known type, or they do not meet).
    fn literal_meeting(&self, xs: &[LogicalExpr]) -> Option<KeyPartType> {
        let mut meeting: Option<KeyPartType> = None;
        let mut null_element = false;
        for x in xs {
            match self.literal_element_type(x)? {
                Some(t) => {
                    meeting = Some(match meeting {
                        None => t,
                        Some(m) => self.meet_element_types(&m, &t)?,
                    });
                }
                None => null_element = true,
            }
        }
        let mut meeting = meeting?;
        meeting.nullable |= null_element;
        Some(meeting)
    }

    /// `Array(inner)`, spelled for this dialect (a complex `inner` is not
    /// Nullable-wrapped: not a ClickHouse type).
    fn array_of(&self, inner: &KeyPartType) -> KeyPartType {
        let mut inner = inner.clone();
        if inner.is_complex() {
            inner.nullable = false;
        }
        KeyPartType::parse(&format!(
            "Array({})",
            self.options.dialect.cast_target(&inner)
        ))
    }

    /// Whether `a` and `b` have no common type in this dialect (the
    /// `UInt64` / signed gap, at any nesting depth): meeting them needs a
    /// cast, where every other pair keeps the backend's own common type.
    fn element_needs_cast(&self, a: &KeyPartType, b: &KeyPartType) -> bool {
        if a.raw.eq_ignore_ascii_case(&b.raw) {
            return false;
        }
        if let (Some(ai), Some(bi)) = (a.array_element(), b.array_element()) {
            return self.element_needs_cast(&ai, &bi);
        }
        self.options
            .dialect
            .common_type_where_none(&[a.clone(), b.clone()])
            .is_some()
    }

    /// The type `a` and `b` meet in, concretely: the same type; arrays of
    /// types that meet; integers in the widest type holding both (the
    /// dialect's gap type where ClickHouse has no common type); a float
    /// with a number in `Float64`. `None` otherwise.
    fn meet_element_types(&self, a: &KeyPartType, b: &KeyPartType) -> Option<KeyPartType> {
        let nullable = a.nullable || b.nullable;
        let typed = |mut t: KeyPartType| {
            t.nullable = nullable;
            t
        };
        if a.raw.eq_ignore_ascii_case(&b.raw) {
            return Some(typed(a.clone()));
        }
        if a.raw.eq_ignore_ascii_case("Dynamic") || b.raw.eq_ignore_ascii_case("Dynamic") {
            return Some(KeyPartType::parse("Dynamic"));
        }
        if let (Some(ai), Some(bi)) = (a.array_element(), b.array_element()) {
            let inner = self.meet_element_types(&ai, &bi)?;
            return Some(typed(self.array_of(&inner)));
        }
        let rank = |t: &KeyPartType| -> Option<(bool, u32)> {
            let raw = t.raw.to_ascii_lowercase();
            let (signed, bits) = if let Some(b) = raw.strip_prefix("int") {
                (true, b)
            } else if let Some(b) = raw.strip_prefix("uint") {
                (false, b)
            } else {
                return None;
            };
            let bits: u32 = bits.parse().ok()?;
            matches!(bits, 8 | 16 | 32 | 64).then_some((signed, bits))
        };
        if let (Some((sa, ba)), Some((sb, bb))) = (rank(a), rank(b)) {
            if let Some(t) = self
                .options
                .dialect
                .common_type_where_none(&[a.clone(), b.clone()])
            {
                return Some(typed(t));
            }
            let raw = match (sa, sb) {
                (true, true) => format!("Int{}", ba.max(bb)),
                (false, false) => format!("UInt{}", ba.max(bb)),
                _ => {
                    let (s, u) = if sa { (ba, bb) } else { (bb, ba) };
                    if s >= u {
                        format!("Int{s}")
                    } else if u == 64 {
                        "Int128".to_string()
                    } else {
                        format!("Int{}", 2 * u)
                    }
                }
            };
            return Some(typed(KeyPartType::parse(&raw)));
        }
        let number = |t: &KeyPartType| t.schema == SchemaType::Float || rank(t).is_some();
        (number(a) && number(b) && (a.schema == SchemaType::Float || b.schema == SchemaType::Float))
            .then(|| typed(KeyPartType::parse("Float64")))
    }

    /// Whether `e` is never a boolean: a number or a string (`Kind::Scalar`
    /// does not tell, as a `CASE` of a boolean or a number is one too). A
    /// boolean compared with it is not equal, and has no order (#1470).
    pub(super) fn never_boolean(&self, e: &LogicalExpr) -> bool {
        use lx::Operator as O;
        match e {
            LogicalExpr::Literal(
                lx::Literal::Integer(_) | lx::Literal::Float(_) | lx::Literal::String(_),
            ) => true,
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                parse_var(n).is_some_and(|v| self.never_boolean.contains(&v))
            }
            LogicalExpr::PropertyAccessExp(pa) => match &pa.column {
                PropertyValue::Column(p) => parse_var(&pa.table_alias.0).is_some_and(|v| {
                    let ts = self.declared_types(v, p);
                    !ts.is_empty()
                        && ts
                            .iter()
                            .all(|t| t.is_some_and(|t| *t != SchemaType::Boolean))
                }),
                _ => false,
            },
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op) => {
                match op.operator {
                    O::Subtraction
                    | O::Multiplication
                    | O::Division
                    | O::ModuloDivision
                    | O::Exponentiation => true,
                    // Of numbers or strings (a boolean's is an error).
                    O::Addition => self.kind(e) == Kind::Scalar,
                    _ => false,
                }
            }
            LogicalExpr::ScalarFnCall(f) => matches!(
                f.name.to_ascii_lowercase().as_str(),
                "size"
                    | "length"
                    | "tostring"
                    | "tointeger"
                    | "tofloat"
                    | "abs"
                    | "ceil"
                    | "floor"
                    | "round"
                    | "sign"
                    | "sqrt"
                    | "exp"
                    | "log"
                    | "log10"
                    | "rand"
                    | "tolower"
                    | "toupper"
                    | "trim"
                    | "ltrim"
                    | "rtrim"
                    | "substring"
                    | "replace"
                    | "left"
                    | "right"
                    | "type"
            ),
            LogicalExpr::AggregateFnCall(f) => matches!(
                f.name.to_ascii_lowercase().as_str(),
                "count" | "sum" | "avg"
            ),
            _ => false,
        }
    }

    /// The type each label / type of node or relationship `v` declares for
    /// property `p` (`None`: one that does not).
    fn declared_types(&self, v: VarId, p: &str) -> Vec<Option<&SchemaType>> {
        match &self.binding(v).kind {
            BindingKind::Node { labels } => labels
                .iter()
                .map(|l| {
                    self.schema
                        .node_schema_opt(l)
                        .and_then(|s| s.property_types.get(p))
                })
                .collect(),
            BindingKind::Rel {
                types,
                length: None,
            } => types
                .iter()
                .flat_map(|t| {
                    let defs = self.schema.rel_schemas_for_type(t);
                    if defs.is_empty() {
                        vec![None]
                    } else {
                        defs.iter().map(|s| s.property_types.get(p)).collect()
                    }
                })
                .collect(),
            _ => match self.var_kind(v) {
                Some(Kind::Element(elem)) => match self.layout(&elem) {
                    Ok(l) => vec![l
                        .node
                        .and_then(|n| n.property_types.get(p))
                        .or_else(|| l.rel.and_then(|r| r.property_types.get(p)))],
                    Err(_) => vec![None],
                },
                _ => vec![None],
            },
        }
    }

    /// The maps list `e` holds, where `e` is written out: a list of map
    /// literals, one `collect()` of a map literal, a map literal, or a
    /// variable a WITH projected one of those as. `None` for any other
    /// (a parameter, a list built by a function, a concatenation).
    fn listed_maps<'e>(
        &'e self,
        e: &'e LogicalExpr,
        depth: usize,
    ) -> Option<Vec<&'e [(String, LogicalExpr)]>> {
        if depth == 0 {
            return None;
        }
        match e {
            LogicalExpr::MapLiteral(entries) => Some(vec![entries.as_slice()]),
            LogicalExpr::List(xs) => xs
                .iter()
                .map(|x| match x {
                    LogicalExpr::MapLiteral(entries) => Some(entries.as_slice()),
                    _ => None,
                })
                .collect(),
            LogicalExpr::AggregateFnCall(f) if f.name.eq_ignore_ascii_case("collect") => {
                match f.args.as_slice() {
                    [LogicalExpr::MapLiteral(entries)] => Some(vec![entries.as_slice()]),
                    _ => None,
                }
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let source: &'e LogicalExpr = self.projected.get(&parse_var(n)?)?;
                self.listed_maps(source, depth - 1)
            }
            // A filtered list holds the same elements as its source.
            LogicalExpr::ScalarFnCall(f) if comprehension(f).is_some() => {
                let (how, _, _, list) = comprehension(f)?;
                match how {
                    Comprehension::Filter => self.listed_maps(list, depth - 1),
                    Comprehension::Map => None,
                }
            }
            _ => None,
        }
    }

    /// Each key's value in the maps list `e` holds
    /// ([`Self::listed_maps`]), in key order; a key some maps lack is NULL
    /// there. The outer `None` unless the list is written out. A key's value
    /// is `Some` where it is a literal, a WITH item's source, an unwound
    /// map's key, a `count()` or another aggregate of a proven value,
    /// arithmetic, `coalesce`, `CASE` or `head` / `last` of proven parts
    /// (#1585 item 3), or a property of a plain column type, and every map
    /// agrees on it; `None` where it is not, or where their types differ
    /// (a mix has no one type to read it as).
    pub(super) fn map_key_values(
        &self,
        e: &LogicalExpr,
    ) -> Option<Vec<(String, Option<KeyValue>)>> {
        self.map_key_values_at(e, 8)
    }

    fn map_key_values_at(
        &self,
        e: &LogicalExpr,
        depth: usize,
    ) -> Option<Vec<(String, Option<KeyValue>)>> {
        if depth == 0 {
            return None;
        }
        let mut keys: BTreeMap<String, Option<KeyValue>> = BTreeMap::new();
        for entries in self.listed_maps(e, 8)? {
            for (k, v) in entries {
                let value = self.key_value_at(v, depth - 1);
                // One untyped or differently typed value leaves the key
                // untyped; the other keys stay typed.
                let met = match keys.remove(k) {
                    None => value,
                    Some(None) => None,
                    Some(Some(earlier)) => value.and_then(|v| earlier.meet(v)),
                };
                keys.insert(k.clone(), met);
            }
        }
        Some(keys.into_iter().collect())
    }

    /// Each key of `keys` read out of map `base` (a column, or a
    /// comprehension's parameter), cast to the type the list gives the
    /// key's value; a key that is always NULL reads NULL. ClickHouse neither
    /// orders, groups nor joins on a `Dynamic` (#1587).
    pub(super) fn typed_map_keys(
        &self,
        base: RenderExpr,
        keys: Vec<(String, KeyValue)>,
    ) -> MapKeys {
        keys.into_iter()
            .map(|(k, value)| {
                let e = match value {
                    KeyValue::Null => RenderExpr::Literal(Literal::Null),
                    KeyValue::Typed(t) => RenderExpr::Cast {
                        expr: Box::new(RenderExpr::ArraySubscript {
                            array: Box::new(base.clone()),
                            // (`Literal::String` is Cypher text: a key's
                            // backslash and quote need their escapes.)
                            index: Box::new(RenderExpr::Literal(Literal::String(
                                crate::utils::sql_literal::value_as_cypher_text(&k),
                            ))),
                        }),
                        target: self.nullable_target(&t),
                    },
                };
                (k, e)
            })
            .collect()
    }

    /// What map value `e` is, as far as reading it back from a `Dynamic` is
    /// concerned: NULL, a number / string / boolean literal, or a property
    /// whose column is one of the plain types a `Dynamic` hands back as they
    /// went in (an integer of up to 64 bits, a float, a string, a `Bool`: no
    /// wide integer, date, decimal, `Enum` or list). A WITH item is followed
    /// to what it was projected from. An aggregate (`sum` / `avg` / `min` /
    /// `max`), arithmetic, `coalesce`, `CASE` or `head` / `last` of values
    /// proven here is what those parts prove (#1585 item 3), under the same
    /// agreement `map_key_values` holds: parts that meet in no one type
    /// prove nothing, and are never guessed at.
    fn key_value_at(&self, e: &LogicalExpr, depth: usize) -> Option<KeyValue> {
        use lx::{Literal as L, Operator as O};
        if depth == 0 {
            return None;
        }
        let typed = |t: &str| Some(KeyValue::Typed(KeyPartType::parse(t)));
        match e {
            LogicalExpr::Literal(L::Null) => Some(KeyValue::Null),
            LogicalExpr::Literal(L::Integer(_)) => typed("Int64"),
            LogicalExpr::Literal(L::Float(_)) => typed("Float64"),
            LogicalExpr::Literal(L::String(_)) => typed("String"),
            LogicalExpr::Literal(L::Boolean(_)) => typed("Bool"),
            // `count()` is an integer in every dialect.
            LogicalExpr::AggregateFnCall(f) if f.name.eq_ignore_ascii_case("count") => {
                typed("Int64")
            }
            // `sum` / `avg` / `min` / `max` of a proven value (#1585 item
            // 3): the aggregate's return type of its argument's, as the
            // dialect spells it (`sum` widens an integer to the 64 bits of
            // its sign, `avg` is a float, `min` / `max` the argument's).
            LogicalExpr::AggregateFnCall(f)
                if matches!(
                    f.name.to_ascii_lowercase().as_str(),
                    "sum" | "avg" | "min" | "max"
                ) =>
            {
                let value = self.key_value_at(f.args.first()?, depth - 1)?;
                match f.name.to_ascii_lowercase().as_str() {
                    "min" | "max" => Some(value),
                    "avg" => match value {
                        KeyValue::Typed(t) => num_family(&t).map(|_| typed("Float64"))?,
                        KeyValue::Null => None,
                    },
                    _ => match value {
                        KeyValue::Typed(t) => match num_family(&t)? {
                            NumFam::Signed => typed("Int64"),
                            NumFam::Unsigned => typed("UInt64"),
                            NumFam::Float => typed("Float64"),
                        },
                        KeyValue::Null => None,
                    },
                }
            }
            // A WITH item: what it was projected from.
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let v = parse_var(n)?;
                // A UNION column's type is no one arm's (`union_outputs`):
                // a CALL body's name is its first arm's binding.
                if self.union_outputs.contains(&v) {
                    return None;
                }
                // A host-segment output carried across an `Input` (#1585
                // slice 2): its declared type is the proof.
                let Some(source) = self.projected.get(&v) else {
                    return self
                        .segment_types
                        .get(&v)
                        .and_then(super::seg_key_part)
                        .map(KeyValue::Typed);
                };
                // A projection of the variable itself (`RETURN x`) says
                // nothing more of it.
                if matches!(source, LogicalExpr::TableAlias(lx::TableAlias(m)) if m == n) {
                    return None;
                }
                self.key_value_at(source, depth - 1)
            }
            // `-1` is `0 - 1`: of number literals, an integer unless a float
            // is among them.
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)
                if op.operator == O::Subtraction
                    && !op.operands.is_empty()
                    && op.operands.iter().all(|o| {
                        matches!(o, LogicalExpr::Literal(L::Integer(_) | L::Float(_)))
                    }) =>
            {
                let float = op
                    .operands
                    .iter()
                    .any(|o| matches!(o, LogicalExpr::Literal(L::Float(_))));
                typed(if float { "Float64" } else { "Int64" })
            }
            // Arithmetic of proven values (#1585 item 3): a float operand
            // makes a float, two signed make a signed 64, two unsigned an
            // unsigned 64 (their difference a signed one), two strings (added) a string; a signed beside
            // an unsigned proves nothing. Integer division is typed only
            // where the renderer spells it as one (`operand_class`, #1605).
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)
                if matches!(
                    op.operator,
                    O::Addition
                        | O::Subtraction
                        | O::Multiplication
                        | O::Division
                        | O::ModuloDivision
                ) && op.operands.len() == 2 =>
            {
                let [a, b] = op.operands.as_slice() else {
                    return None;
                };
                let int_like = |e: &LogicalExpr| {
                    matches!(self.operand_class(e), Some(Class::Int | Class::UInt8))
                };
                // The renderer spells integer division only where both
                // operands are proved integers (#1605, above); a plain `/`
                // of integers is a float there, never typed an integer here.
                let plain_division = op.operator == O::Division && !(int_like(a) && int_like(b));
                match (
                    self.key_value_at(a, depth - 1)?,
                    self.key_value_at(b, depth - 1)?,
                ) {
                    (KeyValue::Null, v @ KeyValue::Typed(_))
                    | (v @ KeyValue::Typed(_), KeyValue::Null) => Some(v),
                    (KeyValue::Typed(t), KeyValue::Typed(u)) => {
                        if op.operator == O::Addition
                            && t.raw.eq_ignore_ascii_case("String")
                            && u.raw.eq_ignore_ascii_case("String")
                        {
                            return typed("String");
                        }
                        match (num_family(&t)?, num_family(&u)?) {
                            (NumFam::Float, _) | (_, NumFam::Float) => typed("Float64"),
                            (NumFam::Signed, NumFam::Signed) => match plain_division {
                                true => None,
                                false => typed("Int64"),
                            },
                            (NumFam::Unsigned, NumFam::Unsigned) => match plain_division {
                                true => None,
                                // `3 - 5` of two unsigned columns is -2.
                                false if op.operator == O::Subtraction => typed("Int64"),
                                false => typed("UInt64"),
                            },
                            _ => None,
                        }
                    }
                    _ => None,
                }
            }
            // `x IS NOT DISTINCT FROM`'s operand form: its operand's type.
            LogicalExpr::Operator(op) | LogicalExpr::OperatorApplicationExp(op)
                if op.operator == O::Distinct && op.operands.len() == 1 =>
            {
                self.key_value_at(&op.operands[0], depth - 1)
            }
            // `coalesce(a, b, …)` and a `CASE`: what every branch proves,
            // met (#1585 item 3); a branch that proves nothing proves
            // nothing for the whole.
            LogicalExpr::ScalarFnCall(f)
                if f.name.eq_ignore_ascii_case("coalesce") && !f.args.is_empty() =>
            {
                let mut value = KeyValue::Null;
                for a in &f.args {
                    value = value.meet(self.key_value_at(a, depth - 1)?)?;
                }
                Some(value)
            }
            LogicalExpr::Case(c) => {
                let mut value = KeyValue::Null;
                for (_, t) in &c.when_then {
                    value = value.meet(self.key_value_at(t, depth - 1)?)?;
                }
                let else_value = c
                    .else_expr
                    .as_ref()
                    .map_or(Some(KeyValue::Null), |e| self.key_value_at(e, depth - 1))?;
                value.meet(else_value)
            }
            // `head(l)` / `last(l)` of a list whose elements are proven.
            LogicalExpr::ScalarFnCall(f)
                if f.name.eq_ignore_ascii_case("head") || f.name.eq_ignore_ascii_case("last") =>
            {
                match f.args.first() {
                    Some(list) => self.list_element_key_value_at(list, depth - 1),
                    None => None,
                }
            }
            LogicalExpr::PropertyAccessExp(pa) => {
                let (PropertyValue::Column(p), Some(v)) =
                    (&pa.column, parse_var(&pa.table_alias.0))
                else {
                    return None;
                };
                // A key an UNWIND typed (`typed_map_keys`): the cast says
                // the type the list gives it.
                if let Some((_, e)) = self
                    .map_keys
                    .get(&v)
                    .and_then(|keys| keys.iter().find(|(k, _)| k == p))
                {
                    match e {
                        RenderExpr::Literal(Literal::Null) => return Some(KeyValue::Null),
                        RenderExpr::Cast { target, .. } => {
                            return Some(KeyValue::Typed(KeyPartType::parse(target)))
                        }
                        // A key a WITH carried as its own column: the list
                        // below knows its type.
                        _ => {}
                    }
                }
                // A key of a map an UNWIND unwound: the list says its type
                // even after the segment's typed read was exported. A WITH
                // carries the variable: follow it to the UNWIND's.
                let mut source = Some(v);
                for _ in 0..8 {
                    let Some(var) = source else { break };
                    if let Some(list) = self.unwound_lists.get(&var) {
                        return match self
                            .map_key_values_at(list, depth - 1)?
                            .into_iter()
                            .find(|(k, _)| k == p)
                        {
                            Some((_, Some(value))) => Some(value),
                            Some((_, None)) => None,
                            None => Some(KeyValue::Null),
                        };
                    }
                    source = match self.projected.get(&var) {
                        Some(LogicalExpr::TableAlias(lx::TableAlias(n))) => {
                            parse_var(n).filter(|next| *next != var)
                        }
                        _ => None,
                    };
                }
                let columns = self.property_columns(v, p);
                let first = match columns.first().copied().flatten() {
                    Some(t) => t,
                    // A node carried across a host segment (#1585 slice
                    // 2): its identity rides the segment typed, and the
                    // id property's proof is that declared type.
                    None => {
                        let is_id_prop = matches!(&self.binding(v).kind, BindingKind::Node { labels }
                        if labels.iter().any(|l| {
                            self.schema.node_schema_opt(l).is_some_and(|ns| {
                                let id_cols = ns.id_physical_columns();
                                ns.property_mappings.get(p).is_some_and(|pv| {
                                    matches!(pv, PropertyValue::Column(c) if id_cols.contains(c))
                                })
                            })
                        }));
                        if is_id_prop {
                            if let Some(ty) =
                                self.segment_types.get(&v).and_then(super::seg_key_part)
                            {
                                return Some(KeyValue::Typed(ty));
                            }
                        }
                        return None;
                    }
                };
                let raw = first.raw.to_ascii_lowercase();
                // One type (nullable or not) in every label / type.
                if !columns
                    .iter()
                    .all(|t| t.is_some_and(|t| t.raw.eq_ignore_ascii_case(&raw)))
                {
                    return None;
                }
                let plain = [
                    "int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64",
                    "float32", "float64", "string", "bool",
                ];
                // A property declared a boolean over a number column is
                // shown as a boolean, which the column's type would not.
                let boolean = self
                    .declared_types(v, p)
                    .contains(&Some(&SchemaType::Boolean));
                match plain.contains(&raw.as_str()) && (raw == "bool" || !boolean) {
                    true => Some(KeyValue::Typed(first.clone())),
                    false => None,
                }
            }
            _ => None,
        }
    }

    /// What every element of list `e` is ([`Self::key_value_at`]), where
    /// `e` is written out: a list literal's met elements, a `collect()`'s
    /// argument, or a WITH item followed to one of those (#1585 item 3,
    /// for `head` / `last` of it). `None` for any other list.
    fn list_element_key_value_at(&self, e: &LogicalExpr, depth: usize) -> Option<KeyValue> {
        if depth == 0 {
            return None;
        }
        match e {
            LogicalExpr::List(xs) => {
                let mut value = KeyValue::Null;
                for x in xs {
                    value = value.meet(self.key_value_at(x, depth - 1)?)?;
                }
                Some(value)
            }
            LogicalExpr::AggregateFnCall(f) if f.name.eq_ignore_ascii_case("collect") => {
                f.args.first().and_then(|a| self.key_value_at(a, depth - 1))
            }
            LogicalExpr::TableAlias(lx::TableAlias(n)) => {
                let v = parse_var(n)?;
                if self.union_outputs.contains(&v) {
                    return None;
                }
                let source = self.projected.get(&v)?;
                if matches!(source, LogicalExpr::TableAlias(lx::TableAlias(m)) if m == n) {
                    return None;
                }
                self.list_element_key_value_at(source, depth - 1)
            }
            _ => None,
        }
    }

    /// `UNWIND expr AS var`.
    pub(super) fn unwind(&mut self, expr: &LogicalExpr, var: VarId) -> Result<(), LowerError> {
        let Some(spelling) = current_function_mapper().unwind() else {
            return unsupported("UNWIND in this SQL dialect");
        };
        let kind = self.unwind_kind(expr);
        let before = self.kind_before_column_types(expr).element();
        self.set_kind(var, kind.element(), before);
        // A list of no elements, or NULL: no rows.
        let empty = match (expr, &kind) {
            (LogicalExpr::List(xs), _) => xs.is_empty(),
            (_, Kind::Null) => true,
            _ => false,
        };
        // An expression can still be refused (a node in a list), and can be
        // NULL by the schema (a property of an element that matches nothing).
        // (A NULL list held as `[]`: no rows, as of NULL.)
        // (#1419 review round 2: the spread list alone may spell
        // `Dynamic`; set for this rendering, cleared right after.)
        self.allow_dynamic_spread_list.set(true);
        let probe = self.held_list(expr, &HashMap::new());
        self.allow_dynamic_spread_list.set(false);
        let probe = probe?;
        // (`split(null, …)` lowers to `[]`, `null_list.rs`.)
        if empty
            || matches!(&probe, RenderExpr::Literal(Literal::Null))
            || matches!(&probe, RenderExpr::List(xs) if xs.is_empty())
        {
            self.empty = true;
            self.values.insert(var, RenderExpr::Literal(Literal::Null));
            return Ok(());
        }
        // Each row's elements follow it, in list order: the rows are
        // numbered in their order, or in any (a fixed one) when a later
        // clause takes the elements in order (`Lowerer::ordered_unwinds`).
        let ordered = match self.order {
            RowOrder::Keys(_) => true,
            RowOrder::Unordered => self.ordered_unwinds.contains(&var),
            RowOrder::Lost => false,
        };
        if ordered && !self.one_row {
            self.number_rows(true)?;
            // #1397 provenance: this UNWIND's rows are numbered for it.
            self.per_row_var = Some(var);
        }
        self.unwind_count += 1;
        self.allow_dynamic_spread_list.set(true);
        let e = self.held_list(expr, &HashMap::new());
        self.allow_dynamic_spread_list.set(false);
        let e = e?;
        // (A NULL `split()` whose NULL `null_list.rs` does not know: no rows.)
        let e = match self.list_null(expr, &HashMap::new())? {
            super::null_list::ListNull::Unknown => self.split_of_null(expr, e, &spelling)?,
            _ => e,
        };
        let element = kind.element();
        // A map's keys are carried only where the list says what every key's
        // value is (`map_key_values`): a key read is typed, never `Dynamic`.
        let map_keys = match &element {
            Kind::Map(keys) => self.map_key_values(expr).and_then(|values| {
                let same_keys = values.len() == keys.len()
                    && values.iter().zip(keys).all(|((a, _), (b, _))| a == b);
                match same_keys {
                    true => values
                        .into_iter()
                        .map(|(k, v)| v.map(|v| (k, v)))
                        .collect::<Option<Vec<_>>>(),
                    false => None,
                }
            }),
            _ => None,
        };
        let list = match kind {
            Kind::List(_) => e,
            // The list of the value, or of none when it is NULL.
            Kind::Scalar | Kind::Boolean | Kind::Map(_) => {
                RenderExpr::Raw((spelling.value_list)(&render_expr_to_sql_plain(&e)))
            }
            Kind::Unknown | Kind::Null => {
                let only = (spelling.list_only)(&render_expr_to_sql_plain(&e));
                // A proven Dynamic column (#1419 review): `arrayConcat` of
                // it is a Dynamic, which ARRAY JOIN refuses (Code 53, live
                // on 25.8 and 26.7). Cast to Array(Dynamic) so the lists it
                // holds spread; arrayConcat still refuses a scalar or a
                // map it holds, loudly (Code 43, live). An unknown column
                // is never cast (proven Dynamic only).
                match kind == Kind::Unknown
                    && self.options.dialect.is_clickhouse()
                    && self.proven_dynamic_column(expr)
                {
                    true => RenderExpr::Raw(format!(
                        "CAST({only} AS {})",
                        self.options
                            .dialect
                            .cast_target(&KeyPartType::parse("Array(Dynamic)"))
                    )),
                    false => RenderExpr::Raw(only),
                }
            }
            Kind::Element(_) => return unsupported("UNWIND of a node or relationship"),
        };
        let alias = self.next_cte_alias();
        let mut body = Body::default();
        let mut exports = Exports::default();
        self.export_scope(&alias, &mut body, &mut exports)?;
        match element {
            // Every element is NULL (ClickHouse cannot project the element
            // of a list typed `Array(Nothing)`).
            Kind::Null => exports
                .values
                .push((var, RenderExpr::Literal(Literal::Null))),
            _ => {
                // An element that may be a `Variant` (#1574): the element
                // itself is exported as it is (casting it to `Dynamic`
                // breaks `IN`, joins and ordering — review); only the
                // consumers that miscount its NULL spell present-only
                // (`expr.rs`, option 2). A map or a graph element is
                // never tracked; a list element is tracked only where
                // the spread list spells `Dynamic` (#1419(a) review
                // round 2): its NULL element is a `Dynamic` NULL, which
                // `count` counts as a value (live on 26.7: 3, not 2), so
                // `count(l)` spells present-only as a variant scalar's
                // does. `isNull` reads a `Dynamic` NULL as NULL, and the
                // element itself still exports plain.
                let variant = (self.unwind_may_hold_variant(expr)
                    && matches!(element, Kind::Scalar | Kind::Unknown))
                    || (matches!(element, Kind::List(_)) && self.unwind_spreads_dynamic(expr));
                if variant {
                    self.variant_unwound.insert(var);
                }
                let value = match element {
                    Kind::Boolean => RenderExpr::Raw(current_function_mapper().cast_bool(ELEMENT)),
                    _ => RenderExpr::TableAlias(TableAlias(ELEMENT.to_string())),
                };
                body.select.push(select(value, &var.name()));
                exports.values.push((var, col_at(&alias, &var.name())));
            }
        }
        // The rows' order: each row's elements follow it, in list order.
        let keys = match &self.order {
            RowOrder::Keys(keys) => Some(keys.clone()),
            _ if self.one_row => Some(Vec::new()),
            // Neo4j keeps each row's elements in list order; rows in no
            // order have no number to keep them together by.
            RowOrder::Unordered | RowOrder::Lost => None,
        };
        match keys {
            Some(mut keys) => {
                let position = RenderExpr::TableAlias(TableAlias(POSITION.to_string()));
                self.numbers.insert(render_expr_to_sql_plain(&position));
                self.unwind_positions
                    .insert(render_expr_to_sql_plain(&position));
                keys.push(OrderByItem {
                    expression: position,
                    order: OrderByOrder::Asc,
                });
                body.order_by = keys;
                body.array_join.push(ArrayJoin {
                    expression: list,
                    alias: ELEMENT.to_string(),
                    position: Some(POSITION.to_string()),
                });
            }
            None => {
                body.order_lost = true;
                body.array_join.push(ArrayJoin {
                    expression: list,
                    alias: ELEMENT.to_string(),
                    position: None,
                });
            }
        }
        if self.from.is_none() {
            // `UNWIND` first: the rows so far are the one empty record.
            self.from = Some(table_ref(spelling.one_row.to_string(), ONE_ROW));
            self.emitted.push(ONE_ROW.to_string());
        }
        // The element's keys, read off the column the next segment sees and
        // cast to the type the list gives the key's value (the maps hold
        // `Dynamic` values, which ClickHouse neither joins on, groups, orders
        // nor aggregates, and on 25.8 joins on to no rows): a key the row's
        // map lacks is NULL.
        let map_base = map_keys.as_ref().map(|_| col_at(&alias, &var.name()));
        self.close_segment(body, exports, alias)?;
        if let (Some(keys), Some(base)) = (map_keys, map_base) {
            let read = self.typed_map_keys(base, keys);
            self.map_keys.insert(var, read);
        }
        self.one_row = false;
        Ok(())
    }

    /// `split(s, d)` is NULL when `s` or `d` is (Cypher), and ClickHouse's
    /// split of NULL is `['']`: UNWIND of it gives no rows.
    fn split_of_null(
        &self,
        expr: &LogicalExpr,
        list: RenderExpr,
        spelling: &Unwind,
    ) -> Result<RenderExpr, LowerError> {
        let LogicalExpr::ScalarFnCall(f) = expr else {
            return Ok(list);
        };
        if !f.name.eq_ignore_ascii_case("split") || f.args.is_empty() {
            return Ok(list);
        }
        let mut null = Vec::new();
        for a in &f.args {
            let a = render_expr_to_sql_plain(&self.expr(a, &HashMap::new())?);
            null.push((spelling.is_null)(&a));
        }
        Ok(RenderExpr::Case(RenderCase {
            expr: None,
            when_then: vec![(
                RenderExpr::Raw(null.join(" OR ")),
                RenderExpr::List(Vec::new()),
            )],
            else_expr: Some(Box::new(list)),
        }))
    }

    /// The rows so far, in their order (rows in no order: in any, fixed by
    /// the numbers), become a CTE exporting the scope and each row's number
    /// in that order; the rows are then in the order of that number.
    /// `for_unwind`: numbered for an UNWIND (`Super::unwind`), whose
    /// provenance a per-row collect (#1397) reads; any other numbering
    /// clears it.
    pub(super) fn number_rows(&mut self, for_unwind: bool) -> Result<(), LowerError> {
        let Some(spelling) = current_function_mapper().unwind() else {
            return unsupported("UNWIND in this SQL dialect");
        };
        let alias = self.next_cte_alias();
        let mut body = Body::default();
        let mut exports = Exports::default();
        self.export_scope(&alias, &mut body, &mut exports)?;
        // Lowered stable, ties are broken by every column (#1395): rows
        // that still tie are alike, so their numbers are interchangeable.
        let ties = match self.stable {
            true => self.tie_breaks(&body.select, &exports, false)?,
            false => Vec::new(),
        };
        let (number, unordered) = match &self.order {
            RowOrder::Keys(keys) => {
                let keys: Vec<OrderByItem> = keys.iter().cloned().chain(ties).collect();
                (
                    (spelling.row_number)(&order_keys_to_sql_plain(&keys)),
                    keys.iter().any(|k| self.is_unordered_number(k)),
                )
            }
            RowOrder::Unordered if self.stable && !ties.is_empty() => (
                (spelling.row_number)(&order_keys_to_sql_plain(&ties)),
                false,
            ),
            RowOrder::Unordered => (spelling.any_row_number.to_string(), !self.stable),
            RowOrder::Lost => return unsupported("internal: numbering rows of a lost order"),
        };
        body.select
            .push(select(RenderExpr::Raw(number), ROW_NUMBER));
        self.close_segment(body, exports, alias.clone())?;
        let column = render_expr_to_sql_plain(&col_at(&alias, ROW_NUMBER));
        if unordered {
            self.unordered_numbers.insert(column.clone());
        }
        if for_unwind {
            self.unwind_row_numbers.insert(column.clone());
        } else {
            self.per_row_var = None;
            self.unwind_count = 0;
        }
        self.numbers.insert(column);
        self.order = RowOrder::Keys(vec![OrderByItem {
            expression: col_at(&alias, ROW_NUMBER),
            order: OrderByOrder::Asc,
        }]);
        Ok(())
    }
}

/// Refuse a plan that reads more than once rows that depend on how rows in
/// no order were numbered (`unstable`, by CTE name): numbers the stable
/// lowering could not fix ([`rereads`]).
pub(super) fn reject_rereads_of_numbered_rows(
    plan: &RenderPlan,
    unstable: &BTreeSet<String>,
) -> Result<(), LowerError> {
    if rereads(plan, unstable) {
        return unsupported(
            "rows numbered in no order (SKIP / LIMIT or collect() after an UNWIND) \
             read more than once",
        );
    }
    Ok(())
}

/// Refuse a result decided by a drawn value (#1495): ClickHouse evaluates
/// a CTE once per read, and a call of [`DRAWN_SQL`] draws again on each
/// read. A CTE with a drawn call, read more than once (by itself, or
/// through a CTE reading it — the [`rereads`] dictate), decides across the
/// reads either when a drawn item's column is a join key of the final
/// SELECT (the readback of an OPTIONAL MATCH's or a subquery's drive: the
/// reads draw different values, the joins match no row), or when a drawn
/// call filters (orders, groups) its rows (the reads keep different rows).
/// A drawn value no second read decides on lowers as before.
/// A drawn CTE's own fate: the aliases its WITH exports for a drawn item
/// (the column's readback a join key may carry back), whether a drawn call
/// decides its rows (a WHERE's predicate, an ORDER BY's key, a GROUP BY's
/// key), and the call families its text spells.
#[derive(Default)]
struct DrawnFate {
    aliases: Vec<String>,
    filters: bool,
    families: Vec<&'static str>,
}

pub(super) fn reject_reads_of_drawn_values(plan: &RenderPlan) -> Result<(), LowerError> {
    let (ctes, select) = render_plan_parts_plain(plan.clone());
    // Each drawn CTE carries its own fate, not a pooled one: a CTE read
    // once decides on its read's own draw (the spec's fact 4) and lowers
    // as written. Only the fate of a CTE the reads read more than once
    // refuses, and the refusal names that CTE and the call family — never
    // another CTE's drawn item.
    let mut drawn: BTreeMap<&str, DrawnFate> = BTreeMap::new();
    for cte in &ctes {
        let mut fate = DrawnFate::default();
        for (at, family) in drawn_call_families(&cte.text) {
            fate.families.push(family);
            match drawn_column_alias(&cte.text[at..]) {
                Some(alias) => fate.aliases.push(alias.to_string()),
                None => fate.filters = true,
            }
        }
        if fate.families.is_empty() {
            continue;
        }
        fate.families.dedup();
        drawn.insert(cte.name.as_str(), fate);
    }
    // The drawn CTEs the reads read more than once, by name — from the
    // parts already rendered above, so the plan renders once.
    let named: BTreeSet<String> = drawn.keys().map(|n| (*n).to_string()).collect();
    let reread = those_reread(&ctes, &select, &named);
    if reread.is_empty() {
        return Ok(());
    }
    let select = select.to_ascii_lowercase();
    // The join keys answer first, CTE by CTE (as a pooled check did):
    // a readback equal on the drawn column joins two draws, which agree
    // no more. Case-folded, as the select's text is.
    for name in &reread {
        let Some(fate) = drawn.get(name.as_str()) else {
            continue;
        };
        if fate
            .aliases
            .iter()
            .any(|alias| select.contains(&format!(".{} = ", alias.to_ascii_lowercase())))
        {
            return unsupported(format!(
                "a value drawn in WITH {name} by {} draws again on every read \
                 and is a join key of its reads",
                fate.families.join(" / "),
            ));
        }
    }
    // Then the row-deciding drawn calls: a WHERE's predicate, an ORDER
    // BY's key or a GROUP BY's key keeps a different row set per read.
    for name in &reread {
        let Some(fate) = drawn.get(name.as_str()) else {
            continue;
        };
        if fate.filters {
            return unsupported(format!(
                "a value drawn in WITH {name} by {} draws again on every read \
                 and selects different rows on every read",
                fate.families.join(" / "),
            ));
        }
    }
    Ok(())
}

/// The lowercase SQL spellings of the calls that draw a different value on
/// each evaluation: `rand()` (`randCanonical()` on ClickHouse, `rand()` on
/// Spark), `randomUUID()` (`randomUUID()` spelled through unmapped, or the
/// mapping #1540 resolves for it — ClickHouse's `generateUUIDv4()`, Spark's
/// `uuid()`; `randomuuid` stays so a dialect spelling it verbatim again,
/// or spelling that surfaces before this list is updated, still draws),
/// the millisecond clock (`now64(3)`, `current_timestamp()`, and `now()`,
/// nested as in `toUnixTimestamp(now())`). Whole words, so `rand` does not
/// match `randCanonical` (the ident-boundary `c`), and `uuid` does not
/// match inside `generateUUIDv4` (the boundary `e`). The day-granular
/// draws (`today()`, `current_date()`) are not here: the reads of one
/// query agree within the day, so a join of their reads is correct. The
/// mapping's spellings are tied to this list by the battery's spelling
/// test (#1495 review, DRAWN_VALUES.md): a mapping change without its
/// token fails there.
const DRAWN_SQL: [&str; 8] = [
    "randcanonical",
    "rand",
    "randomuuid",
    "generateuuidv4",
    "uuid",
    "now64",
    "now",
    "current_timestamp",
];

/// The byte positions in `text` of each drawn call, with its family: a
/// drawn function's name, outside every quoted string (a query that
/// searches for the word `now` must not look drawn), as a whole word
/// followed by its `(`. Visible to the battery's spelling tie, which
/// probes the registry's mapped spellings against this scan.
pub(super) fn drawn_call_families(text: &str) -> Vec<(usize, &'static str)> {
    let lower = text.to_ascii_lowercase();
    let text = lower.as_bytes();
    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let mut starts = Vec::new();
    let mut at = 0;
    while at < text.len() {
        match text[at] {
            quote @ (b'\'' | b'"') => {
                at += 1;
                while at < text.len() {
                    if text[at] == quote {
                        if text.get(at + 1) == Some(&quote) {
                            at += 2; // an escaped quote, still inside
                            continue;
                        }
                        at += 1; // the string's own closing quote
                        break;
                    }
                    at += 1;
                }
            }
            _ => {
                for token in DRAWN_SQL {
                    let token = token.as_bytes();
                    if text[at..].starts_with(token)
                        && (at == 0 || !ident(text[at - 1]))
                        && text.get(at + token.len()) == Some(&b'(')
                    {
                        starts.push((at, drawn_call_family(token)));
                        break;
                    }
                }
                at += 1;
            }
        }
    }
    starts
}

/// A drawn token's call family, as the Cypher spells it (the SQL spelling
/// varies by dialect: `rand` the map, `randCanonical` ClickHouse's).
fn drawn_call_family(token: &[u8]) -> &'static str {
    match token {
        b"randcanonical" | b"rand" => "rand()",
        b"randomuuid" | b"generateuuidv4" | b"uuid" => "randomUUID()",
        _ => "the clock (now64(3) / current_timestamp() / now())",
    }
}

/// A drawn call's item's exported column: the text after the ` AS ` the
/// plain renderer spells every select item with, quoted `"v2"`
/// (ClickHouse) or backticked `` `v2` `` (Spark). `None` for a call
/// placed where it decides rows (a WHERE's predicate, an ORDER BY's key,
/// a GROUP BY's key): no select item of its own exists after it.
fn drawn_column_alias(after_call: &str) -> Option<&str> {
    const MARKER: &str = " AS ";
    let after = after_call.find(MARKER)? + MARKER.len();
    let rest = &after_call[after..];
    let (quote, within) = match (rest.strip_prefix('"'), rest.strip_prefix('`')) {
        (Some(within), _) => ('"', within),
        (_, Some(within)) => ('`', within),
        (None, None) => return None,
    };
    let end = within.find(quote)?;
    Some(&within[..end])
}

/// Whether the plan reads more than once a CTE of `marked` (by name), or
/// one reading such a CTE.
///
/// ClickHouse evaluates a CTE once per read, and rows in no order are
/// numbered (`Unwind::any_row_number`), grouped (`collect()`) or taken by
/// SKIP / LIMIT in whatever order an evaluation produces them: two reads can
/// differ, and a join of the reads (an OPTIONAL MATCH's or a subquery's
/// drive, a path's seed) matches the wrong rows. Rows that only carry such
/// a CTE's values are the same rows on every read. They are read once when
/// each CTE that reads them, directly or through others, is itself named
/// once in the rest of the SQL.
pub(super) fn rereads(plan: &RenderPlan, marked: &BTreeSet<String>) -> bool {
    let (ctes, select) = render_plan_parts_plain(plan.clone());
    !those_reread(&ctes, &select, marked).is_empty()
}

/// The names, among `marked`, that the SQL reads more than once (marked
/// itself, or a CTE reading one of them), from parts a caller has already
/// rendered.
fn those_reread(ctes: &[PlainCte], select: &str, marked: &BTreeSet<String>) -> BTreeSet<String> {
    if marked.is_empty() {
        return BTreeSet::new();
    }
    // The names each CTE defines: its own, and a path relation's helpers.
    let names: Vec<Vec<&str>> = ctes
        .iter()
        .map(|c| {
            let mut names = vec![c.name.as_str()];
            names.extend(defined_names(&c.text).filter(|n| *n != c.name));
            names
        })
        .collect();
    // How often the rest of the SQL names CTE `i`.
    let reads = |i: usize| -> usize {
        let elsewhere = ctes
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(_, c)| c.text.as_str())
            .chain(std::iter::once(select));
        elsewhere
            .map(|text| names[i].iter().map(|n| word_count(text, n)).sum::<usize>())
            .sum()
    };
    // The marked CTEs and those reading them; CTEs are in dependency
    // order, so one pass finds every reader.
    let mut tainted: Vec<bool> = ctes.iter().map(|c| marked.contains(&c.name)).collect();
    for i in 0..ctes.len() {
        if !tainted[i] {
            tainted[i] = (0..i)
                .any(|j| tainted[j] && names[j].iter().any(|n| word_count(&ctes[i].text, n) > 0));
        }
    }
    (0..ctes.len())
        .filter(|&i| tainted[i] && reads(i) > 1)
        .map(|i| ctes[i].name.clone())
        .collect()
}

/// The names of the plan's CTEs.
pub(super) fn cte_names(plan: &RenderPlan) -> BTreeSet<String> {
    plan.ctes.0.iter().map(|c| c.cte_name.clone()).collect()
}

/// The CTEs of `plan` (by name) that `other`, a lowering of the same query,
/// spells otherwise: all of them when the two do not have the same CTEs.
pub(super) fn changed_ctes(plan: &RenderPlan, other: &RenderPlan) -> BTreeSet<String> {
    let (ctes, _) = render_plan_parts_plain(plan.clone());
    let (others, _) = render_plan_parts_plain(other.clone());
    let same_names =
        ctes.len() == others.len() && ctes.iter().zip(&others).all(|(a, b)| a.name == b.name);
    ctes.iter()
        .zip(&others)
        .filter(|(a, b)| !same_names || a.text != b.text)
        .map(|(a, _)| a.name.clone())
        .chain(
            (!same_names)
                .then(|| ctes.iter().map(|c| c.name.clone()))
                .into_iter()
                .flatten(),
        )
        .collect()
}

/// The CTE names `text` defines (`name AS (`).
fn defined_names(text: &str) -> impl Iterator<Item = &str> {
    text.match_indices(" AS (").filter_map(move |(at, _)| {
        let before = &text[..at];
        let start = before
            .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .map_or(0, |p| p + 1);
        let name = &before[start..];
        (!name.is_empty()).then_some(name)
    })
}

/// How often `word` occurs in `text` as a whole identifier.
fn word_count(text: &str, word: &str) -> usize {
    let ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    text.match_indices(word)
        .filter(|(at, _)| {
            !text[..*at].ends_with(ident) && !text[at + word.len()..].starts_with(ident)
        })
        .count()
}
