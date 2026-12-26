//! A list of literals of no common type (#1491).
//!
//! ClickHouse reads `[1, 'a']`, a list of literal tokens, as one constant
//! array and finds no common type for it (Code 386), whatever
//! `use_variant_as_common_type` says; `array(1, 'a')`, a function call, makes
//! a `Variant`. Every place that writes a list of literals into SQL (the
//! printer of a list, the substitution of a list parameter) spells such a
//! list as the call.
//!
//! A list with a `NULL` is left as it was: a `Variant`'s NULL is counted by
//! `count()` and printed `''` (or `ᴺᵁᴸᴸ`) by `toString()`, so a list the
//! engine could not run before would run with wrong answers. Exception
//! (#1573 review): a bool-and-number list spells its elements `Dynamic`
//! with or without a `NULL` among them, so its values stay right.

use crate::render_plan::render_expr::{Literal, RenderExpr};

/// What a literal list element is, as far as the constant-array reader tells:
/// what two of them can meet in.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum LiteralType {
    /// A `NULL`, and the elements of `[]`: meets any type.
    Any,
    /// A number (`UInt8`, `Int8`, `Float64`, ...: they meet).
    Number,
    /// A boolean.
    Boolean,
    /// A boolean and a number: they share a ClickHouse common type
    /// (`Bool`/`UInt8`/`Float64` meet), just the wrong one (#1573), so
    /// the list spells every element a `Dynamic`/`VARIANT` instead.
    BoolNumber,
    String,
    /// A list of literals, of its elements' meeting type.
    List(Box<LiteralType>),
}

impl LiteralType {
    /// The type two elements meet in, `None` where ClickHouse has no common
    /// type for them (a string and a number, a list and a number, a list of
    /// strings and a list of numbers).
    pub(crate) fn meet(&self, other: &LiteralType) -> Option<LiteralType> {
        use LiteralType::*;
        match (self, other) {
            (Any, t) | (t, Any) => Some(t.clone()),
            (Number, Number) => Some(Number),
            (Boolean, Boolean) => Some(Boolean),
            (Boolean, Number)
            | (Number, Boolean)
            | (Boolean, BoolNumber)
            | (BoolNumber, Boolean)
            | (Number, BoolNumber)
            | (BoolNumber, Number)
            | (BoolNumber, BoolNumber) => Some(BoolNumber),
            (String, String) => Some(String),
            (List(a), List(b)) => a.meet(b).map(|t| List(Box::new(t))),
            _ => None,
        }
    }
}

/// The type the `elements` meet in: `None` if two of them have no common
/// type, else the meeting type. `kind` reads an element's type (`None`: not
/// a literal, which makes the whole list not a list of literals: the caller
/// handles it before, so this returns `Some(None)` only for a mix).
pub(crate) fn meeting_type<T>(
    elements: &[T],
    kind: &impl Fn(&T) -> Option<Option<LiteralType>>,
) -> Option<Option<LiteralType>> {
    // Outer `None`: not all literals. Inner `None`: no common type.
    let mut meeting = Some(LiteralType::Any);
    for e in elements {
        let t = kind(e)?;
        meeting = match (meeting, t) {
            (Some(m), Some(t)) => m.meet(&t),
            _ => None,
        };
    }
    Some(meeting)
}

/// Whether `elements` are all literals (or lists of them) of no common type:
/// the list ClickHouse reads as one constant array and refuses.
pub(crate) fn of_no_common_type<T>(
    elements: &[T],
    kind: &impl Fn(&T) -> Option<Option<LiteralType>>,
) -> bool {
    matches!(meeting_type(elements, kind), Some(None))
}

/// The type of a list element that is a literal token in the SQL: `None` for
/// anything else (and for a `NULL`, which keeps the list as it is), and
/// `Some(None)` is not produced (a nested list of no common type is a call by
/// the time its outer list is printed).
fn render_literal_type(e: &RenderExpr) -> Option<Option<LiteralType>> {
    Some(Some(match e {
        RenderExpr::Literal(Literal::Integer(_) | Literal::Float(_)) => LiteralType::Number,
        RenderExpr::Literal(Literal::Boolean(_)) => LiteralType::Boolean,
        RenderExpr::Literal(Literal::String(_)) => LiteralType::String,
        RenderExpr::List(inner) => match meeting_type(inner, &render_literal_type)? {
            Some(t) => LiteralType::List(Box::new(t)),
            None => return None,
        },
        _ => return None,
    }))
}

/// Whether the printed list `elements` is a constant array ClickHouse has no
/// type for: literals (or lists of them), none of them `NULL`, of no common
/// type.
pub(crate) fn render_elements_of_no_common_type(elements: &[RenderExpr]) -> bool {
    of_no_common_type(elements, &render_literal_type)
}

/// Whether a meeting type holds a bool-and-number meet at any depth
/// (#1573): the elements themselves meet as `BoolNumber`, or are lists
/// whose elements do (`[[true], [1]]` meets as `List(BoolNumber)`).
pub(crate) fn contains_bool_number(t: &LiteralType) -> bool {
    match t {
        LiteralType::BoolNumber => true,
        LiteralType::List(inner) => contains_bool_number(inner),
        _ => false,
    }
}

/// A literal element's type for the bool-and-number detection (`#1573`
/// review): unlike [`render_literal_type`], a `NULL` meets any type
/// here, so `[true, null, 1]` is detected (its `Dynamic` spelling
/// holds the `NULL`); no-common-type detection keeps its own kind.
fn render_bool_number_type(e: &RenderExpr) -> Option<Option<LiteralType>> {
    Some(Some(match e {
        RenderExpr::Literal(Literal::Null) => LiteralType::Any,
        RenderExpr::Literal(Literal::Integer(_) | Literal::Float(_)) => LiteralType::Number,
        RenderExpr::Literal(Literal::Boolean(_)) => LiteralType::Boolean,
        RenderExpr::Literal(Literal::String(_)) => LiteralType::String,
        RenderExpr::List(inner) => match meeting_type(inner, &render_bool_number_type)? {
            Some(t) => LiteralType::List(Box::new(t)),
            None => return None,
        },
        _ => return None,
    }))
}

/// Whether the printed list's elements are literals meeting as (or
/// containing) a bool-and-number list (#1573): the list the plain
/// spelling coerces.
pub(crate) fn render_elements_meet_bool_number(elements: &[RenderExpr]) -> bool {
    matches!(
        meeting_type(elements, &render_bool_number_type),
        Some(Some(ref t)) if contains_bool_number(t)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn b(v: bool) -> RenderExpr {
        RenderExpr::Literal(Literal::Boolean(v))
    }
    fn n() -> RenderExpr {
        RenderExpr::Literal(Literal::Integer(1))
    }
    fn f() -> RenderExpr {
        RenderExpr::Literal(Literal::Float(2.5))
    }
    fn s() -> RenderExpr {
        RenderExpr::Literal(Literal::String("a".to_string()))
    }

    /// #1573: boolean and number meet in `BoolNumber` (they share a
    /// ClickHouse type, the wrong one), not in `None`.
    #[test]
    fn literal_list_bool_number_meeting_1573() {
        let meet = |elems: Vec<RenderExpr>| meeting_type(&elems, &render_literal_type);
        assert_eq!(
            meet(vec![b(true), n()]),
            Some(Some(LiteralType::BoolNumber))
        );
        assert_eq!(
            meet(vec![b(true), b(false)]),
            Some(Some(LiteralType::Boolean))
        );
        assert_eq!(meet(vec![n(), f()]), Some(Some(LiteralType::Number)));
        assert_eq!(meet(vec![b(true), s()]), Some(None));
        // #1573 review: a `NULL` element and a nested bool/number list
        // still meet as bool-and-number (the printer's detection).
        let null = RenderExpr::Literal(Literal::Null);
        assert!(render_elements_meet_bool_number(&[b(true), null, n()]));
        assert!(render_elements_meet_bool_number(&[
            RenderExpr::List(vec![b(true)]),
            RenderExpr::List(vec![n()]),
        ]));
        assert!(!render_elements_meet_bool_number(&[b(true), s()]));
        assert!(!render_elements_meet_bool_number(&[n(), f()]));
    }
}
