//! The arguments of the search procedures (`db.index.vector.queryNodes`,
//! `db.index.fulltext.queryNodes`): each is written in the call or a
//! `$parameter`.

use std::collections::HashMap;

use serde_json::Value;

use crate::open_cypher_parser::ast::{Expression, Literal, Operator};

/// The request's `$parameter` values.
pub type Parameters = HashMap<String, Value>;

pub(super) fn string(
    arg: &Expression<'_>,
    parameters: Option<&Parameters>,
    what: &str,
) -> Result<String, String> {
    match value(arg, parameters, what)? {
        Value::String(s) => Ok(s),
        other => Err(format!("Expected string for {what}, got {other}")),
    }
}

/// How many rows to return.
pub(super) fn count(
    arg: &Expression<'_>,
    parameters: Option<&Parameters>,
    what: &str,
) -> Result<u64, String> {
    // JavaScript drivers send every plain number as a float: `10.0` is 10.
    const EXACT: f64 = 9_007_199_254_740_992.0;
    let given = value(arg, parameters, what)?;
    let n = given.as_i64().or_else(|| {
        given
            .as_f64()
            .filter(|f| f.fract() == 0.0 && f.abs() < EXACT)
            .map(|f| f as i64)
    });
    match n {
        Some(n) if n > 0 => Ok(n as u64),
        Some(n) => Err(format!("{what} must be positive, got {n}")),
        None => Err(format!("Expected integer for {what}, got {given}")),
    }
}

pub(super) fn vector(
    arg: &Expression<'_>,
    parameters: Option<&Parameters>,
    what: &str,
) -> Result<Vec<f64>, String> {
    let items = match value(arg, parameters, what)? {
        Value::Array(items) => items,
        other => {
            return Err(format!(
                "Expected list for {what} (e.g., [0.1, 0.2, ...]), got {other}"
            ))
        }
    };
    if items.is_empty() {
        return Err(format!("{what} must not be empty"));
    }
    items
        .iter()
        .map(|item| {
            item.as_f64()
                .ok_or_else(|| format!("Expected number in {what}, got {item}"))
        })
        .collect()
}

/// A literal, a parameter, or a list of them.
fn value(
    arg: &Expression<'_>,
    parameters: Option<&Parameters>,
    what: &str,
) -> Result<Value, String> {
    Ok(match arg {
        Expression::Parameter(name) => parameters
            .and_then(|p| p.get(name.as_ref()))
            .ok_or_else(|| format!("Missing parameter for {what}: ${name}"))?
            .clone(),
        Expression::Literal(Literal::String(s)) => Value::from(*s),
        Expression::Literal(Literal::Integer(n)) => Value::from(*n),
        Expression::Literal(Literal::Float(f)) => float(*f, what)?,
        Expression::Literal(Literal::Boolean(b)) => Value::from(*b),
        Expression::Literal(Literal::Null) => Value::Null,
        Expression::List(items) => Value::Array(
            items
                .iter()
                .map(|item| value(item, parameters, what))
                .collect::<Result<_, _>>()?,
        ),
        // The parser reads `-1` as `0 - 1`.
        Expression::OperatorApplicationExp(op)
            if op.operator == Operator::Subtraction
                && matches!(
                    op.operands.as_slice(),
                    [Expression::Literal(Literal::Integer(0)), _]
                ) =>
        {
            let positive = value(&op.operands[1], parameters, what)?;
            match (
                positive.as_i64().and_then(i64::checked_neg),
                positive.as_f64(),
            ) {
                (Some(n), _) => Value::from(n),
                (None, Some(f)) => float(-f, what)?,
                (None, None) => return Err(format!("Expected number in {what}, got -{positive}")),
            }
        }
        _ => {
            return Err(format!(
                "{what} must be a value written in the call or a parameter, not an expression"
            ))
        }
    })
}

/// JSON has no NaN or infinity, and a search cannot compare them.
fn float(f: f64, what: &str) -> Result<Value, String> {
    serde_json::Number::from_f64(f)
        .map(Value::Number)
        .ok_or_else(|| format!("Non-finite value ({f}) in {what} is not supported"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::open_cypher_parser::{ast::CypherStatement, parse_cypher_statement};
    use crate::procedures::{fulltext_search, vector_search};

    /// The arguments as the parser gives them: tests that build the tree by
    /// hand missed that `-0.5` is `0 - 0.5`.
    fn with_args<T>(call: &str, read: impl Fn(&[&Expression<'_>]) -> T) -> T {
        match parse_cypher_statement(call).unwrap().1 {
            CypherStatement::ProcedureCall(call) => {
                read(&call.arguments.iter().collect::<Vec<_>>())
            }
            other => panic!("{call}: {other:?}"),
        }
    }

    fn vector_args(args: &str, parameters: Value) -> Result<(String, u64, Vec<f64>), String> {
        let parameters: Parameters = serde_json::from_value(parameters).unwrap();
        with_args(
            &format!("CALL db.index.vector.queryNodes({args})"),
            |args| vector_search::parse_vector_search_args(args, Some(&parameters)),
        )
        .map(|a| (a.index_name, a.top_k, a.query_vector))
    }

    #[test]
    fn a_vector_may_hold_negative_numbers() {
        assert_eq!(
            vector_args("'v', 5, [-0.5, 0.25, -3, - 1e-3]", json!({})),
            Ok(("v".to_string(), 5, vec![-0.5, 0.25, -3.0, -0.001]))
        );
    }

    #[test]
    fn every_argument_may_be_a_parameter() {
        let expected = Ok(("v".to_string(), 5, vec![-0.5, 2.0]));
        assert_eq!(
            vector_args(
                "$index, $k, $embedding",
                json!({"index": "v", "k": 5, "embedding": [-0.5, 2]})
            ),
            expected
        );
        // The JavaScript drivers' numbers, and parameters inside a list.
        assert_eq!(
            vector_args("'v', $k, [-$a, $b]", json!({"k": 5.0, "a": 0.5, "b": 2.0})),
            expected
        );

        let parameters = Parameters::from([
            ("text".to_string(), json!(r"O'Reilly \ graphs")),
            ("limit".to_string(), json!(7)),
        ]);
        let args = with_args(
            "CALL db.index.fulltext.queryNodes('t', $text, $limit)",
            |args| fulltext_search::parse_fulltext_search_args(args, Some(&parameters)),
        )
        .unwrap();
        assert_eq!(
            (args.query_text.as_str(), args.limit),
            (r"O'Reilly \ graphs", 7)
        );
    }

    #[test]
    fn what_cannot_be_searched_is_refused() {
        for (args, parameters, error) in [
            (
                "'v', 5, $e",
                json!({}),
                "Missing parameter for queryVector: $e",
            ),
            (
                "'v', 5, $e",
                json!({"e": [0.1, null]}),
                "Expected number in queryVector, got null",
            ),
            (
                "'v', 5, $e",
                json!({"e": []}),
                "queryVector must not be empty",
            ),
            (
                "'v', 5, $e",
                json!({"e": "0.1"}),
                "Expected list for queryVector",
            ),
            (
                "$i, 5, [0.1]",
                json!({"i": 3}),
                "Expected string for index name, got 3",
            ),
            (
                "'v', -5, [0.1]",
                json!({}),
                "numberOfNearestNeighbours must be positive, got -5",
            ),
            (
                "'v', $k, [0.1]",
                json!({"k": 2.5}),
                "Expected integer for numberOfNearestNeighbours",
            ),
            (
                "'v', 5, [-'a']",
                json!({}),
                "Expected number in queryVector, got -\"a\"",
            ),
            ("'v', 2 + 3, [0.1]", json!({}), "not an expression"),
        ] {
            let got = vector_args(args, parameters).unwrap_err();
            assert!(got.contains(error), "{args}: {got}");
        }
        let none = with_args("CALL db.index.vector.queryNodes('v', 5, $e)", |args| {
            vector_search::parse_vector_search_args(args, None)
        });
        assert!(none.unwrap_err().contains("Missing parameter"));
    }
}
