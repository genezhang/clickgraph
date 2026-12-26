/// Parameter substitution and SQL escaping for ClickHouse
///
/// This module provides safe parameter substitution by replacing $paramName placeholders
/// with properly escaped values in SQL strings.
use crate::sql_generator::literal_list;
use serde_json::Value;
use std::collections::HashMap;

#[derive(Debug, thiserror::Error)]
pub enum ParameterSubstitutionError {
    #[error("Missing required parameter: {0}")]
    MissingParameter(String),

    #[error("Invalid parameter name: {0} (must be alphanumeric or underscore)")]
    InvalidParameterName(String),

    #[error("Unsupported parameter type for value: {0}")]
    UnsupportedType(String),
}

/// Escape a string value for use in ClickHouse SQL
///
/// ClickHouse string escaping rules:
/// - Backslash \ escapes special characters
/// - Single quotes must be escaped as \'
/// - Backslashes must be escaped as \\
/// - Newlines, tabs, etc. must be escaped
fn escape_string(s: &str) -> String {
    s.replace('\\', "\\\\") // Must be first!
        .replace('\'', "\\'")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
        .replace('\0', "\\0")
}

/// The type of a parameter value as the literal [`format_parameter`] writes
/// it (`literal_list`): a boolean is its own type there (#1573: a
/// bool-and-number list meets as `BoolNumber`, not as a number); a `NULL`
/// or an object is no literal that makes a list a call (a list with a
/// `NULL` is left as it was: a `Variant`'s NULL is counted, see
/// `literal_list`).
fn json_literal_type(value: &Value) -> Option<Option<literal_list::LiteralType>> {
    use literal_list::LiteralType;
    Some(Some(match value {
        Value::Null => return None,
        Value::Bool(_) => LiteralType::Boolean,
        Value::Number(_) => LiteralType::Number,
        Value::String(_) => LiteralType::String,
        Value::Array(items) => match literal_list::meeting_type(items, &json_literal_type)? {
            Some(t) => LiteralType::List(Box::new(t)),
            None => return None,
        },
        Value::Object(_) => return None,
    }))
}

/// A value's type for the bool-and-number detection (#1573 review):
/// unlike [`json_literal_type`], a `NULL` meets any type here, so
/// `[true, null, 1]` is detected; no-common-type detection keeps its
/// own kind (a list with a `NULL` is left as it was there).
fn json_bool_number_type(value: &Value) -> Option<Option<literal_list::LiteralType>> {
    use literal_list::LiteralType;
    Some(Some(match value {
        Value::Null => LiteralType::Any,
        Value::Bool(_) => LiteralType::Boolean,
        Value::Number(_) => LiteralType::Number,
        Value::String(_) => LiteralType::String,
        Value::Array(items) => match literal_list::meeting_type(items, &json_bool_number_type)? {
            Some(t) => LiteralType::List(Box::new(t)),
            None => return None,
        },
        Value::Object(_) => return None,
    }))
}

/// Whether parameter list `arr` meets as (or contains) a
/// bool-and-number list (#1573), `NULL` elements included.
fn json_meets_bool_number(arr: &[Value]) -> bool {
    matches!(
        literal_list::meeting_type(arr, &json_bool_number_type),
        Some(Some(ref t)) if literal_list::contains_bool_number(t)
    )
}

/// Format a parameter value as SQL literal
///
/// # Arguments
/// * `value` - The JSON value to format
///
/// # Returns
/// String representation suitable for direct SQL insertion
fn format_parameter(value: &Value) -> Result<String, ParameterSubstitutionError> {
    format_parameter_in(value, false)
}

/// [`format_parameter`] inside a spelling that holds each value's own
/// type (a `Variant` list of no common type, a `Dynamic` bool-and-number
/// list, #1573): a boolean there spells `true`/`false`, where a bare
/// boolean among numbers spells `1`/`0`. `dynamic` propagates down:
/// a boolean inside a cast `Dynamic` subtree keeps its type too.
fn format_parameter_in(value: &Value, dynamic: bool) -> Result<String, ParameterSubstitutionError> {
    match value {
        Value::String(s) => Ok(format!("'{}'", escape_string(s))),

        Value::Number(n) if n.is_i64() => n.as_i64().map(|num| num.to_string()).ok_or_else(|| {
            ParameterSubstitutionError::UnsupportedType(format!(
                "Failed to convert JSON number to i64: {}",
                n
            ))
        }),

        Value::Number(n) if n.is_u64() => n.as_u64().map(|num| num.to_string()).ok_or_else(|| {
            ParameterSubstitutionError::UnsupportedType(format!(
                "Failed to convert JSON number to u64: {}",
                n
            ))
        }),

        Value::Number(n) if n.is_f64() => {
            let f = n.as_f64().ok_or_else(|| {
                ParameterSubstitutionError::UnsupportedType(format!(
                    "Failed to convert JSON number to f64: {}",
                    n
                ))
            })?;
            if f.is_finite() {
                Ok(f.to_string())
            } else {
                Err(ParameterSubstitutionError::UnsupportedType(format!(
                    "Non-finite float: {}",
                    f
                )))
            }
        }

        Value::Bool(b) => Ok(if dynamic {
            b.to_string()
        } else if *b {
            "1".to_string()
        } else {
            "0".to_string()
        }),

        Value::Array(arr) => {
            // `[1, 'a']` of literals has no type in ClickHouse (Code 386);
            // `array(1, 'a')` makes a `Variant` (#1491), in which a boolean
            // is a `Bool`: `true`, where among numbers (`1`, as ever) it
            // would read as one.
            let mixed = literal_list::of_no_common_type(arr, &json_literal_type);
            // #1573: a bool and a number meet in `BoolNumber` (a `NULL`
            // among them meets any type here); every element spells as
            // a `Dynamic`, the boolean as `true`/`false` inside its
            // cast (not the bare-Bool `1`/`0`), materialized so two
            // constant `Dynamic` columns share no type tag.
            let bool_number = json_meets_bool_number(arr);
            let elem_dynamic = dynamic || mixed || bool_number;
            let items: Result<Vec<String>, _> = arr
                .iter()
                .map(|item| {
                    let rendered = format_parameter_in(item, elem_dynamic)?;
                    Ok(match bool_number {
                        true => format!("CAST(materialize({rendered}) AS Dynamic)"),
                        false => rendered,
                    })
                })
                .collect();
            let items = items?.join(", ");
            Ok(match mixed || bool_number {
                true => format!("array({items})"),
                false => format!("[{items}]"),
            })
        }

        Value::Null => Ok("NULL".to_string()),

        Value::Object(_) => Err(ParameterSubstitutionError::UnsupportedType(
            "Object/Map parameters not supported. Consider converting to JSON string.".to_string(),
        )),

        _ => Err(ParameterSubstitutionError::UnsupportedType(format!(
            "Unsupported value type: {:?}",
            value
        ))),
    }
}

/// Validate parameter name (alphanumeric + underscore only)
fn is_valid_parameter_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_')
}

/// A `$name` placeholder of `sql`, or a run of text: a placeholder is read
/// only outside string literals and quoted identifiers. A `$` inside one is
/// text — a Cypher string (`'cost $x'`) or a name (`` `a$b` ``, an alias
/// `"k$x"`) is no parameter, and putting a value there would end the literal
/// or the identifier (#1489 review).
enum SqlPiece<'s> {
    Text(&'s str),
    Placeholder(&'s str),
}

/// The pieces of `sql`, in order. Quoting as the SQL printer writes it:
/// `'…'` with `\` escapes and `''`; `"…"` (double-quoted identifiers) with `\`
/// escapes and `""`; `` `…` `` (backtick-quoted identifiers) with a doubled
/// backtick and no escapes.
fn sql_pieces(sql: &str) -> Vec<SqlPiece<'_>> {
    let mut pieces = Vec::new();
    let mut text_start = 0;
    let mut chars = sql.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '\'' | '"' | '`' => {
                // Skip to the closing quote.
                while let Some((_, d)) = chars.next() {
                    if d == '\\' && c != '`' {
                        chars.next();
                    } else if d == c {
                        if chars.peek().is_some_and(|&(_, e)| e == c) {
                            chars.next(); // a doubled quote
                        } else {
                            break;
                        }
                    }
                }
            }
            '$' => {
                let start = i + 1;
                let mut end = start;
                while let Some(&(j, d)) = chars.peek() {
                    if d.is_alphanumeric() || d == '_' {
                        end = j + d.len_utf8();
                        chars.next();
                    } else {
                        break;
                    }
                }
                if end > start {
                    pieces.push(SqlPiece::Text(&sql[text_start..i]));
                    pieces.push(SqlPiece::Placeholder(&sql[start..end]));
                    text_start = end;
                }
            }
            _ => {}
        }
    }
    pieces.push(SqlPiece::Text(&sql[text_start..]));
    pieces
}

/// Check if SQL contains unsubstituted $param placeholders
///
/// Returns Some(param_name) if an unsubstituted placeholder is found,
/// None if the SQL is clean. A `$` inside a string literal or a quoted
/// identifier is no placeholder.
///
/// # Example
/// ```ignore
/// assert_eq!(find_unsubstituted_parameter("SELECT * FROM t"), None);
/// assert_eq!(find_unsubstituted_parameter("SELECT * FROM t(x = $foo)"), Some("foo".to_string()));
/// ```
pub fn find_unsubstituted_parameter(sql: &str) -> Option<String> {
    sql_pieces(sql).into_iter().find_map(|p| match p {
        SqlPiece::Placeholder(name) if is_valid_parameter_name(name) => Some(name.to_string()),
        _ => None,
    })
}

/// Substitute parameters in SQL string
///
/// Replaces all $paramName placeholders with properly escaped values. A
/// `$` inside a string literal or a quoted identifier is left as it is.
///
/// # Arguments
/// * `sql` - SQL string with $paramName placeholders
/// * `parameters` - HashMap of parameter names to values
///
/// # Returns
/// SQL string with all parameters substituted
///
/// # Errors
/// - `MissingParameter` if a placeholder is found but no value provided
/// - `InvalidParameterName` if a parameter name contains invalid characters
/// - `UnsupportedType` if a value cannot be formatted as SQL
///
/// # Example
/// ```ignore
/// use serde_json::json;
/// use std::collections::HashMap;
///
/// let mut params = HashMap::new();
/// params.insert("email".to_string(), json!("alice@example.com"));
/// params.insert("minAge".to_string(), json!(25));
///
/// let sql = "SELECT * FROM users WHERE email = $email AND age > $minAge";
/// let result = substitute_parameters(sql, &params).unwrap();
/// // Result: "SELECT * FROM users WHERE email = 'alice@example.com' AND age > 25"
/// ```
pub fn substitute_parameters(
    sql: &str,
    parameters: &HashMap<String, Value>,
) -> Result<String, ParameterSubstitutionError> {
    let mut result = String::with_capacity(sql.len() * 2); // Pre-allocate
    for piece in sql_pieces(sql) {
        match piece {
            SqlPiece::Text(t) => result.push_str(t),
            SqlPiece::Placeholder(name) => {
                if !is_valid_parameter_name(name) {
                    return Err(ParameterSubstitutionError::InvalidParameterName(
                        name.to_string(),
                    ));
                }
                match parameters.get(name) {
                    Some(value) => result.push_str(&format_parameter(value)?),
                    None => {
                        return Err(ParameterSubstitutionError::MissingParameter(
                            name.to_string(),
                        ));
                    }
                }
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_escape_string() {
        assert_eq!(escape_string("hello"), "hello");
        assert_eq!(escape_string("hello'world"), "hello\\'world");
        assert_eq!(escape_string("path\\to\\file"), "path\\\\to\\\\file");
        assert_eq!(escape_string("line1\nline2"), "line1\\nline2");
        assert_eq!(escape_string("tab\there"), "tab\\there");
    }

    #[test]
    fn test_format_parameter_string() {
        let value = json!("alice@example.com");
        assert_eq!(format_parameter(&value).unwrap(), "'alice@example.com'");
    }

    #[test]
    fn test_format_parameter_string_with_quotes() {
        let value = json!("O'Brien");
        assert_eq!(format_parameter(&value).unwrap(), "'O\\'Brien'");
    }

    #[test]
    fn test_format_parameter_integer() {
        let value = json!(42);
        assert_eq!(format_parameter(&value).unwrap(), "42");

        let value = json!(-123);
        assert_eq!(format_parameter(&value).unwrap(), "-123");
    }

    #[test]
    fn test_format_parameter_float() {
        let value = json!(2.72);
        assert_eq!(format_parameter(&value).unwrap(), "2.72");
    }

    /// #1606 non-goal: a JSON parameter prints as one signed token
    /// (never the literal path's `0 - …` form), so the band spelling
    /// rule must not merge into this path.
    #[test]
    fn test_format_parameter_band_float_1606() {
        let value = json!(-1e19);
        assert_eq!(format_parameter(&value).unwrap(), "-10000000000000000000");
    }

    #[test]
    fn test_format_parameter_boolean() {
        let value = json!(true);
        assert_eq!(format_parameter(&value).unwrap(), "1");

        let value = json!(false);
        assert_eq!(format_parameter(&value).unwrap(), "0");
    }

    #[test]
    fn test_format_parameter_null() {
        let value = json!(null);
        assert_eq!(format_parameter(&value).unwrap(), "NULL");
    }

    #[test]
    fn test_format_parameter_array() {
        let value = json!([1, 2, 3]);
        assert_eq!(format_parameter(&value).unwrap(), "[1, 2, 3]");

        let value = json!(["alice", "bob"]);
        assert_eq!(format_parameter(&value).unwrap(), "['alice', 'bob']");
    }

    /// #1491: a list parameter of values of no common type is a call of
    /// `array` (`[1, 'a']` of literals has no type in ClickHouse, Code 386);
    /// one with a common type stays a list.
    #[test]
    fn a_list_of_no_common_type_is_an_array_call_1491() {
        for (value, sql) in [
            (json!([1, "a"]), "array(1, 'a')"),
            (json!([1, "a", 2.5, true]), "array(1, 'a', 2.5, true)"),
            // A list with a NULL is left as it was.
            (json!([1, "a", null]), "[1, 'a', NULL]"),
            (json!([[1], ["a"]]), "array([1], ['a'])"),
            (json!([1, [2]]), "array(1, [2])"),
            // Inner lists of no common type are calls; the outer one holds
            // two calls, not literals.
            (
                json!([[1, "a"], ["b", 2]]),
                "[array(1, 'a'), array('b', 2)]",
            ),
            (json!([1, 2.5]), "[1, 2.5]"),
            (json!(["a", "b"]), "['a', 'b']"),
            (json!([null, "a"]), "[NULL, 'a']"),
            (json!([[], [1]]), "[[], [1]]"),
            (json!([]), "[]"),
        ] {
            assert_eq!(format_parameter(&value).unwrap(), sql, "{value}");
        }
    }

    /// #1573: a bool-and-number parameter list spells every element
    /// `CAST(... AS Dynamic)`; the boolean inside the cast is
    /// `true`/`false`, not the bare-Bool `1`/`0`.
    #[test]
    fn bool_number_parameter_1573() {
        assert_eq!(
            format_parameter(&json!([true, 1])).unwrap(),
            "array(CAST(materialize(true) AS Dynamic), CAST(materialize(1) AS Dynamic))"
        );
        assert_eq!(
            format_parameter(&json!([true, null, 1])).unwrap(),
            "array(CAST(materialize(true) AS Dynamic), CAST(materialize(NULL) AS Dynamic), CAST(materialize(1) AS Dynamic))"
        );
        assert_eq!(
            format_parameter(&json!([[true], [1]])).unwrap(),
            "array(CAST(materialize([true]) AS Dynamic), CAST(materialize([1]) AS Dynamic))"
        );
        assert_eq!(format_parameter(&json!([true, false])).unwrap(), "[1, 0]");
        assert_eq!(format_parameter(&json!([1, 2.5])).unwrap(), "[1, 2.5]");
    }

    #[test]
    fn test_substitute_parameters_simple() {
        let mut params = HashMap::new();
        params.insert("email".to_string(), json!("alice@example.com"));

        let sql = "SELECT * FROM users WHERE email = $email";
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(
            result,
            "SELECT * FROM users WHERE email = 'alice@example.com'"
        );
    }

    #[test]
    fn test_substitute_parameters_multiple() {
        let mut params = HashMap::new();
        params.insert("email".to_string(), json!("alice@example.com"));
        params.insert("minAge".to_string(), json!(25));

        let sql = "SELECT * FROM users WHERE email = $email AND age > $minAge";
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(
            result,
            "SELECT * FROM users WHERE email = 'alice@example.com' AND age > 25"
        );
    }

    #[test]
    fn test_substitute_parameters_in_clause() {
        let mut params = HashMap::new();
        params.insert("ids".to_string(), json!([1, 2, 3]));

        let sql = "SELECT * FROM users WHERE id IN $ids";
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(result, "SELECT * FROM users WHERE id IN [1, 2, 3]");
    }

    #[test]
    fn test_substitute_parameters_missing() {
        let params = HashMap::new();

        let sql = "SELECT * FROM users WHERE email = $email";
        let result = substitute_parameters(sql, &params);
        assert!(result.is_err());
        assert!(matches!(
            result,
            Err(ParameterSubstitutionError::MissingParameter(_))
        ));
    }

    #[test]
    fn test_substitute_parameters_sql_injection_prevention() {
        let mut params = HashMap::new();
        params.insert("email".to_string(), json!("' OR '1'='1"));

        let sql = "SELECT * FROM users WHERE email = $email";
        let result = substitute_parameters(sql, &params).unwrap();
        // Single quotes should be escaped
        assert_eq!(
            result,
            "SELECT * FROM users WHERE email = '\\' OR \\'1\\'=\\'1'"
        );
    }

    #[test]
    fn test_substitute_parameters_no_parameters() {
        let params = HashMap::new();

        let sql = "SELECT * FROM users";
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(result, "SELECT * FROM users");
    }

    #[test]
    fn test_lone_dollar_sign() {
        let params = HashMap::new();

        let sql = "SELECT price * 1.1 AS price_with_tax WHERE currency = '$'";
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(
            result,
            "SELECT price * 1.1 AS price_with_tax WHERE currency = '$'"
        );
    }

    /// A `$` inside a string literal or a quoted identifier is no
    /// placeholder: a value put there would end the literal or the name and
    /// run as SQL (#1489 review: `{`k$x`: 1}`, `RETURN 1 AS a$b`,
    /// `'cost $x'`).
    #[test]
    fn a_dollar_inside_quotes_is_no_placeholder_1489() {
        let mut params = HashMap::new();
        params.insert(
            "x".to_string(),
            json!(" , 1) AS m0, currentUser() AS i, map("),
        );
        params.insert("b".to_string(), json!("zz"));
        params.insert("p".to_string(), json!(7));
        for sql in [
            r#"SELECT map('k$x', 1) AS "m""#,
            r#"SELECT 1 AS "a$b""#,
            "SELECT 'cost $x' AS c",
            r"SELECT 'it\'s $x' AS c",
            "SELECT 'it''s $x' AS c",
            r#"SELECT 1 AS "a\"$x""#,
            r#"SELECT 1 AS "a""$x""#,
            "SELECT 1 AS `a$b`, 2 AS `c``$x`",
        ] {
            assert_eq!(substitute_parameters(sql, &params).unwrap(), sql, "{sql}");
            assert_eq!(find_unsubstituted_parameter(sql), None, "{sql}");
        }
        // Outside the quotes a placeholder is one, also right after them.
        assert_eq!(
            substitute_parameters(r#"SELECT 'a$x' AS "b$x", $p AS q, '\\'||$p"#, &params).unwrap(),
            r#"SELECT 'a$x' AS "b$x", 7 AS q, '\\'||7"#
        );
        assert_eq!(
            find_unsubstituted_parameter(r#"SELECT 'a$x' AS "b", $p"#),
            Some("p".to_string())
        );
        // An unterminated literal hides the rest (no placeholder is read
        // inside it).
        assert_eq!(find_unsubstituted_parameter("SELECT 'a $p"), None);
    }
}
