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
/// it (`literal_list`): a boolean is a number there; a `NULL` or an object is
/// no literal that makes a list a call (a list with a `NULL` is left as it
/// was: a `Variant`'s NULL is counted, see `literal_list`).
fn json_literal_type(value: &Value) -> Option<Option<literal_list::LiteralType>> {
    use literal_list::LiteralType;
    Some(Some(match value {
        Value::Null => return None,
        Value::Bool(_) | Value::Number(_) => LiteralType::Number,
        Value::String(_) => LiteralType::String,
        Value::Array(items) => match literal_list::meeting_type(items, &json_literal_type)? {
            Some(t) => LiteralType::List(Box::new(t)),
            None => return None,
        },
        Value::Object(_) => return None,
    }))
}

/// How a substituted whole-number float spells (#1625, #1660 review):
/// float form where arithmetic needs it (a scalar operand, an unwound
/// list's elements), integer form where an integer is required or the
/// list is only returned, compared or concatenated.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FloatSpelling {
    /// Scalar arithmetic: `1e18 * 100` must stay float arithmetic.
    Operand,
    /// Integer-required or ordinary list elements: `range(1, $n)`,
    /// `t.nums = $l`, `t.nums + $l`.
    Integer,
    /// A parameter list an UNWIND spreads (`ARRAY JOIN $l`): float
    /// elements, so `x * 100` over the unwound values cannot wrap.
    UnwindList,
}

/// Format a parameter value as SQL literal
///
/// # Arguments
/// * `value` - The JSON value to format
///
/// # Returns
/// String representation suitable for direct SQL insertion
#[cfg(test)]
fn format_parameter(value: &Value) -> Result<String, ParameterSubstitutionError> {
    format_parameter_mode(value, FloatSpelling::Operand)
}

fn format_parameter_mode(
    value: &Value,
    mode: FloatSpelling,
) -> Result<String, ParameterSubstitutionError> {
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
                // #1625: a whole-number f64 spells in float form, so the
                // substituted token reads as a Float (not a wrapping
                // 64-bit integer) in arithmetic; non-whole values are
                // byte-identical to `Display`. #1660 review: where an
                // integer is required (`range()`/slice bounds, ordinary
                // list elements) it spells as an integer instead.
                Ok(match mode {
                    FloatSpelling::Integer if f.fract() == 0.0 => {
                        crate::render_plan::render_expr::whole_float_int_sql(f)
                    }
                    FloatSpelling::Operand
                        if f.fract() == 0.0
                            && !crate::render_plan::render_expr::whole_float_may_wrap(f) =>
                    {
                        crate::render_plan::render_expr::whole_float_int_sql(f)
                    }
                    _ => crate::render_plan::render_expr::float_literal_sql_operand(f),
                })
            } else {
                Err(ParameterSubstitutionError::UnsupportedType(format!(
                    "Non-finite float: {}",
                    f
                )))
            }
        }

        Value::Bool(b) => Ok(if *b { "1".to_string() } else { "0".to_string() }),

        Value::Array(arr) => {
            // `[1, 'a']` of literals has no type in ClickHouse (Code 386);
            // `array(1, 'a')` makes a `Variant` (#1491), in which a boolean
            // is a `Bool`: `true`, where among numbers (`1`, as ever) it
            // would read as one.
            let mixed = literal_list::of_no_common_type(arr, &json_literal_type);
            // Array elements spell integer-form (#1660 review: compared
            // or concatenated lists must keep the element type the
            // column holds), except in a list an UNWIND spreads.
            let elem_mode = match mode {
                // Beside an integer a float keeps the integer form: `[1, 1.0]`
                // is one value twice to `DISTINCT` and `IN`, and an integer
                // above 2^53 has no common type with a float (Code 386).
                FloatSpelling::UnwindList
                    if holds_only_floats(arr) && holds_float_that_may_wrap(arr) =>
                {
                    FloatSpelling::UnwindList
                }
                _ => FloatSpelling::Integer,
            };
            let items: Result<Vec<String>, _> = arr
                .iter()
                .map(|item| match item {
                    Value::Bool(b) if mixed => Ok(b.to_string()),
                    _ => format_parameter_mode(item, elem_mode),
                })
                .collect();
            let items = items?.join(", ");
            Ok(match mixed {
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
/// Whether every value of the list, at any depth, is a float or NULL.
fn holds_only_floats(items: &[Value]) -> bool {
    items.iter().all(|item| match item {
        Value::Null => true,
        Value::Number(n) => n.is_f64(),
        Value::Array(inner) => holds_only_floats(inner),
        _ => false,
    })
}

/// Whether the list holds, at any depth, a number arithmetic on which may wrap
/// ([`whole_float_may_wrap`](crate::render_plan::render_expr::whole_float_may_wrap)).
fn holds_float_that_may_wrap(items: &[Value]) -> bool {
    items.iter().any(|item| match item {
        Value::Number(n) => n
            .as_f64()
            .is_some_and(crate::render_plan::render_expr::whole_float_may_wrap),
        Value::Array(inner) => holds_float_that_may_wrap(inner),
        _ => false,
    })
}

/// Where in the generated SQL a placeholder stands, for the spelling
/// of a whole-number float value (#1660 review): inside a `range(…)`
/// or `arraySlice(…)` call an integer is required (Code 43 for a
/// float token); in the expression an `ARRAY JOIN` spreads, a list
/// parameter's elements stay float so arithmetic over the unwound
/// values does not wrap. Scanned quote-aware over the text pieces
/// (a `range(` inside a string literal opens no frame).
#[derive(Default)]
struct PlaceholderContext {
    /// Function name of each open paren (`None` for a plain paren).
    parens: Vec<Option<String>>,
    /// The identifier being read (letters, digits, `_`).
    ident: String,
    /// The previous completed word (for the two-word `ARRAY JOIN`).
    prev_word: String,
    /// Inside a quoted literal/identifier (`'`, `"` or `` ` ``).
    quote: Option<char>,
    escaped: bool,
    /// Between `ARRAY JOIN` and the `AS` that ends its expression.
    in_array_join: bool,
    /// Paren depth at that `ARRAY JOIN` (an `AS` deeper in, e.g. a
    /// `CAST(… AS …)` of the joined expression, does not end it).
    join_depth: usize,
}

impl PlaceholderContext {
    fn complete_word(&mut self) {
        if self.ident.is_empty() {
            return;
        }
        let word = std::mem::take(&mut self.ident);
        if word == "JOIN" && self.prev_word == "ARRAY" {
            self.in_array_join = true;
            self.join_depth = self.parens.len();
        } else if word == "AS" && self.parens.len() == self.join_depth {
            self.in_array_join = false;
        }
        self.prev_word = word;
    }

    fn feed(&mut self, text: &str) {
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            if let Some(q) = self.quote {
                if self.escaped {
                    self.escaped = false;
                } else if c == '\\' && q != '`' {
                    self.escaped = true;
                } else if c == q {
                    self.quote = None;
                    if chars.peek() == Some(&q) {
                        chars.next(); // a doubled quote stays quoted
                        self.quote = Some(q);
                    }
                }
                continue;
            }
            match c {
                '\'' | '"' | '`' => {
                    self.complete_word();
                    self.quote = Some(c);
                }
                '(' => {
                    self.complete_word();
                    let name = if self.prev_word.is_empty() {
                        None
                    } else {
                        Some(std::mem::take(&mut self.prev_word))
                    };
                    self.parens.push(name);
                }
                ')' => {
                    self.complete_word();
                    self.parens.pop();
                }
                c if c.is_alphanumeric() || c == '_' => self.ident.push(c),
                _ => self.complete_word(),
            }
        }
    }

    /// The spelling for a placeholder at the current position.
    fn spelling(&self) -> FloatSpelling {
        if self.parens.iter().any(|f| {
            f.as_deref().is_some_and(|n| {
                // `arrayFold` (`reduce()`): its body must be of the
                // accumulator's type, which an integer start makes Int64.
                n.eq_ignore_ascii_case("range") || n == "arraySlice" || n == "arrayFold"
            })
        }) {
            FloatSpelling::Integer
        } else if self.in_array_join {
            FloatSpelling::UnwindList
        } else {
            FloatSpelling::Operand
        }
    }
}

pub fn substitute_parameters(
    sql: &str,
    parameters: &HashMap<String, Value>,
) -> Result<String, ParameterSubstitutionError> {
    let mut result = String::with_capacity(sql.len() * 2); // Pre-allocate
    let mut context = PlaceholderContext::default();
    for piece in sql_pieces(sql) {
        match piece {
            SqlPiece::Text(t) => {
                context.feed(t);
                result.push_str(t);
            }
            SqlPiece::Placeholder(name) => {
                context.complete_word();
                if !is_valid_parameter_name(name) {
                    return Err(ParameterSubstitutionError::InvalidParameterName(
                        name.to_string(),
                    ));
                }
                let mode = context.spelling();
                match parameters.get(name) {
                    Some(value) => result.push_str(&format_parameter_mode(value, mode)?),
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

    /// #1573 round 2: a list parameter keeps main's spelling (a
    /// boolean among numbers is `1`/`0`); only lists the lowering
    /// proves bool-and-number spell `Dynamic` elements, so a
    /// parameter can never meet a `dynamicType` guard (Code 43).
    #[test]
    fn bool_number_parameter_keeps_main_spelling_1573_round2() {
        assert_eq!(format_parameter(&json!([true, 1])).unwrap(), "[1, 1]");
        assert_eq!(
            format_parameter(&json!([true, null, 1])).unwrap(),
            "[1, NULL, 1]"
        );
        assert_eq!(format_parameter(&json!([true, false])).unwrap(), "[1, 0]");
        assert_eq!(format_parameter(&json!([1, 2])).unwrap(), "[1, 2]");
    }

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
    /// (never the literal path's `0 - …` form).
    /// #1625: a whole-number f64 parameter spells in float form, so the
    /// parser reads a Float token and arithmetic on it does not wrap
    /// as a 64-bit integer; a non-whole f64 and a JSON integer (which
    /// is not an f64 here) are unchanged.
    #[test]
    fn test_format_parameter_band_float_1606() {
        let value = json!(-1e19);
        assert_eq!(format_parameter(&value).unwrap(), "-1e19");
    }

    #[test]
    fn test_format_parameter_whole_float_1625() {
        assert_eq!(format_parameter(&json!(1e18)).unwrap(), "1e18");
        assert_eq!(format_parameter(&json!(3e9)).unwrap(), "3e9");
        // A small one stays an integer: a JavaScript client sends every number
        // as a float, and `range(0, n)` takes only integers.
        assert_eq!(format_parameter(&json!(2.0)).unwrap(), "2");
        assert_eq!(format_parameter(&json!(2.72)).unwrap(), "2.72");
        // A JSON integer is not an f64: unchanged integer token.
        assert_eq!(
            format_parameter(&json!(1000000000000000000i64)).unwrap(),
            "1000000000000000000"
        );
        // Array elements spell integer-form (#1660 review): a compared
        // or concatenated list keeps the column's element type.
        assert_eq!(
            format_parameter(&json!([1e18, 2.5])).unwrap(),
            "[1000000000000000000, 2.5]"
        );
        assert_eq!(format_parameter(&json!([1.0, 2.0])).unwrap(), "[1, 2]");
    }

    /// #1660 review: a placeholder inside `range(…)`/`arraySlice(…)`
    /// spells integer-form (a float token is Code 43 there); a scalar
    /// in arithmetic keeps float form; a list an UNWIND spreads keeps
    /// float elements; an ordinary list parameter is integer-form.
    #[test]
    fn bound_and_unwind_contexts_1660() {
        let mut params = HashMap::new();
        params.insert("n".to_string(), json!(2.0));
        params.insert("x".to_string(), json!(1e18));
        params.insert("l".to_string(), json!([1e18]));
        params.insert("small".to_string(), json!([1.0, 2.0]));
        params.insert("mixed".to_string(), json!([9007199254740993i64, 1.0]));
        for (sql, want) in [
            ("SELECT range(1, ($n) + 1)", "SELECT range(1, (2) + 1)"),
            (
                "SELECT range(1, ($n) + if(($n) < 0, -1, 1), $n)",
                "SELECT range(1, (2) + if((2) < 0, -1, 1), 2)",
            ),
            (
                "SELECT arraySlice(a, greatest($n - 1, 0))",
                "SELECT arraySlice(a, greatest(2 - 1, 0))",
            ),
            ("SELECT $x * 100", "SELECT 1e18 * 100"),
            ("SELECT t.nums = $small", "SELECT t.nums = [1, 2]"),
            (
                "ARRAY JOIN arrayConcat($l) AS __cg_element",
                "ARRAY JOIN arrayConcat([1e18]) AS __cg_element",
            ),
            // Beside an integer, a spread float keeps the integer form.
            (
                "ARRAY JOIN arrayConcat($mixed) AS __cg_element",
                "ARRAY JOIN arrayConcat([9007199254740993, 1]) AS __cg_element",
            ),
            // A `reduce()` body keeps the accumulator's integer type.
            (
                "SELECT arrayFold((s, x) -> s + x * $n, [1, 2], toInt64(0))",
                "SELECT arrayFold((s, x) -> s + x * 2, [1, 2], toInt64(0))",
            ),
            // Small whole floats an UNWIND spreads stay integers.
            (
                "ARRAY JOIN arrayConcat($small) AS __cg_element",
                "ARRAY JOIN arrayConcat([1, 2]) AS __cg_element",
            ),
            // After the join's `AS`, an ordinary list parameter again.
            (
                "ARRAY JOIN arr AS x WHERE y = $small",
                "ARRAY JOIN arr AS x WHERE y = [1, 2]",
            ),
            // A `range(` inside a string opens no frame.
            (
                "SELECT 'range(' AS s, $x * 100",
                "SELECT 'range(' AS s, 1e18 * 100",
            ),
        ] {
            assert_eq!(substitute_parameters(sql, &params).unwrap(), want, "{sql}");
        }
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
