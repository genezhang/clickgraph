//! #1474: whole-number `Float` properties inside graph values.
//!
//! A graph value is built as `Map(String, Dynamic)`; ClickHouse prints a
//! whole `Float64` held in a `Dynamic` as `2`, not `2.0`, so JSON readers
//! type the property as an integer. The declared `property_types` are the
//! only place the intended type survives, so the decode seams (Bolt
//! packstream, embedded row conversion) rewrite an integer-form JSON
//! number back to the `f64` of the same value when the schema declares
//! the property `Float`. Undeclared properties, unknown labels/types and
//! non-integer numbers are unchanged; HTTP JSON is untouched.

use std::collections::HashMap;

use serde_json::{Map, Value};

use super::graph_schema::GraphSchema;
use super::schema_types::SchemaType;

/// Rewrite declared-`Float` whole-number properties in a graph-value JSON
/// tree (`docs/design/VALUE_TYPING_SPELLING.md` §1474): a node object
/// (`labels` + `properties`), a relationship object (`type` +
/// `properties`), a path or list thereof, nested arbitrarily.
pub fn coerce_graph_value_floats(value: &mut Value, schema: &GraphSchema) {
    match value {
        Value::Object(map) => {
            let labels: Option<Vec<String>> =
                map.get("labels").and_then(Value::as_array).map(|ls| {
                    ls.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                });
            let rel_type: Option<String> =
                map.get("type").and_then(Value::as_str).map(str::to_string);
            if labels.is_some() || rel_type.is_some() {
                let props = map.get_mut("properties").and_then(Value::as_object_mut);
                if let Some(props) = props {
                    for (prop, val) in props.iter_mut() {
                        if is_declared_float(schema, labels.as_deref(), rel_type.as_deref(), prop) {
                            if let Value::Number(n) = val {
                                if let Some(i) = n.as_i64() {
                                    *n = serde_json::Number::from_f64(i as f64)
                                        .expect("an i64 as f64 is finite");
                                } else if let Some(u) = n.as_u64() {
                                    *n = serde_json::Number::from_f64(u as f64)
                                        .expect("a u64 as f64 is finite");
                                }
                            }
                        }
                    }
                }
            }
            for child in map.values_mut() {
                coerce_graph_value_floats(child, schema);
            }
        }
        Value::Array(items) => {
            for item in items {
                coerce_graph_value_floats(item, schema);
            }
        }
        _ => {}
    }
}

/// #1474 (fix round 1) for a flat element's property map (Bolt
/// `RETURN n`/`RETURN r`, whose properties never form a graph-value JSON
/// object): the same declaration lookup as
/// [`coerce_graph_value_floats`], applied to the map itself by way of a
/// synthetic element object.
pub fn coerce_element_properties_floats(
    properties: &mut HashMap<String, Value>,
    labels: Option<&[String]>,
    rel_type: Option<&str>,
    schema: &GraphSchema,
) {
    let mut probe = Map::new();
    if let Some(labels) = labels {
        probe.insert(
            "labels".to_string(),
            Value::Array(labels.iter().map(|l| Value::String(l.clone())).collect()),
        );
    }
    if let Some(rel_type) = rel_type {
        probe.insert("type".to_string(), Value::String(rel_type.to_string()));
    }
    probe.insert(
        "properties".to_string(),
        Value::Object(
            properties
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    );
    let mut probe = Value::Object(probe);
    coerce_graph_value_floats(&mut probe, schema);
    if let Some(obj) = probe.get("properties").and_then(Value::as_object) {
        *properties = obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    }
}

fn is_declared_float(
    schema: &GraphSchema,
    labels: Option<&[String]>,
    rel_type: Option<&str>,
    prop: &str,
) -> bool {
    if let Some(labels) = labels {
        return labels.iter().any(|label| {
            schema
                .node_schema_opt(label)
                .and_then(|n| n.property_types.get(prop))
                == Some(&SchemaType::Float)
        });
    }
    if let Some(rel_type) = rel_type {
        return schema
            .get_relationships_schemas()
            .iter()
            .filter(|(key, _)| {
                key.as_str() == rel_type
                    || key
                        .strip_prefix(rel_type)
                        .is_some_and(|rest| rest.starts_with("::"))
            })
            .any(|(_, r)| r.property_types.get(prop) == Some(&SchemaType::Float));
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> GraphSchema {
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
            r#"
name: t
graph_schema:
  nodes:
    - label: Widget
      database: test
      table: widgets
      node_id: id
      property_mappings: {id: id, f: f, g: g, n: n}
      property_types: {f: float, g: float, n: integer}
  edges:
    - type: LINK
      database: test
      table: links
      from_id: from_id
      to_id: to_id
      from_node: Widget
      to_node: Widget
      property_mappings: {w: w}
      property_types: {w: float}
"#,
        )
        .expect("parse schema")
        .to_graph_schema()
        .expect("to graph schema")
    }

    fn node(props: serde_json::Value) -> Value {
        json!({"elementId": "Widget:1-", "labels": ["Widget"], "properties": props})
    }

    #[test]
    fn declared_float_whole_number_becomes_f64_in_a_node() {
        let schema = schema();
        let mut v = node(json!({"f": 2, "g": 2.5, "n": 7, "u": 9}));
        coerce_graph_value_floats(&mut v, &schema);
        let props = &v["properties"];
        assert!(
            props["f"].is_f64() && props["f"].as_f64() == Some(2.0),
            "{props}"
        );
        assert_eq!(props["g"], json!(2.5), "non-integer unchanged");
        assert!(
            props["n"].is_i64() && props["n"].as_i64() == Some(7),
            "declared Integer unchanged: {props}"
        );
        assert!(props["u"].is_i64(), "undeclared unchanged: {props}");
    }

    #[test]
    fn declared_float_becomes_f64_in_a_relationship_and_a_path() {
        let schema = schema();
        let rel = json!({
            "elementId": "LINK:1->2-", "startNodeElementId": "Widget:1-",
            "endNodeElementId": "Widget:2-", "type": "LINK", "properties": {"w": 5}
        });
        let mut path = json!([node(json!({"f": -3})), rel, node(json!({"f": 3}))]);
        coerce_graph_value_floats(&mut path, &schema);
        assert_eq!(path[0]["properties"]["f"], json!(-3.0));
        assert!(path[0]["properties"]["f"].is_f64());
        assert_eq!(path[1]["properties"]["w"], json!(5.0));
        assert!(path[2]["properties"]["f"].is_f64());
    }

    #[test]
    fn list_nesting_and_unknown_shapes_are_safe() {
        let schema = schema();
        let mut v = json!([
            node(json!({"f": 2})),
            {"labels": ["Nope"], "properties": {"f": 2}},
            {"type": "NOPE", "properties": {"w": 5}},
            {"properties": {"f": 2}},
            {"plain": 2},
            2
        ]);
        coerce_graph_value_floats(&mut v, &schema);
        assert!(
            v[0]["properties"]["f"].is_f64(),
            "collect(node) coerced: {v}"
        );
        assert!(
            v[1]["properties"]["f"].is_i64(),
            "unknown label unchanged: {v}"
        );
        assert!(
            v[2]["properties"]["w"].is_i64(),
            "unknown type unchanged: {v}"
        );
        assert!(
            v[3]["properties"]["f"].is_i64(),
            "no labels/type unchanged: {v}"
        );
        assert_eq!(v[4], json!({"plain": 2}));
        assert_eq!(v[5], json!(2));
    }
}
