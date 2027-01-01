//! #1474 / #1697: whole-number `Float` properties in decoded results.
//!
//! A graph value is built as `Map(String, Dynamic)`; ClickHouse prints a
//! whole `Float64` held in a `Dynamic` as `2`, not `2.0`, so JSON readers
//! type the property as an integer. The intended type survives in the
//! declared `property_types` or in the column types read at load
//! (`NodeSchema::column_types` / `RelationshipSchema::column_types`,
//! `property_column_type`), so the decode seams (Bolt packstream, HTTP
//! JSON rows, embedded row conversion) rewrite an integer-form JSON
//! number back to the `f64` of the same value when the property is
//! `Float` by either. A declared entry decides over the discovered
//! column type (#1697 precedence). Undeclared properties, unknown
//! labels/types and non-integer numbers are unchanged.

use std::collections::HashMap;

use serde_json::{Map, Value};

use super::graph_schema::GraphSchema;
use super::schema_types::{KeyPartType, SchemaType};

/// The element property a flat scalar result item directly reads
/// (`RETURN n.f`, through a WITH): which labels / relationship types
/// the variable can have, and the property name. Recorded on the
/// result shape (`bound_plan::lower::ResultColumn`) so the decode
/// seams need not guess the variable's element from its alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FloatPropertySource {
    Node {
        labels: Vec<String>,
        property: String,
    },
    Relationship {
        rel_types: Vec<String>,
        property: String,
    },
}

impl FloatPropertySource {
    pub fn property(&self) -> &str {
        match self {
            FloatPropertySource::Node { property, .. }
            | FloatPropertySource::Relationship { property, .. } => property,
        }
    }
}

/// Whether `source`'s property is `Float` in `schema`: its declared
/// `property_types` entry when it has one (which wins over the
/// discovered column type, #1697), else its discovered column type.
/// With several possible labels / types, any one Float reading makes
/// the property Float, as the whole-element decode always read it.
pub fn is_float_property(schema: &GraphSchema, source: &FloatPropertySource) -> bool {
    match source {
        FloatPropertySource::Node { labels, property } => labels.iter().any(|label| {
            schema.node_schema_opt(label).is_some_and(|n| {
                element_property_is_float(
                    n.property_types.get(property),
                    n.property_column_type(property),
                )
            })
        }),
        FloatPropertySource::Relationship {
            rel_types,
            property,
        } => schema
            .get_relationships_schemas()
            .iter()
            .filter(|(key, _)| {
                rel_types.iter().any(|rel_type| {
                    key.as_str() == rel_type
                        || key
                            .strip_prefix(rel_type.as_str())
                            .is_some_and(|rest| rest.starts_with("::"))
                })
            })
            .any(|(_, r)| {
                element_property_is_float(
                    r.property_types.get(property),
                    r.property_column_type(property),
                )
            }),
    }
}

/// One element's Float reading of a property: the declared entry
/// decides when present, else the discovered column type.
fn element_property_is_float(
    declared: Option<&SchemaType>,
    discovered: Option<&KeyPartType>,
) -> bool {
    match declared {
        Some(t) => *t == SchemaType::Float,
        None => discovered.is_some_and(|ct| ct.schema == SchemaType::Float),
    }
}

/// Rewrite a flat scalar value that reads a Float property (#1697):
/// an integer-form JSON number becomes the `f64` of the same value.
/// Anything else, and every non-Float property, is unchanged.
pub fn coerce_float_value(value: &mut Value, schema: &GraphSchema, source: &FloatPropertySource) {
    if !is_float_property(schema, source) {
        return;
    }
    if let Value::Number(n) = value {
        if let Some(i) = n.as_i64() {
            *n = serde_json::Number::from_f64(i as f64).expect("an i64 as f64 is finite");
        } else if let Some(u) = n.as_u64() {
            *n = serde_json::Number::from_f64(u as f64).expect("a u64 as f64 is finite");
        }
    }
}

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
                        let source = match (&labels, &rel_type) {
                            (Some(labels), _) => FloatPropertySource::Node {
                                labels: labels.clone(),
                                property: prop.clone(),
                            },
                            (None, Some(rel_type)) => FloatPropertySource::Relationship {
                                rel_types: vec![rel_type.clone()],
                                property: prop.clone(),
                            },
                            (None, None) => unreachable!("guarded above"),
                        };
                        coerce_float_value(val, schema, &source);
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

    /// #1697: a schema declaring no `property_types` reads its column
    /// types at load (`to_graph_schema_with_columns`, as the server's
    /// `system.columns` discovery fills them): a discovered `Float64`
    /// column decodes whole-number values as Float, Int/String/Bool
    /// discovered columns are unchanged.
    fn discovered_schema() -> GraphSchema {
        use crate::graph_catalog::column_info::{ColumnInfo, DiscoveredColumns};
        let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
            r#"
name: t
graph_schema:
  nodes:
    - label: Widget
      database: test
      table: widgets
      node_id: id
      property_mappings: {id: id, f: f, n: n, s: s, b: b}
  edges:
    - type: LINK
      database: test
      table: links
      from_id: from_id
      to_id: to_id
      from_node: Widget
      to_node: Widget
      property_mappings: {w: w}
"#,
        )
        .expect("parse schema");
        let mut discovered = DiscoveredColumns::default();
        discovered.insert(
            "test",
            "widgets",
            vec![
                ColumnInfo::new("id".into(), "Int64".into()),
                ColumnInfo::new("f".into(), "Float64".into()),
                ColumnInfo::new("n".into(), "Int64".into()),
                ColumnInfo::new("s".into(), "String".into()),
                ColumnInfo::new("b".into(), "Bool".into()),
            ],
        );
        discovered.insert(
            "test",
            "links",
            vec![ColumnInfo::new("w".into(), "Nullable(Float64)".into())],
        );
        config
            .to_graph_schema_with_columns(&discovered)
            .expect("to graph schema")
    }

    #[test]
    fn discovered_float_becomes_f64_in_a_node_and_a_relationship() {
        let schema = discovered_schema();
        let mut v = node(json!({"f": 2, "n": 7, "s": "x", "b": true}));
        coerce_graph_value_floats(&mut v, &schema);
        let props = &v["properties"];
        assert!(
            props["f"].is_f64() && props["f"].as_f64() == Some(2.0),
            "{props}"
        );
        assert!(props["n"].is_i64(), "discovered Int unchanged: {props}");
        assert_eq!(props["s"], json!("x"));
        assert_eq!(props["b"], json!(true));
        let mut rel = json!({"type": "LINK", "properties": {"w": 5}});
        coerce_graph_value_floats(&mut rel, &schema);
        assert!(rel["properties"]["w"].is_f64(), "{rel}");
    }

    #[test]
    fn discovered_float_becomes_f64_in_element_properties() {
        let schema = discovered_schema();
        let mut props: HashMap<String, Value> =
            [("f".to_string(), json!(2)), ("n".to_string(), json!(7))]
                .into_iter()
                .collect();
        coerce_element_properties_floats(&mut props, Some(&["Widget".to_string()]), None, &schema);
        assert!(props["f"].is_f64(), "{props:?}");
        assert!(props["n"].is_i64(), "{props:?}");
    }

    /// #1697 precedence: a declared `property_types` entry decides over
    /// the discovered column type, both ways.
    #[test]
    fn declared_property_types_win_over_discovered_column_types() {
        use crate::graph_catalog::column_info::{ColumnInfo, DiscoveredColumns};
        let config = crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
            r#"
name: t
graph_schema:
  nodes:
    - label: Widget
      database: test
      table: widgets
      node_id: id
      property_mappings: {id: id, f: f, g: g}
      property_types: {f: integer, g: float}
"#,
        )
        .expect("parse schema");
        let mut discovered = DiscoveredColumns::default();
        discovered.insert(
            "test",
            "widgets",
            vec![
                ColumnInfo::new("f".into(), "Float64".into()),
                ColumnInfo::new("g".into(), "Int64".into()),
            ],
        );
        let schema = config
            .to_graph_schema_with_columns(&discovered)
            .expect("to graph schema");
        let mut v = node(json!({"f": 2, "g": 3}));
        coerce_graph_value_floats(&mut v, &schema);
        assert!(
            v["properties"]["f"].is_i64(),
            "declared Integer wins over discovered Float64: {v}"
        );
        assert!(
            v["properties"]["g"].is_f64(),
            "declared Float wins over discovered Int64: {v}"
        );
    }

    /// #1697 flat scalar: the shared rewrite behind every flat seam.
    #[test]
    fn flat_scalar_rewrites_declared_and_discovered_floats_only() {
        let declared = schema();
        let node_f = FloatPropertySource::Node {
            labels: vec!["Widget".to_string()],
            property: "f".to_string(),
        };
        let mut v = json!(2);
        coerce_float_value(&mut v, &declared, &node_f);
        assert!(v.is_f64() && v.as_f64() == Some(2.0), "{v}");
        let node_n = FloatPropertySource::Node {
            labels: vec!["Widget".to_string()],
            property: "n".to_string(),
        };
        let mut v = json!(7);
        coerce_float_value(&mut v, &declared, &node_n);
        assert!(v.is_i64(), "declared Integer unchanged: {v}");

        let discovered = discovered_schema();
        let mut v = json!(2);
        coerce_float_value(&mut v, &discovered, &node_f);
        assert!(v.is_f64(), "discovered Float64: {v}");
        let mut v = json!(-3);
        coerce_float_value(&mut v, &discovered, &node_f);
        assert!(v.is_f64() && v.as_f64() == Some(-3.0), "{v}");
        let mut v = json!(2.5);
        coerce_float_value(&mut v, &discovered, &node_f);
        assert_eq!(v, json!(2.5), "non-integer unchanged");
        let mut v = json!("x");
        coerce_float_value(&mut v, &discovered, &node_f);
        assert_eq!(v, json!("x"), "non-number unchanged");
        let rel_w = FloatPropertySource::Relationship {
            rel_types: vec!["LINK".to_string()],
            property: "w".to_string(),
        };
        assert!(is_float_property(&discovered, &rel_w));
        let mut v = json!(5);
        coerce_float_value(&mut v, &discovered, &rel_w);
        assert!(v.is_f64(), "{v}");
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
