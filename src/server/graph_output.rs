//! Graph output transformation for HTTP API
//!
//! Transforms ClickHouse query result rows into structured graph objects (nodes and edges)
//! by reusing the Bolt protocol's result_transformer logic.

use serde_json::Value;
use std::collections::{HashMap, HashSet};

use crate::{
    graph_catalog::graph_schema::GraphSchema,
    server::{
        bolt_protocol::result_transformer::{
            transform_to_node, transform_to_relationship, ReturnItemMetadata, ReturnItemType,
        },
        models::{GraphEdge, GraphNode},
    },
};

/// Transform flat JSON result rows into deduplicated graph nodes and edges.
///
/// The result shape (`ReadTranslation::return_metadata`) says which return
/// items are nodes vs relationships; the Bolt transform functions build the
/// graph objects. A path or list of the bound-plan path (`Graph`) adds its
/// nodes and relationships. Scalars and legacy paths are skipped.
pub fn transform_to_graph(
    rows: &[Value],
    metadata: &[ReturnItemMetadata],
    schema: &GraphSchema,
) -> (Vec<GraphNode>, Vec<GraphEdge>) {
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    let mut seen_nodes = HashSet::new();
    let mut seen_edges = HashSet::new();

    for row_value in rows {
        let row_map: HashMap<String, Value> = match row_value {
            Value::Object(obj) => obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            _ => continue,
        };

        for meta in metadata {
            if meta.is_null(&row_map) {
                continue; // an element an OPTIONAL MATCH did not match
            }
            match &meta.item_type {
                ReturnItemType::Node { labels } => {
                    match transform_to_node(
                        &meta.entity_row(&row_map),
                        &meta.field_name,
                        labels,
                        schema,
                    ) {
                        Ok(mut node) => {
                            // #1697: a Float property (declared or
                            // discovered) is a Float in the graph output
                            // too, as on the Bolt node arm.
                            let node_labels = node.labels.clone();
                            crate::graph_catalog::graph_value_floats::coerce_element_properties_floats(
                                &mut node.properties,
                                Some(&node_labels),
                                None,
                                schema,
                            );
                            let gn = node.to_graph_node();
                            if seen_nodes.insert(gn.element_id.clone()) {
                                nodes.push(gn);
                            }
                        }
                        Err(e) => {
                            log::debug!(
                                "Skipping node '{}' in graph output: {}",
                                meta.field_name,
                                e
                            );
                        }
                    }
                }
                ReturnItemType::Graph(ty) => {
                    let mut value = meta.value(&row_map).cloned().unwrap_or(Value::Null);
                    // #1697: Float properties inside graph values, as
                    // on the Bolt packstream path.
                    crate::graph_catalog::graph_value_floats::coerce_graph_value_floats(
                        &mut value, schema,
                    );
                    let (mut ns, mut rs) = (Vec::new(), Vec::new());
                    match crate::server::bolt_protocol::graph_values::elements(
                        &value, ty, &mut ns, &mut rs,
                    ) {
                        Ok(()) => {
                            for n in ns {
                                let gn = n.to_graph_node();
                                if seen_nodes.insert(gn.element_id.clone()) {
                                    nodes.push(gn);
                                }
                            }
                            for r in rs {
                                let ge = r.to_graph_edge();
                                if seen_edges.insert(ge.element_id.clone()) {
                                    edges.push(ge);
                                }
                            }
                        }
                        Err(e) => {
                            log::debug!("Skipping '{}' in graph output: {}", meta.field_name, e)
                        }
                    }
                }
                ReturnItemType::Relationship {
                    rel_types,
                    from_label,
                    to_label,
                    ..
                } => {
                    match transform_to_relationship(
                        &meta.entity_row(&row_map),
                        &meta.field_name,
                        rel_types,
                        from_label.as_deref(),
                        to_label.as_deref(),
                        schema,
                    ) {
                        Ok(mut rel) => {
                            // #1697: a Float property (declared or
                            // discovered) is a Float, as on the Bolt arm.
                            let rel_type = rel.rel_type.clone();
                            crate::graph_catalog::graph_value_floats::coerce_element_properties_floats(
                                &mut rel.properties,
                                None,
                                Some(&rel_type),
                                schema,
                            );
                            let ge = rel.to_graph_edge();
                            if seen_edges.insert(ge.element_id.clone()) {
                                edges.push(ge);
                            }
                        }
                        Err(e) => {
                            log::debug!(
                                "Skipping relationship '{}' in graph output: {}",
                                meta.field_name,
                                e
                            );
                        }
                    }
                }
                // Scalars, paths, id functions — skip for graph output
                _ => {}
            }
        }
    }

    (nodes, edges)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_catalog::column_info::{ColumnInfo, DiscoveredColumns};
    use crate::server::bolt_protocol::result_transformer::ReturnItemType;

    fn discovered_schema() -> GraphSchema {
        let mut discovered = DiscoveredColumns::default();
        discovered.insert(
            "test",
            "widgets",
            vec![
                ColumnInfo::new("f".into(), "Float64".into()),
                ColumnInfo::new("n".into(), "Int64".into()),
            ],
        );
        crate::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
            r#"
name: t
graph_schema:
  nodes:
    - label: Widget
      database: test
      table: widgets
      node_id: id
      property_mappings: {id: id, f: f, n: n}
"#,
        )
        .expect("parse schema")
        .to_graph_schema_with_columns(&discovered)
        .expect("to graph schema")
    }

    /// #1697 (HTTP graph format): a discovered Float64 with no
    /// declared `property_types` is a Float in the graph output, in
    /// a whole node and inside a graph value alike.
    #[test]
    fn graph_output_decodes_discovered_float_properties() {
        let schema = discovered_schema();
        let node_meta = ReturnItemMetadata {
            field_name: "n".to_string(),
            item_type: ReturnItemType::Node {
                labels: vec!["Widget".to_string()],
            },
            columns: Some(vec![
                ("id".to_string(), "n.id".to_string()),
                ("f".to_string(), "n.f".to_string()),
                ("n".to_string(), "n.n".to_string()),
            ]),
            float_property: None,
        };
        let rows = vec![serde_json::json!({"n.id": 1, "n.f": 2, "n.n": 7})];
        let (nodes, _) = transform_to_graph(&rows, &[node_meta], &schema);
        assert_eq!(nodes.len(), 1);
        assert!(nodes[0].properties["f"].is_f64(), "{nodes:?}");
        assert!(nodes[0].properties["n"].is_i64(), "{nodes:?}");

        let graph_meta = ReturnItemMetadata {
            field_name: "c".to_string(),
            item_type: ReturnItemType::Graph(crate::bound_plan::lower::GraphType::List(Box::new(
                crate::bound_plan::lower::GraphType::Node,
            ))),
            columns: Some(vec![("c".to_string(), "c".to_string())]),
            float_property: None,
        };
        let rows = vec![serde_json::json!({
            "c": [{"elementId": "Widget:1-", "labels": ["Widget"], "properties": {"f": 2, "n": 7}}]
        })];
        let (nodes, _) = transform_to_graph(&rows, &[graph_meta], &schema);
        assert_eq!(nodes.len(), 1);
        assert!(nodes[0].properties["f"].is_f64(), "{nodes:?}");
        assert!(nodes[0].properties["n"].is_i64(), "{nodes:?}");
    }
}
