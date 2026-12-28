WITH __cg_nodes_Airport__cg_rows AS (
SELECT 
      e.Origin AS "code", 
      e.OriginCityName AS "city__cg0", 
      NULL AS "city__cg1", 
      e.OriginState AS "state__cg0", 
      NULL AS "state__cg1"
FROM default.flights AS e

UNION ALL
SELECT 
      e.Dest AS "code", 
      NULL AS "city__cg0", 
      e.DestCityName AS "city__cg1", 
      NULL AS "state__cg0", 
      e.DestState AS "state__cg1"
FROM default.flights AS e
), 
__cg_nodes_Airport AS (
SELECT 
      e.code AS "code", 
      anyIfOrNull(CAST(coalesce(e.city__cg0, e.city__cg1), if(replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.city__cg0), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') = replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.city__cg1), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') AND (toTypeName(coalesce(e.city__cg0, e.city__cg1)) NOT LIKE 'Variant(%' OR ((toTypeName(e.city__cg0) LIKE 'Array(%' OR toTypeName(e.city__cg0) LIKE 'Map(%' OR toTypeName(e.city__cg0) LIKE 'Tuple(%' OR toTypeName(e.city__cg0) LIKE 'Dynamic(%' OR toTypeName(e.city__cg0) LIKE 'Variant(%') AND (toTypeName(e.city__cg1) LIKE 'Array(%' OR toTypeName(e.city__cg1) LIKE 'Map(%' OR toTypeName(e.city__cg1) LIKE 'Tuple(%' OR toTypeName(e.city__cg1) LIKE 'Dynamic(%' OR toTypeName(e.city__cg1) LIKE 'Variant(%'))), toTypeName(coalesce(e.city__cg0, e.city__cg1)), 'ClickGraph_property_has_different_types_on_different_labels_or_types')), NOT isNull(CAST(coalesce(e.city__cg0, e.city__cg1), if(replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.city__cg0), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') = replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.city__cg1), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') AND (toTypeName(coalesce(e.city__cg0, e.city__cg1)) NOT LIKE 'Variant(%' OR ((toTypeName(e.city__cg0) LIKE 'Array(%' OR toTypeName(e.city__cg0) LIKE 'Map(%' OR toTypeName(e.city__cg0) LIKE 'Tuple(%' OR toTypeName(e.city__cg0) LIKE 'Dynamic(%' OR toTypeName(e.city__cg0) LIKE 'Variant(%') AND (toTypeName(e.city__cg1) LIKE 'Array(%' OR toTypeName(e.city__cg1) LIKE 'Map(%' OR toTypeName(e.city__cg1) LIKE 'Tuple(%' OR toTypeName(e.city__cg1) LIKE 'Dynamic(%' OR toTypeName(e.city__cg1) LIKE 'Variant(%'))), toTypeName(coalesce(e.city__cg0, e.city__cg1)), 'ClickGraph_property_has_different_types_on_different_labels_or_types')))) AS "city", 
      anyIfOrNull(CAST(coalesce(e.state__cg0, e.state__cg1), if(replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.state__cg0), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') = replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.state__cg1), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') AND (toTypeName(coalesce(e.state__cg0, e.state__cg1)) NOT LIKE 'Variant(%' OR ((toTypeName(e.state__cg0) LIKE 'Array(%' OR toTypeName(e.state__cg0) LIKE 'Map(%' OR toTypeName(e.state__cg0) LIKE 'Tuple(%' OR toTypeName(e.state__cg0) LIKE 'Dynamic(%' OR toTypeName(e.state__cg0) LIKE 'Variant(%') AND (toTypeName(e.state__cg1) LIKE 'Array(%' OR toTypeName(e.state__cg1) LIKE 'Map(%' OR toTypeName(e.state__cg1) LIKE 'Tuple(%' OR toTypeName(e.state__cg1) LIKE 'Dynamic(%' OR toTypeName(e.state__cg1) LIKE 'Variant(%'))), toTypeName(coalesce(e.state__cg0, e.state__cg1)), 'ClickGraph_property_has_different_types_on_different_labels_or_types')), NOT isNull(CAST(coalesce(e.state__cg0, e.state__cg1), if(replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.state__cg0), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') = replaceRegexpOne(replaceRegexpOne(replaceRegexpAll(toTypeName(e.state__cg1), 'Nullable\\(|LowCardinality\\(|\\)', ''), '^U?Int\\d+$', 'Int'), '^(String|FixedString\\(\\d+)$', 'String') AND (toTypeName(coalesce(e.state__cg0, e.state__cg1)) NOT LIKE 'Variant(%' OR ((toTypeName(e.state__cg0) LIKE 'Array(%' OR toTypeName(e.state__cg0) LIKE 'Map(%' OR toTypeName(e.state__cg0) LIKE 'Tuple(%' OR toTypeName(e.state__cg0) LIKE 'Dynamic(%' OR toTypeName(e.state__cg0) LIKE 'Variant(%') AND (toTypeName(e.state__cg1) LIKE 'Array(%' OR toTypeName(e.state__cg1) LIKE 'Map(%' OR toTypeName(e.state__cg1) LIKE 'Tuple(%' OR toTypeName(e.state__cg1) LIKE 'Dynamic(%' OR toTypeName(e.state__cg1) LIKE 'Variant(%'))), toTypeName(coalesce(e.state__cg0, e.state__cg1)), 'ClickGraph_property_has_different_types_on_different_labels_or_types')))) AS "state"
FROM __cg_nodes_Airport__cg_rows AS e
WHERE NOT isNull(e.code)
GROUP BY e.code
), 
vlp_v1_path AS (
    SELECT 
        start_node.code as start_id,
        node_1.code as end_id,
        1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.code, node_1.code] as path_nodes,
        [map('elementId', CAST(concat('Airport:', toString(start_node.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(start_node.city, 'Dynamic'), 'code', CAST(start_node.code, 'Dynamic'), 'state', CAST(start_node.state, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Airport:', toString(node_1.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(node_1.city, 'Dynamic'), 'code', CAST(node_1.code, 'Dynamic'), 'state', CAST(node_1.state, 'Dynamic'))), 'Dynamic'))] as path_node_values,
        [tuple(rel.flight_id, rel.flight_number)] as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN default.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_2.code as end_id,
        2 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.code, node_1.code, node_2.code] as path_nodes,
        [map('elementId', CAST(concat('Airport:', toString(start_node.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(start_node.city, 'Dynamic'), 'code', CAST(start_node.code, 'Dynamic'), 'state', CAST(start_node.state, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Airport:', toString(node_1.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(node_1.city, 'Dynamic'), 'code', CAST(node_1.code, 'Dynamic'), 'state', CAST(node_1.state, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Airport:', toString(node_2.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(node_2.city, 'Dynamic'), 'code', CAST(node_2.code, 'Dynamic'), 'state', CAST(node_2.state, 'Dynamic'))), 'Dynamic'))] as path_node_values,
        [tuple(rel.flight_id, rel.flight_number), tuple(rel_2.flight_id, rel_2.flight_number)] as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN default.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN default.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    WHERE NOT (tuple(rel.flight_id, rel.flight_number) = tuple(rel_2.flight_id, rel_2.flight_number))
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_3.code as end_id,
        3 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.code, node_1.code, node_2.code, node_3.code] as path_nodes,
        [map('elementId', CAST(concat('Airport:', toString(start_node.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(start_node.city, 'Dynamic'), 'code', CAST(start_node.code, 'Dynamic'), 'state', CAST(start_node.state, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Airport:', toString(node_1.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(node_1.city, 'Dynamic'), 'code', CAST(node_1.code, 'Dynamic'), 'state', CAST(node_1.state, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Airport:', toString(node_2.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(node_2.city, 'Dynamic'), 'code', CAST(node_2.code, 'Dynamic'), 'state', CAST(node_2.state, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Airport:', toString(node_3.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(node_3.city, 'Dynamic'), 'code', CAST(node_3.code, 'Dynamic'), 'state', CAST(node_3.state, 'Dynamic'))), 'Dynamic'))] as path_node_values,
        [tuple(rel.flight_id, rel.flight_number), tuple(rel_2.flight_id, rel_2.flight_number), tuple(rel_3.flight_id, rel_3.flight_number)] as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN default.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN default.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    JOIN default.flights AS rel_3 ON node_2.code = rel_3.Origin
    JOIN __cg_nodes_Airport AS node_3 ON rel_3.Dest = node_3.code
    WHERE NOT (tuple(rel.flight_id, rel.flight_number) = tuple(rel_2.flight_id, rel_2.flight_number)) AND NOT (tuple(rel.flight_id, rel.flight_number) = tuple(rel_3.flight_id, rel_3.flight_number)) AND NOT (tuple(rel_2.flight_id, rel_2.flight_number) = tuple(rel_3.flight_id, rel_3.flight_number))
)
SELECT 
      v1.hop_count AS "length(p)", 
      arrayConcat([map('elementId', CAST(concat('Airport:', toString(v0.code), '-'), 'Dynamic'), 'labels', CAST(['Airport'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('city', CAST(v0.city, 'Dynamic'), 'code', CAST(v0.code, 'Dynamic'), 'state', CAST(v0.state, 'Dynamic'))), 'Dynamic'))], arraySlice(v1.path_node_values, 2)) AS "nodes(p)"
FROM vlp_v1_path AS v1
JOIN __cg_nodes_Airport AS v0 ON v1.start_id = v0.code
JOIN __cg_nodes_Airport AS v2 ON v1.end_id = v2.code
LIMIT 5
-- column length(p): Value [("length(p)", "length(p)")]
-- column nodes(p): Graph(List(Node)) [("nodes(p)", "nodes(p)")]