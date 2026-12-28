WITH __cg_nodes_Airport__cg_rows AS (
SELECT 
      e.Origin AS `code`, 
      e.OriginCityName AS `city__cg0`, 
      NULL AS `city__cg1`, 
      e.OriginState AS `state__cg0`, 
      NULL AS `state__cg1`
FROM default.flights AS e

UNION ALL
SELECT 
      e.Dest AS `code`, 
      NULL AS `city__cg0`, 
      e.DestCityName AS `city__cg1`, 
      NULL AS `state__cg0`, 
      e.DestState AS `state__cg1`
FROM default.flights AS e
), 
__cg_nodes_Airport AS (
SELECT 
      e.code AS `code`, 
      any_value(CASE WHEN regexp_replace(regexp_replace(typeof(e.city__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(e.city__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(e.city__cg0, e.city__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END, true) AS `city`, 
      any_value(CASE WHEN regexp_replace(regexp_replace(typeof(e.state__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(e.state__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(e.state__cg0, e.state__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END, true) AS `state`
FROM __cg_nodes_Airport__cg_rows AS e
WHERE NOT isnull(e.code)
GROUP BY e.code
), 
vlp_v1_path AS (
    SELECT 
        start_node.code as start_id,
        node_1.code as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('Airport:', CAST(start_node.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(start_node.city AS VARIANT), 'code', CAST(start_node.code AS VARIANT), 'state', CAST(start_node.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_1.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_1.city AS VARIANT), 'code', CAST(node_1.code AS VARIANT), 'state', CAST(node_1.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(struct(rel.flight_id, rel.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN default.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_2.code as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code, node_2.code) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('Airport:', CAST(start_node.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(start_node.city AS VARIANT), 'code', CAST(start_node.code AS VARIANT), 'state', CAST(start_node.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_1.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_1.city AS VARIANT), 'code', CAST(node_1.code AS VARIANT), 'state', CAST(node_1.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_2.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_2.city AS VARIANT), 'code', CAST(node_2.code AS VARIANT), 'state', CAST(node_2.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(struct(rel.flight_id, rel.flight_number), struct(rel_2.flight_id, rel_2.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN default.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN default.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    WHERE NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number))
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_3.code as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code, node_2.code, node_3.code) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('Airport:', CAST(start_node.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(start_node.city AS VARIANT), 'code', CAST(start_node.code AS VARIANT), 'state', CAST(start_node.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_1.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_1.city AS VARIANT), 'code', CAST(node_1.code AS VARIANT), 'state', CAST(node_1.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_2.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_2.city AS VARIANT), 'code', CAST(node_2.code AS VARIANT), 'state', CAST(node_2.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_3.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_3.city AS VARIANT), 'code', CAST(node_3.code AS VARIANT), 'state', CAST(node_3.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(struct(rel.flight_id, rel.flight_number), struct(rel_2.flight_id, rel_2.flight_number), struct(rel_3.flight_id, rel_3.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN default.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN default.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    JOIN default.flights AS rel_3 ON node_2.code = rel_3.Origin
    JOIN __cg_nodes_Airport AS node_3 ON rel_3.Dest = node_3.code
    WHERE NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number)) AND NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_3.flight_id, rel_3.flight_number)) AND NOT (struct(rel_2.flight_id, rel_2.flight_number) = struct(rel_3.flight_id, rel_3.flight_number))
)
SELECT 
      v1.hop_count AS `length(p)`, 
      concat(array(to_variant_object(map('elementId', CAST(concat('Airport:', CAST(v0.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(v0.city AS VARIANT), 'code', CAST(v0.code AS VARIANT), 'state', CAST(v0.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))), filter(v1.path_node_values, (__x, __i) -> __i > 0)) AS `nodes(p)`
FROM vlp_v1_path AS v1
JOIN __cg_nodes_Airport AS v0 ON v1.start_id = v0.code
JOIN __cg_nodes_Airport AS v2 ON v1.end_id = v2.code
LIMIT 5
-- column length(p): Value [("length(p)", "length(p)")]
-- column nodes(p): Graph(List(Node)) [("nodes(p)", "nodes(p)")]