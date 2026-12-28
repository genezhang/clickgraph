WITH __cg_nodes_Airport__cg_rows AS (
SELECT 
      e.Origin AS `code`, 
      e.OriginCityName AS `city__cg0`, 
      NULL AS `city__cg1`, 
      e.OriginState AS `state__cg0`, 
      NULL AS `state__cg1`
FROM test_integration.flights AS e

UNION ALL
SELECT 
      e.Dest AS `code`, 
      NULL AS `city__cg0`, 
      e.DestCityName AS `city__cg1`, 
      NULL AS `state__cg0`, 
      e.DestState AS `state__cg1`
FROM test_integration.flights AS e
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
        array(named_struct('_1', start_node.code, '_2', start_node.city, '_3', start_node.code, '_4', start_node.state), named_struct('_1', node_1.code, '_2', node_1.city, '_3', node_1.code, '_4', node_1.state)) as path_node_tuples,
        array(struct(rel.flight_id, rel.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN test_integration.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    WHERE (start_node.code = 'LAX')
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_2.code as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code, node_2.code) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('Airport:', CAST(start_node.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(start_node.city AS VARIANT), 'code', CAST(start_node.code AS VARIANT), 'state', CAST(start_node.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_1.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_1.city AS VARIANT), 'code', CAST(node_1.code AS VARIANT), 'state', CAST(node_1.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('Airport:', CAST(node_2.code AS STRING), '-') AS VARIANT), 'labels', CAST(array('Airport') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('city', CAST(node_2.city AS VARIANT), 'code', CAST(node_2.code AS VARIANT), 'state', CAST(node_2.state AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(named_struct('_1', start_node.code, '_2', start_node.city, '_3', start_node.code, '_4', start_node.state), named_struct('_1', node_1.code, '_2', node_1.city, '_3', node_1.code, '_4', node_1.state), named_struct('_1', node_2.code, '_2', node_2.city, '_3', node_2.code, '_4', node_2.state)) as path_node_tuples,
        array(struct(rel.flight_id, rel.flight_number), struct(rel_2.flight_id, rel_2.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN test_integration.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN test_integration.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    WHERE (start_node.code = 'LAX') AND NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number))
), 
with_w4 AS (
SELECT 
      v0.code AS `v4__code`, 
      v0.city AS `p2_v4_city`, 
      v2.code AS `v5__code`, 
      v2.city AS `p2_v5_city`, 
      concat(array(named_struct('_1', v0.code, '_2', v0.city, '_3', v0.code, '_4', v0.state)), filter(v1.path_node_tuples, (__x, __i) -> __i > 0)) AS `v6`, 
      v1.hop_count AS `v7`
FROM vlp_v1_path AS v1
JOIN __cg_nodes_Airport AS v0 ON v1.start_id = v0.code
JOIN __cg_nodes_Airport AS v2 ON v1.end_id = v2.code
WHERE (v0.code = 'LAX' AND v1.hop_count = 2)
)
SELECT 
      w4.p2_v4_city AS `a.city`, 
      w4.p2_v5_city AS `b.city`, 
      array_size(w4.v6) AS `node_count`
FROM with_w4 AS w4
ORDER BY w4.p2_v5_city ASC NULLS LAST
LIMIT 5
-- column a.city: Value [("a.city", "a.city")]
-- column b.city: Value [("b.city", "b.city")]
-- column node_count: Value [("node_count", "node_count")]