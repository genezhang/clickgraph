WITH RECURSIVE vlp_v1_bfs AS (
    SELECT vlp_v1_seed.start_id AS start_id, vlp_v1_seed.start_id AS node, CAST(0 AS INT) AS depth, slice(array(vlp_v1_seed.start_id), 1, 0) AS path_nodes, CAST(array() AS ARRAY<STRING>) AS path_edges, CAST(array() AS ARRAY<VARIANT>) AS path_node_values, CAST(array() AS ARRAY<VARIANT>) AS path_rel_values, CAST(1 AS INT) AS new
    FROM (SELECT DISTINCT vlp_v1_start.uid AS start_id FROM db.rel AS vlp_v1_start WHERE vlp_v1_start.uid IS NOT NULL AND (vlp_v1_start.uid = 1)) AS vlp_v1_seed
    UNION ALL
    (SELECT vlp_v1_frontier.start_id AS start_id, vlp_v1_end.uid AS node, CAST(vlp_v1_frontier.depth + 1 AS INT) AS depth,
      concat(vlp_v1_frontier.path_nodes, array(vlp_v1_end.uid)) AS path_nodes,
      concat(vlp_v1_frontier.path_edges, array(to_json(named_struct('_1', CAST(vlp_v1_rel.from_id AS STRING), '_2', CAST(vlp_v1_rel.to_id AS STRING)), map('ignoreNullFields', 'false')))) AS path_edges,
      concat(vlp_v1_frontier.path_node_values, array(to_variant_object(map('elementId', CAST(concat('U:', CAST(vlp_v1_end.uid AS STRING), '-') AS VARIANT), 'labels', CAST(array('U') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('name', CAST(vlp_v1_end.name AS VARIANT), 'uid', CAST(vlp_v1_end.uid AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))))) AS path_node_values,
      concat(vlp_v1_frontier.path_rel_values, array(to_variant_object(map('elementId', CAST(concat('F:', CAST(vlp_v1_rel.from_id AS STRING), '->', CAST(vlp_v1_rel.to_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('U:', CAST(vlp_v1_rel.from_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('U:', CAST(vlp_v1_rel.to_id AS STRING), '-') AS VARIANT), 'type', CAST('F' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(CAST(map() AS MAP<STRING, VARIANT>), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))))) AS path_rel_values,
      CAST(1 AS INT) AS new
    FROM vlp_v1_bfs AS vlp_v1_frontier
    JOIN db.f AS vlp_v1_rel ON vlp_v1_rel.from_id = vlp_v1_frontier.node
    JOIN db.rel AS vlp_v1_end ON vlp_v1_end.uid = vlp_v1_rel.to_id
    WHERE vlp_v1_frontier.new = 1
      AND vlp_v1_frontier.depth < 5
      AND (vlp_v1_frontier.start_id, vlp_v1_end.uid) NOT IN (SELECT start_id, node FROM vlp_v1_bfs)
    UNION ALL
    SELECT start_id, node, depth, slice(array(node), 1, 0) AS path_nodes, CAST(array() AS ARRAY<STRING>) AS path_edges, CAST(array() AS ARRAY<VARIANT>) AS path_node_values, CAST(array() AS ARRAY<VARIANT>) AS path_rel_values, CAST(0 AS INT) AS new FROM (
      SELECT DISTINCT start_id, node, depth FROM vlp_v1_bfs
      WHERE start_id IN (SELECT start_id FROM vlp_v1_bfs WHERE new = 1)
    ) AS vlp_v1_reached)
), 
vlp_v1_walk AS (
    SELECT start_id, node AS end_id, depth AS hop_count, path_nodes, path_edges, path_node_values, path_rel_values
    FROM (SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY start_id, node ORDER BY reverse(path_nodes), reverse(path_edges)) AS pick
        FROM (SELECT * FROM vlp_v1_bfs WHERE new = 1 AND depth >= 1
      AND node IN (SELECT vlp_v1_end.uid FROM db.rel AS vlp_v1_end WHERE (vlp_v1_end.uid = 2))) AS found
    ) AS picked WHERE pick = 1) AS w
), 
vlp_v1_path AS (
    SELECT w.start_id AS start_id, w.end_id AS end_id, w.hop_count AS hop_count, concat(array(w.start_id), w.path_nodes) AS path_nodes, w.path_edges AS path_edges, concat(array(to_variant_object(map('elementId', CAST(concat('U:', CAST(vlp_v1_start.uid AS STRING), '-') AS VARIANT), 'labels', CAST(array('U') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('name', CAST(vlp_v1_start.name AS VARIANT), 'uid', CAST(vlp_v1_start.uid AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))), w.path_node_values) AS path_node_values, w.path_rel_values AS path_rel_values
    FROM vlp_v1_walk AS w
    JOIN db.rel AS vlp_v1_start ON vlp_v1_start.uid = w.start_id
    WHERE true
)
SELECT 
      v1.hop_count AS `l`, 
      concat(array(to_variant_object(map('elementId', CAST(concat('U:', CAST(v0.uid AS STRING), '-') AS VARIANT), 'labels', CAST(array('U') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('name', CAST(v0.name AS VARIANT), 'uid', CAST(v0.uid AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))), flatten(transform(v1.path_rel_values, (__r, __i) -> array(__r, element_at(filter(v1.path_node_values, (__x, __i) -> __i > 0), __i + 1))))) AS `p`
FROM vlp_v1_path AS v1
JOIN db.rel AS v0 ON v1.start_id = v0.uid
JOIN db.rel AS v2 ON v1.end_id = v2.uid
WHERE (v0.uid = 1 AND v2.uid = 2)

-- column l: Value [("l", "l")]
-- column p: Graph(Path) [("p", "p")]