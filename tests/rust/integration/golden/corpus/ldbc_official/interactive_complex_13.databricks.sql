WITH RECURSIVE v2_both AS (
SELECT 
      e.Person1Id AS `Person1Id`, 
      e.Person2Id AS `Person2Id`, 
      e.creationDate AS `creationDate`, 
      e.Person1Id AS `__cg_start_0`, 
      e.Person2Id AS `__cg_end_0`
FROM ldbc.Person_knows_Person AS e

UNION ALL
SELECT 
      e.Person1Id AS `Person1Id`, 
      e.Person2Id AS `Person2Id`, 
      e.creationDate AS `creationDate`, 
      e.Person2Id AS `__cg_start_0`, 
      e.Person1Id AS `__cg_end_0`
FROM ldbc.Person_knows_Person AS e
WHERE e.Person1Id <> e.Person2Id
), 
vlp_v2_bfs AS (
    SELECT vlp_v2_seed.start_id AS start_id, vlp_v2_seed.start_id AS node, CAST(0 AS INT) AS depth, slice(array(vlp_v2_seed.start_id), 1, 0) AS path_nodes, CAST(array() AS ARRAY<STRING>) AS path_edges, CAST(array() AS ARRAY<VARIANT>) AS path_node_values, CAST(array() AS ARRAY<VARIANT>) AS path_rel_values, CAST(1 AS INT) AS new
    FROM (SELECT DISTINCT vlp_v2_start.id AS start_id FROM ldbc.Person AS vlp_v2_start WHERE vlp_v2_start.id IS NOT NULL AND (vlp_v2_start.id = 14)) AS vlp_v2_seed
    UNION ALL
    (SELECT vlp_v2_frontier.start_id AS start_id, vlp_v2_end.id AS node, CAST(vlp_v2_frontier.depth + 1 AS INT) AS depth,
      concat(vlp_v2_frontier.path_nodes, array(vlp_v2_end.id)) AS path_nodes,
      concat(vlp_v2_frontier.path_edges, array(to_json(named_struct('_1', CAST(vlp_v2_rel.Person1Id AS STRING), '_2', CAST(vlp_v2_rel.Person2Id AS STRING)), map('ignoreNullFields', 'false')))) AS path_edges,
      concat(vlp_v2_frontier.path_node_values, array(to_variant_object(map('elementId', CAST(concat('Person:', CAST(vlp_v2_end.id AS STRING), '-') AS VARIANT), 'labels', CAST(array('Person') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('birthday', CAST(vlp_v2_end.birthday AS VARIANT), 'browserUsed', CAST(vlp_v2_end.browserUsed AS VARIANT), 'creationDate', CAST(vlp_v2_end.creationDate AS VARIANT), 'email', CAST(vlp_v2_end.email AS VARIANT), 'firstName', CAST(vlp_v2_end.firstName AS VARIANT), 'gender', CAST(vlp_v2_end.gender AS VARIANT), 'id', CAST(vlp_v2_end.id AS VARIANT), 'lastName', CAST(vlp_v2_end.lastName AS VARIANT), 'locationIP', CAST(vlp_v2_end.locationIP AS VARIANT), 'speaks', CAST(vlp_v2_end.speaks AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))))) AS path_node_values,
      concat(vlp_v2_frontier.path_rel_values, array(to_variant_object(map('elementId', CAST(concat('KNOWS:', CAST(vlp_v2_rel.Person1Id AS STRING), '->', CAST(vlp_v2_rel.Person2Id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('Person:', CAST(vlp_v2_rel.Person1Id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('Person:', CAST(vlp_v2_rel.Person2Id AS STRING), '-') AS VARIANT), 'type', CAST('KNOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('creationDate', CAST(vlp_v2_rel.creationDate AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))))) AS path_rel_values,
      CAST(1 AS INT) AS new
    FROM vlp_v2_bfs AS vlp_v2_frontier
    JOIN v2_both AS vlp_v2_rel ON vlp_v2_rel.__cg_start_0 = vlp_v2_frontier.node
    JOIN ldbc.Person AS vlp_v2_end ON vlp_v2_end.id = vlp_v2_rel.__cg_end_0
    WHERE vlp_v2_frontier.new = 1
      AND (vlp_v2_frontier.start_id, vlp_v2_end.id) NOT IN (SELECT start_id, node FROM vlp_v2_bfs)
    UNION ALL
    SELECT start_id, node, depth, slice(array(node), 1, 0) AS path_nodes, CAST(array() AS ARRAY<STRING>) AS path_edges, CAST(array() AS ARRAY<VARIANT>) AS path_node_values, CAST(array() AS ARRAY<VARIANT>) AS path_rel_values, CAST(0 AS INT) AS new FROM (
      SELECT DISTINCT start_id, node, depth FROM vlp_v2_bfs
      WHERE start_id IN (SELECT start_id FROM vlp_v2_bfs WHERE new = 1)
    ) AS vlp_v2_reached)
), 
vlp_v2_walk AS (
    SELECT start_id, node AS end_id, depth AS hop_count, path_nodes, path_edges, path_node_values, path_rel_values
    FROM (SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY start_id, node ORDER BY reverse(path_nodes), reverse(path_edges)) AS pick
        FROM (SELECT * FROM vlp_v2_bfs WHERE new = 1 AND depth >= 1
      AND node IN (SELECT vlp_v2_end.id FROM ldbc.Person AS vlp_v2_end WHERE (vlp_v2_end.id = 16))) AS found
    ) AS picked WHERE pick = 1) AS w
), 
vlp_v2_path AS (
    SELECT w.start_id AS start_id, w.end_id AS end_id, w.hop_count AS hop_count, concat(array(w.start_id), w.path_nodes) AS path_nodes, w.path_edges AS path_edges, concat(array(to_variant_object(map('elementId', CAST(concat('Person:', CAST(vlp_v2_start.id AS STRING), '-') AS VARIANT), 'labels', CAST(array('Person') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('birthday', CAST(vlp_v2_start.birthday AS VARIANT), 'browserUsed', CAST(vlp_v2_start.browserUsed AS VARIANT), 'creationDate', CAST(vlp_v2_start.creationDate AS VARIANT), 'email', CAST(vlp_v2_start.email AS VARIANT), 'firstName', CAST(vlp_v2_start.firstName AS VARIANT), 'gender', CAST(vlp_v2_start.gender AS VARIANT), 'id', CAST(vlp_v2_start.id AS VARIANT), 'lastName', CAST(vlp_v2_start.lastName AS VARIANT), 'locationIP', CAST(vlp_v2_start.locationIP AS VARIANT), 'speaks', CAST(vlp_v2_start.speaks AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))), w.path_node_values) AS path_node_values, w.path_rel_values AS path_rel_values
    FROM vlp_v2_walk AS w
    JOIN ldbc.Person AS vlp_v2_start ON vlp_v2_start.id = w.start_id
    WHERE true
)
SELECT 
      CASE WHEN (v0.id IS NULL OR v1.id IS NULL) = true THEN 0 - 1 ELSE v2.hop_count END AS `shortestPathLength`
FROM vlp_v2_path AS v2
JOIN ldbc.Person AS v0 ON v2.start_id = v0.id
JOIN ldbc.Person AS v1 ON v2.end_id = v1.id
WHERE (v0.id = 14 AND v1.id = 16)

-- column shortestPathLength: Value [("shortestPathLength", "shortestPathLength")]