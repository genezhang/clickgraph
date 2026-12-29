WITH RECURSIVE vlp_v1_bfs AS (
    SELECT DISTINCT vlp_v1_start.uid AS start_id, vlp_v1_start.uid AS node, CAST(0 AS UInt32) AS depth, vlp_v1_start.uid AS parent, CAST(1 AS UInt8) AS new
    FROM db.rel AS vlp_v1_start
    WHERE vlp_v1_start.uid IS NOT NULL AND (vlp_v1_start.uid = 1)
    UNION ALL
    SELECT vlp_v1_frontier.start_id AS start_id, vlp_v1_end.uid AS node, CAST(vlp_v1_frontier.depth + 1 AS UInt32) AS depth, min(vlp_v1_frontier.node) AS parent, CAST(1 AS UInt8) AS new
    FROM vlp_v1_bfs AS vlp_v1_frontier
    JOIN db.f AS vlp_v1_rel ON vlp_v1_rel.from_id = vlp_v1_frontier.node
    JOIN db.rel AS vlp_v1_end ON vlp_v1_end.uid = vlp_v1_rel.to_id
    WHERE vlp_v1_frontier.new = 1
      AND vlp_v1_frontier.depth < 5
      AND (vlp_v1_frontier.start_id, vlp_v1_end.uid) NOT IN (SELECT start_id, node FROM vlp_v1_bfs)
      AND vlp_v1_frontier.start_id NOT IN (SELECT start_id FROM vlp_v1_bfs GROUP BY start_id HAVING countIf(node IN (SELECT vlp_v1_end.uid FROM db.rel AS vlp_v1_end WHERE (vlp_v1_end.uid = 2))) >= (SELECT count(DISTINCT vlp_v1_end.uid) FROM (SELECT vlp_v1_end.uid FROM db.rel AS vlp_v1_end WHERE (vlp_v1_end.uid = 2)) AS vlp_v1_end))
    GROUP BY vlp_v1_frontier.start_id, vlp_v1_end.uid, vlp_v1_frontier.depth
    UNION ALL
    SELECT start_id, node, depth, parent, CAST(0 AS UInt8) AS new
    FROM vlp_v1_bfs
    WHERE start_id IN (SELECT start_id FROM vlp_v1_bfs WHERE new = 1)
), 
vlp_v1_walk AS (
    SELECT start_id, node, depth, node AS end_id, depth AS hop_count, arraySlice([node], 1, 0) AS path_nodes, CAST([], 'Array(String)') AS path_edges, CAST([], 'Array(Map(String, Dynamic))') AS path_node_values, CAST([], 'Array(Map(String, Dynamic))') AS path_rel_values, parent, CAST(1 AS UInt8) AS level, CAST(depth >= 1
      AND node IN (SELECT vlp_v1_end.uid FROM db.rel AS vlp_v1_end WHERE (vlp_v1_end.uid = 2)) AS UInt8) AS frontier
    FROM vlp_v1_bfs
    WHERE new = 1
    UNION ALL
    SELECT start_id, node, depth, end_id, hop_count, path_nodes, path_edges, path_node_values, path_rel_values, parent, level, frontier FROM (
        SELECT w.start_id AS start_id, lv.parent AS node, CAST(w.depth - 1 AS UInt32) AS depth, w.end_id AS end_id, w.hop_count AS hop_count,
          arrayConcat([vlp_v1_end.uid], w.path_nodes) AS path_nodes,
          arrayConcat([toString(tuple(vlp_v1_rel.from_id, vlp_v1_rel.to_id))], w.path_edges) AS path_edges,
          arrayConcat([map('elementId', CAST(concat('U:', toString(vlp_v1_end.uid), '-'), 'Dynamic'), 'labels', CAST(['U'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('name', CAST(vlp_v1_end.name, 'Dynamic'), 'uid', CAST(vlp_v1_end.uid, 'Dynamic'))), 'Dynamic'))], w.path_node_values) AS path_node_values,
          arrayConcat([map('elementId', CAST(concat('F:', toString(vlp_v1_rel.from_id), '->', toString(vlp_v1_rel.to_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('U:', toString(vlp_v1_rel.from_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('U:', toString(vlp_v1_rel.to_id), '-'), 'Dynamic'), 'type', CAST('F', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, CAST(CAST(map(), 'Map(String, String)'), 'Map(String, Dynamic)')), 'Dynamic'))], w.path_rel_values) AS path_rel_values, w.parent AS parent,
          CAST(0 AS UInt8) AS level, CAST(1 AS UInt8) AS frontier,
          ROW_NUMBER() OVER (PARTITION BY w.start_id, w.end_id ORDER BY toString(tuple(vlp_v1_rel.from_id, vlp_v1_rel.to_id))) AS pick
        FROM vlp_v1_walk AS w
        JOIN (SELECT start_id, node, parent FROM vlp_v1_walk WHERE level = 1) AS lv
          ON lv.start_id = w.start_id AND lv.node = w.node
        JOIN (SELECT * FROM db.f WHERE to_id IN (SELECT node FROM vlp_v1_walk WHERE frontier = 1 AND depth > 0)) AS vlp_v1_rel
          ON vlp_v1_rel.from_id = lv.parent AND vlp_v1_rel.to_id = w.node
        JOIN db.rel AS vlp_v1_end ON vlp_v1_end.uid = w.node
        WHERE w.frontier = 1 AND w.depth > 0
    ) WHERE pick = 1
    UNION ALL
    SELECT start_id, node, depth, end_id, hop_count, path_nodes, CAST([], 'Array(String)') AS path_edges, CAST([], 'Array(Map(String, Dynamic))') AS path_node_values, CAST([], 'Array(Map(String, Dynamic))') AS path_rel_values, parent, level, CAST(0 AS UInt8) AS frontier
    FROM vlp_v1_walk
    WHERE level = 1 AND start_id IN (SELECT start_id FROM vlp_v1_walk WHERE frontier = 1 AND depth > 1)
), 
vlp_v1_path AS (
    SELECT w.start_id AS start_id, w.end_id AS end_id, w.hop_count AS hop_count, arrayConcat([w.start_id], w.path_nodes) AS path_nodes, w.path_edges AS path_edges, arrayConcat([map('elementId', CAST(concat('U:', toString(vlp_v1_start.uid), '-'), 'Dynamic'), 'labels', CAST(['U'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('name', CAST(vlp_v1_start.name, 'Dynamic'), 'uid', CAST(vlp_v1_start.uid, 'Dynamic'))), 'Dynamic'))], w.path_node_values) AS path_node_values, w.path_rel_values AS path_rel_values
    FROM vlp_v1_walk AS w
    JOIN db.rel AS vlp_v1_start ON vlp_v1_start.uid = w.start_id
    WHERE w.frontier = 1 AND w.depth = 0
)
SELECT 
      v1.hop_count AS "l", 
      arrayConcat([map('elementId', CAST(concat('U:', toString(v0.uid), '-'), 'Dynamic'), 'labels', CAST(['U'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('name', CAST(v0.name, 'Dynamic'), 'uid', CAST(v0.uid, 'Dynamic'))), 'Dynamic'))], arrayFlatten(arrayMap((__r, __n) -> [__r, __n], v1.path_rel_values, arraySlice(v1.path_node_values, 2)))) AS "p"
FROM vlp_v1_path AS v1
JOIN db.rel AS v0 ON v1.start_id = v0.uid
JOIN db.rel AS v2 ON v1.end_id = v2.uid
WHERE (v0.uid = 1 AND v2.uid = 2)

-- column l: Value [("l", "l")]
-- column p: Graph(Path) [("p", "p")]