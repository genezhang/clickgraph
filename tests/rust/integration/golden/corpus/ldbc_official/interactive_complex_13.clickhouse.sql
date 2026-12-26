WITH RECURSIVE v2_both AS (
SELECT 
      e.Person1Id AS "Person1Id", 
      e.Person2Id AS "Person2Id", 
      e.creationDate AS "creationDate", 
      e.Person1Id AS "__cg_start_0", 
      e.Person2Id AS "__cg_end_0"
FROM ldbc.Person_knows_Person AS e

UNION ALL
SELECT 
      e.Person1Id AS "Person1Id", 
      e.Person2Id AS "Person2Id", 
      e.creationDate AS "creationDate", 
      e.Person2Id AS "__cg_start_0", 
      e.Person1Id AS "__cg_end_0"
FROM ldbc.Person_knows_Person AS e
WHERE e.Person1Id <> e.Person2Id
), 
vlp_v2_bfs AS (
    SELECT DISTINCT vlp_v2_start.id AS start_id, vlp_v2_start.id AS node, CAST(0 AS UInt32) AS depth, vlp_v2_start.id AS parent, CAST(1 AS UInt8) AS new
    FROM ldbc.Person AS vlp_v2_start
    WHERE vlp_v2_start.id IS NOT NULL AND (vlp_v2_start.id = 14)
    UNION ALL
    SELECT vlp_v2_frontier.start_id AS start_id, vlp_v2_end.id AS node, CAST(vlp_v2_frontier.depth + 1 AS UInt32) AS depth, min(vlp_v2_frontier.node) AS parent, CAST(1 AS UInt8) AS new
    FROM vlp_v2_bfs AS vlp_v2_frontier
    JOIN v2_both AS vlp_v2_rel ON vlp_v2_rel.__cg_start_0 = vlp_v2_frontier.node
    JOIN ldbc.Person AS vlp_v2_end ON vlp_v2_end.id = vlp_v2_rel.__cg_end_0
    WHERE vlp_v2_frontier.new = 1
      AND (vlp_v2_frontier.start_id, vlp_v2_end.id) NOT IN (SELECT start_id, node FROM vlp_v2_bfs)
      AND vlp_v2_frontier.start_id NOT IN (SELECT start_id FROM vlp_v2_bfs GROUP BY start_id HAVING countIf(node IN (SELECT vlp_v2_end.id FROM ldbc.Person AS vlp_v2_end WHERE (vlp_v2_end.id = 16))) >= (SELECT count(DISTINCT vlp_v2_end.id) FROM (SELECT vlp_v2_end.id FROM ldbc.Person AS vlp_v2_end WHERE (vlp_v2_end.id = 16)) AS vlp_v2_end))
    GROUP BY vlp_v2_frontier.start_id, vlp_v2_end.id, vlp_v2_frontier.depth
    UNION ALL
    SELECT start_id, node, depth, parent, CAST(0 AS UInt8) AS new
    FROM vlp_v2_bfs
    WHERE start_id IN (SELECT start_id FROM vlp_v2_bfs WHERE new = 1)
), 
vlp_v2_walk AS (
    SELECT start_id, node, depth, node AS end_id, depth AS hop_count, arraySlice([node], 1, 0) AS path_nodes, CAST([], 'Array(String)') AS path_edges, CAST([], 'Array(Map(String, Dynamic))') AS path_node_values, CAST([], 'Array(Map(String, Dynamic))') AS path_rel_values, parent, CAST(1 AS UInt8) AS level, CAST(depth >= 1
      AND node IN (SELECT vlp_v2_end.id FROM ldbc.Person AS vlp_v2_end WHERE (vlp_v2_end.id = 16)) AS UInt8) AS frontier
    FROM vlp_v2_bfs
    WHERE new = 1
    UNION ALL
    SELECT start_id, node, depth, end_id, hop_count, path_nodes, path_edges, path_node_values, path_rel_values, parent, level, frontier FROM (
        SELECT w.start_id AS start_id, lv.parent AS node, CAST(w.depth - 1 AS UInt32) AS depth, w.end_id AS end_id, w.hop_count AS hop_count,
          arrayConcat([vlp_v2_end.id], w.path_nodes) AS path_nodes,
          arrayConcat([toString(tuple(vlp_v2_rel.Person1Id, vlp_v2_rel.Person2Id))], w.path_edges) AS path_edges,
          arrayConcat([map('elementId', CAST(concat('Person:', toString(vlp_v2_end.id), '-'), 'Dynamic'), 'labels', CAST(['Person'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('birthday', CAST(vlp_v2_end.birthday, 'Dynamic'), 'browserUsed', CAST(vlp_v2_end.browserUsed, 'Dynamic'), 'creationDate', CAST(vlp_v2_end.creationDate, 'Dynamic'), 'email', CAST(vlp_v2_end.email, 'Dynamic'), 'firstName', CAST(vlp_v2_end.firstName, 'Dynamic'), 'gender', CAST(vlp_v2_end.gender, 'Dynamic'), 'id', CAST(vlp_v2_end.id, 'Dynamic'), 'lastName', CAST(vlp_v2_end.lastName, 'Dynamic'), 'locationIP', CAST(vlp_v2_end.locationIP, 'Dynamic'), 'speaks', CAST(vlp_v2_end.speaks, 'Dynamic'))), 'Dynamic'))], w.path_node_values) AS path_node_values,
          arrayConcat([map('elementId', CAST(concat('KNOWS:', toString(vlp_v2_rel.Person1Id), '->', toString(vlp_v2_rel.Person2Id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('Person:', toString(vlp_v2_rel.Person1Id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('Person:', toString(vlp_v2_rel.Person2Id), '-'), 'Dynamic'), 'type', CAST('KNOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('creationDate', CAST(vlp_v2_rel.creationDate, 'Dynamic'))), 'Dynamic'))], w.path_rel_values) AS path_rel_values, w.parent AS parent,
          CAST(0 AS UInt8) AS level, CAST(1 AS UInt8) AS frontier,
          ROW_NUMBER() OVER (PARTITION BY w.start_id, w.end_id ORDER BY toString(tuple(vlp_v2_rel.Person1Id, vlp_v2_rel.Person2Id))) AS pick
        FROM vlp_v2_walk AS w
        JOIN (SELECT start_id, node, parent FROM vlp_v2_walk WHERE level = 1) AS lv
          ON lv.start_id = w.start_id AND lv.node = w.node
        JOIN (SELECT * FROM v2_both WHERE __cg_end_0 IN (SELECT node FROM vlp_v2_walk WHERE frontier = 1 AND depth > 0)) AS vlp_v2_rel
          ON vlp_v2_rel.__cg_start_0 = lv.parent AND vlp_v2_rel.__cg_end_0 = w.node
        JOIN ldbc.Person AS vlp_v2_end ON vlp_v2_end.id = w.node
        WHERE w.frontier = 1 AND w.depth > 0
    ) WHERE pick = 1
    UNION ALL
    SELECT start_id, node, depth, end_id, hop_count, path_nodes, CAST([], 'Array(String)') AS path_edges, CAST([], 'Array(Map(String, Dynamic))') AS path_node_values, CAST([], 'Array(Map(String, Dynamic))') AS path_rel_values, parent, level, CAST(0 AS UInt8) AS frontier
    FROM vlp_v2_walk
    WHERE level = 1 AND start_id IN (SELECT start_id FROM vlp_v2_walk WHERE frontier = 1 AND depth > 1)
), 
vlp_v2_path AS (
    SELECT w.start_id AS start_id, w.end_id AS end_id, w.hop_count AS hop_count, arrayConcat([w.start_id], w.path_nodes) AS path_nodes, w.path_edges AS path_edges, arrayConcat([map('elementId', CAST(concat('Person:', toString(vlp_v2_start.id), '-'), 'Dynamic'), 'labels', CAST(['Person'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('birthday', CAST(vlp_v2_start.birthday, 'Dynamic'), 'browserUsed', CAST(vlp_v2_start.browserUsed, 'Dynamic'), 'creationDate', CAST(vlp_v2_start.creationDate, 'Dynamic'), 'email', CAST(vlp_v2_start.email, 'Dynamic'), 'firstName', CAST(vlp_v2_start.firstName, 'Dynamic'), 'gender', CAST(vlp_v2_start.gender, 'Dynamic'), 'id', CAST(vlp_v2_start.id, 'Dynamic'), 'lastName', CAST(vlp_v2_start.lastName, 'Dynamic'), 'locationIP', CAST(vlp_v2_start.locationIP, 'Dynamic'), 'speaks', CAST(vlp_v2_start.speaks, 'Dynamic'))), 'Dynamic'))], w.path_node_values) AS path_node_values, w.path_rel_values AS path_rel_values
    FROM vlp_v2_walk AS w
    JOIN ldbc.Person AS vlp_v2_start ON vlp_v2_start.id = w.start_id
    WHERE w.frontier = 1 AND w.depth = 0
)
SELECT 
      CASE WHEN (v0.id IS NULL OR v1.id IS NULL) = true THEN 0 - 1 ELSE v2.hop_count END AS "shortestPathLength"
FROM vlp_v2_path AS v2
JOIN ldbc.Person AS v0 ON v2.start_id = v0.id
JOIN ldbc.Person AS v1 ON v2.end_id = v1.id
WHERE (v0.id = 14 AND v1.id = 16)

-- column shortestPathLength: Value [("shortestPathLength", "shortestPathLength")]