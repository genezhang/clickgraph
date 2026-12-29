WITH RECURSIVE vlp_v1_bfs AS (
    SELECT DISTINCT vlp_v1_start.user_id AS start_id, vlp_v1_start.user_id AS node, CAST(0 AS UInt32) AS depth, CAST(1 AS UInt8) AS new
    FROM test_integration.users AS vlp_v1_start
    WHERE vlp_v1_start.user_id IS NOT NULL AND (vlp_v1_start.name = 'Alice') AND (vlp_v1_start.age > 25)
    UNION ALL
    SELECT DISTINCT vlp_v1_frontier.start_id AS start_id, vlp_v1_end.user_id AS node, CAST(vlp_v1_frontier.depth + 1 AS UInt32) AS depth, CAST(1 AS UInt8) AS new
    FROM vlp_v1_bfs AS vlp_v1_frontier
    JOIN test_integration.follows AS vlp_v1_rel ON vlp_v1_rel.follower_id = vlp_v1_frontier.node
    JOIN test_integration.users AS vlp_v1_end ON vlp_v1_end.user_id = vlp_v1_rel.followed_id
    WHERE vlp_v1_frontier.new = 1
      AND (vlp_v1_frontier.start_id, vlp_v1_end.user_id) NOT IN (SELECT start_id, node FROM vlp_v1_bfs)
    UNION ALL
    SELECT start_id, node, depth, CAST(0 AS UInt8) AS new
    FROM vlp_v1_bfs
    WHERE start_id IN (SELECT start_id FROM vlp_v1_bfs WHERE new = 1)
), 
vlp_v1_path AS (
    SELECT start_id, node AS end_id, depth AS hop_count FROM vlp_v1_bfs
    WHERE new = 1 AND depth >= 1
)
SELECT 
      v0.name AS "a.name", 
      count(v2.user_id) AS "reachable_nodes"
FROM vlp_v1_path AS v1
JOIN test_integration.users AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE (v0.name = 'Alice' AND v0.age > 25)
GROUP BY v0.name

-- column a.name: Value [("a.name", "a.name")]
-- column reachable_nodes: Value [("reachable_nodes", "reachable_nodes")]