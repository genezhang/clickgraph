WITH vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    WHERE (start_node.user_id = 1)
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    WHERE (start_node.user_id = 1) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id))
), 
with_w2 AS (
SELECT 
      v0.user_id AS `v4__user_id`, 
      v0.name AS `p2_v4_name`, 
      count(DISTINCT v2.user_id) AS `v5`
FROM vlp_v1_path AS v1
JOIN test_integration.users AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.user_id = 1
GROUP BY v0.user_id, v0.name
)
SELECT 
      w2.p2_v4_name AS `u1.name`, 
      w2.v5 AS `reach_count`
FROM with_w2 AS w2

-- column u1.name: Value [("u1.name", "u1.name")]
-- column reach_count: Value [("reach_count", "reach_count")]