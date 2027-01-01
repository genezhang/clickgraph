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
    WHERE (start_node.user_id IN (1, 2))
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
    WHERE (start_node.user_id IN (1, 2)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id))
)
SELECT 
      v0.user_id AS `u1.user_id`, 
      coalesce(collect_list(v2.name), array()) AS `reached`
FROM vlp_v1_path AS v1
JOIN test_integration.users AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.user_id IN (1, 2)
GROUP BY v0.user_id

-- column u1.user_id: Value [("u1.user_id", "u1.user_id")]
-- column reached: Value [("reached", "reached")]