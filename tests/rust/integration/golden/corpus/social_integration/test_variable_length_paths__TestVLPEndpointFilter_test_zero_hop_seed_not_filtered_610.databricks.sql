WITH vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        start_node.user_id as end_id,
        0 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id) as path_nodes,
        (
            SELECT slice(array(__seed_edge.follow_id), 1, 0)
            FROM test_integration.user_follows_test AS __seed_edge
            LIMIT 1
        ) as path_edges
    FROM test_integration.users_test AS start_node
    WHERE (start_node.user_id > 2)
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(rel.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.followed_id
    JOIN test_integration.users_test AS node_1 ON rel.follower_id = node_1.user_id
    WHERE (start_node.user_id > 2)
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id) as path_nodes,
        array(rel.follow_id, rel_2.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.followed_id
    JOIN test_integration.users_test AS node_1 ON rel.follower_id = node_1.user_id
    JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.followed_id
    JOIN test_integration.users_test AS node_2 ON rel_2.follower_id = node_2.user_id
    WHERE (start_node.user_id > 2) AND NOT (rel.follow_id = rel_2.follow_id)
)
SELECT 
      v0.user_id AS `a.user_id`, 
      v2.user_id AS `b.user_id`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.end_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.start_id = v2.user_id
WHERE v2.user_id > 2
ORDER BY v0.user_id ASC NULLS LAST, v2.user_id ASC NULLS LAST

-- column a.user_id: Value [("a.user_id", "a.user_id")]
-- column b.user_id: Value [("b.user_id", "b.user_id")]