WITH with_w1 AS (
SELECT 
      v2.user_id AS `v3__user_id`, 
      v0.user_id AS `v4__user_id`, 
      v0.user_id AS `p2_v4_user_id`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
vlp_v5_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(rel.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    WHERE (start_node.user_id IN (SELECT DISTINCT 
      w1.v3__user_id AS `id`
FROM with_w1 AS w1))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id) as path_nodes,
        array(rel.follow_id, rel_2.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users_test AS node_2 ON rel_2.followed_id = node_2.user_id
    WHERE (start_node.user_id IN (SELECT DISTINCT 
      w1.v3__user_id AS `id`
FROM with_w1 AS w1)) AND NOT (rel.follow_id = rel_2.follow_id)
)
SELECT 
      count(*) AS `k`
FROM vlp_v5_path AS v5
JOIN with_w1 AS w1 ON v5.start_id = w1.v3__user_id
JOIN test_integration.users_test AS v6 ON v5.end_id = v6.user_id
WHERE w1.p2_v4_user_id = v6.user_id

-- column k: Value [("k", "k")]