WITH vlp_v1_path AS (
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
    WHERE (start_node.user_id = 6)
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
    WHERE (start_node.user_id = 6) AND NOT (rel.follow_id = rel_2.follow_id)
), 
with_w2 AS (
SELECT 
      v2.user_id AS `__cg_w2_c0`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
WHERE v0.user_id = 6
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
    WHERE (start_node.user_id = 5)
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
    WHERE (start_node.user_id = 5) AND NOT (rel.follow_id = rel_2.follow_id)
), 
with_w4 AS (
SELECT 
      v6.user_id AS `__cg_w4_c0`
FROM vlp_v5_path AS v5
JOIN test_integration.users_test AS v4 ON v5.start_id = v4.user_id
JOIN test_integration.users_test AS v6 ON v5.end_id = v6.user_id
WHERE v4.user_id = 5
), 
with_w5 AS (
SELECT 
      CAST(w2.__cg_w2_c0 AS VARIANT) AS `__cg_c0`
FROM with_w2 AS w2

UNION ALL
SELECT 
      CAST(w4.__cg_w4_c0 AS VARIANT) AS `__cg_c0`
FROM with_w4 AS w4
)
SELECT 
      w5.__cg_c0 AS `id`
FROM with_w5 AS w5

-- column id: Value [("id", "id")]