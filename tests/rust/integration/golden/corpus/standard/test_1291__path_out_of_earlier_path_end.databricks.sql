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
    WHERE NOT (rel.follow_id = rel_2.follow_id)
), 
with_w2 AS (
SELECT 
      v2.user_id AS `v3__user_id`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
), 
vlp_v4_path AS (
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
      w2.v3__user_id AS `id`
FROM with_w2 AS w2))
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
      w2.v3__user_id AS `id`
FROM with_w2 AS w2)) AND NOT (rel.follow_id = rel_2.follow_id)
)
SELECT 
      count(*) AS `k`
FROM vlp_v4_path AS v4
JOIN with_w2 AS w2 ON v4.start_id = w2.v3__user_id
JOIN test_integration.users_test AS v5 ON v4.end_id = v5.user_id

-- column k: Value [("k", "k")]