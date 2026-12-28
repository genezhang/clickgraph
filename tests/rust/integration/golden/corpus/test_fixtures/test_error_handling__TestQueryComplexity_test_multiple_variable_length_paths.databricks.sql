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
    WHERE (start_node.name = 'Alice')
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
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_3.user_id as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id))
), 
vlp_v3_path AS (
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
    WHERE (start_node.user_id IN (SELECT DISTINCT 
      v2.user_id AS `id`
FROM test_integration.users AS v0
JOIN vlp_v1_path AS v1 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.name = 'Alice'))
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
    WHERE (start_node.user_id IN (SELECT DISTINCT 
      v2.user_id AS `id`
FROM test_integration.users AS v0
JOIN vlp_v1_path AS v1 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.name = 'Alice')) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_3.user_id as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    WHERE (start_node.user_id IN (SELECT DISTINCT 
      v2.user_id AS `id`
FROM test_integration.users AS v0
JOIN vlp_v1_path AS v1 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.name = 'Alice')) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id))
)
SELECT 
      count(v4.user_id) AS `count`
FROM vlp_v1_path AS v1
JOIN test_integration.users AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
JOIN vlp_v3_path AS v3 ON v3.start_id = v2.user_id
JOIN test_integration.users AS v4 ON v3.end_id = v4.user_id
WHERE (NOT arrays_overlap(v1.path_edges, v3.path_edges) AND v0.name = 'Alice')

-- column count: Value [("count", "count")]