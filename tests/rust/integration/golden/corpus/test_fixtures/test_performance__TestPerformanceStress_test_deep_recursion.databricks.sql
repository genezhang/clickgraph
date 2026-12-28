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
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_4.user_id as end_id,
        4 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_5.user_id as end_id,
        5 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id, node_5.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id), struct(rel_5.follower_id, rel_5.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    JOIN test_integration.follows AS rel_5 ON node_4.user_id = rel_5.follower_id
    JOIN test_integration.users AS node_5 ON rel_5.followed_id = node_5.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_5.follower_id, rel_5.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_6.user_id as end_id,
        6 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id, node_5.user_id, node_6.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id), struct(rel_5.follower_id, rel_5.followed_id), struct(rel_6.follower_id, rel_6.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    JOIN test_integration.follows AS rel_5 ON node_4.user_id = rel_5.follower_id
    JOIN test_integration.users AS node_5 ON rel_5.followed_id = node_5.user_id
    JOIN test_integration.follows AS rel_6 ON node_5.user_id = rel_6.follower_id
    JOIN test_integration.users AS node_6 ON rel_6.followed_id = node_6.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_6.follower_id, rel_6.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_7.user_id as end_id,
        7 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id, node_5.user_id, node_6.user_id, node_7.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id), struct(rel_5.follower_id, rel_5.followed_id), struct(rel_6.follower_id, rel_6.followed_id), struct(rel_7.follower_id, rel_7.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    JOIN test_integration.follows AS rel_5 ON node_4.user_id = rel_5.follower_id
    JOIN test_integration.users AS node_5 ON rel_5.followed_id = node_5.user_id
    JOIN test_integration.follows AS rel_6 ON node_5.user_id = rel_6.follower_id
    JOIN test_integration.users AS node_6 ON rel_6.followed_id = node_6.user_id
    JOIN test_integration.follows AS rel_7 ON node_6.user_id = rel_7.follower_id
    JOIN test_integration.users AS node_7 ON rel_7.followed_id = node_7.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_7.follower_id, rel_7.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_8.user_id as end_id,
        8 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id, node_5.user_id, node_6.user_id, node_7.user_id, node_8.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id), struct(rel_5.follower_id, rel_5.followed_id), struct(rel_6.follower_id, rel_6.followed_id), struct(rel_7.follower_id, rel_7.followed_id), struct(rel_8.follower_id, rel_8.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    JOIN test_integration.follows AS rel_5 ON node_4.user_id = rel_5.follower_id
    JOIN test_integration.users AS node_5 ON rel_5.followed_id = node_5.user_id
    JOIN test_integration.follows AS rel_6 ON node_5.user_id = rel_6.follower_id
    JOIN test_integration.users AS node_6 ON rel_6.followed_id = node_6.user_id
    JOIN test_integration.follows AS rel_7 ON node_6.user_id = rel_7.follower_id
    JOIN test_integration.users AS node_7 ON rel_7.followed_id = node_7.user_id
    JOIN test_integration.follows AS rel_8 ON node_7.user_id = rel_8.follower_id
    JOIN test_integration.users AS node_8 ON rel_8.followed_id = node_8.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_7.follower_id, rel_7.followed_id) = struct(rel_8.follower_id, rel_8.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_9.user_id as end_id,
        9 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id, node_5.user_id, node_6.user_id, node_7.user_id, node_8.user_id, node_9.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id), struct(rel_5.follower_id, rel_5.followed_id), struct(rel_6.follower_id, rel_6.followed_id), struct(rel_7.follower_id, rel_7.followed_id), struct(rel_8.follower_id, rel_8.followed_id), struct(rel_9.follower_id, rel_9.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    JOIN test_integration.follows AS rel_5 ON node_4.user_id = rel_5.follower_id
    JOIN test_integration.users AS node_5 ON rel_5.followed_id = node_5.user_id
    JOIN test_integration.follows AS rel_6 ON node_5.user_id = rel_6.follower_id
    JOIN test_integration.users AS node_6 ON rel_6.followed_id = node_6.user_id
    JOIN test_integration.follows AS rel_7 ON node_6.user_id = rel_7.follower_id
    JOIN test_integration.users AS node_7 ON rel_7.followed_id = node_7.user_id
    JOIN test_integration.follows AS rel_8 ON node_7.user_id = rel_8.follower_id
    JOIN test_integration.users AS node_8 ON rel_8.followed_id = node_8.user_id
    JOIN test_integration.follows AS rel_9 ON node_8.user_id = rel_9.follower_id
    JOIN test_integration.users AS node_9 ON rel_9.followed_id = node_9.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_7.follower_id, rel_7.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_7.follower_id, rel_7.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_8.follower_id, rel_8.followed_id) = struct(rel_9.follower_id, rel_9.followed_id))
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_10.user_id as end_id,
        10 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id, node_4.user_id, node_5.user_id, node_6.user_id, node_7.user_id, node_8.user_id, node_9.user_id, node_10.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id), struct(rel_3.follower_id, rel_3.followed_id), struct(rel_4.follower_id, rel_4.followed_id), struct(rel_5.follower_id, rel_5.followed_id), struct(rel_6.follower_id, rel_6.followed_id), struct(rel_7.follower_id, rel_7.followed_id), struct(rel_8.follower_id, rel_8.followed_id), struct(rel_9.follower_id, rel_9.followed_id), struct(rel_10.follower_id, rel_10.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN test_integration.follows AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.follows AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.follows AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users AS node_3 ON rel_3.followed_id = node_3.user_id
    JOIN test_integration.follows AS rel_4 ON node_3.user_id = rel_4.follower_id
    JOIN test_integration.users AS node_4 ON rel_4.followed_id = node_4.user_id
    JOIN test_integration.follows AS rel_5 ON node_4.user_id = rel_5.follower_id
    JOIN test_integration.users AS node_5 ON rel_5.followed_id = node_5.user_id
    JOIN test_integration.follows AS rel_6 ON node_5.user_id = rel_6.follower_id
    JOIN test_integration.users AS node_6 ON rel_6.followed_id = node_6.user_id
    JOIN test_integration.follows AS rel_7 ON node_6.user_id = rel_7.follower_id
    JOIN test_integration.users AS node_7 ON rel_7.followed_id = node_7.user_id
    JOIN test_integration.follows AS rel_8 ON node_7.user_id = rel_8.follower_id
    JOIN test_integration.users AS node_8 ON rel_8.followed_id = node_8.user_id
    JOIN test_integration.follows AS rel_9 ON node_8.user_id = rel_9.follower_id
    JOIN test_integration.users AS node_9 ON rel_9.followed_id = node_9.user_id
    JOIN test_integration.follows AS rel_10 ON node_9.user_id = rel_10.follower_id
    JOIN test_integration.users AS node_10 ON rel_10.followed_id = node_10.user_id
    WHERE (start_node.name = 'Alice') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_3.follower_id, rel_3.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_2.follower_id, rel_2.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_4.follower_id, rel_4.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_3.follower_id, rel_3.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_5.follower_id, rel_5.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_4.follower_id, rel_4.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_6.follower_id, rel_6.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_5.follower_id, rel_5.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_7.follower_id, rel_7.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_6.follower_id, rel_6.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_7.follower_id, rel_7.followed_id) = struct(rel_8.follower_id, rel_8.followed_id)) AND NOT (struct(rel_7.follower_id, rel_7.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_7.follower_id, rel_7.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_8.follower_id, rel_8.followed_id) = struct(rel_9.follower_id, rel_9.followed_id)) AND NOT (struct(rel_8.follower_id, rel_8.followed_id) = struct(rel_10.follower_id, rel_10.followed_id)) AND NOT (struct(rel_9.follower_id, rel_9.followed_id) = struct(rel_10.follower_id, rel_10.followed_id))
)
SELECT 
      count(DISTINCT v2.user_id) AS `reachable`
FROM vlp_v1_path AS v1
JOIN test_integration.users AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.name = 'Alice'

-- column reachable: Value [("reachable", "reachable")]