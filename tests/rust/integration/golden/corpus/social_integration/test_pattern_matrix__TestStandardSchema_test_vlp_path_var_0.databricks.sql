WITH vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('User:', CAST(start_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(start_node.age AS VARIANT), 'city', CAST(start_node.city AS VARIANT), 'country', CAST(start_node.country AS VARIANT), 'email', CAST(start_node.email_address AS VARIANT), 'is_active', CAST(start_node.is_active AS VARIANT), 'name', CAST(start_node.full_name AS VARIANT), 'registration_date', CAST(start_node.registration_date AS VARIANT), 'user_id', CAST(start_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_1.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_1.age AS VARIANT), 'city', CAST(node_1.city AS VARIANT), 'country', CAST(node_1.country AS VARIANT), 'email', CAST(node_1.email_address AS VARIANT), 'is_active', CAST(node_1.is_active AS VARIANT), 'name', CAST(node_1.full_name AS VARIANT), 'registration_date', CAST(node_1.registration_date AS VARIANT), 'user_id', CAST(node_1.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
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
        array(to_variant_object(map('elementId', CAST(concat('User:', CAST(start_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(start_node.age AS VARIANT), 'city', CAST(start_node.city AS VARIANT), 'country', CAST(start_node.country AS VARIANT), 'email', CAST(start_node.email_address AS VARIANT), 'is_active', CAST(start_node.is_active AS VARIANT), 'name', CAST(start_node.full_name AS VARIANT), 'registration_date', CAST(start_node.registration_date AS VARIANT), 'user_id', CAST(start_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_1.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_1.age AS VARIANT), 'city', CAST(node_1.city AS VARIANT), 'country', CAST(node_1.country AS VARIANT), 'email', CAST(node_1.email_address AS VARIANT), 'is_active', CAST(node_1.is_active AS VARIANT), 'name', CAST(node_1.full_name AS VARIANT), 'registration_date', CAST(node_1.registration_date AS VARIANT), 'user_id', CAST(node_1.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_2.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_2.age AS VARIANT), 'city', CAST(node_2.city AS VARIANT), 'country', CAST(node_2.country AS VARIANT), 'email', CAST(node_2.email_address AS VARIANT), 'is_active', CAST(node_2.is_active AS VARIANT), 'name', CAST(node_2.full_name AS VARIANT), 'registration_date', CAST(node_2.registration_date AS VARIANT), 'user_id', CAST(node_2.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(rel.follow_id, rel_2.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users_test AS node_2 ON rel_2.followed_id = node_2.user_id
    WHERE NOT (rel.follow_id = rel_2.follow_id)
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_3.user_id as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id, node_3.user_id) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('User:', CAST(start_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(start_node.age AS VARIANT), 'city', CAST(start_node.city AS VARIANT), 'country', CAST(start_node.country AS VARIANT), 'email', CAST(start_node.email_address AS VARIANT), 'is_active', CAST(start_node.is_active AS VARIANT), 'name', CAST(start_node.full_name AS VARIANT), 'registration_date', CAST(start_node.registration_date AS VARIANT), 'user_id', CAST(start_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_1.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_1.age AS VARIANT), 'city', CAST(node_1.city AS VARIANT), 'country', CAST(node_1.country AS VARIANT), 'email', CAST(node_1.email_address AS VARIANT), 'is_active', CAST(node_1.is_active AS VARIANT), 'name', CAST(node_1.full_name AS VARIANT), 'registration_date', CAST(node_1.registration_date AS VARIANT), 'user_id', CAST(node_1.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_2.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_2.age AS VARIANT), 'city', CAST(node_2.city AS VARIANT), 'country', CAST(node_2.country AS VARIANT), 'email', CAST(node_2.email_address AS VARIANT), 'is_active', CAST(node_2.is_active AS VARIANT), 'name', CAST(node_2.full_name AS VARIANT), 'registration_date', CAST(node_2.registration_date AS VARIANT), 'user_id', CAST(node_2.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_3.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_3.age AS VARIANT), 'city', CAST(node_3.city AS VARIANT), 'country', CAST(node_3.country AS VARIANT), 'email', CAST(node_3.email_address AS VARIANT), 'is_active', CAST(node_3.is_active AS VARIANT), 'name', CAST(node_3.full_name AS VARIANT), 'registration_date', CAST(node_3.registration_date AS VARIANT), 'user_id', CAST(node_3.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(rel.follow_id, rel_2.follow_id, rel_3.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users_test AS node_2 ON rel_2.followed_id = node_2.user_id
    JOIN test_integration.user_follows_test AS rel_3 ON node_2.user_id = rel_3.follower_id
    JOIN test_integration.users_test AS node_3 ON rel_3.followed_id = node_3.user_id
    WHERE NOT (rel.follow_id = rel_2.follow_id) AND NOT (rel.follow_id = rel_3.follow_id) AND NOT (rel_2.follow_id = rel_3.follow_id)
)
SELECT 
      v1.hop_count AS `length(p)`, 
      concat(array(to_variant_object(map('elementId', CAST(concat('User:', CAST(v0.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(v0.age AS VARIANT), 'city', CAST(v0.city AS VARIANT), 'country', CAST(v0.country AS VARIANT), 'email', CAST(v0.email_address AS VARIANT), 'is_active', CAST(v0.is_active AS VARIANT), 'name', CAST(v0.full_name AS VARIANT), 'registration_date', CAST(v0.registration_date AS VARIANT), 'user_id', CAST(v0.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))), filter(v1.path_node_values, (__x, __i) -> __i > 0)) AS `nodes(p)`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
LIMIT 5
-- column length(p): Value [("length(p)", "length(p)")]
-- column nodes(p): Graph(List(Node)) [("nodes(p)", "nodes(p)")]