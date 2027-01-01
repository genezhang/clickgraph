WITH vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('User:', CAST(start_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(start_node.age AS VARIANT), 'city', CAST(start_node.city AS VARIANT), 'country', CAST(start_node.country AS VARIANT), 'email', CAST(start_node.email_address AS VARIANT), 'is_active', CAST(start_node.is_active AS VARIANT), 'name', CAST(start_node.full_name AS VARIANT), 'registration_date', CAST(start_node.registration_date AS VARIANT), 'user_id', CAST(start_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_1.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_1.age AS VARIANT), 'city', CAST(node_1.city AS VARIANT), 'country', CAST(node_1.country AS VARIANT), 'email', CAST(node_1.email_address AS VARIANT), 'is_active', CAST(node_1.is_active AS VARIANT), 'name', CAST(node_1.full_name AS VARIANT), 'registration_date', CAST(node_1.registration_date AS VARIANT), 'user_id', CAST(node_1.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(rel.follow_id AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST(rel.follower_id AS STRING), '->', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST(rel.follower_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST(rel.follow_date AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_rel_values,
        array(named_struct('_1', start_node.user_id, '_2', start_node.age, '_3', start_node.city, '_4', start_node.country, '_5', start_node.email_address, '_6', start_node.is_active, '_7', start_node.full_name, '_8', start_node.registration_date, '_9', start_node.user_id), named_struct('_1', node_1.user_id, '_2', node_1.age, '_3', node_1.city, '_4', node_1.country, '_5', node_1.email_address, '_6', node_1.is_active, '_7', node_1.full_name, '_8', node_1.registration_date, '_9', node_1.user_id)) as path_node_tuples,
        array(named_struct('_1', rel.follower_id, '_2', rel.followed_id, '_3', rel.follow_id, '_4', rel.follow_date)) as path_rel_tuples,
        array(rel.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    WHERE (start_node.user_id = 1)
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('User:', CAST(start_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(start_node.age AS VARIANT), 'city', CAST(start_node.city AS VARIANT), 'country', CAST(start_node.country AS VARIANT), 'email', CAST(start_node.email_address AS VARIANT), 'is_active', CAST(start_node.is_active AS VARIANT), 'name', CAST(start_node.full_name AS VARIANT), 'registration_date', CAST(start_node.registration_date AS VARIANT), 'user_id', CAST(start_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_1.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_1.age AS VARIANT), 'city', CAST(node_1.city AS VARIANT), 'country', CAST(node_1.country AS VARIANT), 'email', CAST(node_1.email_address AS VARIANT), 'is_active', CAST(node_1.is_active AS VARIANT), 'name', CAST(node_1.full_name AS VARIANT), 'registration_date', CAST(node_1.registration_date AS VARIANT), 'user_id', CAST(node_1.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(node_2.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(node_2.age AS VARIANT), 'city', CAST(node_2.city AS VARIANT), 'country', CAST(node_2.country AS VARIANT), 'email', CAST(node_2.email_address AS VARIANT), 'is_active', CAST(node_2.is_active AS VARIANT), 'name', CAST(node_2.full_name AS VARIANT), 'registration_date', CAST(node_2.registration_date AS VARIANT), 'user_id', CAST(node_2.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(rel.follow_id AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST(rel.follower_id AS STRING), '->', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST(rel.follower_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST(rel.follow_date AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel_2.follow_id IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(rel_2.follow_id AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST(rel_2.follower_id AS STRING), '->', CAST(rel_2.followed_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST(rel_2.follower_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST(rel_2.followed_id AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST(rel_2.follow_date AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_rel_values,
        array(named_struct('_1', start_node.user_id, '_2', start_node.age, '_3', start_node.city, '_4', start_node.country, '_5', start_node.email_address, '_6', start_node.is_active, '_7', start_node.full_name, '_8', start_node.registration_date, '_9', start_node.user_id), named_struct('_1', node_1.user_id, '_2', node_1.age, '_3', node_1.city, '_4', node_1.country, '_5', node_1.email_address, '_6', node_1.is_active, '_7', node_1.full_name, '_8', node_1.registration_date, '_9', node_1.user_id), named_struct('_1', node_2.user_id, '_2', node_2.age, '_3', node_2.city, '_4', node_2.country, '_5', node_2.email_address, '_6', node_2.is_active, '_7', node_2.full_name, '_8', node_2.registration_date, '_9', node_2.user_id)) as path_node_tuples,
        array(named_struct('_1', rel.follower_id, '_2', rel.followed_id, '_3', rel.follow_id, '_4', rel.follow_date), named_struct('_1', rel_2.follower_id, '_2', rel_2.followed_id, '_3', rel_2.follow_id, '_4', rel_2.follow_date)) as path_rel_tuples,
        array(rel.follow_id, rel_2.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users_test AS node_2 ON rel_2.followed_id = node_2.user_id
    WHERE (start_node.user_id = 1) AND NOT (rel.follow_id = rel_2.follow_id)
), 
with_w2 AS (
SELECT 
      v0.user_id AS `v4__user_id`, 
      v0.full_name AS `p2_v4_name`, 
      v2.user_id AS `v5__user_id`, 
      v2.full_name AS `p2_v5_name`, 
      v1.hop_count AS `v6`, 
      concat(array(named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id)), filter(v1.path_node_tuples, (__x, __i) -> __i > 0)) AS `v7`, 
      v1.path_rel_tuples AS `v8`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
WHERE (v0.user_id = 1 AND v1.hop_count = 2)
)
SELECT 
      w2.p2_v4_name AS `u1.name`, 
      w2.p2_v5_name AS `u2.name`, 
      w2.v6 AS `hops`, 
      array_size(w2.v7) AS `node_count`, 
      array_size(w2.v8) AS `rel_count`
FROM with_w2 AS w2

-- column u1.name: Value [("u1.name", "u1.name")]
-- column u2.name: Value [("u2.name", "u2.name")]
-- column hops: Value [("hops", "hops")]
-- column node_count: Value [("node_count", "node_count")]
-- column rel_count: Value [("rel_count", "rel_count")]