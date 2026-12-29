WITH RECURSIVE vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        end_node.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, end_node.user_id) as path_nodes,
        array(to_variant_object(map('elementId', CAST(concat('User:', CAST(start_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(start_node.age AS VARIANT), 'city', CAST(start_node.city AS VARIANT), 'country', CAST(start_node.country AS VARIANT), 'email', CAST(start_node.email_address AS VARIANT), 'is_active', CAST(start_node.is_active AS VARIANT), 'name', CAST(start_node.full_name AS VARIANT), 'registration_date', CAST(start_node.registration_date AS VARIANT), 'user_id', CAST(start_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(end_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(end_node.age AS VARIANT), 'city', CAST(end_node.city AS VARIANT), 'country', CAST(end_node.country AS VARIANT), 'email', CAST(end_node.email_address AS VARIANT), 'is_active', CAST(end_node.is_active AS VARIANT), 'name', CAST(end_node.full_name AS VARIANT), 'registration_date', CAST(end_node.registration_date AS VARIANT), 'user_id', CAST(end_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_node_values,
        array(to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(rel.follow_id AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST(rel.follower_id AS STRING), '->', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST(rel.follower_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST(rel.follow_date AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) as path_rel_values,
        array(rel.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS end_node ON rel.followed_id = end_node.user_id
    UNION ALL
    SELECT
        vp.start_id,
        end_node.user_id as end_id,
        vp.hop_count + 1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        concat(vp.path_nodes, array(end_node.user_id)) as path_nodes,
        concat(vp.path_node_values, array(to_variant_object(map('elementId', CAST(concat('User:', CAST(end_node.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(end_node.age AS VARIANT), 'city', CAST(end_node.city AS VARIANT), 'country', CAST(end_node.country AS VARIANT), 'email', CAST(end_node.email_address AS VARIANT), 'is_active', CAST(end_node.is_active AS VARIANT), 'name', CAST(end_node.full_name AS VARIANT), 'registration_date', CAST(end_node.registration_date AS VARIANT), 'user_id', CAST(end_node.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))))) as path_node_values,
        concat(vp.path_rel_values, array(to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(rel.follow_id AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST(rel.follower_id AS STRING), '->', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST(rel.follower_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST(rel.followed_id AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST(rel.follow_date AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))))) as path_rel_values,
        concat(vp.path_edges, array(rel.follow_id)) as path_edges
    FROM vlp_v1_path vp
    JOIN test_integration.user_follows_test AS rel ON vp.end_id = rel.follower_id
    JOIN test_integration.users_test AS end_node ON rel.followed_id = end_node.user_id
    WHERE vp.hop_count < 3
      AND NOT array_contains(vp.path_edges, rel.follow_id)
), 
with_w2 AS (
SELECT 
      any_value(v0.user_id, true) AS `v0__user_id`, 
      any_value(v0.age, true) AS `p2_v0_age`, 
      any_value(v0.city, true) AS `p2_v0_city`, 
      any_value(v0.country, true) AS `p2_v0_country`, 
      any_value(v0.email_address, true) AS `p2_v0_email`, 
      any_value(v0.is_active, true) AS `p2_v0_is_active`, 
      any_value(v0.full_name, true) AS `p2_v0_name`, 
      any_value(v0.registration_date, true) AS `p2_v0_registration_date`, 
      any_value(v0.user_id, true) AS `p2_v0_user_id`, 
      any_value(v2.user_id, true) AS `v2__user_id`, 
      any_value(v2.age, true) AS `p2_v2_age`, 
      any_value(v2.city, true) AS `p2_v2_city`, 
      any_value(v2.country, true) AS `p2_v2_country`, 
      any_value(v2.email_address, true) AS `p2_v2_email`, 
      any_value(v2.is_active, true) AS `p2_v2_is_active`, 
      any_value(v2.full_name, true) AS `p2_v2_name`, 
      any_value(v2.registration_date, true) AS `p2_v2_registration_date`, 
      any_value(v2.user_id, true) AS `p2_v2_user_id`, 
      any_value(v1.start_id, true) AS `v1__start_id`, 
      any_value(v1.end_id, true) AS `v1__end_id`, 
      any_value(v1.hop_count, true) AS `v1__hop_count`, 
      any_value(v1.path_nodes, true) AS `v1__path_nodes`, 
      any_value(v1.path_edges, true) AS `v1__path_edges`, 
      any_value(v1.path_node_values, true) AS `v1__path_node_values`, 
      any_value(v1.path_rel_values, true) AS `v1__path_rel_values`, 
      concat(array(concat('User', ':', CAST(v0.user_id AS STRING))), transform(v1.path_edges, __x -> concat('FOLLOWS:User:User:', CAST(__x AS STRING)))) AS `v4__k0`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
GROUP BY concat(array(concat('User', ':', CAST(v0.user_id AS STRING))), transform(v1.path_edges, __x -> concat('FOLLOWS:User:User:', CAST(__x AS STRING))))
)
SELECT 
      concat(array(to_variant_object(map('elementId', CAST(concat('User:', CAST(w2.v0__user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(w2.p2_v0_age AS VARIANT), 'city', CAST(w2.p2_v0_city AS VARIANT), 'country', CAST(w2.p2_v0_country AS VARIANT), 'email', CAST(w2.p2_v0_email AS VARIANT), 'is_active', CAST(w2.p2_v0_is_active AS VARIANT), 'name', CAST(w2.p2_v0_name AS VARIANT), 'registration_date', CAST(w2.p2_v0_registration_date AS VARIANT), 'user_id', CAST(w2.p2_v0_user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))), flatten(transform(w2.v1__path_rel_values, (__r, __i) -> array(__r, element_at(filter(w2.v1__path_node_values, (__x, __i) -> __i > 0), __i + 1))))) AS `p`
FROM with_w2 AS w2

-- column p: Graph(Path) [("p", "p")]