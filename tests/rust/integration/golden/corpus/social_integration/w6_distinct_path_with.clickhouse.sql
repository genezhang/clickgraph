WITH RECURSIVE vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        end_node.user_id as end_id,
        1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.user_id, end_node.user_id] as path_nodes,
        [map('elementId', CAST(concat('User:', toString(start_node.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(start_node.age, 'Dynamic'), 'city', CAST(start_node.city, 'Dynamic'), 'country', CAST(start_node.country, 'Dynamic'), 'email', CAST(start_node.email_address, 'Dynamic'), 'is_active', CAST(start_node.is_active, 'Dynamic'), 'name', CAST(start_node.full_name, 'Dynamic'), 'registration_date', CAST(start_node.registration_date, 'Dynamic'), 'user_id', CAST(start_node.user_id, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('User:', toString(end_node.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(end_node.age, 'Dynamic'), 'city', CAST(end_node.city, 'Dynamic'), 'country', CAST(end_node.country, 'Dynamic'), 'email', CAST(end_node.email_address, 'Dynamic'), 'is_active', CAST(end_node.is_active, 'Dynamic'), 'name', CAST(end_node.full_name, 'Dynamic'), 'registration_date', CAST(end_node.registration_date, 'Dynamic'), 'user_id', CAST(end_node.user_id, 'Dynamic'))), 'Dynamic'))] as path_node_values,
        [map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(rel.follow_id), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(rel.follower_id), '->', toString(rel.followed_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(rel.follower_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(rel.followed_id), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(rel.follow_date, 'Dynamic'))), 'Dynamic'))] as path_rel_values,
        [rel.follow_id] as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS end_node ON rel.followed_id = end_node.user_id
    UNION ALL
    SELECT
        vp.start_id,
        end_node.user_id as end_id,
        vp.hop_count + 1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        arrayConcat(vp.path_nodes, [end_node.user_id]) as path_nodes,
        arrayConcat(vp.path_node_values, [map('elementId', CAST(concat('User:', toString(end_node.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(end_node.age, 'Dynamic'), 'city', CAST(end_node.city, 'Dynamic'), 'country', CAST(end_node.country, 'Dynamic'), 'email', CAST(end_node.email_address, 'Dynamic'), 'is_active', CAST(end_node.is_active, 'Dynamic'), 'name', CAST(end_node.full_name, 'Dynamic'), 'registration_date', CAST(end_node.registration_date, 'Dynamic'), 'user_id', CAST(end_node.user_id, 'Dynamic'))), 'Dynamic'))]) as path_node_values,
        arrayConcat(vp.path_rel_values, [map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(rel.follow_id), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(rel.follower_id), '->', toString(rel.followed_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(rel.follower_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(rel.followed_id), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(rel.follow_date, 'Dynamic'))), 'Dynamic'))]) as path_rel_values,
        arrayConcat(vp.path_edges, [rel.follow_id]) as path_edges
    FROM vlp_v1_path vp
    JOIN test_integration.user_follows_test AS rel ON vp.end_id = rel.follower_id
    JOIN test_integration.users_test AS end_node ON rel.followed_id = end_node.user_id
    WHERE vp.hop_count < 3
      AND NOT has(vp.path_edges, rel.follow_id)
), 
with_w2 AS (
SELECT 
      v0.user_id AS "v0__user_id", 
      v0.age AS "p2_v0_age", 
      v0.city AS "p2_v0_city", 
      v0.country AS "p2_v0_country", 
      v0.email_address AS "p2_v0_email", 
      v0.is_active AS "p2_v0_is_active", 
      v0.full_name AS "p2_v0_name", 
      v0.registration_date AS "p2_v0_registration_date", 
      v0.user_id AS "p2_v0_user_id", 
      v2.user_id AS "v2__user_id", 
      v2.age AS "p2_v2_age", 
      v2.city AS "p2_v2_city", 
      v2.country AS "p2_v2_country", 
      v2.email_address AS "p2_v2_email", 
      v2.is_active AS "p2_v2_is_active", 
      v2.full_name AS "p2_v2_name", 
      v2.registration_date AS "p2_v2_registration_date", 
      v2.user_id AS "p2_v2_user_id", 
      v1.start_id AS "v1__start_id", 
      v1.end_id AS "v1__end_id", 
      v1.hop_count AS "v1__hop_count", 
      v1.path_nodes AS "v1__path_nodes", 
      v1.path_edges AS "v1__path_edges", 
      v1.path_node_values AS "v1__path_node_values", 
      v1.path_rel_values AS "v1__path_rel_values", 
      arrayConcat([concat('User', ':', toString(v0.user_id))], arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges)) AS "v4__k0"
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
LIMIT 1 BY arrayConcat([concat('User', ':', toString(v0.user_id))], arrayMap(__x -> concat('FOLLOWS:User:User:', toString(__x)), v1.path_edges))
)
SELECT 
      arrayConcat([map('elementId', CAST(concat('User:', toString(w2.v0__user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(w2.p2_v0_age, 'Dynamic'), 'city', CAST(w2.p2_v0_city, 'Dynamic'), 'country', CAST(w2.p2_v0_country, 'Dynamic'), 'email', CAST(w2.p2_v0_email, 'Dynamic'), 'is_active', CAST(w2.p2_v0_is_active, 'Dynamic'), 'name', CAST(w2.p2_v0_name, 'Dynamic'), 'registration_date', CAST(w2.p2_v0_registration_date, 'Dynamic'), 'user_id', CAST(w2.p2_v0_user_id, 'Dynamic'))), 'Dynamic'))], arrayFlatten(arrayMap((__r, __n) -> [__r, __n], w2.v1__path_rel_values, arraySlice(w2.v1__path_node_values, 2)))) AS "p"
FROM with_w2 AS w2

-- column p: Graph(Path) [("p", "p")]