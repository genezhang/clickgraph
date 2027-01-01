WITH vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.user_id, node_1.user_id] as path_nodes,
        [map('elementId', CAST(concat('User:', toString(start_node.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(start_node.age, 'Dynamic'), 'city', CAST(start_node.city, 'Dynamic'), 'country', CAST(start_node.country, 'Dynamic'), 'email', CAST(start_node.email_address, 'Dynamic'), 'is_active', CAST(start_node.is_active, 'Dynamic'), 'name', CAST(start_node.full_name, 'Dynamic'), 'registration_date', CAST(start_node.registration_date, 'Dynamic'), 'user_id', CAST(start_node.user_id, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('User:', toString(node_1.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(node_1.age, 'Dynamic'), 'city', CAST(node_1.city, 'Dynamic'), 'country', CAST(node_1.country, 'Dynamic'), 'email', CAST(node_1.email_address, 'Dynamic'), 'is_active', CAST(node_1.is_active, 'Dynamic'), 'name', CAST(node_1.full_name, 'Dynamic'), 'registration_date', CAST(node_1.registration_date, 'Dynamic'), 'user_id', CAST(node_1.user_id, 'Dynamic'))), 'Dynamic'))] as path_node_values,
        [map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(rel.follow_id), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(rel.follower_id), '->', toString(rel.followed_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(rel.follower_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(rel.followed_id), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(rel.follow_date, 'Dynamic'))), 'Dynamic'))] as path_rel_values,
        [rel.follow_id] as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.user_id, node_1.user_id, node_2.user_id] as path_nodes,
        [map('elementId', CAST(concat('User:', toString(start_node.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(start_node.age, 'Dynamic'), 'city', CAST(start_node.city, 'Dynamic'), 'country', CAST(start_node.country, 'Dynamic'), 'email', CAST(start_node.email_address, 'Dynamic'), 'is_active', CAST(start_node.is_active, 'Dynamic'), 'name', CAST(start_node.full_name, 'Dynamic'), 'registration_date', CAST(start_node.registration_date, 'Dynamic'), 'user_id', CAST(start_node.user_id, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('User:', toString(node_1.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(node_1.age, 'Dynamic'), 'city', CAST(node_1.city, 'Dynamic'), 'country', CAST(node_1.country, 'Dynamic'), 'email', CAST(node_1.email_address, 'Dynamic'), 'is_active', CAST(node_1.is_active, 'Dynamic'), 'name', CAST(node_1.full_name, 'Dynamic'), 'registration_date', CAST(node_1.registration_date, 'Dynamic'), 'user_id', CAST(node_1.user_id, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('User:', toString(node_2.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(node_2.age, 'Dynamic'), 'city', CAST(node_2.city, 'Dynamic'), 'country', CAST(node_2.country, 'Dynamic'), 'email', CAST(node_2.email_address, 'Dynamic'), 'is_active', CAST(node_2.is_active, 'Dynamic'), 'name', CAST(node_2.full_name, 'Dynamic'), 'registration_date', CAST(node_2.registration_date, 'Dynamic'), 'user_id', CAST(node_2.user_id, 'Dynamic'))), 'Dynamic'))] as path_node_values,
        [map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel.follow_id IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(rel.follow_id), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(rel.follower_id), '->', toString(rel.followed_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(rel.follower_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(rel.followed_id), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(rel.follow_date, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN rel_2.follow_id IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(rel_2.follow_id), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(rel_2.follower_id), '->', toString(rel_2.followed_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(rel_2.follower_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(rel_2.followed_id), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(rel_2.follow_date, 'Dynamic'))), 'Dynamic'))] as path_rel_values,
        [rel.follow_id, rel_2.follow_id] as path_edges
    FROM test_integration.users_test AS start_node
    JOIN test_integration.user_follows_test AS rel ON start_node.user_id = rel.follower_id
    JOIN test_integration.users_test AS node_1 ON rel.followed_id = node_1.user_id
    JOIN test_integration.user_follows_test AS rel_2 ON node_1.user_id = rel_2.follower_id
    JOIN test_integration.users_test AS node_2 ON rel_2.followed_id = node_2.user_id
    WHERE NOT (rel.follow_id = rel_2.follow_id)
)
SELECT 
      arrayConcat([map('elementId', CAST(concat('User:', toString(v0.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(v0.age, 'Dynamic'), 'city', CAST(v0.city, 'Dynamic'), 'country', CAST(v0.country, 'Dynamic'), 'email', CAST(v0.email_address, 'Dynamic'), 'is_active', CAST(v0.is_active, 'Dynamic'), 'name', CAST(v0.full_name, 'Dynamic'), 'registration_date', CAST(v0.registration_date, 'Dynamic'), 'user_id', CAST(v0.user_id, 'Dynamic'))), 'Dynamic'))], arrayFlatten(arrayMap((__r, __n) -> [__r, __n], v1.path_rel_values, arraySlice(v1.path_node_values, 2)))) AS "p"
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id

-- column p: Graph(Path) [("p", "p")]