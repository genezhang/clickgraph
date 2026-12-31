WITH with_w1 AS (
SELECT 
      arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 3)), NULL, CAST(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN tupleElement(__cg_e, 3) IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(tupleElement(__cg_e, 3)), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(tupleElement(__cg_e, 1)), '->', toString(tupleElement(__cg_e, 2)), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(tupleElement(__cg_e, 1)), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(tupleElement(__cg_e, 2)), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(tupleElement(__cg_e, 4), 'Dynamic'))), 'Dynamic')), 'Dynamic')), [tuple(v1.follower_id, v1.followed_id, v1.follow_id, v1.follow_date)]) AS "__cg_w1_c0"
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
with_w2 AS (
SELECT 
      [map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN v5.follow_id IS NULL THEN '\\N' ELSE replaceAll(replaceAll(replaceAll(toString(v5.follow_id), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', toString(v5.follower_id), '->', toString(v5.followed_id), '-'), 'Dynamic'), 'startNodeElementId', CAST(concat('User:', toString(v5.follower_id), '-'), 'Dynamic'), 'endNodeElementId', CAST(concat('User:', toString(v5.followed_id), '-'), 'Dynamic'), 'type', CAST('FOLLOWS', 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('follow_date', CAST(v5.follow_date, 'Dynamic'))), 'Dynamic'))] AS "__cg_w2_c0"
FROM test_integration.users_test AS v4
JOIN test_integration.user_follows_test AS v5 ON v5.follower_id = v4.user_id
JOIN test_integration.users_test AS v6 ON v5.followed_id = v6.user_id
), 
with_w3 AS (
SELECT 
      w1.__cg_w1_c0 AS "__cg_c0"
FROM with_w1 AS w1

UNION ALL
SELECT 
      w2.__cg_w2_c0 AS "__cg_c0"
FROM with_w2 AS w2
)
SELECT 
      w3.__cg_c0 AS "l"
FROM with_w3 AS w3

-- column l: Graph(List(Relationship)) [("l", "l")]