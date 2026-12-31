WITH with_w1 AS (
SELECT 
      arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1)), NULL, CAST(map('elementId', CAST(concat('User:', toString(tupleElement(__cg_e, 1)), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(tupleElement(__cg_e, 2), 'Dynamic'), 'city', CAST(tupleElement(__cg_e, 3), 'Dynamic'), 'country', CAST(tupleElement(__cg_e, 4), 'Dynamic'), 'email', CAST(tupleElement(__cg_e, 5), 'Dynamic'), 'is_active', CAST(tupleElement(__cg_e, 6), 'Dynamic'), 'name', CAST(tupleElement(__cg_e, 7), 'Dynamic'), 'registration_date', CAST(tupleElement(__cg_e, 8), 'Dynamic'), 'user_id', CAST(tupleElement(__cg_e, 9), 'Dynamic'))), 'Dynamic')), 'Dynamic')), [tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), tuple(v2.user_id, v2.age, v2.city, v2.country, v2.email_address, v2.is_active, v2.full_name, v2.registration_date, v2.user_id)]) AS "__cg_w1_c0"
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
with_w2 AS (
SELECT 
      [map('elementId', CAST(concat('User:', toString(v4.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(v4.age, 'Dynamic'), 'city', CAST(v4.city, 'Dynamic'), 'country', CAST(v4.country, 'Dynamic'), 'email', CAST(v4.email_address, 'Dynamic'), 'is_active', CAST(v4.is_active, 'Dynamic'), 'name', CAST(v4.full_name, 'Dynamic'), 'registration_date', CAST(v4.registration_date, 'Dynamic'), 'user_id', CAST(v4.user_id, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('User:', toString(v6.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(v6.age, 'Dynamic'), 'city', CAST(v6.city, 'Dynamic'), 'country', CAST(v6.country, 'Dynamic'), 'email', CAST(v6.email_address, 'Dynamic'), 'is_active', CAST(v6.is_active, 'Dynamic'), 'name', CAST(v6.full_name, 'Dynamic'), 'registration_date', CAST(v6.registration_date, 'Dynamic'), 'user_id', CAST(v6.user_id, 'Dynamic'))), 'Dynamic'))] AS "__cg_w2_c0"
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

-- column l: Graph(List(Node)) [("l", "l")]