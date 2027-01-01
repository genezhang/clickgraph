WITH optional_o1 AS (
SELECT 
      v1.follower_id AS "v0__user_id", 
      v2.user_id AS "v2__user_id", 
      v2.age AS "p2_v2_age", 
      v2.city AS "p2_v2_city", 
      v2.country AS "p2_v2_country", 
      v2.email_address AS "p2_v2_email", 
      v2.is_active AS "p2_v2_is_active", 
      v2.full_name AS "p2_v2_name", 
      v2.registration_date AS "p2_v2_registration_date", 
      v2.user_id AS "p2_v2_user_id"
FROM test_integration.user_follows_test AS v1
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
with_w2 AS (
SELECT 
      v0.user_id AS "v3__user_id", 
      groupArrayIf(tuple(o1.v2__user_id, o1.p2_v2_age, o1.p2_v2_city, o1.p2_v2_country, o1.p2_v2_email, o1.p2_v2_is_active, o1.p2_v2_name, o1.p2_v2_registration_date, o1.p2_v2_user_id), NOT isNull(o1.v2__user_id)) AS "v4"
FROM test_integration.users_test AS v0
LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id
GROUP BY v0.user_id
)
SELECT 
      CASE WHEN count(*) = 0 THEN NULL ELSE arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1)), NULL, CAST(map('elementId', CAST(concat('User:', toString(tupleElement(__cg_e, 1)), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(tupleElement(__cg_e, 2), 'Dynamic'), 'city', CAST(tupleElement(__cg_e, 3), 'Dynamic'), 'country', CAST(tupleElement(__cg_e, 4), 'Dynamic'), 'email', CAST(tupleElement(__cg_e, 5), 'Dynamic'), 'is_active', CAST(tupleElement(__cg_e, 6), 'Dynamic'), 'name', CAST(tupleElement(__cg_e, 7), 'Dynamic'), 'registration_date', CAST(tupleElement(__cg_e, 8), 'Dynamic'), 'user_id', CAST(tupleElement(__cg_e, 9), 'Dynamic'))), 'Dynamic')), 'Dynamic')), argMinIf(w2.v4, arrayMap(__cg_e -> tuple(concat('User', ':', toString(tupleElement(__cg_e, 1))), toString(tuple(tupleElement(__cg_e, 2), tupleElement(__cg_e, 3), tupleElement(__cg_e, 4), tupleElement(__cg_e, 5), tupleElement(__cg_e, 6), tupleElement(__cg_e, 7), tupleElement(__cg_e, 8), tupleElement(__cg_e, 9)))), w2.v4), true)) END AS "mn", 
      CASE WHEN count(*) = 0 THEN NULL ELSE arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1)), NULL, CAST(map('elementId', CAST(concat('User:', toString(tupleElement(__cg_e, 1)), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(tupleElement(__cg_e, 2), 'Dynamic'), 'city', CAST(tupleElement(__cg_e, 3), 'Dynamic'), 'country', CAST(tupleElement(__cg_e, 4), 'Dynamic'), 'email', CAST(tupleElement(__cg_e, 5), 'Dynamic'), 'is_active', CAST(tupleElement(__cg_e, 6), 'Dynamic'), 'name', CAST(tupleElement(__cg_e, 7), 'Dynamic'), 'registration_date', CAST(tupleElement(__cg_e, 8), 'Dynamic'), 'user_id', CAST(tupleElement(__cg_e, 9), 'Dynamic'))), 'Dynamic')), 'Dynamic')), argMaxIf(w2.v4, arrayMap(__cg_e -> tuple(concat('User', ':', toString(tupleElement(__cg_e, 1))), toString(tuple(tupleElement(__cg_e, 2), tupleElement(__cg_e, 3), tupleElement(__cg_e, 4), tupleElement(__cg_e, 5), tupleElement(__cg_e, 6), tupleElement(__cg_e, 7), tupleElement(__cg_e, 8), tupleElement(__cg_e, 9)))), w2.v4), true)) END AS "mx"
FROM with_w2 AS w2

-- column mn: Graph(List(Node)) [("mn", "mn")]
-- column mx: Graph(List(Node)) [("mx", "mx")]