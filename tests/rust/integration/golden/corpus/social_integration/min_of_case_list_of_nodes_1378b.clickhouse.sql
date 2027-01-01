WITH with_w1 AS (
SELECT 
      v0.user_id AS "v3__user_id", 
      v0.age AS "p2_v3_age", 
      groupArrayIf(tuple(v2.user_id, v2.age, v2.city, v2.country, v2.email_address, v2.is_active, v2.full_name, v2.registration_date, v2.user_id), NOT isNull(v2.user_id)) AS "v4"
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v0.user_id, v0.age
)
SELECT 
      CASE WHEN count(CASE WHEN CASE WHEN w1.p2_v3_age > 26 THEN false ELSE true END THEN NULL ELSE 1 END) = 0 THEN NULL ELSE arrayMap(__cg_e -> if(isNull(tupleElement(__cg_e, 1)), NULL, CAST(map('elementId', CAST(concat('User:', toString(tupleElement(__cg_e, 1)), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(tupleElement(__cg_e, 2), 'Dynamic'), 'city', CAST(tupleElement(__cg_e, 3), 'Dynamic'), 'country', CAST(tupleElement(__cg_e, 4), 'Dynamic'), 'email', CAST(tupleElement(__cg_e, 5), 'Dynamic'), 'is_active', CAST(tupleElement(__cg_e, 6), 'Dynamic'), 'name', CAST(tupleElement(__cg_e, 7), 'Dynamic'), 'registration_date', CAST(tupleElement(__cg_e, 8), 'Dynamic'), 'user_id', CAST(tupleElement(__cg_e, 9), 'Dynamic'))), 'Dynamic')), 'Dynamic')), argMinIf(CASE WHEN w1.p2_v3_age > 26 THEN w1.v4 ELSE [] END, arrayMap(__cg_e -> tuple(concat('User', ':', toString(tupleElement(__cg_e, 1))), toString(tuple(tupleElement(__cg_e, 2), tupleElement(__cg_e, 3), tupleElement(__cg_e, 4), tupleElement(__cg_e, 5), tupleElement(__cg_e, 6), tupleElement(__cg_e, 7), tupleElement(__cg_e, 8), tupleElement(__cg_e, 9)))), CASE WHEN w1.p2_v3_age > 26 THEN w1.v4 ELSE [] END), NOT CASE WHEN w1.p2_v3_age > 26 THEN false ELSE true END)) END AS "m"
FROM with_w1 AS w1

-- column m: Graph(List(Node)) [("m", "m")]