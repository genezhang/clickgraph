WITH with_w1 AS (
SELECT 
      v0.user_id AS "v3__user_id", 
      groupArrayIf(tuple(v2.user_id, v2.age, v2.city, v2.country, v2.email_address, v2.is_active, v2.full_name, v2.registration_date, v2.user_id), NOT isNull(v2.user_id)) AS "v4"
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v0.user_id
)
SELECT 
      arrayMap(__cg_e -> arrayMap(__cg_e1 -> arrayMap(__cg_e2 -> if(isNull(tupleElement(__cg_e2, 1)), NULL, CAST(map('elementId', CAST(concat('User:', toString(tupleElement(__cg_e2, 1)), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(tupleElement(__cg_e2, 2), 'Dynamic'), 'city', CAST(tupleElement(__cg_e2, 3), 'Dynamic'), 'country', CAST(tupleElement(__cg_e2, 4), 'Dynamic'), 'email', CAST(tupleElement(__cg_e2, 5), 'Dynamic'), 'is_active', CAST(tupleElement(__cg_e2, 6), 'Dynamic'), 'name', CAST(tupleElement(__cg_e2, 7), 'Dynamic'), 'registration_date', CAST(tupleElement(__cg_e2, 8), 'Dynamic'), 'user_id', CAST(tupleElement(__cg_e2, 9), 'Dynamic'))), 'Dynamic')), 'Dynamic')), __cg_e1), __cg_e), coalesce(groupArray(coalesce(groupArray(w1.v4), [])), [])) AS "x"
FROM with_w1 AS w1

-- column x: Graph(List(List(List(Node)))) [("x", "x")]