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
      count(CASE WHEN CASE WHEN w1.p2_v3_age > 26 THEN false ELSE true END THEN NULL ELSE 1 END) AS "c"
FROM with_w1 AS w1

-- column c: Value [("c", "c")]