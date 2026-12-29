WITH subquery_s1 AS (
SELECT 
      v1.follower_id AS "v0__user_id", 
      arrayMap(t -> t.1, groupArray(tuple(tuple(v2.user_id, v2.age, v2.city, v2.country, v2.email_address, v2.is_active, v2.full_name, v2.registration_date, v2.user_id)))) AS "__value"
FROM test_integration.user_follows_test AS v1
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v1.follower_id
)
SELECT 
      count(s1.__value) AS "c"
FROM test_integration.users_test AS v0
LEFT JOIN subquery_s1 AS s1 ON v0.user_id = s1.v0__user_id

-- column c: Value [("c", "c")]