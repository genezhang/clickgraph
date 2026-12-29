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
      arrayConcat(groupArrayIf(tuple(o1.v2__user_id, o1.p2_v2_age, o1.p2_v2_city, o1.p2_v2_country, o1.p2_v2_email, o1.p2_v2_is_active, o1.p2_v2_name, o1.p2_v2_registration_date, o1.p2_v2_user_id), NOT isNull(o1.v2__user_id)), [tuple(v0.user_id, any(v0.age), any(v0.city), any(v0.country), any(v0.email_address), any(v0.is_active), any(v0.full_name), any(v0.registration_date), any(v0.user_id))]) AS "v4"
FROM test_integration.users_test AS v0
LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id
GROUP BY v0.user_id
)
SELECT 
      arrayMap(v5 -> tupleElement(v5, 9), w2.v4) AS "ids"
FROM with_w2 AS w2

-- column ids: Value [("ids", "ids")]