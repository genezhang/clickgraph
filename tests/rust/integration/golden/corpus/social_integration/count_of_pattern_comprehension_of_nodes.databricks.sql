WITH subquery_s1 AS (
SELECT 
      v1.follower_id AS `v0__user_id`, 
      transform(collect_list(named_struct('v', named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id))), __cg_t -> __cg_t.v) AS `__value`
FROM test_integration.user_follows_test AS v1
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v1.follower_id
)
SELECT 
      count(coalesce(s1.__value, array())) AS `c`
FROM test_integration.users_test AS v0
LEFT JOIN subquery_s1 AS s1 ON v0.user_id = s1.v0__user_id

-- column c: Value [("c", "c")]