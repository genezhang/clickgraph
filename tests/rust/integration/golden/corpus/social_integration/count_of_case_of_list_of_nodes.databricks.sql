WITH with_w1 AS (
SELECT 
      v0.user_id AS `v3__user_id`, 
      v0.age AS `p2_v3_age`, 
      collect_list(CASE WHEN NOT isnull(v2.user_id) THEN named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id) END) AS `v4`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v0.user_id, v0.age
)
SELECT 
      count(CASE WHEN w1.p2_v3_age > 26 THEN w1.v4 END) AS `c`
FROM with_w1 AS w1

-- column c: Value [("c", "c")]