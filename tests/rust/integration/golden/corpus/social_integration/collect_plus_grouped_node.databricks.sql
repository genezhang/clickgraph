WITH optional_o1 AS (
SELECT 
      v1.follower_id AS `v0__user_id`, 
      v2.user_id AS `v2__user_id`, 
      v2.age AS `p2_v2_age`, 
      v2.city AS `p2_v2_city`, 
      v2.country AS `p2_v2_country`, 
      v2.email_address AS `p2_v2_email`, 
      v2.is_active AS `p2_v2_is_active`, 
      v2.full_name AS `p2_v2_name`, 
      v2.registration_date AS `p2_v2_registration_date`, 
      v2.user_id AS `p2_v2_user_id`
FROM test_integration.user_follows_test AS v1
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
with_w2 AS (
SELECT 
      v0.user_id AS `v3__user_id`, 
      concat(collect_list(CASE WHEN NOT isnull(o1.v2__user_id) THEN named_struct('_1', o1.v2__user_id, '_2', o1.p2_v2_age, '_3', o1.p2_v2_city, '_4', o1.p2_v2_country, '_5', o1.p2_v2_email, '_6', o1.p2_v2_is_active, '_7', o1.p2_v2_name, '_8', o1.p2_v2_registration_date, '_9', o1.p2_v2_user_id) END), array(named_struct('_1', v0.user_id, '_2', any_value(v0.age, true), '_3', any_value(v0.city, true), '_4', any_value(v0.country, true), '_5', any_value(v0.email_address, true), '_6', any_value(v0.is_active, true), '_7', any_value(v0.full_name, true), '_8', any_value(v0.registration_date, true), '_9', any_value(v0.user_id, true)))) AS `v4`
FROM test_integration.users_test AS v0
LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id
GROUP BY v0.user_id
)
SELECT 
      transform(w2.v4, v5 -> (v5)._9) AS `ids`
FROM with_w2 AS w2

-- column ids: Value [("ids", "ids")]