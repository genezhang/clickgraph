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
      collect_list(CASE WHEN NOT isnull(o1.v2__user_id) THEN named_struct('_1', o1.v2__user_id, '_2', o1.p2_v2_age, '_3', o1.p2_v2_city, '_4', o1.p2_v2_country, '_5', o1.p2_v2_email, '_6', o1.p2_v2_is_active, '_7', o1.p2_v2_name, '_8', o1.p2_v2_registration_date, '_9', o1.p2_v2_user_id) END) AS `v4`
FROM test_integration.users_test AS v0
LEFT JOIN optional_o1 AS o1 ON v0.user_id = o1.v0__user_id
GROUP BY v0.user_id
)
SELECT 
      transform(min_by(w2.v4, CASE WHEN true THEN transform(w2.v4, __cg_e -> named_struct('_1', concat('User', ':', CAST((__cg_e)._1 AS STRING)), '_2', to_json(named_struct('_1', CAST((__cg_e)._2 AS STRING), '_2', CAST((__cg_e)._3 AS STRING), '_3', CAST((__cg_e)._4 AS STRING), '_4', CAST((__cg_e)._5 AS STRING), '_5', CAST((__cg_e)._6 AS STRING), '_6', CAST((__cg_e)._7 AS STRING), '_7', CAST((__cg_e)._8 AS STRING), '_8', CAST((__cg_e)._9 AS STRING)), map('ignoreNullFields', 'false')))) END), __cg_e -> CASE WHEN isnull((__cg_e)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e)._2 AS VARIANT), 'city', CAST((__cg_e)._3 AS VARIANT), 'country', CAST((__cg_e)._4 AS VARIANT), 'email', CAST((__cg_e)._5 AS VARIANT), 'is_active', CAST((__cg_e)._6 AS VARIANT), 'name', CAST((__cg_e)._7 AS VARIANT), 'registration_date', CAST((__cg_e)._8 AS VARIANT), 'user_id', CAST((__cg_e)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS `mn`, 
      transform(max_by(w2.v4, CASE WHEN true THEN transform(w2.v4, __cg_e -> named_struct('_1', concat('User', ':', CAST((__cg_e)._1 AS STRING)), '_2', to_json(named_struct('_1', CAST((__cg_e)._2 AS STRING), '_2', CAST((__cg_e)._3 AS STRING), '_3', CAST((__cg_e)._4 AS STRING), '_4', CAST((__cg_e)._5 AS STRING), '_5', CAST((__cg_e)._6 AS STRING), '_6', CAST((__cg_e)._7 AS STRING), '_7', CAST((__cg_e)._8 AS STRING), '_8', CAST((__cg_e)._9 AS STRING)), map('ignoreNullFields', 'false')))) END), __cg_e -> CASE WHEN isnull((__cg_e)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e)._2 AS VARIANT), 'city', CAST((__cg_e)._3 AS VARIANT), 'country', CAST((__cg_e)._4 AS VARIANT), 'email', CAST((__cg_e)._5 AS VARIANT), 'is_active', CAST((__cg_e)._6 AS VARIANT), 'name', CAST((__cg_e)._7 AS VARIANT), 'registration_date', CAST((__cg_e)._8 AS VARIANT), 'user_id', CAST((__cg_e)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS `mx`
FROM with_w2 AS w2

-- column mn: Graph(List(Node)) [("mn", "mn")]
-- column mx: Graph(List(Node)) [("mx", "mx")]