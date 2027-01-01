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
      transform(min_by(CASE WHEN w1.p2_v3_age > 26 THEN w1.v4 END, CASE WHEN true THEN transform(CASE WHEN w1.p2_v3_age > 26 THEN w1.v4 END, __cg_e -> named_struct('_1', concat('User', ':', CAST((__cg_e)._1 AS STRING)), '_2', to_json(named_struct('_1', CAST((__cg_e)._2 AS STRING), '_2', CAST((__cg_e)._3 AS STRING), '_3', CAST((__cg_e)._4 AS STRING), '_4', CAST((__cg_e)._5 AS STRING), '_5', CAST((__cg_e)._6 AS STRING), '_6', CAST((__cg_e)._7 AS STRING), '_7', CAST((__cg_e)._8 AS STRING), '_8', CAST((__cg_e)._9 AS STRING)), map('ignoreNullFields', 'false')))) END), __cg_e -> CASE WHEN isnull((__cg_e)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e)._2 AS VARIANT), 'city', CAST((__cg_e)._3 AS VARIANT), 'country', CAST((__cg_e)._4 AS VARIANT), 'email', CAST((__cg_e)._5 AS VARIANT), 'is_active', CAST((__cg_e)._6 AS VARIANT), 'name', CAST((__cg_e)._7 AS VARIANT), 'registration_date', CAST((__cg_e)._8 AS VARIANT), 'user_id', CAST((__cg_e)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS `m`
FROM with_w1 AS w1

-- column m: Graph(List(Node)) [("m", "m")]