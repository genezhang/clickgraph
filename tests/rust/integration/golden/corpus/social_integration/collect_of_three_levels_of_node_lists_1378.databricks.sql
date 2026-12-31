WITH with_w1 AS (
SELECT 
      v0.user_id AS `v3__user_id`, 
      collect_list(CASE WHEN NOT isnull(v2.user_id) THEN named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id) END) AS `v4`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v0.user_id
)
SELECT 
      transform(coalesce(collect_list(coalesce(collect_list(w1.v4), array())), array()), __cg_e -> transform(__cg_e, __cg_e1 -> transform(__cg_e1, __cg_e2 -> CASE WHEN isnull((__cg_e2)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e2)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e2)._2 AS VARIANT), 'city', CAST((__cg_e2)._3 AS VARIANT), 'country', CAST((__cg_e2)._4 AS VARIANT), 'email', CAST((__cg_e2)._5 AS VARIANT), 'is_active', CAST((__cg_e2)._6 AS VARIANT), 'name', CAST((__cg_e2)._7 AS VARIANT), 'registration_date', CAST((__cg_e2)._8 AS VARIANT), 'user_id', CAST((__cg_e2)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END))) AS `x`
FROM with_w1 AS w1

-- column x: Graph(List(List(List(Node)))) [("x", "x")]