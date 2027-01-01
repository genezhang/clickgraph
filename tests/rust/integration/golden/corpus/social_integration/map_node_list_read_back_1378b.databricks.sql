WITH with_w1 AS (
SELECT 
      to_variant_object(map('bs', CAST(array(named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id), named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id)) AS VARIANT))) AS `v3`, 
      array(named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id), named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id)) AS `v3__k0`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
)
SELECT 
      transform(w1.v3__k0, __cg_e -> CASE WHEN isnull((__cg_e)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e)._2 AS VARIANT), 'city', CAST((__cg_e)._3 AS VARIANT), 'country', CAST((__cg_e)._4 AS VARIANT), 'email', CAST((__cg_e)._5 AS VARIANT), 'is_active', CAST((__cg_e)._6 AS VARIANT), 'name', CAST((__cg_e)._7 AS VARIANT), 'registration_date', CAST((__cg_e)._8 AS VARIANT), 'user_id', CAST((__cg_e)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS `l`, 
      to_variant_object(map('bs', CAST(transform(w1.v3__k0, __cg_e -> CASE WHEN isnull((__cg_e)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e)._2 AS VARIANT), 'city', CAST((__cg_e)._3 AS VARIANT), 'country', CAST((__cg_e)._4 AS VARIANT), 'email', CAST((__cg_e)._5 AS VARIANT), 'is_active', CAST((__cg_e)._6 AS VARIANT), 'name', CAST((__cg_e)._7 AS VARIANT), 'registration_date', CAST((__cg_e)._8 AS VARIANT), 'user_id', CAST((__cg_e)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS VARIANT))) AS `w`
FROM with_w1 AS w1

-- column l: Graph(List(Node)) [("l", "l")]
-- column w: Value [("w", "w")]