WITH with_w1 AS (
SELECT 
      transform(array(named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id), named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id)), __cg_e -> CASE WHEN isnull((__cg_e)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((__cg_e)._2 AS VARIANT), 'city', CAST((__cg_e)._3 AS VARIANT), 'country', CAST((__cg_e)._4 AS VARIANT), 'email', CAST((__cg_e)._5 AS VARIANT), 'is_active', CAST((__cg_e)._6 AS VARIANT), 'name', CAST((__cg_e)._7 AS VARIANT), 'registration_date', CAST((__cg_e)._8 AS VARIANT), 'user_id', CAST((__cg_e)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS `__cg_w1_c0`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
with_w2 AS (
SELECT 
      array(to_variant_object(map('elementId', CAST(concat('User:', CAST(v4.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(v4.age AS VARIANT), 'city', CAST(v4.city AS VARIANT), 'country', CAST(v4.country AS VARIANT), 'email', CAST(v4.email_address AS VARIANT), 'is_active', CAST(v4.is_active AS VARIANT), 'name', CAST(v4.full_name AS VARIANT), 'registration_date', CAST(v4.registration_date AS VARIANT), 'user_id', CAST(v4.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))), to_variant_object(map('elementId', CAST(concat('User:', CAST(v6.user_id AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST(v6.age AS VARIANT), 'city', CAST(v6.city AS VARIANT), 'country', CAST(v6.country AS VARIANT), 'email', CAST(v6.email_address AS VARIANT), 'is_active', CAST(v6.is_active AS VARIANT), 'name', CAST(v6.full_name AS VARIANT), 'registration_date', CAST(v6.registration_date AS VARIANT), 'user_id', CAST(v6.user_id AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) AS `__cg_w2_c0`
FROM test_integration.users_test AS v4
JOIN test_integration.user_follows_test AS v5 ON v5.follower_id = v4.user_id
JOIN test_integration.users_test AS v6 ON v5.followed_id = v6.user_id
), 
with_w3 AS (
SELECT 
      w1.__cg_w1_c0 AS `__cg_c0`
FROM with_w1 AS w1

UNION ALL
SELECT 
      w2.__cg_w2_c0 AS `__cg_c0`
FROM with_w2 AS w2
)
SELECT 
      w3.__cg_c0 AS `l`
FROM with_w3 AS w3

-- column l: Graph(List(Node)) [("l", "l")]