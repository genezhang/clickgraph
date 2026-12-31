WITH with_w1 AS (
SELECT 
      transform(array(named_struct('_1', v1.follower_id, '_2', v1.followed_id, '_3', v1.follow_id, '_4', v1.follow_date)), __cg_e -> CASE WHEN isnull((__cg_e)._3) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN (__cg_e)._3 IS NULL THEN '\\N' ELSE replace(replace(replace(CAST((__cg_e)._3 AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST((__cg_e)._1 AS STRING), '->', CAST((__cg_e)._2 AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST((__cg_e)._1 AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST((__cg_e)._2 AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST((__cg_e)._4 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END) AS `__cg_w1_c0`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
), 
with_w2 AS (
SELECT 
      array(to_variant_object(map('elementId', CAST(concat('FOLLOWS:', concat(CASE WHEN v5.follow_id IS NULL THEN '\\N' ELSE replace(replace(replace(CAST(v5.follow_id AS STRING), '\\', '\\\\'), ':', '\\:'), '|', '\\|') END), ':', CAST(v5.follower_id AS STRING), '->', CAST(v5.followed_id AS STRING), '-') AS VARIANT), 'startNodeElementId', CAST(concat('User:', CAST(v5.follower_id AS STRING), '-') AS VARIANT), 'endNodeElementId', CAST(concat('User:', CAST(v5.followed_id AS STRING), '-') AS VARIANT), 'type', CAST('FOLLOWS' AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('follow_date', CAST(v5.follow_date AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT)))) AS `__cg_w2_c0`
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

-- column l: Graph(List(Relationship)) [("l", "l")]