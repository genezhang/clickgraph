WITH with_w1 AS (
SELECT 
      concat('Post:', CAST(v0.post_id AS STRING), '-') AS `__cg_w1_c0`
FROM test_integration.posts_test AS v0
WHERE v0.post_id = 1
), 
with_w2 AS (
SELECT 
      concat('User:', CAST(v2.user_id AS STRING), '-') AS `__cg_w2_c0`
FROM test_integration.users_test AS v2
WHERE v2.user_id = 1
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
      any_value(w3.__cg_c0) AS `i`
FROM with_w3 AS w3
GROUP BY w3.__cg_c0

-- column i: ElementIdNumber [("i", "i")]