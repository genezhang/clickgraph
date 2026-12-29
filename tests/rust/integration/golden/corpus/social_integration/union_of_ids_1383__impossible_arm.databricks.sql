WITH with_w1 AS (
SELECT 
      NULL AS `__cg_w1_c0`
FROM test_integration.users_test AS v0
), 
with_w2 AS (
SELECT 
      concat('User:', CAST(v4.user_id AS STRING), '-') AS `__cg_w2_c0`
FROM test_integration.users_test AS v4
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
      w3.__cg_c0 AS `i`
FROM with_w3 AS w3

-- column i: ElementIdNumber [("i", "i")]