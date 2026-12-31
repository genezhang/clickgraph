WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(1, 2)) AS __cg_position, __cg_element
), 
with_w2 AS (
SELECT 
      w1.v0 AS `v1`, 
      w1.__o0 AS `__o0`
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v1 AS `__cg_w3_c0`, 
      w2.__o0 AS `__cg_w3_o0`
FROM with_w2 AS w2
), 
with_w4 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(1, 2)) AS __cg_position, __cg_element
), 
with_w5 AS (
SELECT 
      w4.v0 AS `v3`, 
      w4.__o0 AS `__o0`
FROM with_w4 AS w4
), 
with_w6 AS (
SELECT 
      w5.v3 + 10 AS `__cg_w6_c0`, 
      w5.__o0 AS `__cg_w6_o0`
FROM with_w5 AS w5
), 
with_w7 AS (
SELECT 
      w3.__cg_w3_c0 AS `__cg_c0`, 
      0 AS `__cg_arm`, 
      row_number() OVER (ORDER BY w3.__cg_w3_o0 ASC NULLS LAST) AS `__cg_row`
FROM with_w3 AS w3

UNION ALL
SELECT 
      w6.__cg_w6_c0 AS `__cg_c0`, 
      1 AS `__cg_arm`, 
      row_number() OVER (ORDER BY w6.__cg_w6_o0 ASC NULLS LAST) AS `__cg_row`
FROM with_w6 AS w6
), 
with_call_union_8 AS (
SELECT 
      w7.__cg_c0 AS `y`
FROM with_w7 AS w7
ORDER BY w7.__cg_arm ASC NULLS LAST, w7.__cg_row ASC NULLS LAST
)
SELECT 
      call_union_8.y AS `y`
FROM with_call_union_8 AS call_union_8

-- column y: Value [("y", "y")]