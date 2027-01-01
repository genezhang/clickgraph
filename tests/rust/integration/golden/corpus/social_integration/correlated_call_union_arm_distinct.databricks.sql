WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(1, 1)) AS __cg_position, __cg_element
), 
with_w2 AS (
SELECT 
      w1.v0 AS `v0`, 
      row_number() OVER () AS `v3`, 
      w1.__o0 AS `__o0`
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v0 AS `v4`, 
      v3 AS `v5`, 
      w2.__o0 AS `__o0`
FROM with_w2 AS w2
), 
with_w4 AS (
SELECT DISTINCT 
      5 AS `__cg_w4_c0`, 
      w3.v5 AS `__cg_w4_c1`
FROM with_w3 AS w3
), 
with_w5 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(1, 1)) AS __cg_position, __cg_element
), 
with_w6 AS (
SELECT 
      w5.v0 AS `v0`, 
      row_number() OVER () AS `v3`, 
      w5.__o0 AS `__o0`
FROM with_w5 AS w5
), 
with_w7 AS (
SELECT 
      w6.v0 AS `v8`, 
      v3 AS `v9`, 
      w6.__o0 AS `__o0`
FROM with_w6 AS w6
), 
with_w8 AS (
SELECT 
      6 AS `__cg_w8_c0`, 
      w7.v9 AS `__cg_w8_c1`, 
      w7.__o0 AS `__cg_w8_o0`
FROM with_w7 AS w7
), 
with_w9 AS (
SELECT 
      w4.__cg_w4_c0 AS `__cg_c0`, 
      w4.__cg_w4_c1 AS `__cg_c1`, 
      0 AS `__cg_arm`, 
      0 AS `__cg_row`
FROM with_w4 AS w4

UNION ALL
SELECT 
      w8.__cg_w8_c0 AS `__cg_c0`, 
      w8.__cg_w8_c1 AS `__cg_c1`, 
      1 AS `__cg_arm`, 
      row_number() OVER (ORDER BY w8.__cg_w8_o0 ASC NULLS LAST) AS `__cg_row`
FROM with_w8 AS w8
), 
with_call_union_10 AS (
SELECT 
      w9.__cg_c0 AS `c`, 
      w9.__cg_c1 AS `__cg_call_row`
FROM with_w9 AS w9
ORDER BY w9.__cg_arm ASC NULLS LAST, w9.__cg_row ASC NULLS LAST
), 
with_w11 AS (
SELECT 
      call_union_10.c AS `v12`
FROM with_call_union_10 AS call_union_10
)
SELECT 
      w11.v12 AS `c`
FROM with_w11 AS w11

-- column c: Value [("c", "c")]