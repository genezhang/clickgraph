WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1, 1] AS __cg_element, arrayEnumerate([1, 1]) AS __cg_position
), 
with_w2 AS (
SELECT 
      w1.v0 AS "v0", 
      row_number() OVER () AS "v6", 
      w1.__o0 AS "__o0"
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v0 AS "v7", 
      v6 AS "v8", 
      w2.__o0 AS "__o0"
FROM with_w2 AS w2
), 
with_w4 AS (
SELECT 
      w3.v7 AS "v7", 
      w3.v8 AS "v8", 
      row_number() OVER (ORDER BY w3.__o0 ASC) AS "__cg_row"
FROM with_w3 AS w3
), 
with_w5 AS (
SELECT 
      w4.v7 AS "v7", 
      w4.v8 AS "v8", 
      __cg_element AS "v9", 
      w4.__cg_row AS "__o0", 
      __cg_position AS "__o1"
FROM with_w4 AS w4
ARRAY JOIN [1, 2] AS __cg_element, arrayEnumerate([1, 2]) AS __cg_position
), 
with_w6 AS (
SELECT 
      w5.v9 AS "v10", 
      count(*) AS "v11", 
      w5.v7 AS "v12", 
      w5.v8 AS "v13"
FROM with_w5 AS w5
GROUP BY w5.v9, w5.v7, w5.v8
), 
with_w7 AS (
SELECT 
      w6.v10 AS "v14", 
      w6.v11 AS "v15", 
      w6.v12 AS "v16"
FROM with_w6 AS w6
)
SELECT 
      w7.v16 AS "x", 
      w7.v14 AS "y", 
      w7.v15 AS "c"
FROM with_w7 AS w7

-- column x: Value [("x", "x")]
-- column y: Value [("y", "y")]
-- column c: Value [("c", "c")]