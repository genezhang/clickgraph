WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1, 2, 3] AS __cg_element, arrayEnumerate([1, 2, 3]) AS __cg_position
), 
with_w2 AS (
SELECT 
      w1.v0 AS "v0", 
      row_number() OVER () AS "v4", 
      w1.__o0 AS "__o0"
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v0 AS "v5", 
      v4 AS "v6", 
      w2.__o0 AS "__o0"
FROM with_w2 AS w2
), 
with_w4 AS (
SELECT 
      w3.v5 AS "v7", 
      w3.v5 AS "v8", 
      w3.v6 AS "v9", 
      w3.v5 AS "__o0"
FROM with_w3 AS w3
ORDER BY w3.v5 DESC NULLS FIRST
LIMIT 1 BY w3.v6
), 
with_w5 AS (
SELECT 
      w4.v7 AS "v10", 
      w4.v8 AS "v11", 
      w4.__o0 AS "__o0"
FROM with_w4 AS w4
)
SELECT 
      w5.v11 AS "x", 
      w5.v10 AS "y"
FROM with_w5 AS w5
ORDER BY w5.__o0 DESC NULLS FIRST

-- column x: Value [("x", "x")]
-- column y: Value [("y", "y")]