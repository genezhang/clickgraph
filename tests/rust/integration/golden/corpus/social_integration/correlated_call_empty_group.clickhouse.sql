WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1] AS __cg_element, arrayEnumerate([1]) AS __cg_position
), 
with_w2 AS (
SELECT 
      w1.v0 AS "v0", 
      row_number() OVER () AS "v5", 
      w1.__o0 AS "__o0"
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v0 AS "v6", 
      v5 AS "v7", 
      w2.__o0 AS "__o0"
FROM with_w2 AS w2
), 
optional_o4 AS (
SELECT 
      v8.user_id AS "v8__user_id", 
      v8.user_id AS "p2_v8_user_id"
FROM test_integration.users_test AS v8
WHERE v8.user_id > 99
), 
with_w5 AS (
SELECT 
      count(o4.v8__user_id) AS "v9", 
      w3.v6 AS "v10", 
      w3.v7 AS "v11"
FROM with_w3 AS w3
LEFT JOIN optional_o4 AS o4 ON 1 = 1
GROUP BY w3.v6, w3.v7
), 
with_w6 AS (
SELECT 
      w5.v9 AS "v12", 
      w5.v10 AS "v13"
FROM with_w5 AS w5
)
SELECT 
      w6.v13 AS "x", 
      w6.v12 AS "c"
FROM with_w6 AS w6

-- column x: Value [("x", "x")]
-- column c: Value [("c", "c")]