WITH with_w1 AS (
SELECT 
      v0.user_id AS "v0__user_id", 
      v0.country AS "p2_v0_country", 
      row_number() OVER () AS "__cg_row"
FROM test_integration.users_test AS v0
), 
with_w2 AS (
SELECT 
      w1.v0__user_id AS "v0__user_id", 
      w1.p2_v0_country AS "p2_v0_country", 
      __cg_element AS "v1", 
      w1.__cg_row AS "__o0", 
      __cg_position AS "__o1"
FROM with_w1 AS w1
ARRAY JOIN [1, 2] AS __cg_element, arrayEnumerate([1, 2]) AS __cg_position
), 
with_w3 AS (
SELECT 
      w2.p2_v0_country AS "v2", 
      arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w2.__o1, w2.v1), NOT isNull(w2.v1)))) AS "__cg_list", 
      w2.__o0 AS "__cg_row"
FROM with_w2 AS w2
GROUP BY w2.p2_v0_country, w2.__o0
), 
with_w4 AS (
SELECT 
      w3.v2 AS "v2", 
      arrayFlatten(arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w3.__cg_row, w3.__cg_list), true)))) AS "v3"
FROM with_w3 AS w3
GROUP BY w3.v2
)
SELECT 
      w4.v2 AS "g", 
      w4.v3 AS "c"
FROM with_w4 AS w4

-- column g: Value [("g", "g")]
-- column c: Value [("c", "c")]