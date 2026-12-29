WITH with_w1 AS (
SELECT 
      v0.user_id AS "v0__user_id", 
      row_number() OVER () AS "__cg_row"
FROM test_integration.users_test AS v0
), 
with_w2 AS (
SELECT 
      w1.v0__user_id AS "v0__user_id", 
      __cg_element AS "v1", 
      w1.__cg_row AS "__o0", 
      __cg_position AS "__o1"
FROM with_w1 AS w1
ARRAY JOIN [1, 2] AS __cg_element, arrayEnumerate([1, 2]) AS __cg_position
), 
with_w3 AS (
SELECT 
      arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w2.__o1, w2.v1), NOT isNull(w2.v1)))) AS "__cg_list", 
      w2.__o0 AS "__cg_row"
FROM with_w2 AS w2
GROUP BY w2.__o0
)
SELECT 
      arrayFlatten(arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((w3.__cg_row, w3.__cg_list), true)))) AS "c"
FROM with_w3 AS w3

-- column c: Value [("c", "c")]