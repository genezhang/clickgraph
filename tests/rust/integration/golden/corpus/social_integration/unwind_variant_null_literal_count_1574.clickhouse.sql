WITH with_w1 AS (
SELECT 
      CAST(__cg_element AS Dynamic) AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1, 'a', NULL] AS __cg_element, arrayEnumerate([1, 'a', NULL]) AS __cg_position
)
SELECT 
      countIf(NOT isNull(w1.v0)) AS "c", 
      count(*) AS "t"
FROM with_w1 AS w1

-- column c: Value [("c", "c")]
-- column t: Value [("t", "t")]