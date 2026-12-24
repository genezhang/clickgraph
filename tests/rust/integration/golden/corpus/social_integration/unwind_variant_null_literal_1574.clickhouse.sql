WITH with_w1 AS (
SELECT 
      CAST(__cg_element AS Dynamic) AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1, 'a', NULL] AS __cg_element, arrayEnumerate([1, 'a', NULL]) AS __cg_position
)
SELECT 
      w1.v0 AS "x"
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC

-- column x: Value [("x", "x")]