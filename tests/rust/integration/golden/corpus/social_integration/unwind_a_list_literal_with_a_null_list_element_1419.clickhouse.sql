WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [CAST([1, 2] AS Dynamic), CAST([3] AS Dynamic), CAST(NULL AS Dynamic)] AS __cg_element, arrayEnumerate([CAST([1, 2] AS Dynamic), CAST([3] AS Dynamic), CAST(NULL AS Dynamic)]) AS __cg_position
)
SELECT 
      w1.v0 AS "l"
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC

-- column l: Value [("l", "l")]