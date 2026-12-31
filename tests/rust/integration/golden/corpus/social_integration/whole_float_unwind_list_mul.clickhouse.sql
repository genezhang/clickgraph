WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1e18] AS __cg_element, arrayEnumerate([1e18]) AS __cg_position
)
SELECT 
      w1.v0 * 100 AS "v"
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC

-- column v: Value [("v", "v")]