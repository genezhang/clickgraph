WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(CAST(true AS VARIANT), CAST(1 AS VARIANT))) AS __cg_position, __cg_element
)
SELECT 
      w1.v0 AS `x`
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC NULLS LAST

-- column x: Value [("x", "x")]