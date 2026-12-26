WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array('héllo')) AS __cg_position, __cg_element
)
SELECT 
      length(w1.v0) AS `n`
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC NULLS LAST

-- column n: Value [("n", "n")]