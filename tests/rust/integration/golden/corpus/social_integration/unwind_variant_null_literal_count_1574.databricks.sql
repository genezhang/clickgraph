WITH with_w1 AS (
SELECT 
      CAST(__cg_element AS VARIANT) AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(1, 'a', NULL)) AS __cg_position, __cg_element
)
SELECT 
      count_if(NOT isnull(w1.v0)) AS `c`, 
      count(*) AS `t`
FROM with_w1 AS w1

-- column c: Value [("c", "c")]
-- column t: Value [("t", "t")]