WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(element_at(transform(array(named_struct('s', 1, 'e', 4, 't', 1)), __cg_r -> CASE WHEN (__cg_r.t > 0 AND __cg_r.s > __cg_r.e) OR (__cg_r.t < 0 AND __cg_r.s < __cg_r.e) THEN array() ELSE sequence(__cg_r.s, __cg_r.e, __cg_r.t) END), 1)) AS __cg_position, __cg_element
)
SELECT 
      div(w1.v0, 2) AS `v`
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC NULLS LAST

-- column v: Value [("v", "v")]