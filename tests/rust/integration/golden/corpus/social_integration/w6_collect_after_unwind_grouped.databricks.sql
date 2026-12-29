WITH with_w1 AS (
SELECT 
      v0.user_id AS `v0__user_id`, 
      v0.country AS `p2_v0_country`, 
      row_number() OVER (ORDER BY 1) AS `__cg_row`
FROM test_integration.users_test AS v0
), 
with_w2 AS (
SELECT 
      w1.v0__user_id AS `v0__user_id`, 
      w1.p2_v0_country AS `p2_v0_country`, 
      __cg_element AS `v1`, 
      w1.__cg_row AS `__o0`, 
      __cg_position AS `__o1`
FROM with_w1 AS w1
LATERAL VIEW posexplode(array(1, 2)) AS __cg_position, __cg_element
), 
with_w3 AS (
SELECT 
      w2.p2_v0_country AS `v2`, 
      transform(array_sort(collect_list(CASE WHEN NOT isnull(w2.v1) THEN named_struct('k', struct(w2.__o0, w2.__o1), 'v', w2.v1) END), (__cg_l, __cg_r) -> CASE WHEN __cg_l.k < __cg_r.k THEN -1 WHEN __cg_l.k > __cg_r.k THEN 1 ELSE 0 END), __cg_t -> __cg_t.v) AS `v3`
FROM with_w2 AS w2
GROUP BY w2.p2_v0_country
)
SELECT 
      w3.v2 AS `g`, 
      w3.v3 AS `c`
FROM with_w3 AS w3

-- column g: Value [("g", "g")]
-- column c: Value [("c", "c")]