WITH with_w1 AS (
SELECT 
      v0.user_id AS `v0__user_id`, 
      __cg_element AS `v1`
FROM test_integration.users_test AS v0
LATERAL VIEW explode(array(1, 2)) AS __cg_element
)
SELECT 
      array_size(coalesce(collect_list(w1.v1), array())) AS `s`
FROM with_w1 AS w1

-- column s: Value [("s", "s")]