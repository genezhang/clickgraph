WITH with_w1 AS (
SELECT 
      coalesce(collect_list(to_variant_object(map('k', CAST(2 AS VARIANT)))), array()) AS `v0`
)
SELECT 
      v1.full_name AS `u.name`
FROM with_w1 AS w1
CROSS JOIN test_integration.users_test AS v1
WHERE v1.user_id = CAST(try_element_at(w1.v0, 1)['k'] AS BIGINT)

-- column u.name: Value [("u.name", "u.name")]