WITH with_w1 AS (
SELECT 
      v0.user_id AS "v0__user_id", 
      __cg_element AS "v1"
FROM test_integration.users_test AS v0
ARRAY JOIN [1, 2] AS __cg_element
)
SELECT 
      length(coalesce(groupArray(w1.v1), [])) AS "s"
FROM with_w1 AS w1

-- column s: Value [("s", "s")]