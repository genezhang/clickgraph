WITH with_w1 AS (
SELECT 
      coalesce(groupArray(map('k', CAST(2, 'Dynamic'))), []) AS "v0"
)
SELECT 
      v1.full_name AS "u.name"
FROM with_w1 AS w1
CROSS JOIN test_integration.users_test AS v1
WHERE v1.user_id = CAST(arrayElementOrNull(w1.v0, 1)['k'] AS Nullable(Int64))

-- column u.name: Value [("u.name", "u.name")]