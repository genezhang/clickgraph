SELECT 
      CAST(v0.is_active AS BOOLEAN) AS `n.is_active`
FROM test_integration.users_test AS v0
WHERE v0.is_active IS NOT NULL
ORDER BY v0.is_active DESC NULLS FIRST
LIMIT 10 OFFSET 5
-- column n.is_active: Value [("n.is_active", "n.is_active")]