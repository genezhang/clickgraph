WITH v0_labels AS (
SELECT 
      'TestProduct' AS "__cg_label", 
      e.product_id AS "__cg_id_0"
FROM test_integration.products AS e

UNION ALL
SELECT 
      'TestUser' AS "__cg_label", 
      e.user_id AS "__cg_id_0"
FROM test_integration.users AS e
)
SELECT 
      count(v0.__cg_label) AS "user_count"
FROM v0_labels AS v0
WHERE CAST(CASE WHEN (([v0.__cg_label]) IS NULL) THEN NULL ELSE CASE WHEN length(coalesce([v0.__cg_label], [])) <> length(['TestUser']) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZipUnaligned(coalesce([v0.__cg_label], []), ['TestUser']))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZipUnaligned(coalesce([v0.__cg_label], []), ['TestUser']))) > 0 THEN NULL ELSE true END END AS Nullable(Bool))

-- column user_count: Value [("user_count", "user_count")]