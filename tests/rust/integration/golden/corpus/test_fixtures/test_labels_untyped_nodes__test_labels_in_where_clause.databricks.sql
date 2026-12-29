WITH v0_labels AS (
SELECT 
      'TestProduct' AS `__cg_label`, 
      e.product_id AS `__cg_id_0`
FROM test_integration.products AS e

UNION ALL
SELECT 
      'TestUser' AS `__cg_label`, 
      e.user_id AS `__cg_id_0`
FROM test_integration.users AS e
)
SELECT 
      count(v0.__cg_label) AS `user_count`
FROM v0_labels AS v0
WHERE CAST(CASE WHEN ((array(v0.__cg_label)) IS NULL) OR ((array('TestUser')) IS NULL) THEN NULL ELSE CASE WHEN coalesce(array(v0.__cg_label), array()) IS NULL OR array('TestUser') IS NULL THEN NULL WHEN array_size(coalesce(array(v0.__cg_label), array())) <> array_size(array('TestUser')) THEN false WHEN exists(arrays_zip(coalesce(array(v0.__cg_label), array()), array('TestUser')), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(coalesce(array(v0.__cg_label), array()), array('TestUser')), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END END AS BOOLEAN)

-- column user_count: Value [("user_count", "user_count")]