WITH with_w1 AS (
SELECT 
      1 AS `__row`
)
SELECT 
      CAST(CASE WHEN ((array(1, NULL)) IS NULL) OR ((array(1, NULL)) IS NULL) THEN NULL ELSE CASE WHEN array(1, NULL) IS NULL OR array(1, NULL) IS NULL THEN NULL WHEN array_size(array(1, NULL)) <> array_size(array(1, NULL)) THEN false WHEN exists(arrays_zip(array(1, NULL), array(1, NULL)), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(array(1, NULL), array(1, NULL)), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END END AS BOOLEAN) AS `e`
FROM with_w1 AS w1

-- column e: Value [("e", "e")]