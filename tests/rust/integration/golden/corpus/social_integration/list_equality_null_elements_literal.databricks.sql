WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(array(1, NULL))) AS __cg_position, __cg_element
)
SELECT 
      CAST(CASE WHEN ((w1.v0) IS NULL) OR ((array(1, NULL)) IS NULL) THEN NULL ELSE CASE WHEN w1.v0 IS NULL OR array(1, NULL) IS NULL THEN NULL WHEN array_size(w1.v0) <> array_size(array(1, NULL)) THEN false WHEN exists(arrays_zip(w1.v0, array(1, NULL)), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(w1.v0, array(1, NULL)), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END END AS BOOLEAN) AS `e`
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC NULLS LAST

-- column e: Value [("e", "e")]