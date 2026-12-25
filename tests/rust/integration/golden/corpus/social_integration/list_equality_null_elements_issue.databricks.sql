WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(1)) AS __cg_position, __cg_element
), 
with_w2 AS (
SELECT 
      transform(array(1, NULL), v1 -> v1) AS `v3`, 
      transform(array(1, 2), v2 -> v2) AS `v4`, 
      w1.__o0 AS `__o0`
FROM with_w1 AS w1
)
SELECT 
      CAST(CASE WHEN ((w2.v3) IS NULL) OR ((transform(array(1, NULL), v5 -> v5)) IS NULL) THEN NULL ELSE CASE WHEN w2.v3 IS NULL OR transform(array(1, NULL), v5 -> v5) IS NULL THEN NULL WHEN array_size(w2.v3) <> array_size(transform(array(1, NULL), v5 -> v5)) THEN false WHEN exists(arrays_zip(w2.v3, transform(array(1, NULL), v5 -> v5)), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(w2.v3, transform(array(1, NULL), v5 -> v5)), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END END AS BOOLEAN) AS `e1`, 
      CAST(CASE WHEN ((w2.v3) IS NULL) OR ((w2.v4) IS NULL) THEN NULL ELSE CASE WHEN w2.v3 IS NULL OR w2.v4 IS NULL THEN NULL WHEN array_size(w2.v3) <> array_size(w2.v4) THEN false WHEN exists(arrays_zip(w2.v3, w2.v4), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(w2.v3, w2.v4), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END END AS BOOLEAN) AS `e2`, 
      CAST(CASE WHEN (array(w2.v4)) IS NULL THEN NULL WHEN array_size(array(w2.v4)) = 0 THEN false WHEN (w2.v3) IS NULL THEN NULL WHEN array_size(filter(array(w2.v4), __cg_in -> (CASE WHEN __cg_in IS NULL OR w2.v3 IS NULL THEN NULL WHEN array_size(__cg_in) <> array_size(w2.v3) THEN false WHEN exists(arrays_zip(__cg_in, w2.v3), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(__cg_in, w2.v3), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END))) > 0 THEN true WHEN array_size(filter(array(w2.v4), __cg_in -> (CASE WHEN __cg_in IS NULL OR w2.v3 IS NULL THEN NULL WHEN array_size(__cg_in) <> array_size(w2.v3) THEN false WHEN exists(arrays_zip(__cg_in, w2.v3), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(__cg_in, w2.v3), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END) IS NULL)) > 0 THEN NULL ELSE false END AS BOOLEAN) AS `e3`, 
      CAST(CASE WHEN (transform(array(array(1, 2), array(1, NULL)), v6 -> v6)) IS NULL THEN NULL WHEN array_size(transform(array(array(1, 2), array(1, NULL)), v6 -> v6)) = 0 THEN false WHEN (array(1, 3)) IS NULL THEN NULL WHEN array_size(filter(transform(array(array(1, 2), array(1, NULL)), v6 -> v6), __cg_in -> (CASE WHEN __cg_in IS NULL OR array(1, 3) IS NULL THEN NULL WHEN array_size(__cg_in) <> array_size(array(1, 3)) THEN false WHEN exists(arrays_zip(__cg_in, array(1, 3)), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(__cg_in, array(1, 3)), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END))) > 0 THEN true WHEN array_size(filter(transform(array(array(1, 2), array(1, NULL)), v6 -> v6), __cg_in -> (CASE WHEN __cg_in IS NULL OR array(1, 3) IS NULL THEN NULL WHEN array_size(__cg_in) <> array_size(array(1, 3)) THEN false WHEN exists(arrays_zip(__cg_in, array(1, 3)), p -> p.col1 IS NOT NULL AND p.col2 IS NOT NULL AND NOT (p.col1 <=> p.col2)) THEN false WHEN exists(arrays_zip(__cg_in, array(1, 3)), p -> p.col1 IS NULL OR p.col2 IS NULL) THEN NULL ELSE true END) IS NULL)) > 0 THEN NULL ELSE false END AS BOOLEAN) AS `e6`
FROM with_w2 AS w2
ORDER BY w2.__o0 ASC NULLS LAST

-- column e1: Value [("e1", "e1")]
-- column e2: Value [("e2", "e2")]
-- column e3: Value [("e3", "e3")]
-- column e6: Value [("e6", "e6")]