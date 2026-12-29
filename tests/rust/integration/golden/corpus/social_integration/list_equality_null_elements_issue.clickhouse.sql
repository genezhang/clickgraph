WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [1] AS __cg_element, arrayEnumerate([1]) AS __cg_position
), 
with_w2 AS (
SELECT 
      arrayMap(v1 -> v1, [1, NULL]) AS "v3", 
      arrayMap(v2 -> v2, [1, 2]) AS "v4", 
      w1.__o0 AS "__o0"
FROM with_w1 AS w1
)
SELECT 
      CAST(CASE WHEN length(w2.v3) <> length(arrayMap(v5 -> v5, [1, NULL])) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(w2.v3, arrayResize(arrayMap(v5 -> v5, [1, NULL]), length(w2.v3))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(w2.v3, arrayResize(arrayMap(v5 -> v5, [1, NULL]), length(w2.v3))))) > 0 THEN NULL ELSE true END AS Nullable(Bool)) AS "e1", 
      CAST(CASE WHEN length(w2.v3) <> length(w2.v4) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(w2.v3, arrayResize(w2.v4, length(w2.v3))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(w2.v3, arrayResize(w2.v4, length(w2.v3))))) > 0 THEN NULL ELSE true END AS Nullable(Bool)) AS "e2", 
      CAST(CASE WHEN length([w2.v4]) = 0 THEN false WHEN length(arrayFilter(__cg_in -> (CASE WHEN length(__cg_in) <> length(w2.v3) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(__cg_in, arrayResize(w2.v3, length(__cg_in))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(__cg_in, arrayResize(w2.v3, length(__cg_in))))) > 0 THEN NULL ELSE true END), [w2.v4])) > 0 THEN true WHEN length(arrayFilter(__cg_in -> (CASE WHEN length(__cg_in) <> length(w2.v3) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(__cg_in, arrayResize(w2.v3, length(__cg_in))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(__cg_in, arrayResize(w2.v3, length(__cg_in))))) > 0 THEN NULL ELSE true END) IS NULL, [w2.v4])) > 0 THEN NULL ELSE false END AS Nullable(Bool)) AS "e3", 
      CAST(CASE WHEN length(arrayMap(v6 -> v6, [[1, 2], [1, NULL]])) = 0 THEN false WHEN length(arrayFilter(__cg_in -> (CASE WHEN length(__cg_in) <> length([1, 3]) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(__cg_in, arrayResize([1, 3], length(__cg_in))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(__cg_in, arrayResize([1, 3], length(__cg_in))))) > 0 THEN NULL ELSE true END), arrayMap(v6 -> v6, [[1, 2], [1, NULL]]))) > 0 THEN true WHEN length(arrayFilter(__cg_in -> (CASE WHEN length(__cg_in) <> length([1, 3]) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(__cg_in, arrayResize([1, 3], length(__cg_in))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(__cg_in, arrayResize([1, 3], length(__cg_in))))) > 0 THEN NULL ELSE true END) IS NULL, arrayMap(v6 -> v6, [[1, 2], [1, NULL]]))) > 0 THEN NULL ELSE false END AS Nullable(Bool)) AS "e6"
FROM with_w2 AS w2
ORDER BY w2.__o0 ASC

-- column e1: Value [("e1", "e1")]
-- column e2: Value [("e2", "e2")]
-- column e3: Value [("e3", "e3")]
-- column e6: Value [("e6", "e6")]