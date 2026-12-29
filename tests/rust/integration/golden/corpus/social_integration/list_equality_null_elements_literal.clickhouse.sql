WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN [[1, NULL]] AS __cg_element, arrayEnumerate([[1, NULL]]) AS __cg_position
)
SELECT 
      CAST(CASE WHEN ((w1.v0) IS NULL) THEN NULL ELSE CASE WHEN length(w1.v0) <> length([1, NULL]) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZip(w1.v0, arrayResize([1, NULL], length(w1.v0))))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(w1.v0, arrayResize([1, NULL], length(w1.v0))))) > 0 THEN NULL ELSE true END END AS Nullable(Bool)) AS "e"
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC

-- column e: Value [("e", "e")]