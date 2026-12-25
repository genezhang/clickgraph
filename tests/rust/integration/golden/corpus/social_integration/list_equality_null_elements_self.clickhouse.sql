WITH with_w1 AS (
SELECT 
      1 AS "__row"
)
SELECT 
      CAST(CASE WHEN length([1, NULL]) <> length([1, NULL]) THEN false WHEN length(arrayFilter(p -> p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2, arrayZipUnaligned([1, NULL], [1, NULL]))) > 0 THEN false WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZipUnaligned([1, NULL], [1, NULL]))) > 0 THEN NULL ELSE true END AS Nullable(Bool)) AS "e"
FROM with_w1 AS w1

-- column e: Value [("e", "e")]