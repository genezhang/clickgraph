WITH with_w1 AS (
SELECT 
      1 AS "__row"
)
SELECT 
      CAST(null AS Nullable(Bool)) AS "e"
FROM with_w1 AS w1

-- column e: Value [("e", "e")]