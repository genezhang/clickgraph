WITH with_w1 AS (
SELECT 
      1 AS "__row"
)
SELECT 
      intDiv(arrayElementOrNull([3, 4], 1), 2) AS "v"
FROM with_w1 AS w1

-- column v: Value [("v", "v")]