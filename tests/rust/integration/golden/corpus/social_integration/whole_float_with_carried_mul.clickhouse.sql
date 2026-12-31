WITH with_w1 AS (
SELECT 
      1 AS "__row"
)
SELECT 
      1e18 * 100 AS "x * 100"
FROM with_w1 AS w1

-- column x * 100: Value [("x * 100", "x * 100")]