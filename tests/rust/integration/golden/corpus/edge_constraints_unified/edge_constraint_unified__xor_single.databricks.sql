SELECT 
      count(*) AS `n`
FROM db.p AS v0
JOIN db.kxor AS v1 ON v1.src = v0.id
JOIN db.p AS v2 ON v1.dst = v2.id
WHERE (CAST(v0.born > 1970 AS BOOLEAN) <> CAST(v2.born > 1970 AS BOOLEAN))

-- column n: Value [("n", "n")]