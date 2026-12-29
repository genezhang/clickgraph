SELECT 
      count(*) AS "n"
FROM db.p AS v0
JOIN db.kchain AS v1 ON v1.src = v0.id
JOIN db.p AS v2 ON v1.dst = v2.id
WHERE (v0.born < v2.born AND v2.born < 1990)

-- column n: Value [("n", "n")]