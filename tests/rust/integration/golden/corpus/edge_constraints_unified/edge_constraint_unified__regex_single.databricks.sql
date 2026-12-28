SELECT 
      count(*) AS `n`
FROM db.p AS v0
JOIN db.kregex AS v1 ON v1.src = v0.id
JOIN db.p AS v2 ON v1.dst = v2.id
WHERE rlike(v0.name, '^A.*\\z')

-- column n: Value [("n", "n")]