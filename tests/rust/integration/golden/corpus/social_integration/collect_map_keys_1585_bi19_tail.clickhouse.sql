WITH with_w1 AS (
SELECT 
      coalesce(sum(1.5), 0) AS "v1"
HAVING count(*) > 0
), 
with_w2 AS (
SELECT 
      coalesce(groupArray(map('person1Id', CAST(14, 'Dynamic'), 'totalWeight', CAST(w1.v1, 'Dynamic'))), []) AS "v2"
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v2 AS "v2", 
      __cg_element AS "v3", 
      __cg_position AS "__o0"
FROM with_w2 AS w2
ARRAY JOIN w2.v2 AS __cg_element, arrayEnumerate(w2.v2) AS __cg_position
), 
with_w4 AS (
SELECT 
      CAST(w3.v3['person1Id'] AS Nullable(Int64)) AS "v4", 
      CAST(w3.v3['totalWeight'] AS Nullable(Float64)) AS "v5", 
      w3.__o0 AS "__o0"
FROM with_w3 AS w3
WHERE CAST(w3.v3['totalWeight'] AS Nullable(Float64)) = CAST(arrayElementOrNull(w3.v2, 1)['totalWeight'] AS Nullable(Float64))
)
SELECT 
      w4.v4 AS "person1Id", 
      w4.v5 AS "totalWeight"
FROM with_w4 AS w4
ORDER BY w4.__o0 ASC

-- column person1Id: Value [("person1Id", "person1Id")]
-- column totalWeight: Value [("totalWeight", "totalWeight")]