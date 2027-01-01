WITH with_w1 AS (
SELECT 
      1 AS "__row"
), 
with_w2 AS (
SELECT 
      coalesce(groupArray(map('person1Id', CAST(7, 'Dynamic'), 'totalWeight', CAST(1.5 + 1e0, 'Dynamic'))), []) AS "v2"
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v2 AS "v2", 
      __cg_element AS "v3", 
      __cg_position AS "__o0"
FROM with_w2 AS w2
ARRAY JOIN w2.v2 AS __cg_element, arrayEnumerate(w2.v2) AS __cg_position
)
SELECT 
      CAST(w3.v3['person1Id'] AS Nullable(Int64)) AS "person1Id", 
      CAST(w3.v3['totalWeight'] AS Nullable(Float64)) AS "totalWeight"
FROM with_w3 AS w3
ORDER BY CAST(w3.v3['person1Id'] AS Nullable(Int64)) ASC

-- column person1Id: Value [("person1Id", "person1Id")]
-- column totalWeight: Value [("totalWeight", "totalWeight")]