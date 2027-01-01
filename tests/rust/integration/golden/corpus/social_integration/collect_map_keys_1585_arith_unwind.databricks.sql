WITH with_w1 AS (
SELECT 
      1 AS `__row`
), 
with_w2 AS (
SELECT 
      coalesce(collect_list(to_variant_object(map('person1Id', CAST(7 AS VARIANT), 'totalWeight', CAST(1.5 + 1e0 AS VARIANT)))), array()) AS `v2`
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v2 AS `v2`, 
      __cg_element AS `v3`, 
      __cg_position AS `__o0`
FROM with_w2 AS w2
LATERAL VIEW posexplode(w2.v2) AS __cg_position, __cg_element
)
SELECT 
      CAST(w3.v3['person1Id'] AS BIGINT) AS `person1Id`, 
      CAST(w3.v3['totalWeight'] AS DOUBLE) AS `totalWeight`
FROM with_w3 AS w3
ORDER BY CAST(w3.v3['person1Id'] AS BIGINT) ASC NULLS LAST

-- column person1Id: Value [("person1Id", "person1Id")]
-- column totalWeight: Value [("totalWeight", "totalWeight")]