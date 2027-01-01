WITH with_w1 AS (
SELECT 
      coalesce(sum(2.5), 0) AS "v1"
HAVING count(*) > 0
), 
with_w2 AS (
SELECT 
      CASE WHEN length(arrayMap(t -> t.1, groupArray(tuple(tuple(66, w1.v1))))) > 0 THEN tupleElement(arrayElementOrNull(arrayMap(t -> t.1, groupArray(tuple(tuple(66, w1.v1)))), 1), 1) ELSE NULL END AS "v2__k0", 
      CASE WHEN length(arrayMap(t -> t.1, groupArray(tuple(tuple(66, w1.v1))))) > 0 THEN tupleElement(arrayElementOrNull(arrayMap(t -> t.1, groupArray(tuple(tuple(66, w1.v1)))), 1), 2) ELSE NULL END AS "v2__k1"
FROM with_w1 AS w1
)
SELECT 
      w2.v2__k0 AS "person2Id", 
      w2.v2__k1 AS "score"
FROM with_w2 AS w2

-- column person2Id: Value [("person2Id", "person2Id")]
-- column score: Value [("score", "score")]