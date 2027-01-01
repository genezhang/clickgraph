WITH with_w1 AS (
SELECT 
      coalesce(sum(2.5), 0) AS `v1`
HAVING count(*) > 0
), 
with_w2 AS (
SELECT 
      CASE WHEN array_size(transform(collect_list(named_struct('v', named_struct('_1', 66, '_2', w1.v1))), __cg_t -> __cg_t.v)) > 0 THEN (try_element_at(transform(collect_list(named_struct('v', named_struct('_1', 66, '_2', w1.v1))), __cg_t -> __cg_t.v), 1))._1 ELSE NULL END AS `v2__k0`, 
      CASE WHEN array_size(transform(collect_list(named_struct('v', named_struct('_1', 66, '_2', w1.v1))), __cg_t -> __cg_t.v)) > 0 THEN (try_element_at(transform(collect_list(named_struct('v', named_struct('_1', 66, '_2', w1.v1))), __cg_t -> __cg_t.v), 1))._2 ELSE NULL END AS `v2__k1`
FROM with_w1 AS w1
)
SELECT 
      w2.v2__k0 AS `person2Id`, 
      w2.v2__k1 AS `score`
FROM with_w2 AS w2

-- column person2Id: Value [("person2Id", "person2Id")]
-- column score: Value [("score", "score")]