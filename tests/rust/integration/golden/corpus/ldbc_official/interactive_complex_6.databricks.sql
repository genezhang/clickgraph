WITH with_w1 AS (
SELECT 
      v0.id AS `v1`
FROM ldbc.Tag AS v0
WHERE v0.name = 'Hamid_Karzai'
), 
v3_both AS (
SELECT 
      e.Person1Id AS `Person1Id`, 
      e.Person2Id AS `Person2Id`, 
      e.creationDate AS `creationDate`, 
      e.Person1Id AS `__cg_start_0`, 
      e.Person2Id AS `__cg_end_0`
FROM ldbc.Person_knows_Person AS e

UNION ALL
SELECT 
      e.Person1Id AS `Person1Id`, 
      e.Person2Id AS `Person2Id`, 
      e.creationDate AS `creationDate`, 
      e.Person2Id AS `__cg_start_0`, 
      e.Person1Id AS `__cg_end_0`
FROM ldbc.Person_knows_Person AS e
WHERE e.Person1Id <> e.Person2Id
), 
vlp_v3_path AS (
    SELECT 
        start_node.id as start_id,
        node_1.id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.id, node_1.id) as path_nodes,
        array(struct(rel.Person1Id, rel.Person2Id)) as path_edges
    FROM ldbc.Person AS start_node
    JOIN v3_both AS rel ON start_node.id = rel.__cg_start_0
    JOIN ldbc.Person AS node_1 ON rel.__cg_end_0 = node_1.id
    WHERE (start_node.id = 14)
    UNION ALL
    SELECT 
        start_node.id as start_id,
        node_2.id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.id, node_1.id, node_2.id) as path_nodes,
        array(struct(rel.Person1Id, rel.Person2Id), struct(rel_2.Person1Id, rel_2.Person2Id)) as path_edges
    FROM ldbc.Person AS start_node
    JOIN v3_both AS rel ON start_node.id = rel.__cg_start_0
    JOIN ldbc.Person AS node_1 ON rel.__cg_end_0 = node_1.id
    JOIN v3_both AS rel_2 ON node_1.id = rel_2.__cg_start_0
    JOIN ldbc.Person AS node_2 ON rel_2.__cg_end_0 = node_2.id
    WHERE (start_node.id = 14) AND NOT (struct(rel.Person1Id, rel.Person2Id) = struct(rel_2.Person1Id, rel_2.Person2Id))
), 
with_w4 AS (
SELECT 
      w1.v1 AS `v5`, 
      array_distinct(collect_list(CASE WHEN NOT isnull(v4.id) THEN named_struct('_1', v4.id, '_2', v4.birthday, '_3', v4.browserUsed, '_4', v4.creationDate, '_5', v4.email, '_6', v4.firstName, '_7', v4.gender, '_8', v4.id, '_9', v4.lastName, '_10', v4.locationIP, '_11', v4.speaks) END)) AS `v6`
FROM vlp_v3_path AS v3
JOIN ldbc.Person AS v2 ON v3.start_id = v2.id
JOIN ldbc.Person AS v4 ON v3.end_id = v4.id
CROSS JOIN with_w1 AS w1
WHERE (v2.id = 14 AND NOT v2.id = v4.id)
GROUP BY w1.v1
), 
with_w5 AS (
SELECT 
      w4.v5 AS `v5`, 
      w4.v6 AS `v6`, 
      __cg_element AS `v7`
FROM with_w4 AS w4
LATERAL VIEW explode(w4.v6) AS __cg_element
), 
with_w6 AS (
SELECT 
      v14.name AS `v15`, 
      count(v10.id) AS `v16`
FROM with_w5 AS w5
CROSS JOIN ldbc.Person AS v8
JOIN ldbc.Post_hasCreator_Person AS v9 ON v9.PersonId = v8.id
JOIN ldbc.Post AS v10 ON v9.PostId = v10.id
JOIN ldbc.Post_hasTag_Tag AS v11 ON v11.PostId = v10.id
JOIN ldbc.Tag AS v12 ON v11.TagId = v12.id
JOIN ldbc.Post_hasTag_Tag AS v13 ON v13.PostId = v10.id
JOIN ldbc.Tag AS v14 ON v13.TagId = v14.id
WHERE (v12.id = w5.v5 AND (v11.PostId <> v13.PostId OR v11.TagId <> v13.TagId) AND (NOT v12.id = v14.id AND v8.id = (w5.v7)._1))
GROUP BY v14.name
)
SELECT 
      w6.v15 AS `tagName`, 
      w6.v16 AS `postCount`
FROM with_w6 AS w6
ORDER BY w6.v16 DESC NULLS FIRST, w6.v15 ASC NULLS LAST
LIMIT 10
-- column tagName: Value [("tagName", "tagName")]
-- column postCount: Value [("postCount", "postCount")]