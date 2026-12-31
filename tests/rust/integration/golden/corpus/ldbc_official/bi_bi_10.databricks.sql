WITH RECURSIVE v1_both AS (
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
vlp_v1_path AS (
    SELECT 
        start_node.id as start_id,
        start_node.id as end_id,
        0 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.id) as path_nodes
    FROM ldbc.Person AS start_node
    WHERE (start_node.id = 14)
), 
with_w3 AS (
SELECT DISTINCT 
      v0.id AS `v3__id`, 
      v2.id AS `v4__id`, 
      v2.birthday AS `p2_v4_birthday`, 
      v2.browserUsed AS `p2_v4_browserUsed`, 
      v2.creationDate AS `p2_v4_creationDate`, 
      v2.email AS `p2_v4_email`, 
      v2.firstName AS `p2_v4_firstName`, 
      v2.gender AS `p2_v4_gender`, 
      v2.id AS `p2_v4_id`, 
      v2.lastName AS `p2_v4_lastName`, 
      v2.locationIP AS `p2_v4_locationIP`, 
      v2.speaks AS `p2_v4_speaks`
FROM vlp_v1_path AS v1
JOIN ldbc.Person AS v0 ON v1.start_id = v0.id
JOIN ldbc.Person AS v2 ON v1.end_id = v2.id
WHERE (v0.id = 14 AND false)
), 
with_w4 AS (
SELECT 
      w3.v3__id AS `v5__id`, 
      array_sort(array_distinct(collect_list(CASE WHEN NOT isnull(w3.v4__id) THEN named_struct('_1', w3.v4__id, '_2', w3.p2_v4_birthday, '_3', w3.p2_v4_browserUsed, '_4', w3.p2_v4_creationDate, '_5', w3.p2_v4_email, '_6', w3.p2_v4_firstName, '_7', w3.p2_v4_gender, '_8', w3.p2_v4_id, '_9', w3.p2_v4_lastName, '_10', w3.p2_v4_locationIP, '_11', w3.p2_v4_speaks) END)), (__cg_sl, __cg_sr) -> CASE WHEN concat(typeof(__cg_sl), ':', to_json(named_struct('v', __cg_sl), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) < concat(typeof(__cg_sr), ':', to_json(named_struct('v', __cg_sr), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) THEN -1 WHEN concat(typeof(__cg_sl), ':', to_json(named_struct('v', __cg_sl), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) > concat(typeof(__cg_sr), ':', to_json(named_struct('v', __cg_sr), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) THEN 1 ELSE 0 END) AS `v6`
FROM with_w3 AS w3
GROUP BY w3.v3__id
), 
v7_both AS (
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
vlp_v7_path AS (
    SELECT 
        start_node.id as start_id,
        end_node.id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.id, end_node.id) as path_nodes,
        array(struct(rel.Person1Id, rel.Person2Id)) as path_edges
    FROM ldbc.Person AS start_node
    JOIN v7_both AS rel ON start_node.id = rel.__cg_start_0
    JOIN ldbc.Person AS end_node ON rel.__cg_end_0 = end_node.id
    WHERE (start_node.id IN (SELECT DISTINCT 
      w4.v5__id AS `id`
FROM with_w4 AS w4))
    UNION ALL
    SELECT
        vp.start_id,
        end_node.id as end_id,
        vp.hop_count + 1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        concat(vp.path_nodes, array(end_node.id)) as path_nodes,
        concat(vp.path_edges, array(struct(rel.Person1Id, rel.Person2Id))) as path_edges
    FROM vlp_v7_path vp
    JOIN v7_both AS rel ON vp.end_id = rel.__cg_start_0
    JOIN ldbc.Person AS end_node ON rel.__cg_end_0 = end_node.id
    WHERE vp.hop_count < 3
      AND NOT array_contains(vp.path_edges, struct(rel.Person1Id, rel.Person2Id))
), 
with_w7 AS (
SELECT DISTINCT 
      w4.v5__id AS `v9__id`, 
      w4.v6 AS `v10`, 
      v8.id AS `v11__id`, 
      v8.birthday AS `p3_v11_birthday`, 
      v8.browserUsed AS `p3_v11_browserUsed`, 
      v8.creationDate AS `p3_v11_creationDate`, 
      v8.email AS `p3_v11_email`, 
      v8.firstName AS `p3_v11_firstName`, 
      v8.gender AS `p3_v11_gender`, 
      v8.id AS `p3_v11_id`, 
      v8.lastName AS `p3_v11_lastName`, 
      v8.locationIP AS `p3_v11_locationIP`, 
      v8.speaks AS `p3_v11_speaks`
FROM vlp_v7_path AS v7
JOIN with_w4 AS w4 ON v7.start_id = w4.v5__id
JOIN ldbc.Person AS v8 ON v7.end_id = v8.id
WHERE v8.id <> w4.v5__id
), 
with_w8 AS (
SELECT 
      w7.v10 AS `v12`, 
      array_sort(array_distinct(collect_list(CASE WHEN NOT isnull(w7.v11__id) THEN named_struct('_1', w7.v11__id, '_2', w7.p3_v11_birthday, '_3', w7.p3_v11_browserUsed, '_4', w7.p3_v11_creationDate, '_5', w7.p3_v11_email, '_6', w7.p3_v11_firstName, '_7', w7.p3_v11_gender, '_8', w7.p3_v11_id, '_9', w7.p3_v11_lastName, '_10', w7.p3_v11_locationIP, '_11', w7.p3_v11_speaks) END)), (__cg_sl, __cg_sr) -> CASE WHEN concat(typeof(__cg_sl), ':', to_json(named_struct('v', __cg_sl), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) < concat(typeof(__cg_sr), ':', to_json(named_struct('v', __cg_sr), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) THEN -1 WHEN concat(typeof(__cg_sl), ':', to_json(named_struct('v', __cg_sl), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) > concat(typeof(__cg_sr), ':', to_json(named_struct('v', __cg_sr), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX', 'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) THEN 1 ELSE 0 END) AS `v13`
FROM with_w7 AS w7
GROUP BY w7.v10
), 
with_w9 AS (
SELECT 
      filter(w8.v13, v14 -> NOT CAST(CASE WHEN w8.v12 IS NULL THEN NULL WHEN array_size(w8.v12) = 0 THEN false WHEN (v14)._1 IS NULL THEN NULL ELSE array_size(filter(w8.v12, __cg_in -> (__cg_in)._1 = (v14)._1)) > 0 END AS BOOLEAN)) AS `v15`
FROM with_w8 AS w8
), 
with_w10 AS (
SELECT 
      w9.v15 AS `v15`, 
      __cg_element AS `v16`
FROM with_w9 AS w9
LATERAL VIEW explode(w9.v15) AS __cg_element
), 
v23_labels AS (
SELECT 
      'Comment' AS `__cg_label`, 
      e.id AS `__cg_id_0`
FROM ldbc.Comment AS e

UNION ALL
SELECT 
      'Post' AS `__cg_label`, 
      e.id AS `__cg_id_0`
FROM ldbc.Post AS e
), 
v22_rels AS (
SELECT 
      'HAS_CREATOR' AS `__cg_type`, 
      'Comment' AS `__cg_from_label`, 
      'Person' AS `__cg_to_label`, 
      e.CommentId AS `__cg_rid_0`, 
      e.PersonId AS `__cg_rid_1`, 
      e.CommentId AS `__cg_from_0`, 
      e.PersonId AS `__cg_to_0`, 
      e.PersonId AS `__cg_start_0`, 
      e.CommentId AS `__cg_end_0`, 
      'Person' AS `__cg_start_label`, 
      'Comment' AS `__cg_end_label`, 
      concat('HAS_CREATOR:Comment:Person:', to_json(named_struct('_1', CAST(e.CommentId AS STRING), '_2', CAST(e.PersonId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Comment_hasCreator_Person AS e

UNION ALL
SELECT 
      'HAS_CREATOR' AS `__cg_type`, 
      'Post' AS `__cg_from_label`, 
      'Person' AS `__cg_to_label`, 
      e.PostId AS `__cg_rid_0`, 
      e.PersonId AS `__cg_rid_1`, 
      e.PostId AS `__cg_from_0`, 
      e.PersonId AS `__cg_to_0`, 
      e.PersonId AS `__cg_start_0`, 
      e.PostId AS `__cg_end_0`, 
      'Person' AS `__cg_start_label`, 
      'Post' AS `__cg_end_label`, 
      concat('HAS_CREATOR:Post:Person:', to_json(named_struct('_1', CAST(e.PostId AS STRING), '_2', CAST(e.PersonId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Post_hasCreator_Person AS e
), 
v24_rels AS (
SELECT 
      'HAS_TAG' AS `__cg_type`, 
      'Comment' AS `__cg_from_label`, 
      'Tag' AS `__cg_to_label`, 
      e.CommentId AS `__cg_rid_0`, 
      e.TagId AS `__cg_rid_1`, 
      e.CommentId AS `__cg_from_0`, 
      e.TagId AS `__cg_to_0`, 
      e.CommentId AS `__cg_start_0`, 
      e.TagId AS `__cg_end_0`, 
      'Comment' AS `__cg_start_label`, 
      'Tag' AS `__cg_end_label`, 
      concat('HAS_TAG:Comment:Tag:', to_json(named_struct('_1', CAST(e.CommentId AS STRING), '_2', CAST(e.TagId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Comment_hasTag_Tag AS e

UNION ALL
SELECT 
      'HAS_TAG' AS `__cg_type`, 
      'Post' AS `__cg_from_label`, 
      'Tag' AS `__cg_to_label`, 
      e.PostId AS `__cg_rid_0`, 
      e.TagId AS `__cg_rid_1`, 
      e.PostId AS `__cg_from_0`, 
      e.TagId AS `__cg_to_0`, 
      e.PostId AS `__cg_start_0`, 
      e.TagId AS `__cg_end_0`, 
      'Post' AS `__cg_start_label`, 
      'Tag' AS `__cg_end_label`, 
      concat('HAS_TAG:Post:Tag:', to_json(named_struct('_1', CAST(e.PostId AS STRING), '_2', CAST(e.TagId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Post_hasTag_Tag AS e
), 
v28_rels AS (
SELECT 
      'HAS_TAG' AS `__cg_type`, 
      'Comment' AS `__cg_from_label`, 
      'Tag' AS `__cg_to_label`, 
      e.CommentId AS `__cg_rid_0`, 
      e.TagId AS `__cg_rid_1`, 
      e.CommentId AS `__cg_from_0`, 
      e.TagId AS `__cg_to_0`, 
      e.CommentId AS `__cg_start_0`, 
      e.TagId AS `__cg_end_0`, 
      'Comment' AS `__cg_start_label`, 
      'Tag' AS `__cg_end_label`, 
      concat('HAS_TAG:Comment:Tag:', to_json(named_struct('_1', CAST(e.CommentId AS STRING), '_2', CAST(e.TagId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Comment_hasTag_Tag AS e

UNION ALL
SELECT 
      'HAS_TAG' AS `__cg_type`, 
      'Post' AS `__cg_from_label`, 
      'Tag' AS `__cg_to_label`, 
      e.PostId AS `__cg_rid_0`, 
      e.TagId AS `__cg_rid_1`, 
      e.PostId AS `__cg_from_0`, 
      e.TagId AS `__cg_to_0`, 
      e.PostId AS `__cg_start_0`, 
      e.TagId AS `__cg_end_0`, 
      'Post' AS `__cg_start_label`, 
      'Tag' AS `__cg_end_label`, 
      concat('HAS_TAG:Post:Tag:', to_json(named_struct('_1', CAST(e.PostId AS STRING), '_2', CAST(e.TagId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Post_hasTag_Tag AS e
)
SELECT 
      (w10.v16)._8 AS `expertCandidatePerson.id`, 
      v29.name AS `tag.name`, 
      count(DISTINCT CASE WHEN v23.__cg_label IS NULL THEN NULL ELSE struct(v23.__cg_label, v23.__cg_id_0) END) AS `messageCount`
FROM with_w10 AS w10
CROSS JOIN ldbc.Person AS v17
JOIN ldbc.Person_isLocatedIn_Place AS v18 ON v18.PersonId = v17.id
JOIN ldbc.Place AS v19 ON v18.CityId = v19.id
JOIN ldbc.Place_isPartOf_Place AS v20 ON v20.Place1Id = v19.id
JOIN ldbc.Place AS v21 ON v20.Place2Id = v21.id
JOIN v22_rels AS v22 ON v22.__cg_start_0 = v17.id
JOIN v23_labels AS v23 ON v22.__cg_end_label = v23.__cg_label AND v22.__cg_end_0 = v23.__cg_id_0
JOIN v24_rels AS v24 ON v24.__cg_start_label = v23.__cg_label AND v24.__cg_start_0 = v23.__cg_id_0
JOIN ldbc.Tag AS v25 ON v24.__cg_end_0 = v25.id
JOIN ldbc.Tag_hasType_TagClass AS v26 ON v26.TagId = v25.id
JOIN ldbc.TagClass AS v27 ON v26.TagClassId = v27.id
JOIN v28_rels AS v28 ON v28.__cg_start_label = v23.__cg_label AND v28.__cg_start_0 = v23.__cg_id_0
JOIN ldbc.Tag AS v29 ON v28.__cg_end_0 = v29.id
WHERE (((v19.type = 'City')) AND ((v21.type = 'Country')) AND v21.name = 'India' AND v27.name = 'MilitaryPerson' AND v17.id = (w10.v16)._1)
GROUP BY (w10.v16)._8, v29.name
ORDER BY count(DISTINCT CASE WHEN v23.__cg_label IS NULL THEN NULL ELSE struct(v23.__cg_label, v23.__cg_id_0) END) DESC NULLS FIRST, v29.name ASC NULLS LAST, (w10.v16)._8 ASC NULLS LAST
LIMIT 100
-- column expertCandidatePerson.id: Value [("expertCandidatePerson.id", "expertCandidatePerson.id")]
-- column tag.name: Value [("tag.name", "tag.name")]
-- column messageCount: Value [("messageCount", "messageCount")]