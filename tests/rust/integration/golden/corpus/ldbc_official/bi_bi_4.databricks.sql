WITH RECURSIVE with_w1 AS (
SELECT 
      v0.id AS `v7__id`, 
      v0.id AS `p2_v7_id`, 
      v6.id AS `v8__id`, 
      v6.creationDate AS `p2_v8_creationDate`, 
      v6.id AS `p2_v8_id`, 
      v6.title AS `p2_v8_title`, 
      count(v4.id) AS `v9`, 
      count(v4.id) AS `__o0`, 
      v6.id AS `__o1`, 
      v0.id AS `__o2`
FROM ldbc.Place AS v0
JOIN ldbc.Place_isPartOf_Place AS v1 ON v1.Place2Id = v0.id
JOIN ldbc.Place AS v2 ON v1.Place1Id = v2.id
JOIN ldbc.Person_isLocatedIn_Place AS v3 ON v3.CityId = v2.id
JOIN ldbc.Person AS v4 ON v3.PersonId = v4.id
JOIN ldbc.Forum_hasMember_Person AS v5 ON v5.PersonId = v4.id
JOIN ldbc.Forum AS v6 ON v5.ForumId = v6.id
WHERE (((v0.type = 'Country')) AND ((v2.type = 'City')) AND v6.creationDate > 1300000000000)
GROUP BY v0.id, v0.id, v6.id, v6.creationDate, v6.id, v6.title
), 
with_w2 AS (
SELECT 
      w1.v7__id AS `v7__id`, 
      w1.p2_v7_id AS `p2_v7_id`, 
      w1.v8__id AS `v8__id`, 
      w1.p2_v8_creationDate AS `p2_v8_creationDate`, 
      w1.p2_v8_id AS `p2_v8_id`, 
      w1.p2_v8_title AS `p2_v8_title`, 
      w1.v9 AS `v9`, 
      row_number() OVER (ORDER BY w1.__o0 DESC NULLS FIRST, w1.__o1 ASC NULLS LAST, w1.__o2 ASC NULLS LAST) AS `__cg_row`
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v8__id AS `v10__id`, 
      w2.p2_v8_creationDate AS `p3_v10_creationDate`, 
      w2.p2_v8_id AS `p3_v10_id`, 
      w2.p2_v8_title AS `p3_v10_title`, 
      min(w2.__cg_row) AS `__o0`
FROM with_w2 AS w2
GROUP BY w2.v8__id, w2.p2_v8_creationDate, w2.p2_v8_id, w2.p2_v8_title
ORDER BY min(w2.__cg_row) ASC NULLS LAST
LIMIT 100), 
with_w4 AS (
SELECT 
      w3.v10__id AS `v10__id`, 
      w3.p3_v10_creationDate AS `p3_v10_creationDate`, 
      w3.p3_v10_id AS `p3_v10_id`, 
      w3.p3_v10_title AS `p3_v10_title`, 
      row_number() OVER (ORDER BY w3.__o0 ASC NULLS LAST) AS `__cg_row`
FROM with_w3 AS w3
), 
with_w5 AS (
SELECT 
      transform(array_sort(collect_list(CASE WHEN NOT isnull(w4.v10__id) THEN named_struct('k', w4.__cg_row, 'v', named_struct('_1', w4.v10__id, '_2', w4.p3_v10_creationDate, '_3', w4.p3_v10_id, '_4', w4.p3_v10_title)) END), (__cg_l, __cg_r) -> CASE WHEN __cg_l.k < __cg_r.k THEN -1 WHEN __cg_l.k > __cg_r.k THEN 1 ELSE 0 END), __cg_t -> __cg_t.v) AS `v11`
FROM with_w4 AS w4
), 
with_w6 AS (
SELECT 
      w5.v11 AS `v12`
FROM with_w5 AS w5
), 
with_w7 AS (
SELECT 
      w6.v12 AS `v12`, 
      __cg_element AS `v13`, 
      __cg_position AS `__o0`
FROM with_w6 AS w6
LATERAL VIEW posexplode(w6.v12) AS __cg_position, __cg_element
), 
v18_labels AS (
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
v19_rels AS (
SELECT 
      'HAS_CREATOR' AS `__cg_type`, 
      'Comment' AS `__cg_from_label`, 
      'Person' AS `__cg_to_label`, 
      e.CommentId AS `__cg_rid_0`, 
      e.PersonId AS `__cg_rid_1`, 
      e.CommentId AS `__cg_from_0`, 
      e.PersonId AS `__cg_to_0`, 
      e.CommentId AS `__cg_start_0`, 
      e.PersonId AS `__cg_end_0`, 
      'Comment' AS `__cg_start_label`, 
      'Person' AS `__cg_end_label`, 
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
      e.PostId AS `__cg_start_0`, 
      e.PersonId AS `__cg_end_0`, 
      'Post' AS `__cg_start_label`, 
      'Person' AS `__cg_end_label`, 
      concat('HAS_CREATOR:Post:Person:', to_json(named_struct('_1', CAST(e.PostId AS STRING), '_2', CAST(e.PersonId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Post_hasCreator_Person AS e
), 
vlp_v17_nodes AS (
SELECT 
      'Comment' AS `__cg_label`, 
      e.id AS `__cg_id_0`, 
      concat('Comment', ':', CAST(e.id AS STRING)) AS `__cg_key`
FROM ldbc.Comment AS e

UNION ALL
SELECT 
      'Post' AS `__cg_label`, 
      e.id AS `__cg_id_0`, 
      concat('Post', ':', CAST(e.id AS STRING)) AS `__cg_key`
FROM ldbc.Post AS e
), 
v17_rels AS (
SELECT 
      'REPLY_OF' AS `__cg_type`, 
      'Comment' AS `__cg_from_label`, 
      'Comment' AS `__cg_to_label`, 
      e.Comment1Id AS `__cg_rid_0`, 
      e.Comment2Id AS `__cg_rid_1`, 
      e.Comment1Id AS `__cg_from_0`, 
      e.Comment2Id AS `__cg_to_0`, 
      e.Comment2Id AS `__cg_start_0`, 
      e.Comment1Id AS `__cg_end_0`, 
      'Comment' AS `__cg_start_label`, 
      'Comment' AS `__cg_end_label`, 
      concat('REPLY_OF:Comment:Comment:', to_json(named_struct('_1', CAST(e.Comment1Id AS STRING), '_2', CAST(e.Comment2Id AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Comment_replyOf_Comment AS e

UNION ALL
SELECT 
      'REPLY_OF' AS `__cg_type`, 
      'Comment' AS `__cg_from_label`, 
      'Post' AS `__cg_to_label`, 
      e.CommentId AS `__cg_rid_0`, 
      e.PostId AS `__cg_rid_1`, 
      e.CommentId AS `__cg_from_0`, 
      e.PostId AS `__cg_to_0`, 
      e.PostId AS `__cg_start_0`, 
      e.CommentId AS `__cg_end_0`, 
      'Post' AS `__cg_start_label`, 
      'Comment' AS `__cg_end_label`, 
      concat('REPLY_OF:Comment:Post:', to_json(named_struct('_1', CAST(e.CommentId AS STRING), '_2', CAST(e.PostId AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM ldbc.Comment_replyOf_Post AS e
), 
vlp_v17_trails AS (
    SELECT start_node.__cg_label AS start_label, start_node.__cg_id_0 AS start_id, start_node.__cg_label AS end_label, start_node.__cg_id_0 AS end_id, CAST(0 AS INT) AS hop_count, CAST(array() AS ARRAY<STRING>) AS path_edges, array(start_node.__cg_key) AS path_nodes
    FROM vlp_v17_nodes AS start_node
    WHERE (start_node.__cg_label = 'Post') AND ((start_node.__cg_label, start_node.__cg_id_0) IN (SELECT DISTINCT 
      'Post' AS `label`, 
      v16.id AS `id`
FROM ldbc.Forum AS v14
JOIN ldbc.Forum_containerOf_Post AS v15 ON v15.ForumId = v14.id
JOIN ldbc.Post AS v16 ON v15.PostId = v16.id))
    UNION ALL
    SELECT vp.start_label AS start_label, vp.start_id AS start_id, end_node.__cg_label AS end_label, end_node.__cg_id_0 AS end_id, CAST(vp.hop_count + 1 AS INT) AS hop_count, concat(vp.path_edges, array(rel.__cg_key)) AS path_edges, concat(vp.path_nodes, array(end_node.__cg_key)) AS path_nodes
    FROM vlp_v17_trails AS vp
    JOIN v17_rels AS rel ON rel.__cg_start_label = vp.end_label AND rel.__cg_start_0 = vp.end_id
    JOIN vlp_v17_nodes AS end_node ON end_node.__cg_label = rel.__cg_end_label AND end_node.__cg_id_0 = rel.__cg_end_0
    WHERE NOT array_contains(vp.path_edges, rel.__cg_key)
), 
vlp_v17_path AS (
    SELECT start_label, start_id, end_label, end_id, hop_count, path_edges, path_nodes
    FROM vlp_v17_trails
), 
with_w14 AS (
SELECT 
      v20.id AS `v23__id`, 
      v20.birthday AS `p3_v23_birthday`, 
      v20.browserUsed AS `p3_v23_browserUsed`, 
      v20.creationDate AS `p3_v23_creationDate`, 
      v20.email AS `p3_v23_email`, 
      v20.firstName AS `p3_v23_firstName`, 
      v20.gender AS `p3_v23_gender`, 
      v20.id AS `p3_v23_id`, 
      v20.lastName AS `p3_v23_lastName`, 
      v20.locationIP AS `p3_v23_locationIP`, 
      v20.speaks AS `p3_v23_speaks`, 
      v18.__cg_label AS `v24____cg_label`, 
      v18.__cg_id_0 AS `v24____cg_id_0`, 
      v22.id AS `v25__id`
FROM vlp_v17_path AS v17
JOIN ldbc.Post AS v16 ON v17.start_id = v16.id
JOIN ldbc.Forum_containerOf_Post AS v15 ON v15.PostId = v16.id
JOIN ldbc.Forum AS v14 ON v15.ForumId = v14.id
JOIN v18_labels AS v18 ON v17.end_label = v18.__cg_label AND v17.end_id = v18.__cg_id_0
JOIN v19_rels AS v19 ON v19.__cg_start_label = v18.__cg_label AND v19.__cg_start_0 = v18.__cg_id_0
JOIN ldbc.Person AS v20 ON v19.__cg_end_0 = v20.id
JOIN ldbc.Forum_hasMember_Person AS v21 ON v21.PersonId = v20.id
JOIN ldbc.Forum AS v22 ON v21.ForumId = v22.id
CROSS JOIN with_w7 AS w7
WHERE (v14.id = (w7.v13)._1 AND CAST(CASE WHEN w7.v12 IS NULL THEN NULL WHEN array_size(w7.v12) = 0 THEN false WHEN v22.id IS NULL THEN NULL ELSE array_size(filter(w7.v12, __cg_in -> (__cg_in)._1 = v22.id)) > 0 END AS BOOLEAN))
), 
with_w15 AS (
SELECT 
      w14.p3_v23_birthday AS `__cg_w15_c0`, 
      w14.p3_v23_browserUsed AS `__cg_w15_c1`, 
      w14.p3_v23_creationDate AS `__cg_w15_c2`, 
      w14.p3_v23_email AS `__cg_w15_c3`, 
      w14.p3_v23_firstName AS `__cg_w15_c4`, 
      w14.p3_v23_gender AS `__cg_w15_c5`, 
      w14.p3_v23_id AS `__cg_w15_c6`, 
      w14.p3_v23_lastName AS `__cg_w15_c7`, 
      w14.p3_v23_locationIP AS `__cg_w15_c8`, 
      w14.p3_v23_speaks AS `__cg_w15_c9`, 
      count(DISTINCT CASE WHEN w14.v24____cg_label IS NULL THEN NULL ELSE struct(w14.v24____cg_label, w14.v24____cg_id_0) END) AS `__cg_w15_c10`
FROM with_w14 AS w14
GROUP BY w14.p3_v23_birthday, w14.p3_v23_browserUsed, w14.p3_v23_creationDate, w14.p3_v23_email, w14.p3_v23_firstName, w14.p3_v23_gender, w14.p3_v23_id, w14.p3_v23_lastName, w14.p3_v23_locationIP, w14.p3_v23_speaks, w14.v23__id
), 
with_w16 AS (
SELECT 
      v0.id AS `v7__id`, 
      v0.id AS `p2_v7_id`, 
      v6.id AS `v8__id`, 
      v6.creationDate AS `p2_v8_creationDate`, 
      v6.id AS `p2_v8_id`, 
      v6.title AS `p2_v8_title`, 
      count(v4.id) AS `v9`, 
      count(v4.id) AS `__o0`, 
      v6.id AS `__o1`, 
      v0.id AS `__o2`
FROM ldbc.Place AS v0
JOIN ldbc.Place_isPartOf_Place AS v1 ON v1.Place2Id = v0.id
JOIN ldbc.Place AS v2 ON v1.Place1Id = v2.id
JOIN ldbc.Person_isLocatedIn_Place AS v3 ON v3.CityId = v2.id
JOIN ldbc.Person AS v4 ON v3.PersonId = v4.id
JOIN ldbc.Forum_hasMember_Person AS v5 ON v5.PersonId = v4.id
JOIN ldbc.Forum AS v6 ON v5.ForumId = v6.id
WHERE (((v0.type = 'Country')) AND ((v2.type = 'City')) AND v6.creationDate > 1300000000000)
GROUP BY v0.id, v0.id, v6.id, v6.creationDate, v6.id, v6.title
), 
with_w17 AS (
SELECT 
      w16.v7__id AS `v7__id`, 
      w16.p2_v7_id AS `p2_v7_id`, 
      w16.v8__id AS `v8__id`, 
      w16.p2_v8_creationDate AS `p2_v8_creationDate`, 
      w16.p2_v8_id AS `p2_v8_id`, 
      w16.p2_v8_title AS `p2_v8_title`, 
      w16.v9 AS `v9`, 
      row_number() OVER (ORDER BY w16.__o0 DESC NULLS FIRST, w16.__o1 ASC NULLS LAST, w16.__o2 ASC NULLS LAST) AS `__cg_row`
FROM with_w16 AS w16
), 
with_w18 AS (
SELECT 
      w17.v8__id AS `v10__id`, 
      w17.p2_v8_creationDate AS `p3_v10_creationDate`, 
      w17.p2_v8_id AS `p3_v10_id`, 
      w17.p2_v8_title AS `p3_v10_title`, 
      min(w17.__cg_row) AS `__o0`
FROM with_w17 AS w17
GROUP BY w17.v8__id, w17.p2_v8_creationDate, w17.p2_v8_id, w17.p2_v8_title
ORDER BY min(w17.__cg_row) ASC NULLS LAST
LIMIT 100), 
with_w19 AS (
SELECT 
      w18.v10__id AS `v10__id`, 
      w18.p3_v10_creationDate AS `p3_v10_creationDate`, 
      w18.p3_v10_id AS `p3_v10_id`, 
      w18.p3_v10_title AS `p3_v10_title`, 
      row_number() OVER (ORDER BY w18.__o0 ASC NULLS LAST) AS `__cg_row`
FROM with_w18 AS w18
), 
with_w20 AS (
SELECT 
      transform(array_sort(collect_list(CASE WHEN NOT isnull(w19.v10__id) THEN named_struct('k', w19.__cg_row, 'v', named_struct('_1', w19.v10__id, '_2', w19.p3_v10_creationDate, '_3', w19.p3_v10_id, '_4', w19.p3_v10_title)) END), (__cg_l, __cg_r) -> CASE WHEN __cg_l.k < __cg_r.k THEN -1 WHEN __cg_l.k > __cg_r.k THEN 1 ELSE 0 END), __cg_t -> __cg_t.v) AS `v11`
FROM with_w19 AS w19
), 
with_w21 AS (
SELECT 
      w20.v11 AS `v28`
FROM with_w20 AS w20
), 
with_w22 AS (
SELECT 
      w21.v28 AS `v28`, 
      __cg_element AS `v29`, 
      __cg_position AS `__o0`
FROM with_w21 AS w21
LATERAL VIEW posexplode(w21.v28) AS __cg_position, __cg_element
), 
with_w23 AS (
SELECT 
      v30.birthday AS `__cg_w23_c0`, 
      v30.browserUsed AS `__cg_w23_c1`, 
      v30.creationDate AS `__cg_w23_c2`, 
      v30.email AS `__cg_w23_c3`, 
      v30.firstName AS `__cg_w23_c4`, 
      v30.gender AS `__cg_w23_c5`, 
      v30.id AS `__cg_w23_c6`, 
      v30.lastName AS `__cg_w23_c7`, 
      v30.locationIP AS `__cg_w23_c8`, 
      v30.speaks AS `__cg_w23_c9`, 
      0 AS `__cg_w23_c10`
FROM with_w22 AS w22
CROSS JOIN ldbc.Person AS v30
JOIN ldbc.Forum_hasMember_Person AS v31 ON v31.PersonId = v30.id
JOIN ldbc.Forum AS v32 ON v31.ForumId = v32.id
WHERE v32.id = (w22.v29)._1
), 
with_w24 AS (
SELECT 
      w15.__cg_w15_c0 AS `__cg_c0`, 
      w15.__cg_w15_c1 AS `__cg_c1`, 
      w15.__cg_w15_c2 AS `__cg_c2`, 
      w15.__cg_w15_c3 AS `__cg_c3`, 
      w15.__cg_w15_c4 AS `__cg_c4`, 
      w15.__cg_w15_c5 AS `__cg_c5`, 
      w15.__cg_w15_c6 AS `__cg_c6`, 
      w15.__cg_w15_c7 AS `__cg_c7`, 
      w15.__cg_w15_c8 AS `__cg_c8`, 
      w15.__cg_w15_c9 AS `__cg_c9`, 
      w15.__cg_w15_c10 AS `__cg_c10`
FROM with_w15 AS w15

UNION ALL
SELECT 
      w23.__cg_w23_c0 AS `__cg_c0`, 
      w23.__cg_w23_c1 AS `__cg_c1`, 
      w23.__cg_w23_c2 AS `__cg_c2`, 
      w23.__cg_w23_c3 AS `__cg_c3`, 
      w23.__cg_w23_c4 AS `__cg_c4`, 
      w23.__cg_w23_c5 AS `__cg_c5`, 
      w23.__cg_w23_c6 AS `__cg_c6`, 
      w23.__cg_w23_c7 AS `__cg_c7`, 
      w23.__cg_w23_c8 AS `__cg_c8`, 
      w23.__cg_w23_c9 AS `__cg_c9`, 
      w23.__cg_w23_c10 AS `__cg_c10`
FROM with_w23 AS w23
), 
with_call_union_25 AS (
SELECT 
      w24.__cg_c0 AS `person.birthday`, 
      w24.__cg_c1 AS `person.browserUsed`, 
      w24.__cg_c2 AS `person.creationDate`, 
      w24.__cg_c3 AS `person.email`, 
      w24.__cg_c4 AS `person.firstName`, 
      w24.__cg_c5 AS `person.gender`, 
      w24.__cg_c6 AS `person.id`, 
      w24.__cg_c7 AS `person.lastName`, 
      w24.__cg_c8 AS `person.locationIP`, 
      w24.__cg_c9 AS `person.speaks`, 
      w24.__cg_c10 AS `messageCount`
FROM with_w24 AS w24
)
SELECT 
      call_union_25.`person.id` AS `personId`, 
      call_union_25.`person.firstName` AS `personFirstName`, 
      call_union_25.`person.lastName` AS `personLastName`, 
      call_union_25.`person.creationDate` AS `personCreationDate`, 
      coalesce(sum(call_union_25.messageCount), 0) AS `messageCount`
FROM with_call_union_25 AS call_union_25
GROUP BY call_union_25.`person.id`, call_union_25.`person.firstName`, call_union_25.`person.lastName`, call_union_25.`person.creationDate`
ORDER BY coalesce(sum(call_union_25.messageCount), 0) DESC NULLS FIRST, call_union_25.`person.id` ASC NULLS LAST
LIMIT 100
-- column personId: Value [("personId", "personId")]
-- column personFirstName: Value [("personFirstName", "personFirstName")]
-- column personLastName: Value [("personLastName", "personLastName")]
-- column personCreationDate: Value [("personCreationDate", "personCreationDate")]
-- column messageCount: Value [("messageCount", "messageCount")]