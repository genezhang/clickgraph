WITH with_w1 AS (
SELECT 
      __cg_element AS `v0`, 
      __cg_position AS `__o0`
FROM (SELECT 1) AS __cg_one
LATERAL VIEW posexplode(array(to_variant_object(map('date', CAST(1300000000000 AS VARIANT), 'letter', CAST('A' AS VARIANT), 'tag', CAST('Hamid_Karzai' AS VARIANT))), to_variant_object(map('date', CAST(1340000000000 AS VARIANT), 'letter', CAST('B' AS VARIANT), 'tag', CAST('Rumi' AS VARIANT))))) AS __cg_position, __cg_element
), 
with_w2 AS (
SELECT 
      CAST(w1.v0['letter'] AS STRING) AS `v1`, 
      CAST(w1.v0['tag'] AS STRING) AS `v2`, 
      CAST(w1.v0['date'] AS BIGINT) AS `v3`, 
      w1.__o0 AS `__o0`
FROM with_w1 AS w1
), 
with_w3 AS (
SELECT 
      w2.v2 AS `v4`, 
      w2.v3 AS `v5`, 
      w2.v1 AS `v6`, 
      w2.__o0 AS `__o0`
FROM with_w2 AS w2
), 
v9_labels AS (
SELECT 
      'Comment' AS `__cg_label`, 
      e.id AS `__cg_id_0`, 
      e.creationDate AS `p2_v9_creationDate__cg0`, 
      NULL AS `p2_v9_creationDate__cg1`
FROM ldbc.Comment AS e

UNION ALL
SELECT 
      'Post' AS `__cg_label`, 
      e.id AS `__cg_id_0`, 
      NULL AS `p2_v9_creationDate__cg0`, 
      e.creationDate AS `p2_v9_creationDate__cg1`
FROM ldbc.Post AS e
), 
v8_rels AS (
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
v10_rels AS (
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
with_w7 AS (
SELECT 
      w3.v4 AS `v4`, 
      w3.v5 AS `v5`, 
      w3.v6 AS `v6`, 
      v7.id AS `v7__id`, 
      v7.id AS `p2_v7_id`, 
      v9.__cg_label AS `v9____cg_label`, 
      v9.__cg_id_0 AS `v9____cg_id_0`, 
      CASE WHEN regexp_replace(regexp_replace(typeof(v9.p2_v9_creationDate__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(v9.p2_v9_creationDate__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(v9.p2_v9_creationDate__cg0, v9.p2_v9_creationDate__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END AS `p2_v9_creationDate`, 
      v11.id AS `v11__id`, 
      v11.name AS `p3_v11_name`
FROM with_w3 AS w3
CROSS JOIN ldbc.Person AS v7
JOIN v8_rels AS v8 ON v8.__cg_start_0 = v7.id
JOIN v9_labels AS v9 ON v8.__cg_end_label = v9.__cg_label AND v8.__cg_end_0 = v9.__cg_id_0
JOIN v10_rels AS v10 ON v10.__cg_start_label = v9.__cg_label AND v10.__cg_start_0 = v9.__cg_id_0
JOIN ldbc.Tag AS v11 ON v10.__cg_end_0 = v11.id
WHERE (v11.name = w3.v4 AND to_date(CASE WHEN regexp_replace(regexp_replace(typeof(v9.p2_v9_creationDate__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(v9.p2_v9_creationDate__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(v9.p2_v9_creationDate__cg0, v9.p2_v9_creationDate__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END) = to_date(w3.v5))
), 
optional_d8 AS (
SELECT DISTINCT 
      w7.v11__id AS `v11__id`, 
      w7.v5 AS `v5`, 
      w7.v7__id AS `v7__id`
FROM with_w7 AS w7
), 
v15_labels AS (
SELECT 
      'Comment' AS `__cg_label`, 
      e.id AS `__cg_id_0`, 
      e.creationDate AS `p3_v15_creationDate__cg0`, 
      NULL AS `p3_v15_creationDate__cg1`
FROM ldbc.Comment AS e

UNION ALL
SELECT 
      'Post' AS `__cg_label`, 
      e.id AS `__cg_id_0`, 
      NULL AS `p3_v15_creationDate__cg0`, 
      e.creationDate AS `p3_v15_creationDate__cg1`
FROM ldbc.Post AS e
), 
v12_both AS (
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
v14_rels AS (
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
v16_rels AS (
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
optional_o9 AS (
SELECT 
      d8.v7__id AS `v7__id`, 
      d8.v11__id AS `v11__id`, 
      d8.v5 AS `v5`, 
      v13.id AS `v13__id`, 
      v15.__cg_label AS `v15____cg_label`, 
      v15.__cg_id_0 AS `v15____cg_id_0`, 
      CASE WHEN regexp_replace(regexp_replace(typeof(v15.p3_v15_creationDate__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(v15.p3_v15_creationDate__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(v15.p3_v15_creationDate__cg0, v15.p3_v15_creationDate__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END AS `p3_v15_creationDate`
FROM optional_d8 AS d8
JOIN v12_both AS v12 ON v12.__cg_start_0 = d8.v7__id
JOIN ldbc.Person AS v13 ON v12.__cg_end_0 = v13.id
JOIN v14_rels AS v14 ON v14.__cg_start_0 = v13.id
JOIN v15_labels AS v15 ON v14.__cg_end_label = v15.__cg_label AND v14.__cg_end_0 = v15.__cg_id_0
JOIN v16_rels AS v16 ON v16.__cg_start_label = v15.__cg_label AND v16.__cg_start_0 = v15.__cg_id_0 AND v16.__cg_end_0 = d8.v11__id
WHERE to_date(CASE WHEN regexp_replace(regexp_replace(typeof(v15.p3_v15_creationDate__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(v15.p3_v15_creationDate__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(v15.p3_v15_creationDate__cg0, v15.p3_v15_creationDate__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END) = to_date(d8.v5)
), 
with_w14 AS (
SELECT 
      w7.v7__id AS `v17__id`, 
      w7.p2_v7_id AS `p3_v17_id`, 
      count(DISTINCT CASE WHEN w7.v9____cg_label IS NULL THEN NULL ELSE struct(w7.v9____cg_label, w7.v9____cg_id_0) END) AS `v18`, 
      count(DISTINCT o9.v13__id) AS `v19`, 
      w7.v6 AS `v20`, 
      w7.v4 AS `v21`, 
      w7.v5 AS `v22`
FROM with_w7 AS w7
LEFT JOIN optional_o9 AS o9 ON w7.v7__id = o9.v7__id AND w7.v11__id = o9.v11__id AND (w7.v5 = o9.v5 OR (w7.v5 IS NULL AND o9.v5 IS NULL))
GROUP BY w7.v7__id, w7.p2_v7_id, w7.v6, w7.v4, w7.v5
HAVING count(DISTINCT o9.v13__id) <= 10
), 
with_w15 AS (
SELECT 
      w14.v17__id AS `v23__id`, 
      w14.p3_v17_id AS `p3_v23_id`, 
      w14.v18 AS `v24`, 
      w14.v20 AS `v25`, 
      w14.v21 AS `v26`, 
      w14.v22 AS `v27`
FROM with_w14 AS w14
), 
with_w16 AS (
SELECT 
      w15.v23__id AS `v28__id`, 
      w15.p3_v23_id AS `p3_v28_id`, 
      coalesce(collect_list(to_variant_object(map('letter', CAST(w15.v25 AS VARIANT), 'messageCount', CAST(w15.v24 AS VARIANT)))), array()) AS `v29`
FROM with_w15 AS w15
GROUP BY w15.v23__id, w15.p3_v23_id
HAVING array_size(coalesce(collect_list(to_variant_object(map('letter', CAST(w15.v25 AS VARIANT), 'messageCount', CAST(w15.v24 AS VARIANT)))), array())) = 2
)
SELECT 
      w16.p3_v28_id AS `person1.id`, 
      try_element_at(transform(filter(w16.v29, v31 -> CAST(v31['letter'] AS STRING) = 'A'), v30 -> CAST(v30['messageCount'] AS BIGINT)), 1) AS `messageCountA`, 
      try_element_at(transform(filter(w16.v29, v33 -> CAST(v33['letter'] AS STRING) = 'B'), v32 -> CAST(v32['messageCount'] AS BIGINT)), 1) AS `messageCountB`
FROM with_w16 AS w16
ORDER BY try_element_at(transform(filter(w16.v29, v31 -> CAST(v31['letter'] AS STRING) = 'A'), v30 -> CAST(v30['messageCount'] AS BIGINT)), 1) + try_element_at(transform(filter(w16.v29, v33 -> CAST(v33['letter'] AS STRING) = 'B'), v32 -> CAST(v32['messageCount'] AS BIGINT)), 1) DESC NULLS FIRST, w16.p3_v28_id ASC NULLS LAST
LIMIT 20
-- column person1.id: Value [("person1.id", "person1.id")]
-- column messageCountA: Value [("messageCountA", "messageCountA")]
-- column messageCountB: Value [("messageCountB", "messageCountB")]