WITH RECURSIVE v2_labels AS (
SELECT 
      'Post' AS `__cg_label`, 
      e.post_id AS `__cg_id_0`
FROM test_integration.posts_test AS e

UNION ALL
SELECT 
      'User' AS `__cg_label`, 
      e.user_id AS `__cg_id_0`
FROM test_integration.users_test AS e
), 
vlp_v1_nodes AS (
SELECT 
      'Post' AS `__cg_label`, 
      e.post_id AS `__cg_id_0`, 
      concat('Post', ':', CAST(e.post_id AS STRING)) AS `__cg_key`
FROM test_integration.posts_test AS e

UNION ALL
SELECT 
      'User' AS `__cg_label`, 
      e.user_id AS `__cg_id_0`, 
      concat('User', ':', CAST(e.user_id AS STRING)) AS `__cg_key`
FROM test_integration.users_test AS e
), 
v1_rels AS (
SELECT 
      'FOLLOWS' AS `__cg_type`, 
      'User' AS `__cg_from_label`, 
      'User' AS `__cg_to_label`, 
      e.follow_id AS `__cg_rid_0`, 
      e.follower_id AS `__cg_from_0`, 
      e.followed_id AS `__cg_to_0`, 
      e.follower_id AS `__cg_start_0`, 
      e.followed_id AS `__cg_end_0`, 
      'User' AS `__cg_start_label`, 
      'User' AS `__cg_end_label`, 
      concat('FOLLOWS:User:User:', CAST(e.follow_id AS STRING)) AS `__cg_key`, 
      concat('User', ':', CAST(e.follower_id AS STRING)) AS `__cg_start_key`, 
      concat('User', ':', CAST(e.followed_id AS STRING)) AS `__cg_end_key`
FROM test_integration.user_follows_test AS e

UNION ALL
SELECT 
      'FOLLOWS' AS `__cg_type`, 
      'User' AS `__cg_from_label`, 
      'User' AS `__cg_to_label`, 
      e.follow_id AS `__cg_rid_0`, 
      e.follower_id AS `__cg_from_0`, 
      e.followed_id AS `__cg_to_0`, 
      e.followed_id AS `__cg_start_0`, 
      e.follower_id AS `__cg_end_0`, 
      'User' AS `__cg_start_label`, 
      'User' AS `__cg_end_label`, 
      concat('FOLLOWS:User:User:', CAST(e.follow_id AS STRING)) AS `__cg_key`, 
      concat('User', ':', CAST(e.followed_id AS STRING)) AS `__cg_start_key`, 
      concat('User', ':', CAST(e.follower_id AS STRING)) AS `__cg_end_key`
FROM test_integration.user_follows_test AS e
WHERE e.follower_id <> e.followed_id

UNION ALL
SELECT 
      'LIKED' AS `__cg_type`, 
      'User' AS `__cg_from_label`, 
      'Post' AS `__cg_to_label`, 
      e.like_id AS `__cg_rid_0`, 
      e.user_id AS `__cg_from_0`, 
      e.post_id AS `__cg_to_0`, 
      e.user_id AS `__cg_start_0`, 
      e.post_id AS `__cg_end_0`, 
      'User' AS `__cg_start_label`, 
      'Post' AS `__cg_end_label`, 
      concat('LIKED:User:Post:', CAST(e.like_id AS STRING)) AS `__cg_key`, 
      concat('User', ':', CAST(e.user_id AS STRING)) AS `__cg_start_key`, 
      concat('Post', ':', CAST(e.post_id AS STRING)) AS `__cg_end_key`
FROM test_integration.post_likes_test AS e

UNION ALL
SELECT 
      'LIKED' AS `__cg_type`, 
      'User' AS `__cg_from_label`, 
      'Post' AS `__cg_to_label`, 
      e.like_id AS `__cg_rid_0`, 
      e.user_id AS `__cg_from_0`, 
      e.post_id AS `__cg_to_0`, 
      e.post_id AS `__cg_start_0`, 
      e.user_id AS `__cg_end_0`, 
      'Post' AS `__cg_start_label`, 
      'User' AS `__cg_end_label`, 
      concat('LIKED:User:Post:', CAST(e.like_id AS STRING)) AS `__cg_key`, 
      concat('Post', ':', CAST(e.post_id AS STRING)) AS `__cg_start_key`, 
      concat('User', ':', CAST(e.user_id AS STRING)) AS `__cg_end_key`
FROM test_integration.post_likes_test AS e
), 
vlp_v1_bfs AS (
    SELECT DISTINCT vlp_v1_start.__cg_key AS start_id, vlp_v1_start.__cg_key AS node, CAST(0 AS INT) AS depth, CAST(1 AS INT) AS new
    FROM vlp_v1_nodes AS vlp_v1_start
    WHERE vlp_v1_start.__cg_key IS NOT NULL AND (vlp_v1_start.__cg_label = 'User') AND ((vlp_v1_start.__cg_label, vlp_v1_start.__cg_id_0) IN (SELECT DISTINCT 
      'User' AS `label`, 
      v0.user_id AS `id`
FROM test_integration.users_test AS v0
WHERE v0.user_id = 4))
    UNION ALL
    (SELECT DISTINCT vlp_v1_frontier.start_id AS start_id, vlp_v1_end.__cg_key AS node, CAST(vlp_v1_frontier.depth + 1 AS INT) AS depth, CAST(1 AS INT) AS new
    FROM vlp_v1_bfs AS vlp_v1_frontier
    JOIN v1_rels AS vlp_v1_rel ON vlp_v1_rel.__cg_start_key = vlp_v1_frontier.node
    JOIN vlp_v1_nodes AS vlp_v1_end ON vlp_v1_end.__cg_key = vlp_v1_rel.__cg_end_key
    WHERE vlp_v1_frontier.new = 1
      AND (vlp_v1_frontier.start_id, vlp_v1_end.__cg_key) NOT IN (SELECT start_id, node FROM vlp_v1_bfs)
    UNION ALL
    SELECT start_id, node, depth, CAST(0 AS INT) AS new
    FROM vlp_v1_bfs
    WHERE start_id IN (SELECT start_id FROM vlp_v1_bfs WHERE new = 1))
), 
vlp_v1_near AS (
    SELECT start_id, node AS end_id, depth AS hop_count FROM vlp_v1_bfs
    WHERE new = 1 AND depth >= 1
), 
vlp_v1_a_trails AS (
    SELECT start_node.__cg_label AS start_label, start_node.__cg_id_0 AS start_id, start_node.__cg_label AS end_label, start_node.__cg_id_0 AS end_id, CAST(0 AS INT) AS hop_count, CAST(array() AS ARRAY<STRING>) AS path_edges, array(start_node.__cg_key) AS path_nodes, start_node.__cg_key AS start_key, start_node.__cg_key AS end_key
    FROM vlp_v1_nodes AS start_node
    WHERE (start_node.__cg_label = 'User') AND ((start_node.__cg_label, start_node.__cg_id_0) IN (SELECT DISTINCT 
      'User' AS `label`, 
      v0.user_id AS `id`
FROM test_integration.users_test AS v0
WHERE v0.user_id = 4))
    UNION ALL
    SELECT vp.start_label AS start_label, vp.start_id AS start_id, end_node.__cg_label AS end_label, end_node.__cg_id_0 AS end_id, CAST(vp.hop_count + 1 AS INT) AS hop_count, concat(vp.path_edges, array(rel.__cg_key)) AS path_edges, concat(vp.path_nodes, array(end_node.__cg_key)) AS path_nodes, vp.start_key AS start_key, end_node.__cg_key AS end_key
    FROM vlp_v1_a_trails AS vp
    JOIN v1_rels AS rel ON rel.__cg_start_label = vp.end_label AND rel.__cg_start_0 = vp.end_id
    JOIN vlp_v1_nodes AS end_node ON end_node.__cg_label = rel.__cg_end_label AND end_node.__cg_id_0 = rel.__cg_end_0
    WHERE vp.hop_count < 6
      AND NOT array_contains(vp.path_edges, rel.__cg_key)
), 
vlp_v1_a_path AS (
    SELECT start_key AS start_id, end_key AS end_id, hop_count, path_edges, path_nodes
    FROM vlp_v1_a_trails
    WHERE hop_count >= 1
), 
vlp_v1_remaining AS (
    SELECT start_id, end_id FROM (
        SELECT v1.start_id AS start_id, v1.end_id AS end_id, 0 AS sat FROM (SELECT start_key AS start_id, end_key AS end_id, hop_count FROM vlp_v1_a_trails) AS v1 WHERE v1.start_id <> v1.end_id
        UNION ALL
        SELECT v1.start_id AS start_id, v1.end_id AS end_id, 1 AS sat FROM (SELECT start_key AS start_id, end_key AS end_id, hop_count FROM vlp_v1_a_trails) AS v1 WHERE (v1.hop_count > 2)
    ) GROUP BY start_id, end_id HAVING sum(sat) = 0
), 
vlp_v1_b_trails AS (
    SELECT start_node.__cg_label AS start_label, start_node.__cg_id_0 AS start_id, start_node.__cg_label AS end_label, start_node.__cg_id_0 AS end_id, CAST(0 AS INT) AS hop_count, CAST(array() AS ARRAY<STRING>) AS path_edges, array(start_node.__cg_key) AS path_nodes, start_node.__cg_key AS start_key, start_node.__cg_key AS end_key
    FROM vlp_v1_nodes AS start_node
    WHERE (start_node.__cg_label = 'User') AND ((start_node.__cg_label, start_node.__cg_id_0) IN (SELECT DISTINCT 
      'User' AS `label`, 
      v0.user_id AS `id`
FROM test_integration.users_test AS v0
WHERE v0.user_id = 4)) AND (start_node.__cg_key IN (SELECT start_id FROM vlp_v1_remaining))
    UNION ALL
    SELECT vp.start_label AS start_label, vp.start_id AS start_id, end_node.__cg_label AS end_label, end_node.__cg_id_0 AS end_id, CAST(vp.hop_count + 1 AS INT) AS hop_count, concat(vp.path_edges, array(rel.__cg_key)) AS path_edges, concat(vp.path_nodes, array(end_node.__cg_key)) AS path_nodes, vp.start_key AS start_key, end_node.__cg_key AS end_key
    FROM vlp_v1_b_trails AS vp
    JOIN v1_rels AS rel ON rel.__cg_start_label = vp.end_label AND rel.__cg_start_0 = vp.end_id
    JOIN vlp_v1_nodes AS end_node ON end_node.__cg_label = rel.__cg_end_label AND end_node.__cg_id_0 = rel.__cg_end_0
    WHERE NOT array_contains(vp.path_edges, rel.__cg_key)
), 
vlp_v1_b_path AS (
    SELECT start_key AS start_id, end_key AS end_id, hop_count, path_edges, path_nodes
    FROM vlp_v1_b_trails
    WHERE hop_count >= 1
), 
vlp_v1_path AS (
    SELECT start_id, end_id, hop_count, path_edges, path_nodes FROM vlp_v1_a_path
    UNION ALL
    SELECT start_id, end_id, hop_count, path_edges, path_nodes FROM vlp_v1_b_path
    WHERE (start_id, end_id) IN (SELECT start_id, end_id FROM vlp_v1_remaining)
), 
vlp_v1_shortest AS (
    SELECT start_id, end_id, hop_count FROM (
        SELECT v1.start_id AS start_id, v1.end_id AS end_id, v1.hop_count AS hop_count
        FROM vlp_v1_near AS v1
        WHERE (v1.hop_count > 2)
    )
    UNION ALL
    SELECT start_id, end_id, hop_count FROM (
        SELECT v1.start_id AS start_id, v1.end_id AS end_id, v1.hop_count AS hop_count, ROW_NUMBER() OVER (PARTITION BY v1.start_id, v1.end_id ORDER BY v1.hop_count) AS shortest
        FROM vlp_v1_path AS v1
        WHERE (v1.hop_count > 2) AND (v1.start_id, v1.end_id) IN (SELECT v1.start_id AS start_id, v1.end_id AS end_id FROM vlp_v1_near AS v1 WHERE NOT coalesce((v1.hop_count > 2), false)) AND v1.start_id <> v1.end_id
    ) WHERE shortest = 1
), 
vlp_v1_ends AS (
    SELECT vlp_v1_start.__cg_label AS start_label, vlp_v1_start.__cg_id_0 AS start_id, vlp_v1_end.__cg_label AS end_label, vlp_v1_end.__cg_id_0 AS end_id, p.hop_count AS hop_count
    FROM vlp_v1_shortest AS p
    JOIN vlp_v1_nodes AS vlp_v1_start ON vlp_v1_start.__cg_key = p.start_id
    JOIN vlp_v1_nodes AS vlp_v1_end ON vlp_v1_end.__cg_key = p.end_id
)
SELECT 
      count(*) AS `c`
FROM vlp_v1_ends AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN v2_labels AS v2 ON v1.end_label = v2.__cg_label AND v1.end_id = v2.__cg_id_0
WHERE (v0.user_id = 4 AND v1.hop_count > 2)

-- column c: Value [("c", "c")]