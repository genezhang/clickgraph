WITH v1_both AS (
SELECT 
      e.follow_date AS `follow_date`, 
      e.follow_id AS `follow_id`, 
      e.followed_id AS `followed_id`, 
      e.follower_id AS `follower_id`, 
      e.follower_id AS `__cg_start_0`, 
      e.followed_id AS `__cg_end_0`
FROM test_integration.user_follows_test AS e

UNION ALL
SELECT 
      e.follow_date AS `follow_date`, 
      e.follow_id AS `follow_id`, 
      e.followed_id AS `followed_id`, 
      e.follower_id AS `follower_id`, 
      e.followed_id AS `__cg_start_0`, 
      e.follower_id AS `__cg_end_0`
FROM test_integration.user_follows_test AS e
WHERE e.follower_id <> e.followed_id
), 
vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(rel.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN v1_both AS rel ON start_node.user_id = rel.__cg_start_0
    JOIN test_integration.users_test AS node_1 ON rel.__cg_end_0 = node_1.user_id
    WHERE (start_node.user_id = 1)
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id) as path_nodes,
        array(rel.follow_id, rel_2.follow_id) as path_edges
    FROM test_integration.users_test AS start_node
    JOIN v1_both AS rel ON start_node.user_id = rel.__cg_start_0
    JOIN test_integration.users_test AS node_1 ON rel.__cg_end_0 = node_1.user_id
    JOIN v1_both AS rel_2 ON node_1.user_id = rel_2.__cg_start_0
    JOIN test_integration.users_test AS node_2 ON rel_2.__cg_end_0 = node_2.user_id
    WHERE (start_node.user_id = 1) AND NOT (rel.follow_id = rel_2.follow_id)
), 
with_w3 AS (
SELECT 
      v2.user_id AS `v3__user_id`, 
      v2.user_id AS `p2_v3_user_id`
FROM vlp_v1_path AS v1
JOIN test_integration.users_test AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.end_id = v2.user_id
WHERE v0.user_id = 1
)
SELECT 
      w3.p2_v3_user_id AS `userId`, 
      count(DISTINCT v5.post_id) AS `postCount`
FROM with_w3 AS w3
JOIN test_integration.posts_test AS v4 ON v4.author_id = w3.v3__user_id
JOIN test_integration.posts_test AS v5 ON v4.post_id = v5.post_id
GROUP BY w3.p2_v3_user_id
ORDER BY count(DISTINCT v5.post_id) DESC NULLS FIRST
LIMIT 5
-- column userId: Value [("userId", "userId")]
-- column postCount: Value [("postCount", "postCount")]