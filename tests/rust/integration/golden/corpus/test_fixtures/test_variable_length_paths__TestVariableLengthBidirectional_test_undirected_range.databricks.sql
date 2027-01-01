WITH v1_both AS (
SELECT 
      e.followed_id AS `followed_id`, 
      e.follower_id AS `follower_id`, 
      e.since AS `since`, 
      e.follower_id AS `__cg_start_0`, 
      e.followed_id AS `__cg_end_0`
FROM test_integration.follows AS e

UNION ALL
SELECT 
      e.followed_id AS `followed_id`, 
      e.follower_id AS `follower_id`, 
      e.since AS `since`, 
      e.followed_id AS `__cg_start_0`, 
      e.follower_id AS `__cg_end_0`
FROM test_integration.follows AS e
WHERE e.follower_id <> e.followed_id
), 
vlp_v1_path AS (
    SELECT 
        start_node.user_id as start_id,
        node_1.user_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN v1_both AS rel ON start_node.user_id = rel.__cg_start_0
    JOIN test_integration.users AS node_1 ON rel.__cg_end_0 = node_1.user_id
    WHERE (start_node.name = 'Bob')
    UNION ALL
    SELECT 
        start_node.user_id as start_id,
        node_2.user_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.user_id, node_1.user_id, node_2.user_id) as path_nodes,
        array(struct(rel.follower_id, rel.followed_id), struct(rel_2.follower_id, rel_2.followed_id)) as path_edges
    FROM test_integration.users AS start_node
    JOIN v1_both AS rel ON start_node.user_id = rel.__cg_start_0
    JOIN test_integration.users AS node_1 ON rel.__cg_end_0 = node_1.user_id
    JOIN v1_both AS rel_2 ON node_1.user_id = rel_2.__cg_start_0
    JOIN test_integration.users AS node_2 ON rel_2.__cg_end_0 = node_2.user_id
    WHERE (start_node.name = 'Bob') AND NOT (struct(rel.follower_id, rel.followed_id) = struct(rel_2.follower_id, rel_2.followed_id))
)
SELECT DISTINCT 
      v2.name AS `b.name`
FROM vlp_v1_path AS v1
JOIN test_integration.users AS v0 ON v1.start_id = v0.user_id
JOIN test_integration.users AS v2 ON v1.end_id = v2.user_id
WHERE v0.name = 'Bob'
ORDER BY `b.name` ASC NULLS LAST

-- column b.name: Value [("b.name", "b.name")]