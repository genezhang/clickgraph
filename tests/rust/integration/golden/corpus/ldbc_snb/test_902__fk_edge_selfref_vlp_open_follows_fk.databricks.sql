WITH vlp_v1_path AS (
    SELECT 
        start_node.commentId as start_id,
        node_1.commentId as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.commentId, node_1.commentId) as path_nodes,
        array(struct(rel.commentId, rel.replyOfCommentId)) as path_edges
    FROM ldbc.comment AS start_node
    JOIN ldbc.comment AS rel ON start_node.commentId = rel.commentId
    JOIN ldbc.comment AS node_1 ON rel.replyOfCommentId = node_1.commentId
    UNION ALL
    SELECT 
        start_node.commentId as start_id,
        node_2.commentId as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.commentId, node_1.commentId, node_2.commentId) as path_nodes,
        array(struct(rel.commentId, rel.replyOfCommentId), struct(rel_2.commentId, rel_2.replyOfCommentId)) as path_edges
    FROM ldbc.comment AS start_node
    JOIN ldbc.comment AS rel ON start_node.commentId = rel.commentId
    JOIN ldbc.comment AS node_1 ON rel.replyOfCommentId = node_1.commentId
    JOIN ldbc.comment AS rel_2 ON node_1.commentId = rel_2.commentId
    JOIN ldbc.comment AS node_2 ON rel_2.replyOfCommentId = node_2.commentId
    WHERE NOT (struct(rel.commentId, rel.replyOfCommentId) = struct(rel_2.commentId, rel_2.replyOfCommentId))
)
SELECT 
      count(*) AS `c`
FROM vlp_v1_path AS v1
JOIN ldbc.comment AS v0 ON v1.start_id = v0.commentId
JOIN ldbc.comment AS v2 ON v1.end_id = v2.commentId

-- column c: Value [("c", "c")]