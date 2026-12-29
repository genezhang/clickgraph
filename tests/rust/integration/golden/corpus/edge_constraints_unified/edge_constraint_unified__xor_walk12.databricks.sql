WITH RECURSIVE vlp_v1_path AS (
    SELECT 
        start_node.id as start_id,
        end_node.id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.id, end_node.id) as path_nodes,
        array(struct(rel.src, rel.dst)) as path_edges,
        end_node.born as end_cg_born
    FROM db.p AS start_node
    JOIN db.kxor AS rel ON start_node.id = rel.src
    JOIN db.p AS end_node ON rel.dst = end_node.id
    WHERE (CAST(start_node.born > 1970 AS BOOLEAN) <> CAST(end_node.born > 1970 AS BOOLEAN))
    UNION ALL
    SELECT
        vp.start_id,
        end_node.id as end_id,
        vp.hop_count + 1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        concat(vp.path_nodes, array(end_node.id)) as path_nodes,
        concat(vp.path_edges, array(struct(rel.src, rel.dst))) as path_edges,
        end_node.born as end_cg_born
    FROM vlp_v1_path vp
    JOIN db.kxor AS rel ON vp.end_id = rel.src
    JOIN db.p AS end_node ON rel.dst = end_node.id
    WHERE vp.hop_count < 2
      AND NOT array_contains(vp.path_edges, struct(rel.src, rel.dst))
      AND (CAST(vp.end_cg_born > 1970 AS BOOLEAN) <> CAST(end_node.born > 1970 AS BOOLEAN))
)
SELECT 
      count(*) AS `n`
FROM vlp_v1_path AS v1
JOIN db.p AS v0 ON v1.start_id = v0.id
JOIN db.p AS v2 ON v1.end_id = v2.id

-- column n: Value [("n", "n")]