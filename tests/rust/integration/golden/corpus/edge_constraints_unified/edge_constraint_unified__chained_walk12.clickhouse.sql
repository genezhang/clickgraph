WITH RECURSIVE vlp_v1_path AS (
    SELECT 
        start_node.id as start_id,
        end_node.id as end_id,
        1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [start_node.id, end_node.id] as path_nodes,
        [tuple(rel.src, rel.dst)] as path_edges,
        end_node.born as end_cg_born
    FROM db.p AS start_node
    JOIN db.kchain AS rel ON start_node.id = rel.src
    JOIN db.p AS end_node ON rel.dst = end_node.id
    WHERE (start_node.born < end_node.born AND end_node.born < 1990)
    UNION ALL
    SELECT
        vp.start_id,
        end_node.id as end_id,
        vp.hop_count + 1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        arrayConcat(vp.path_nodes, [end_node.id]) as path_nodes,
        arrayConcat(vp.path_edges, [tuple(rel.src, rel.dst)]) as path_edges,
        end_node.born as end_cg_born
    FROM vlp_v1_path vp
    JOIN db.kchain AS rel ON vp.end_id = rel.src
    JOIN db.p AS end_node ON rel.dst = end_node.id
    WHERE vp.hop_count < 2
      AND NOT has(vp.path_edges, tuple(rel.src, rel.dst))
      AND (vp.end_cg_born < end_node.born AND end_node.born < 1990)
)
SELECT 
      count(*) AS "n"
FROM vlp_v1_path AS v1
JOIN db.p AS v0 ON v1.start_id = v0.id
JOIN db.p AS v2 ON v1.end_id = v2.id

-- column n: Value [("n", "n")]