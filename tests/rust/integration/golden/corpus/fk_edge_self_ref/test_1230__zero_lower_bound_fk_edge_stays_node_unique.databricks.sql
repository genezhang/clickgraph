WITH vlp_v1_path AS (
    SELECT 
        start_node.object_id as start_id,
        start_node.object_id as end_id,
        0 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.object_id) as path_nodes,
        (
            SELECT slice(array(struct(__seed_edge.object_id, __seed_edge.parent_id)), 1, 0)
            FROM test_integration.fs_objects_single AS __seed_edge
            LIMIT 1
        ) as path_edges
    FROM test_integration.fs_objects_single AS start_node
    UNION ALL
    SELECT 
        start_node.object_id as start_id,
        node_1.object_id as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.object_id, node_1.object_id) as path_nodes,
        array(struct(rel.object_id, rel.parent_id)) as path_edges
    FROM test_integration.fs_objects_single AS start_node
    JOIN test_integration.fs_objects_single AS rel ON start_node.object_id = rel.object_id
    JOIN test_integration.fs_objects_single AS node_1 ON rel.parent_id = node_1.object_id
    UNION ALL
    SELECT 
        start_node.object_id as start_id,
        node_2.object_id as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.object_id, node_1.object_id, node_2.object_id) as path_nodes,
        array(struct(rel.object_id, rel.parent_id), struct(rel_2.object_id, rel_2.parent_id)) as path_edges
    FROM test_integration.fs_objects_single AS start_node
    JOIN test_integration.fs_objects_single AS rel ON start_node.object_id = rel.object_id
    JOIN test_integration.fs_objects_single AS node_1 ON rel.parent_id = node_1.object_id
    JOIN test_integration.fs_objects_single AS rel_2 ON node_1.object_id = rel_2.object_id
    JOIN test_integration.fs_objects_single AS node_2 ON rel_2.parent_id = node_2.object_id
    WHERE NOT (struct(rel.object_id, rel.parent_id) = struct(rel_2.object_id, rel_2.parent_id))
    UNION ALL
    SELECT 
        start_node.object_id as start_id,
        node_3.object_id as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.object_id, node_1.object_id, node_2.object_id, node_3.object_id) as path_nodes,
        array(struct(rel.object_id, rel.parent_id), struct(rel_2.object_id, rel_2.parent_id), struct(rel_3.object_id, rel_3.parent_id)) as path_edges
    FROM test_integration.fs_objects_single AS start_node
    JOIN test_integration.fs_objects_single AS rel ON start_node.object_id = rel.object_id
    JOIN test_integration.fs_objects_single AS node_1 ON rel.parent_id = node_1.object_id
    JOIN test_integration.fs_objects_single AS rel_2 ON node_1.object_id = rel_2.object_id
    JOIN test_integration.fs_objects_single AS node_2 ON rel_2.parent_id = node_2.object_id
    JOIN test_integration.fs_objects_single AS rel_3 ON node_2.object_id = rel_3.object_id
    JOIN test_integration.fs_objects_single AS node_3 ON rel_3.parent_id = node_3.object_id
    WHERE NOT (struct(rel.object_id, rel.parent_id) = struct(rel_2.object_id, rel_2.parent_id)) AND NOT (struct(rel.object_id, rel.parent_id) = struct(rel_3.object_id, rel_3.parent_id)) AND NOT (struct(rel_2.object_id, rel_2.parent_id) = struct(rel_3.object_id, rel_3.parent_id))
)
SELECT 
      count(*) AS `count(*)`
FROM vlp_v1_path AS v1
JOIN test_integration.fs_objects_single AS v0 ON v1.start_id = v0.object_id
JOIN test_integration.fs_objects_single AS v2 ON v1.end_id = v2.object_id

-- column count(*): Value [("count(*)", "count(*)")]