WITH vlp_v1_path AS (
    SELECT 
        toString(tuple(start_node.region, start_node.object_id)) as start_id,
        toString(tuple(node_1.region, node_1.object_id)) as end_id,
        1 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [toString(tuple(start_node.region, start_node.object_id)), toString(tuple(node_1.region, node_1.object_id))] as path_nodes,
        [tuple(rel.region, rel.object_id, rel.parent_region, rel.parent_id)] as path_edges,
        start_node.region as start_region,
        start_node.object_id as start_object_id,
        node_1.region as end_region,
        node_1.object_id as end_object_id
    FROM test_integration.fs_objects_composite AS start_node
    JOIN test_integration.fs_objects_composite AS rel ON start_node.region = rel.region AND start_node.object_id = rel.object_id
    JOIN test_integration.fs_objects_composite AS node_1 ON rel.parent_region = node_1.region AND rel.parent_id = node_1.object_id
    WHERE (start_node.name = 'doc')
    UNION ALL
    SELECT 
        toString(tuple(start_node.region, start_node.object_id)) as start_id,
        toString(tuple(node_2.region, node_2.object_id)) as end_id,
        2 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [toString(tuple(start_node.region, start_node.object_id)), toString(tuple(node_1.region, node_1.object_id)), toString(tuple(node_2.region, node_2.object_id))] as path_nodes,
        [tuple(rel.region, rel.object_id, rel.parent_region, rel.parent_id), tuple(rel_2.region, rel_2.object_id, rel_2.parent_region, rel_2.parent_id)] as path_edges,
        start_node.region as start_region,
        start_node.object_id as start_object_id,
        node_2.region as end_region,
        node_2.object_id as end_object_id
    FROM test_integration.fs_objects_composite AS start_node
    JOIN test_integration.fs_objects_composite AS rel ON start_node.region = rel.region AND start_node.object_id = rel.object_id
    JOIN test_integration.fs_objects_composite AS node_1 ON rel.parent_region = node_1.region AND rel.parent_id = node_1.object_id
    JOIN test_integration.fs_objects_composite AS rel_2 ON node_1.region = rel_2.region AND node_1.object_id = rel_2.object_id
    JOIN test_integration.fs_objects_composite AS node_2 ON rel_2.parent_region = node_2.region AND rel_2.parent_id = node_2.object_id
    WHERE (start_node.name = 'doc') AND NOT (tuple(rel.region, rel.object_id, rel.parent_region, rel.parent_id) = tuple(rel_2.region, rel_2.object_id, rel_2.parent_region, rel_2.parent_id))
    UNION ALL
    SELECT 
        toString(tuple(start_node.region, start_node.object_id)) as start_id,
        toString(tuple(node_3.region, node_3.object_id)) as end_id,
        3 as hop_count,
        CAST([] AS Array(String)) as path_relationships,
        [toString(tuple(start_node.region, start_node.object_id)), toString(tuple(node_1.region, node_1.object_id)), toString(tuple(node_2.region, node_2.object_id)), toString(tuple(node_3.region, node_3.object_id))] as path_nodes,
        [tuple(rel.region, rel.object_id, rel.parent_region, rel.parent_id), tuple(rel_2.region, rel_2.object_id, rel_2.parent_region, rel_2.parent_id), tuple(rel_3.region, rel_3.object_id, rel_3.parent_region, rel_3.parent_id)] as path_edges,
        start_node.region as start_region,
        start_node.object_id as start_object_id,
        node_3.region as end_region,
        node_3.object_id as end_object_id
    FROM test_integration.fs_objects_composite AS start_node
    JOIN test_integration.fs_objects_composite AS rel ON start_node.region = rel.region AND start_node.object_id = rel.object_id
    JOIN test_integration.fs_objects_composite AS node_1 ON rel.parent_region = node_1.region AND rel.parent_id = node_1.object_id
    JOIN test_integration.fs_objects_composite AS rel_2 ON node_1.region = rel_2.region AND node_1.object_id = rel_2.object_id
    JOIN test_integration.fs_objects_composite AS node_2 ON rel_2.parent_region = node_2.region AND rel_2.parent_id = node_2.object_id
    JOIN test_integration.fs_objects_composite AS rel_3 ON node_2.region = rel_3.region AND node_2.object_id = rel_3.object_id
    JOIN test_integration.fs_objects_composite AS node_3 ON rel_3.parent_region = node_3.region AND rel_3.parent_id = node_3.object_id
    WHERE (start_node.name = 'doc') AND NOT (tuple(rel.region, rel.object_id, rel.parent_region, rel.parent_id) = tuple(rel_2.region, rel_2.object_id, rel_2.parent_region, rel_2.parent_id)) AND NOT (tuple(rel.region, rel.object_id, rel.parent_region, rel.parent_id) = tuple(rel_3.region, rel_3.object_id, rel_3.parent_region, rel_3.parent_id)) AND NOT (tuple(rel_2.region, rel_2.object_id, rel_2.parent_region, rel_2.parent_id) = tuple(rel_3.region, rel_3.object_id, rel_3.parent_region, rel_3.parent_id))
)
SELECT 
      v2.name AS "b.name"
FROM vlp_v1_path AS v1
JOIN test_integration.fs_objects_composite AS v0 ON v1.start_region = v0.region AND v1.start_object_id = v0.object_id
JOIN test_integration.fs_objects_composite AS v2 ON v1.end_region = v2.region AND v1.end_object_id = v2.object_id
WHERE v0.name = 'doc'

-- column b.name: Value [("b.name", "b.name")]