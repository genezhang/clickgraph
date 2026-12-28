WITH vlp_v1_path AS (
    SELECT 
        start_node.pid as start_id,
        node_2.pid as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.pid, node_1.pid, node_2.pid) as path_nodes,
        array(struct(rel.mgr_id, rel.emp_id), struct(rel_2.mgr_id, rel_2.emp_id)) as path_edges
    FROM testdb.people AS start_node
    JOIN testdb.reports AS rel ON start_node.pid = rel.emp_id
    JOIN testdb.people AS node_1 ON rel.mgr_id = node_1.pid
    JOIN testdb.reports AS rel_2 ON node_1.pid = rel_2.emp_id
    JOIN testdb.people AS node_2 ON rel_2.mgr_id = node_2.pid
    WHERE (start_node.pid = 2) AND (start_node.name = 'Bob') AND NOT (struct(rel.mgr_id, rel.emp_id) = struct(rel_2.mgr_id, rel_2.emp_id))
    UNION ALL
    SELECT 
        start_node.pid as start_id,
        node_3.pid as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.pid, node_1.pid, node_2.pid, node_3.pid) as path_nodes,
        array(struct(rel.mgr_id, rel.emp_id), struct(rel_2.mgr_id, rel_2.emp_id), struct(rel_3.mgr_id, rel_3.emp_id)) as path_edges
    FROM testdb.people AS start_node
    JOIN testdb.reports AS rel ON start_node.pid = rel.emp_id
    JOIN testdb.people AS node_1 ON rel.mgr_id = node_1.pid
    JOIN testdb.reports AS rel_2 ON node_1.pid = rel_2.emp_id
    JOIN testdb.people AS node_2 ON rel_2.mgr_id = node_2.pid
    JOIN testdb.reports AS rel_3 ON node_2.pid = rel_3.emp_id
    JOIN testdb.people AS node_3 ON rel_3.mgr_id = node_3.pid
    WHERE (start_node.pid = 2) AND (start_node.name = 'Bob') AND NOT (struct(rel.mgr_id, rel.emp_id) = struct(rel_2.mgr_id, rel_2.emp_id)) AND NOT (struct(rel.mgr_id, rel.emp_id) = struct(rel_3.mgr_id, rel_3.emp_id)) AND NOT (struct(rel_2.mgr_id, rel_2.emp_id) = struct(rel_3.mgr_id, rel_3.emp_id))
)
SELECT 
      v0.name AS `a.name`
FROM vlp_v1_path AS v1
JOIN testdb.people AS v0 ON v1.end_id = v0.pid
JOIN testdb.people AS v2 ON v1.start_id = v2.pid
WHERE (v2.pid = 2 AND v2.name = 'Bob')

-- column a.name: Value [("a.name", "a.name")]