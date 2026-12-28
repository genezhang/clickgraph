WITH __cg_nodes_Airport__cg_rows AS (
SELECT 
      e.Origin AS `code`, 
      e.OriginCityName AS `city__cg0`, 
      NULL AS `city__cg1`, 
      e.OriginState AS `state__cg0`, 
      NULL AS `state__cg1`
FROM test_integration.flights AS e

UNION ALL
SELECT 
      e.Dest AS `code`, 
      NULL AS `city__cg0`, 
      e.DestCityName AS `city__cg1`, 
      NULL AS `state__cg0`, 
      e.DestState AS `state__cg1`
FROM test_integration.flights AS e
), 
__cg_nodes_Airport AS (
SELECT 
      e.code AS `code`, 
      any_value(CASE WHEN regexp_replace(regexp_replace(typeof(e.city__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(e.city__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(e.city__cg0, e.city__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END, true) AS `city`, 
      any_value(CASE WHEN regexp_replace(regexp_replace(typeof(e.state__cg0), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') = regexp_replace(regexp_replace(typeof(e.state__cg1), '^(tinyint|smallint|int|bigint)$', 'int'), '^((var)?char\\(\\d+\\)|string( collate .*)?)$', 'string') THEN coalesce(e.state__cg0, e.state__cg1) ELSE raise_error('ClickGraph: a property has different types on different labels or types') END, true) AS `state`
FROM __cg_nodes_Airport__cg_rows AS e
WHERE NOT isnull(e.code)
GROUP BY e.code
), 
vlp_v1_path AS (
    SELECT 
        start_node.code as start_id,
        start_node.code as end_id,
        0 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code) as path_nodes,
        (
            SELECT slice(array(struct(__seed_edge.flight_id, __seed_edge.flight_number)), 1, 0)
            FROM test_integration.flights AS __seed_edge
            LIMIT 1
        ) as path_edges
    FROM __cg_nodes_Airport AS start_node
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_1.code as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code) as path_nodes,
        array(struct(rel.flight_id, rel.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN test_integration.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_2.code as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code, node_2.code) as path_nodes,
        array(struct(rel.flight_id, rel.flight_number), struct(rel_2.flight_id, rel_2.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN test_integration.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN test_integration.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    WHERE NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number))
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_3.code as end_id,
        3 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code, node_2.code, node_3.code) as path_nodes,
        array(struct(rel.flight_id, rel.flight_number), struct(rel_2.flight_id, rel_2.flight_number), struct(rel_3.flight_id, rel_3.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN test_integration.flights AS rel ON start_node.code = rel.Origin
    JOIN __cg_nodes_Airport AS node_1 ON rel.Dest = node_1.code
    JOIN test_integration.flights AS rel_2 ON node_1.code = rel_2.Origin
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.Dest = node_2.code
    JOIN test_integration.flights AS rel_3 ON node_2.code = rel_3.Origin
    JOIN __cg_nodes_Airport AS node_3 ON rel_3.Dest = node_3.code
    WHERE NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number)) AND NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_3.flight_id, rel_3.flight_number)) AND NOT (struct(rel_2.flight_id, rel_2.flight_number) = struct(rel_3.flight_id, rel_3.flight_number))
)
SELECT 
      count(*) AS `count(*)`
FROM vlp_v1_path AS v1
JOIN __cg_nodes_Airport AS v0 ON v1.start_id = v0.code
JOIN __cg_nodes_Airport AS v2 ON v1.end_id = v2.code

-- column count(*): Value [("count(*)", "count(*)")]