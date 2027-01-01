WITH __cg_nodes_Airport__cg_rows AS (
SELECT 
      e.origin_code AS `code`, 
      e.origin_city AS `city__cg0`, 
      NULL AS `city__cg1`, 
      e.origin_state AS `state__cg0`, 
      NULL AS `state__cg1`
FROM db_denormalized.flights_denorm AS e

UNION ALL
SELECT 
      e.dest_code AS `code`, 
      NULL AS `city__cg0`, 
      e.dest_city AS `city__cg1`, 
      NULL AS `state__cg0`, 
      e.dest_state AS `state__cg1`
FROM db_denormalized.flights_denorm AS e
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
        node_1.code as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code) as path_nodes,
        array(struct(rel.flight_id, rel.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN db_denormalized.flights_denorm AS rel ON start_node.code = rel.origin_code
    JOIN __cg_nodes_Airport AS node_1 ON rel.dest_code = node_1.code
    WHERE (start_node.city = 'Seattle')
    UNION ALL
    SELECT 
        start_node.code as start_id,
        node_2.code as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(start_node.code, node_1.code, node_2.code) as path_nodes,
        array(struct(rel.flight_id, rel.flight_number), struct(rel_2.flight_id, rel_2.flight_number)) as path_edges
    FROM __cg_nodes_Airport AS start_node
    JOIN db_denormalized.flights_denorm AS rel ON start_node.code = rel.origin_code
    JOIN __cg_nodes_Airport AS node_1 ON rel.dest_code = node_1.code
    JOIN db_denormalized.flights_denorm AS rel_2 ON node_1.code = rel_2.origin_code
    JOIN __cg_nodes_Airport AS node_2 ON rel_2.dest_code = node_2.code
    WHERE (start_node.city = 'Seattle') AND NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number))
)
SELECT 
      v2.city AS `b.city`
FROM vlp_v1_path AS v1
JOIN __cg_nodes_Airport AS v0 ON v1.start_id = v0.code
JOIN __cg_nodes_Airport AS v2 ON v1.end_id = v2.code
WHERE v0.city = 'Seattle'

-- column b.city: Value [("b.city", "b.city")]