WITH with_w1 AS (
SELECT 
      v1.Dest AS `v3__code`, 
      v1.Dest AS `p2_v3_code`, 
      v1.Origin AS `v4__code`, 
      v1.Origin AS `p2_v4_code`
FROM test_integration.flights AS v1
WHERE (v1.Origin IS NOT NULL AND v1.Dest IS NOT NULL)
), 
__cg_nodes_Airport__cg_rows AS (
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
vlp_v5_path AS (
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
    WHERE (start_node.code IN (SELECT DISTINCT 
      w1.v4__code AS `id`
FROM with_w1 AS w1))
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
    WHERE (start_node.code IN (SELECT DISTINCT 
      w1.v4__code AS `id`
FROM with_w1 AS w1)) AND NOT (struct(rel.flight_id, rel.flight_number) = struct(rel_2.flight_id, rel_2.flight_number))
)
SELECT 
      w1.p2_v4_code AS `z.code`, 
      w1.p2_v3_code AS `c.code`
FROM vlp_v5_path AS v5
JOIN with_w1 AS w1 ON v5.start_id = w1.v4__code AND v5.end_id = w1.v3__code

-- column z.code: Value [("z.code", "z.code")]
-- column c.code: Value [("c.code", "c.code")]