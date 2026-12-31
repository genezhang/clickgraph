WITH with_w1 AS (
SELECT 
      v2.bank_id AS `v3__bank_id`, 
      v2.account_number AS `v3__account_number`, 
      v2.account_number AS `p2_v3_account_number`, 
      v0.bank_id AS `v4__bank_id`, 
      v0.account_number AS `v4__account_number`, 
      v0.account_number AS `p2_v4_account_number`
FROM db_composite_id.accounts AS v0
JOIN db_composite_id.transfers AS v1 ON v1.from_bank_id = v0.bank_id AND v1.from_account_number = v0.account_number
JOIN db_composite_id.accounts AS v2 ON v1.to_bank_id = v2.bank_id AND v1.to_account_number = v2.account_number
), 
vlp_v5_path AS (
    SELECT 
        to_json(CAST(struct(start_node.bank_id, start_node.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')) as start_id,
        to_json(CAST(struct(node_1.bank_id, node_1.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')) as end_id,
        1 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(to_json(CAST(struct(start_node.bank_id, start_node.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')), to_json(CAST(struct(node_1.bank_id, node_1.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false'))) as path_nodes,
        array(rel.transfer_id) as path_edges,
        start_node.bank_id as start_bank_id,
        start_node.account_number as start_account_number,
        node_1.bank_id as end_bank_id,
        node_1.account_number as end_account_number
    FROM db_composite_id.accounts AS start_node
    JOIN db_composite_id.transfers AS rel ON start_node.bank_id = rel.from_bank_id AND start_node.account_number = rel.from_account_number
    JOIN db_composite_id.accounts AS node_1 ON rel.to_bank_id = node_1.bank_id AND rel.to_account_number = node_1.account_number
    WHERE ((start_node.bank_id, start_node.account_number) IN (SELECT DISTINCT 
      w1.v4__bank_id AS `id_0`, 
      w1.v4__account_number AS `id_1`
FROM with_w1 AS w1))
    UNION ALL
    SELECT 
        to_json(CAST(struct(start_node.bank_id, start_node.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')) as start_id,
        to_json(CAST(struct(node_2.bank_id, node_2.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')) as end_id,
        2 as hop_count,
        CAST(array() AS ARRAY<STRING>) as path_relationships,
        array(to_json(CAST(struct(start_node.bank_id, start_node.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')), to_json(CAST(struct(node_1.bank_id, node_1.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false')), to_json(CAST(struct(node_2.bank_id, node_2.account_number) AS STRUCT<_1: STRING, _2: STRING>), map('ignoreNullFields', 'false'))) as path_nodes,
        array(rel.transfer_id, rel_2.transfer_id) as path_edges,
        start_node.bank_id as start_bank_id,
        start_node.account_number as start_account_number,
        node_2.bank_id as end_bank_id,
        node_2.account_number as end_account_number
    FROM db_composite_id.accounts AS start_node
    JOIN db_composite_id.transfers AS rel ON start_node.bank_id = rel.from_bank_id AND start_node.account_number = rel.from_account_number
    JOIN db_composite_id.accounts AS node_1 ON rel.to_bank_id = node_1.bank_id AND rel.to_account_number = node_1.account_number
    JOIN db_composite_id.transfers AS rel_2 ON node_1.bank_id = rel_2.from_bank_id AND node_1.account_number = rel_2.from_account_number
    JOIN db_composite_id.accounts AS node_2 ON rel_2.to_bank_id = node_2.bank_id AND rel_2.to_account_number = node_2.account_number
    WHERE ((start_node.bank_id, start_node.account_number) IN (SELECT DISTINCT 
      w1.v4__bank_id AS `id_0`, 
      w1.v4__account_number AS `id_1`
FROM with_w1 AS w1)) AND NOT (rel.transfer_id = rel_2.transfer_id)
)
SELECT 
      w1.p2_v4_account_number AS `x`, 
      w1.p2_v3_account_number AS `y`
FROM vlp_v5_path AS v5
JOIN with_w1 AS w1 ON v5.start_bank_id = w1.v4__bank_id AND v5.start_account_number = w1.v4__account_number AND v5.end_bank_id = w1.v3__bank_id AND v5.end_account_number = w1.v3__account_number

-- column x: Value [("x", "x")]
-- column y: Value [("y", "y")]