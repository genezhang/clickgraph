WITH vlp_v1_path AS (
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
    WHERE (start_node.bank_id = 'B001') AND (start_node.account_number = 'ACC001')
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
    WHERE (start_node.bank_id = 'B001') AND (start_node.account_number = 'ACC001') AND NOT (rel.transfer_id = rel_2.transfer_id)
)
SELECT 
      v1.hop_count AS `length(p)`, 
      v2.bank_id AS `dest.bank_id`, 
      v2.account_number AS `dest.account_number`
FROM vlp_v1_path AS v1
JOIN db_composite_id.accounts AS v0 ON v1.start_bank_id = v0.bank_id AND v1.start_account_number = v0.account_number
JOIN db_composite_id.accounts AS v2 ON v1.end_bank_id = v2.bank_id AND v1.end_account_number = v2.account_number
WHERE (v0.bank_id = 'B001' AND v0.account_number = 'ACC001')
LIMIT 10
-- column length(p): Value [("length(p)", "length(p)")]
-- column dest.bank_id: Value [("dest.bank_id", "dest.bank_id")]
-- column dest.account_number: Value [("dest.account_number", "dest.account_number")]