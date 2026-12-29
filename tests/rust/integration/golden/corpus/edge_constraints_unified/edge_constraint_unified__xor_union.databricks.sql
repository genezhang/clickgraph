WITH v1_rels AS (
SELECT 
      'KXOR' AS `__cg_type`, 
      'P' AS `__cg_from_label`, 
      'P' AS `__cg_to_label`, 
      e.src AS `__cg_rid_0`, 
      e.dst AS `__cg_rid_1`, 
      e.src AS `__cg_from_0`, 
      e.dst AS `__cg_to_0`, 
      e.src AS `__cg_start_0`, 
      e.dst AS `__cg_end_0`, 
      'P' AS `__cg_start_label`, 
      'P' AS `__cg_end_label`, 
      concat('KXOR:P:P:', to_json(named_struct('_1', CAST(e.src AS STRING), '_2', CAST(e.dst AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM db.kxor AS e
JOIN db.p AS __cg_cfrom ON __cg_cfrom.id = e.src
JOIN db.p AS __cg_cto ON __cg_cto.id = e.dst
WHERE (CAST(__cg_cfrom.born > 1970 AS BOOLEAN) <> CAST(__cg_cto.born > 1970 AS BOOLEAN))

UNION ALL
SELECT 
      'L' AS `__cg_type`, 
      'P' AS `__cg_from_label`, 
      'P' AS `__cg_to_label`, 
      e.src AS `__cg_rid_0`, 
      e.dst AS `__cg_rid_1`, 
      e.src AS `__cg_from_0`, 
      e.dst AS `__cg_to_0`, 
      e.src AS `__cg_start_0`, 
      e.dst AS `__cg_end_0`, 
      'P' AS `__cg_start_label`, 
      'P' AS `__cg_end_label`, 
      concat('L:P:P:', to_json(named_struct('_1', CAST(e.src AS STRING), '_2', CAST(e.dst AS STRING)), map('ignoreNullFields', 'false'))) AS `__cg_key`
FROM db.l AS e
)
SELECT 
      count(*) AS `n`
FROM db.p AS v0
JOIN v1_rels AS v1 ON v1.__cg_start_0 = v0.id
JOIN db.p AS v2 ON v1.__cg_end_0 = v2.id

-- column n: Value [("n", "n")]