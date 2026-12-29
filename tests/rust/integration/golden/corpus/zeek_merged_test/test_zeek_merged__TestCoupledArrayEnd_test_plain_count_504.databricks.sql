SELECT 
      v1.`id.orig_h` AS `a.ip`, 
      v1.query AS `d.name`, 
      count(__cg_v3_answers) AS `count(rip)`
FROM zeek.dns_log AS v1
JOIN zeek.dns_log AS v3 ON v3.query = v1.query
LATERAL VIEW explode(v3.answers) AS __cg_v3_answers
WHERE (v1.`id.orig_h` IS NOT NULL AND v1.query IS NOT NULL AND __cg_v3_answers IS NOT NULL)
GROUP BY v1.`id.orig_h`, v1.query

-- column a.ip: Value [("a.ip", "a.ip")]
-- column d.name: Value [("d.name", "d.name")]
-- column count(rip): Value [("count(rip)", "count(rip)")]