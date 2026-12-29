SELECT 
      v1.`id.orig_h` AS `src.ip`, 
      v1.query AS `d.name`, 
      __cg_v3_answers AS `rip.ip`, 
      v1.ts AS `req.timestamp`
FROM zeek.dns_log AS v1
JOIN zeek.dns_log AS v3 ON v3.query = v1.query
LATERAL VIEW explode(v3.answers) AS __cg_v3_answers
WHERE (v1.`id.orig_h` IS NOT NULL AND v1.query IS NOT NULL AND __cg_v3_answers IS NOT NULL AND v1.query = 'example.com')

-- column src.ip: Value [("src.ip", "src.ip")]
-- column d.name: Value [("d.name", "d.name")]
-- column rip.ip: Value [("rip.ip", "rip.ip")]
-- column req.timestamp: Value [("req.timestamp", "req.timestamp")]