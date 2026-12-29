WITH optional_o1 AS (
SELECT 
      v3.query AS `v2__name`, 
      __cg_v3_answers AS `v4__ip`
FROM zeek.dns_log AS v3
LATERAL VIEW explode(v3.answers) AS __cg_v3_answers
WHERE __cg_v3_answers IS NOT NULL
)
SELECT 
      v1.`id.orig_h` AS `a.ip`, 
      v1.query AS `d.name`, 
      count(o1.v4__ip) AS `count(rip)`
FROM zeek.dns_log AS v1
LEFT JOIN optional_o1 AS o1 ON v1.query = o1.v2__name
WHERE (v1.`id.orig_h` IS NOT NULL AND v1.query IS NOT NULL)
GROUP BY v1.`id.orig_h`, v1.query

-- column a.ip: Value [("a.ip", "a.ip")]
-- column d.name: Value [("d.name", "d.name")]
-- column count(rip): Value [("count(rip)", "count(rip)")]