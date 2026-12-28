WITH optional_o1 AS (
SELECT 
      v3.query AS `v2__name`, 
      __cg_v3_answers AS `v4__ip`, 
      __cg_v3_answers AS `p2_v4_ip`
FROM zeek.dns_log AS v3
LATERAL VIEW explode(v3.answers) AS __cg_v3_answers
WHERE __cg_v3_answers IS NOT NULL
)
SELECT 
      o1.p2_v4_ip AS `rip.ip`, 
      count(o1.v4__ip) AS `count(rip)`
FROM zeek.dns_log AS v1
LEFT JOIN optional_o1 AS o1 ON v1.query = o1.v2__name
WHERE (v1.`id.orig_h` IS NOT NULL AND v1.query IS NOT NULL)
GROUP BY o1.p2_v4_ip, o1.v4__ip

-- column rip: Node { label: "ResolvedIP" } [("ip", "rip.ip")]
-- column count(rip): Value [("count(rip)", "count(rip)")]