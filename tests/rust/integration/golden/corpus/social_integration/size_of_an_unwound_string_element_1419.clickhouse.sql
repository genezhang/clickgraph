WITH with_w1 AS (
SELECT 
      __cg_element AS "v0", 
      __cg_position AS "__o0"
FROM system.one AS __cg_one
ARRAY JOIN ['héllo'] AS __cg_element, arrayEnumerate(['héllo']) AS __cg_position
)
SELECT 
      lengthUTF8(w1.v0) AS "n"
FROM with_w1 AS w1
ORDER BY w1.__o0 ASC

-- column n: Value [("n", "n")]