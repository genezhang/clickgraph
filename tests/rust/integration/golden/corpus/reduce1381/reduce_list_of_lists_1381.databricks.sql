SELECT 
      aggregate(array(array(1, 2), array(3)), CAST(array() AS ARRAY<BIGINT>), (v0, v1) -> concat(v0, v1)) AS `r`

-- column r: Value [("r", "r")]