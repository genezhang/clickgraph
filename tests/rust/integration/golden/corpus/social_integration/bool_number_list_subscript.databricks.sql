SELECT 
      CAST(try_element_at(array(CAST(true AS VARIANT), CAST(1 AS VARIANT)), 2) AS BIGINT) AS `second`

-- column second: Value [("second", "second")]