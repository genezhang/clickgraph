SELECT 
      CAST(arrayElementOrNull(array(CAST(materialize(true) AS Dynamic), CAST(materialize(1) AS Dynamic)), 2) AS Nullable(Int64)) AS "second"

-- column second: Value [("second", "second")]