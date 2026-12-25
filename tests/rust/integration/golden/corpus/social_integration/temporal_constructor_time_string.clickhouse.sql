SELECT 
      formatDateTime(CAST(toTime(parseDateTime64BestEffort(toString('10:30:00'), 3)) AS DateTime), '%H:%i:%S') AS "v"

-- column v: Value [("v", "v")]