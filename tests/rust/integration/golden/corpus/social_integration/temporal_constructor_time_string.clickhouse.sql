SELECT 
      formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:00'), 3), '%H:%i:%S') AS "v"

-- column v: Value [("v", "v")]