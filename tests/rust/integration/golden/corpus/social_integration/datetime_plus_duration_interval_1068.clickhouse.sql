SELECT 
      parseDateTime64BestEffort(map('day', toString(15), 'month', toString(3), 'year', toString(2024)), 3) + toIntervalDay(1) AS "d"

-- column d: Value [("d", "d")]