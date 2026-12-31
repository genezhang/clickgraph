SELECT 
      parseDateTime64BestEffort(map('day', string(15), 'month', string(3), 'year', string(2024)), 3) + make_dt_interval(1, 0, 0, 0) AS `d`

-- column d: Value [("d", "d")]