SELECT 
      arrayFold(v0, v1 -> arrayConcat(v0, v1), [[1, 2], [3]], CAST([], 'Array(Int64)')) AS "r"

-- column r: Value [("r", "r")]