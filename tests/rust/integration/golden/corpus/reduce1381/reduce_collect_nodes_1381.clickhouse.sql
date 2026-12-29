SELECT 
      arrayFold(v3, v4 -> arrayConcat(v3, [v4]), groupArrayIf(tuple(v2.user_id, v2.age, v2.name, v2.user_id), NOT isNull(v2.user_id)), CAST([], 'Array(Tuple(UInt64, UInt64, String, UInt64))')) AS "r"
FROM db.users AS v0
JOIN db.follows AS v1 ON v1.follower_id = v0.user_id
JOIN db.users AS v2 ON v1.followed_id = v2.user_id

-- column r: Value [("r", "r")]