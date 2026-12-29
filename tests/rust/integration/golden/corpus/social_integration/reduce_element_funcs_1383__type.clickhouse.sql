SELECT 
      arrayFold(v3, v4 -> concat(v3, CASE WHEN tupleElement(v4, 3) IS NULL THEN NULL ELSE 'FOLLOWS' END), [tuple(v1.follower_id, v1.followed_id, v1.follow_id, v1.follow_date)], toNullable('')) AS "z"
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id

-- column z: Value [("z", "z")]