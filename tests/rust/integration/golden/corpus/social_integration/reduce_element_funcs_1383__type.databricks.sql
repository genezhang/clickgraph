SELECT 
      aggregate(array(named_struct('_1', v1.follower_id, '_2', v1.followed_id, '_3', v1.follow_id, '_4', v1.follow_date)), '', (v3, v4) -> concat(v3, CASE WHEN (v4)._3 IS NULL THEN NULL ELSE 'FOLLOWS' END)) AS `z`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id

-- column z: Value [("z", "z")]