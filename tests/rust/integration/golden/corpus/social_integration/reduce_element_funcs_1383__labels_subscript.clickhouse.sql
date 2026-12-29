SELECT 
      arrayFold(v3, v4 -> concat(v3, arrayElementOrNull(CASE WHEN tupleElement(v4, 1) IS NULL THEN [] ELSE ['User'] END, 1)), [tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id)], toNullable('')) AS "z"
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id

-- column z: Value [("z", "z")]