SELECT 
      groupArray([map('elementId', CAST(concat('User:', toString(v0.user_id), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(v0.age, 'Dynamic'), 'city', CAST(v0.city, 'Dynamic'), 'country', CAST(v0.country, 'Dynamic'), 'email', CAST(v0.email_address, 'Dynamic'), 'is_active', CAST(v0.is_active, 'Dynamic'), 'name', CAST(v0.full_name, 'Dynamic'), 'registration_date', CAST(v0.registration_date, 'Dynamic'), 'user_id', CAST(v0.user_id, 'Dynamic'))), 'Dynamic')), map('elementId', CAST(concat('Post:', toString(v2.post_id), '-'), 'Dynamic'), 'labels', CAST(['Post'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('author_id', CAST(v2.author_id, 'Dynamic'), 'content', CAST(v2.post_content, 'Dynamic'), 'created_at', CAST(v2.post_date, 'Dynamic'), 'post_id', CAST(v2.post_id, 'Dynamic'), 'title', CAST(v2.post_title, 'Dynamic'))), 'Dynamic'))]) AS "nss"
FROM test_integration.users_test AS v0
JOIN test_integration.post_likes_test AS v1 ON v1.user_id = v0.user_id
JOIN test_integration.posts_test AS v2 ON v1.post_id = v2.post_id

-- column nss: Value [("nss", "nss")]