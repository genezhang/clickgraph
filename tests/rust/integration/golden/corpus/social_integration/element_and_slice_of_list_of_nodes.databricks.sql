WITH with_w1 AS (
SELECT 
      v0.user_id AS `v3__user_id`, 
      collect_list(CASE WHEN NOT isnull(v2.user_id) THEN named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.city, '_4', v2.country, '_5', v2.email_address, '_6', v2.is_active, '_7', v2.full_name, '_8', v2.registration_date, '_9', v2.user_id) END) AS `v4`
FROM test_integration.users_test AS v0
JOIN test_integration.user_follows_test AS v1 ON v1.follower_id = v0.user_id
JOIN test_integration.users_test AS v2 ON v1.followed_id = v2.user_id
GROUP BY v0.user_id
)
SELECT 
      (CASE WHEN (0) IS NULL THEN named_struct('_1', NULL, '_2', NULL, '_3', NULL, '_4', NULL, '_5', NULL, '_6', NULL, '_7', NULL, '_8', NULL, '_9', NULL) WHEN ((0) >= 0 AND (0) < array_size(w1.v4)) OR ((0) < 0 AND -(0) <= array_size(w1.v4)) THEN try_element_at(w1.v4, 1) ELSE named_struct('_1', NULL, '_2', NULL, '_3', NULL, '_4', NULL, '_5', NULL, '_6', NULL, '_7', NULL, '_8', NULL, '_9', NULL) END)._7 AS `n`, 
      count(CASE WHEN true THEN NULL ELSE slice(w1.v4, if((NULL) >= 0, (NULL), greatest(size(w1.v4) + (NULL), 0)) + 1, greatest(1 - if((NULL) >= 0, (NULL), greatest(size(w1.v4) + (NULL), 0)), 0)) END) AS `c`
FROM with_w1 AS w1
GROUP BY (CASE WHEN (0) IS NULL THEN named_struct('_1', NULL, '_2', NULL, '_3', NULL, '_4', NULL, '_5', NULL, '_6', NULL, '_7', NULL, '_8', NULL, '_9', NULL) WHEN ((0) >= 0 AND (0) < array_size(w1.v4)) OR ((0) < 0 AND -(0) <= array_size(w1.v4)) THEN try_element_at(w1.v4, 1) ELSE named_struct('_1', NULL, '_2', NULL, '_3', NULL, '_4', NULL, '_5', NULL, '_6', NULL, '_7', NULL, '_8', NULL, '_9', NULL) END)._7

-- column n: Value [("n", "n")]
-- column c: Value [("c", "c")]