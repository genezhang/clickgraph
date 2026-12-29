SELECT 
      aggregate(collect_list(CASE WHEN NOT isnull(v2.user_id) THEN named_struct('_1', v2.user_id, '_2', v2.age, '_3', v2.name, '_4', v2.user_id) END), CAST(array() AS ARRAY<STRUCT<_1: BIGINT, _2: BIGINT, _3: STRING, _4: BIGINT>>), (v3, v4) -> concat(v3, array(v4))) AS `r`
FROM db.users AS v0
JOIN db.follows AS v1 ON v1.follower_id = v0.user_id
JOIN db.users AS v2 ON v1.followed_id = v2.user_id

-- column r: Value [("r", "r")]