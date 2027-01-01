WITH with_w1 AS (
SELECT 
      map('n', CAST(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 'Dynamic')) AS "v1", 
      tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id) AS "v1__k0"
FROM test_integration.users_test AS v0
)
SELECT 
      if(isNull(tupleElement(w1.v1__k0, 1)), NULL, CAST(map('elementId', CAST(concat('User:', toString(tupleElement(w1.v1__k0, 1)), '-'), 'Dynamic'), 'labels', CAST(['User'], 'Dynamic'), 'properties', CAST(mapFilter((__k, __v) -> __v IS NOT NULL, map('age', CAST(tupleElement(w1.v1__k0, 2), 'Dynamic'), 'city', CAST(tupleElement(w1.v1__k0, 3), 'Dynamic'), 'country', CAST(tupleElement(w1.v1__k0, 4), 'Dynamic'), 'email', CAST(tupleElement(w1.v1__k0, 5), 'Dynamic'), 'is_active', CAST(tupleElement(w1.v1__k0, 6), 'Dynamic'), 'name', CAST(tupleElement(w1.v1__k0, 7), 'Dynamic'), 'registration_date', CAST(tupleElement(w1.v1__k0, 8), 'Dynamic'), 'user_id', CAST(tupleElement(w1.v1__k0, 9), 'Dynamic'))), 'Dynamic')), 'Dynamic')) AS "n", 
      tupleElement(w1.v1__k0, 7) AS "name"
FROM with_w1 AS w1

-- column n: Graph(Node) [("n", "n")]
-- column name: Value [("name", "name")]