SELECT 
      v0.age AS "n.age", 
      v0.city AS "n.city", 
      v0.country AS "n.country", 
      v0.email_address AS "n.email", 
      v0.is_active AS "n.is_active", 
      v0.full_name AS "n.name", 
      v0.registration_date AS "n.registration_date", 
      v0.user_id AS "n.user_id"
FROM test_integration.users_test AS v0
ORDER BY tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 1) IS NULL ASC, tuple(concat('User', ':', toString(tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 1))), toString(tuple(tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 2), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 3), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 4), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 5), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 6), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 7), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 8), tupleElement(tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id), 9)))) ASC

-- column n: Node { label: "User" } [("age", "n.age"), ("city", "n.city"), ("country", "n.country"), ("email", "n.email"), ("is_active", "n.is_active"), ("name", "n.name"), ("registration_date", "n.registration_date"), ("user_id", "n.user_id")]