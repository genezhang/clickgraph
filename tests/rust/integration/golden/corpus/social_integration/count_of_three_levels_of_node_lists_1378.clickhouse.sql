SELECT 
      count([[[tuple(v0.user_id, v0.age, v0.city, v0.country, v0.email_address, v0.is_active, v0.full_name, v0.registration_date, v0.user_id)]]]) AS "c"
FROM test_integration.users_test AS v0

-- column c: Value [("c", "c")]