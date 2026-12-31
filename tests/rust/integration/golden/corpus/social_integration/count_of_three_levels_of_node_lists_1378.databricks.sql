SELECT 
      count(array(array(array(named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id))))) AS `c`
FROM test_integration.users_test AS v0

-- column c: Value [("c", "c")]