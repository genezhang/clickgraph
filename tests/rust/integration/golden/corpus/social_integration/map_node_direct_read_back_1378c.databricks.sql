WITH with_w1 AS (
SELECT 
      to_variant_object(map('n', CAST(named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id) AS VARIANT))) AS `v1`, 
      named_struct('_1', v0.user_id, '_2', v0.age, '_3', v0.city, '_4', v0.country, '_5', v0.email_address, '_6', v0.is_active, '_7', v0.full_name, '_8', v0.registration_date, '_9', v0.user_id) AS `v1__k0`
FROM test_integration.users_test AS v0
)
SELECT 
      CASE WHEN isnull((w1.v1__k0)._1) THEN NULL ELSE CAST(to_variant_object(map('elementId', CAST(concat('User:', CAST((w1.v1__k0)._1 AS STRING), '-') AS VARIANT), 'labels', CAST(array('User') AS VARIANT), 'properties', CAST(to_variant_object(map_filter(map('age', CAST((w1.v1__k0)._2 AS VARIANT), 'city', CAST((w1.v1__k0)._3 AS VARIANT), 'country', CAST((w1.v1__k0)._4 AS VARIANT), 'email', CAST((w1.v1__k0)._5 AS VARIANT), 'is_active', CAST((w1.v1__k0)._6 AS VARIANT), 'name', CAST((w1.v1__k0)._7 AS VARIANT), 'registration_date', CAST((w1.v1__k0)._8 AS VARIANT), 'user_id', CAST((w1.v1__k0)._9 AS VARIANT)), (__k, __v) -> __v IS NOT NULL)) AS VARIANT))) AS VARIANT) END AS `n`, 
      (w1.v1__k0)._7 AS `name`
FROM with_w1 AS w1

-- column n: Graph(Node) [("n", "n")]
-- column name: Value [("name", "name")]