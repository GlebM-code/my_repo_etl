INSERT INTO cdm.d_city(city_id, city_name)
    SELECT
        city_id,
        max(city_name)
        FROM stg.user_order_log
        group by city_id;
