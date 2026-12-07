INSERT INTO ods.user_activity_log(id, uniq_id, date_time, customer_id, action_id, quantity)
SELECT max(id),
       uniq_id,
       max(date_time),
       max(customer_id),
       max(action_id),
       max(quantity)
FROM raw.user_activity_log ual
WHERE date_time::date = '{{ ds }}'
GROUP BY uniq_id;