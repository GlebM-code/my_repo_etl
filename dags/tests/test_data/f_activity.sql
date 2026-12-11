--CREATE TABLE IF NOT EXISTS cdm.f_activity (
--    id SERIAL PRIMARY KEY,
--    uniq_id VARCHAR(100),
--    date_time TIMESTAMP,
--    customer_id BIGINT,
--    action_id BIGINT,
--    quantity BIGINT
--);
--
--INSERT INTO cdm.f_activity(activity_id, create_date, customer_id, action_id, quantity)
--VALUES
--('act_1', '2024-09-01', 3, 2, 10);
--
--INSERT INTO cdm.f_activity(activity_id, create_date, customer_id, action_id, quantity)
--VALUES
--('act_1', '2024-09-01', 4, 2, 10);

INSERT INTO cdm.f_activity(activity_id, create_date, customer_id, action_id, quantity)
VALUES
('act_1', '2024-09-01', 3, 2, 10);
