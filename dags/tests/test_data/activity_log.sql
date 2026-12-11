CREATE SCHEMA IF NOT EXISTS ods;
CREATE TABLE IF NOT EXISTS ods.user_activity_log (
    id BIGINT,
    uniq_id VARCHAR(100) PRIMARY KEY,
    date_time TIMESTAMP,
    action_id BIGINT,
    customer_id BIGINT,
    quantity BIGINT
);
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.user_activity_log (
    id BIGINT,
    uniq_id VARCHAR(100),
    date_time TIMESTAMP,
    action_id BIGINT,
    customer_id BIGINT,
    quantity BIGINT
);
INSERT INTO raw.user_activity_log(ID,
                                  uniq_id,
                                  date_time,
                                  action_id,
                                  customer_id,
                                  quantity)
VALUES
--(1,'3fad646208167a268255b5b16e38b9ba','2024-09-01 00:00:00.000',2,591,15),
--(2,'a8cf0aebcf9618129803ff2e14f2e3ff','2024-09-01 00:00:00.000',3,771,24 ),
--(3,'3fad646208167a268255b5b16e38b9ba','2024-09-01 00:00:00.000',2,591,15);
(1,'3fad646208167a268255b5b16e30b9ba','2024-09-01 00:00:00.000',2,591,15),
(2,'a8cf0aebcf9618129803ff2e14f2e3ff','2024-09-01 00:00:00.000',3,771,24),
(3,'3fad646208167a268255b5b16e30b9ba','2024-09-01 00:00:00.000',2,591,15);
