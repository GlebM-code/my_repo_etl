--CREATE SCHEMA IF NOT EXISTS cdm;
--CREATE TABLE IF NOT EXISTS cdm.d_customer (
--    id SERIAL PRIMARY KEY,
--    customer_id BIGINT,
--    first_name VARCHAR(100),
--    last_name VARCHAR(100),
--    start_date DATE,
--    end_date DATE
--);
INSERT INTO cdm.d_customer(customer_id, first_name, last_name, start_date, end_date)
VALUES
(1, 'Иван', 'Иванов', '2024-07-01', '9999-12-31'),
(2, 'Анна', 'Петрова', '2024-07-01', '9999-12-31'),
(4, 'неизвестно', 'неизвестно', '2024-09-01', '9999-12-31');

--INSERT INTO cdm.d_customer(customer_id, first_name, last_name, start_date, end_date)
--VALUES
--(1, 'Иван', 'Старый', '2024-01-01', '2024-06-30'),
--(1, 'Иван', 'Иванов', '2024-07-01', '9999-12-31'),
--(2, 'Анна', 'Петрова', '2024-07-01', '9999-12-31'),
--(4, 'неизвестно', 'неизвестно', '2024-09-01', '9999-12-31');
--
--
