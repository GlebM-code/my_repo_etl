CREATE SCHEMA IF NOT EXISTS ods;
CREATE TABLE IF NOT EXISTS ods.user_order_log (
    id BIGINT,
    uniq_id VARCHAR(100) PRIMARY KEY,
    date_time TIMESTAMP,
    city_id BIGINT,
    city_name VARCHAR(100),
    customer_id BIGINT,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    item_id BIGINT,
    item_name VARCHAR(100),
    quantity BIGINT,
    payment_amount BIGINT
);
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.user_order_log (
    id BIGINT,
    uniq_id VARCHAR(100),
    date_time TIMESTAMP,
    city_id BIGINT,
    city_name VARCHAR(100),
    customer_id BIGINT,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    item_id BIGINT,
    item_name VARCHAR(100),
    quantity BIGINT,
    payment_amount BIGINT
);
--INSERT INTO raw.user_order_log(id, uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
--VALUES
--(1, '4ed55d5f4d80a65fcbb5a6209b0f3c5', '2024-09-01 00:00:00.000', 1, 'Ростов', 101, 'Иван', 'Иванов', 1, 'Молоко 1%', 2, 200),
--(2, '9b1d4e8a7c3f2019584736251409abcd', '2024-09-01 00:00:00.000', 2, 'Ярославль', 102, 'Анна', 'Петрова', 2, 'Хлеб', 1, 50),
--(3, '4ed55d5f4d80a65fcbb5a6209b0f3c5', '2024-09-01 00:00:00.000', 1, 'Ростов', 101, 'Иван', 'Иванов', 1, 'Молоко 1%', 2, 200);
--INSERT INTO raw.user_order_log(id, uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
--VALUES
--(1, '4ed55d5f4d8d0a65fcbb5a6209b0f3c5', '2024-09-01 00:00:00.000', 1, 'Ростов', 101, 'Иван', 'Иванов', 1, 'Молоко 1%', 2, 200),
--(2, '9b1d4e8a7c3f2019584736251409abcd', '2024-09-01 00:00:00.000', 2, 'Ярославль', 102, 'Анна', 'Петрова', 2, 'Хлеб', 1, 50),
--(3, '4ed55d5f4d8d0a65fcbb5a6209b0f3c5', '2024-09-01 00:00:00.000', 1, 'Ростов', 101, 'Иван', 'Иванов', 1, 'Молоко 1%', 2, 200),
----
--(4, '7300a1b2c3d4e5f60718293a4b5c6d7e', '2024-09-01 00:00:00.000', 1, 'Ростов', 7300, 'Константин', 'Смирнов', 1, 'Молоко 1%', 1, 100);
INSERT INTO raw.user_order_log(id, uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
VALUES
(1, '4ed55d5f4d8d0a65fcbb5a6209b0f3c5', '2024-09-01 00:00:00.000', 1, 'Ростов', 7300, 'Константин', 'Смирнов', 1, 'Молоко 1%', 2, 200),
(2, '9b1d4e8a7c3f2019584736251409abcd', '2024-09-01 00:00:00.000', 2, 'Ярославль', 4203, 'Анна', 'Петрова', 2, 'Хлеб', 1, 50),
(3, '4ed55d5f4d8d0a65fcbb5a6209b0f3c5', '2024-09-01 00:00:00.000', 1, 'Ростов', 7300, 'Константин', 'Смирнов', 1, 'Молоко 1%', 2, 200);
