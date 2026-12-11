CREATE TABLE IF NOT EXISTS cdm.d_city (
    id SERIAL PRIMARY KEY,
    city_id BIGINT,
    city_name VARCHAR(100),
    start_date DATE,
    end_date DATE
);

INSERT INTO cdm.d_city(city_id, city_name, start_date, end_date)
VALUES
(1, 'Ростов', '2024-07-01', '9999-12-31');
