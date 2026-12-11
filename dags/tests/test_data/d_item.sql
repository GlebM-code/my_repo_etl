CREATE TABLE IF NOT EXISTS cdm.d_item (
    id SERIAL PRIMARY KEY,
    item_id BIGINT,
    item_name VARCHAR(100),
    start_date DATE,
    end_date DATE
);

INSERT INTO cdm.d_item(item_id, item_name, start_date, end_date)
VALUES
(1, 'Молоко 1%', '2024-07-01', '9999-12-31');
