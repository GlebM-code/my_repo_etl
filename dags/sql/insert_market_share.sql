INSERT INTO rep.market_share_report (date_time, city_id, qty_share, amt_share)
WITH competition AS (
    SELECT
        date_id::date AS date_id,
        city_id,
        SUM(sales_qty) AS total_qty,
        SUM(sales_amt) AS total_amt
    FROM cdm.f_customer_research
    GROUP BY date_id::date, city_id
),
ours AS (
    SELECT
        create_date,
        city_id,
        SUM(quantity) AS total_qty,
        SUM(payment_amount) AS total_amt
    FROM cdm.f_order
    GROUP BY create_date, city_id
)
SELECT
    o.create_date,
    o.city_id,
    o.total_qty::float / (o.total_qty + c.total_qty) AS qty_share,
    o.total_amt / (o.total_amt + c.total_amt) AS amt_share
FROM ours o
JOIN competition c
    ON o.create_date = c.date_id
    AND o.city_id = c.city_id
ON CONFLICT (date_time, city_id) DO UPDATE
SET
    qty_share = EXCLUDED.qty_share,
    amt_share = EXCLUDED.amt_share;
