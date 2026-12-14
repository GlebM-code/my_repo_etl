INSERT INTO ods.customer_research (
    date_id,
    category_id,
    geo_id,
    sales_qty,
    sales_amt
)
SELECT
    date_id,
    category_id,
    geo_id,
    MAX(sales_qty) AS sales_qty,
    MAX(sales_amt) AS sales_amt
FROM raw.customer_research
WHERE date_id::date = '{{ ds }}'
GROUP BY
    date_id,
    category_id,
    geo_id;
