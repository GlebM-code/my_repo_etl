INSERT INTO cdm.f_customer_research (
    date_id,
    category_id,
    city_id,
    sales_qty,
    sales_amt
)
SELECT
    r.date_id,
    r.category_id,
    c.id AS city_id,
    r.sales_qty,
    r.sales_amt
FROM ods.customer_research r
JOIN cdm.d_city c
    ON r.geo_id = c.city_id
    AND '{{ ds }}' BETWEEN c.start_date AND c.end_date
WHERE r.date_id::date = '{{ ds }}';
