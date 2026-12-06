WITH api_data AS (
    SELECT DISTINCT ON (uol.item_id)
        uol.item_id,
        uol.item_name
    FROM public.user_order_log uol
    WHERE uol.date_time::date = '{{ ds }}'
    ORDER BY uol.item_id, date_time DESC
)
INSERT INTO public.d_item_stg (id, item_id, item_name)
SELECT
    dim.id,
    uol.item_id,
    uol.item_name
FROM api_data uol
LEFT JOIN public.d_item dim
    ON dim.item_id = uol.item_id
    AND '{{ ds }}' BETWEEN start_date AND end_date
WHERE (uol.item_name != dim.item_name AND dim.end_date = '9999-12-31')
   OR dim.item_id IS NULL;
