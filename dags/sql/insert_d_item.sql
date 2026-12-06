BEGIN TRANSACTION;

UPDATE public.d_item
SET end_date = '{{ ds }}'::date - interval '1 day'
WHERE id IN (
    SELECT id
    FROM public.d_item_stg
    WHERE id IS NOT NULL
);

INSERT INTO public.d_item(item_id, item_name, start_date, end_date)
SELECT
    stg.item_id,
    stg.item_name,
    '{{ ds }}'::date,
    '9999-12-31'::date
FROM public.d_item_stg stg;

COMMIT TRANSACTION;
