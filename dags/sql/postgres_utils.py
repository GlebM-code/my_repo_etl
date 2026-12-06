import psycopg


PG_CONNECTION = {
    'dbname': 'playground_etl_20261204_5a9406f514',
    'user': 'de_etl_20261204_5a9406f514',
    'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
    'password': 'ff38751bac264c43af8bff30cf932ed7',
    'port': 6432
}



# def execute_postgres_query(**kwargs):
#     query = kwargs['query']
#     params = {'ds': kwargs.get('ds')} or kwargs.get('params')
#     with psycopg.connect(**PG_CONNECTION) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query, params)

def execute_postgres_query(**kwargs):
    query = kwargs['query']
    params = {'ds': kwargs.get('ds')} or kwargs.get('params')
    with psycopg.connect(**PG_CONNECTION, cursor_factory=psycopg.ClientCursor) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params if '%(' in query else None)
