import psycopg

from airflow.hooks.base import BaseHook

from my_repo_etl.dags.data_models.api_pipeline_config import pipeline_config


def pg_connect():
    postgres_hook = BaseHook.get_connection(pipeline_config['db_connection'])
    return {'dbname': postgres_hook.schema,
            'user': postgres_hook.login,
            'host': postgres_hook.host,
            'port': postgres_hook.port,
            'password': postgres_hook.password}

# def pg_connect():
#     # postgres_hook = BaseHook.get_connection('conn_pg')
#     postgres_hook = BaseHook.get_connection('SPRINT_POSTGRES')
#
#     return {'dbname': postgres_hook.schema,
#             'user': postgres_hook.login,
#             'host': postgres_hook.host,
#             'port': postgres_hook.port,
#             'password': postgres_hook.password}


def execute_postgres_query(**kwargs):
    query = kwargs['query']
    params = kwargs.get('params')
    ds = kwargs.get('ds')
    if ds and not params:
        query = query.replace('{{ ds }}', str(ds)).replace('{{ds}}', str(ds))
    with psycopg.connect(**pg_connect()) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)


def execute_postgres_query_with_result(**kwargs):
    query = kwargs['query']
    params = kwargs.get('params')
    with psycopg.connect(
            **pg_connect()
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            data = cur.fetchall()
    return data

def execute_postgres_query_batch(**kwargs):
    queries_list = kwargs['queries_list']
    params_list = kwargs.get('params_list')
    with psycopg.connect(
            **pg_connect()
    ) as conn:
        with conn.cursor() as cur:
            for query, params in zip(queries_list, params_list):
                cur.execute(query, params)

def get_sql_query_from_file(sql_file):
    with open(sql_file, 'r') as f:
        query = f.read()
    return query

# def execute_postgres_query(**kwargs):
#     query = kwargs['query']
#     params = kwargs['params']
#     with psycopg.connect(
#             **pg_connect()
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query, params)
#
# def execute_postgres_query(**kwargs):
#     postgres_hook = BaseHook.get_connection('conn_pg')
#     query = kwargs['query']
#     params = kwargs['params']
#     with psycopg.connect(
#             dbname=postgres_hook.schema,
#             user=postgres_hook.login,
#             host=postgres_hook.host,
#             port=postgres_hook.port,
#             password=postgres_hook.password
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query, params)

# import psycopg
#
#
# PG_CONNECTION = {
#     'dbname': 'playground_etl_20261204_5a9406f514',
#     'user': 'de_etl_20261204_5a9406f514',
#     'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#     'password': 'ff38751bac264c43af8bff30cf932ed7',
#     'port': 6432
# }


# def execute_postgres_query(**kwargs):
#     query = kwargs['query']
#     params = {'ds': kwargs.get('ds')} or kwargs.get('params')
#     with psycopg.connect(**PG_CONNECTION) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query, params)

# def execute_postgres_query(**kwargs):
#     query = kwargs['query']
#     params = {'ds': kwargs.get('ds')} or kwargs.get('params')
#     with psycopg.connect(**PG_CONNECTION, cursor_factory=psycopg.ClientCursor) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query, params if '%(' in query else None)
