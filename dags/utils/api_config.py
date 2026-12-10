import json

import psycopg
from airflow.models import Variable
from data_models.user_activity_log_model import UserActivityModel
from data_models.user_order_log_model import UserOrderModel
from repository.shop_api_postgres_repository import ShopAPIPostgresRepository
from my_repo_etl.previous_modules.postgres_utils import pg_connect

API_host = Variable.get('API_host')


def get_order_log(**kwargs):
    task_instance = kwargs['ti']
    data = task_instance.xcom_pull(task_ids='order_log_query')
    return data


def get_activity_log(**kwargs):
    task_instance = kwargs['ti']
    data = task_instance.xcom_pull(task_ids='activity_log_query')
    return data


def get_insert_user_order_log(repo=None, **kwargs):
    if repo is None:
        repo = ShopAPIPostgresRepository()
    raw_data = get_order_log(**kwargs)
    data = json.loads(raw_data)
    order_logs = [UserOrderModel(**row) for row in data]
    repo.save_order_logs(order_logs)


def get_insert_user_activity_log(repo=None, **kwargs):
    if repo is None:
        repo = ShopAPIPostgresRepository()
    raw_data = get_activity_log(**kwargs)
    data = json.loads(raw_data)
    activity_logs = [UserActivityModel(**row) for row in data]
    repo.save_activity_logs(activity_logs)


# def get_insert_user_order_log(**kwargs):
#     # postgres_hook = BaseHook.get_connection('SPRINT_POSTGRES')
#     ds = kwargs['ds']
#     task_instance = kwargs['ti']
#     data = task_instance.xcom_pull(task_ids='order_log_query')
#     data = json.loads(data)
#     # payload = {'limit': '20000000', 'filter': {'date': ds}}
#     # resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     # resp.raise_for_status()
#     # data = resp.json()
#     query = """INSERT INTO public.user_order_log(uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES (%(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(
#             **pg_connect()
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#


def get_insert_user_activity_log(repo=None, **kwargs):
    if repo is None:
        repo = ShopAPIPostgresRepository()
    raw_data = get_order_log(**kwargs)
    data = json.loads(raw_data)
    activity_logs = [UserActivityModel(**row) for row in data]
    repo.save_activity_logs(activity_logs)


def get_insert_user_activity_log(**kwargs):
    # postgres_hook = BaseHook.get_connection('SPRINT_POSTGRES')
    ds = kwargs['ds']
    task_instance = kwargs['ti']
    data = task_instance.xcom_pull(task_ids='activity_log_query')
    data = json.loads(data)
    # payload = {'limit': '20000000', 'filter': {'date': ds}}
    # resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
    # resp.raise_for_status()
    # data = resp.json()
    query = """INSERT INTO public.user_activity_log(uniq_id, date_time, action_id, customer_id, quantity)
    VALUES (%(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
    with psycopg.connect(
            **pg_connect()
    ) as conn:
        with conn.cursor() as cur:
            for row in data:
                respmodel = UserActivityModel(**row)
                cur.execute(query, respmodel.model_dump())

# import json
# from urllib.parse import urljoin
#
# import psycopg
# import requests
# from airflow.hooks.base import BaseHook
# from airflow.models import Variable
# from data_models.user_activity_log_model import UserActivityModel
# from data_models.user_order_log_model import UserOrderModel
#
# from utils.postgres_utils import pg_connect
#
# API_host = Variable.get('API_host')
#
#
# def get_insert_user_order_log(**kwargs):
#     postgres_hook = BaseHook.get_connection('conn_pg')
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_order_log(uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES (%(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(
#         dbname=postgres_hook.schema,
#         user=postgres_hook.login,
#         host=postgres_hook.host,
#         port=postgres_hook.port,
#         password=postgres_hook.password,
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#
# def get_insert_user_activity_log(**kwargs):
#     postgres_hook = BaseHook.get_connection('conn_pg')
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_activity_log(uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES (%(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#     with psycopg.connect(
#         dbname=postgres_hook.schema,
#         user=postgres_hook.login,
#         host=postgres_hook.host,
#         port=postgres_hook.port,
#         password=postgres_hook.password,
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())

# def get_insert_user_order_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_order_log(uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES (%(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(
#         **pg_connect()
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())


# def get_insert_user_activity_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_activity_log(uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES (%(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#     with psycopg.connect(
#         **pg_connect()
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())


# def get_insert_user_order_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_order_log(uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES (%(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#
#
# def get_insert_user_activity_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_activity_log(uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES (%(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())
