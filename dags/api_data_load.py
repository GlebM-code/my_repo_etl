import json
from datetime import datetime, timedelta
from urllib.parse import urljoin

import psycopg
import pydantic
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from data_models.user_order_log_model import UserOrderModel
from data_models.user_activity_log_model import UserActivityModel


default_args = {
    'owner': 'airflow',
    'concurrency': 1,
    'retries': 3,
    'retry_delay': timedelta(seconds=10),
}



API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'

PG_CONNECTION = {
    'dbname': 'playground_etl_20261204_5a9406f514',
    'user': 'de_etl_20261204_5a9406f514',
    'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
    'password': 'ff38751bac264c43af8bff30cf932ed7',
    'port': 6432
}


def insert_user_order_log(ds):
    payload = {'limit': '20000000', 'filter': {'date': ds}}
    resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
    resp.raise_for_status()
    data = resp.json()
    query = """INSERT INTO public.user_order_log( uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
    VALUES ( %(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
    with psycopg.connect(**PG_CONNECTION) as conn:
        with conn.cursor() as cur:
            for row in data:
                respmodel = UserOrderModel(**row)
                cur.execute(query, respmodel.model_dump())
            print('committed')


def insert_user_activity_log(ds):
    payload = {'limit': '20000000', 'filter': {'date': ds}}
    resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
    resp.raise_for_status()
    data = resp.json()
    query = """INSERT INTO public.user_activity_log( uniq_id, date_time, action_id, customer_id, quantity)
    VALUES ( %(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
    with psycopg.connect(**PG_CONNECTION) as conn:
        with conn.cursor() as cur:
            for row in data:
                respmodel = UserActivityModel(**row)
                cur.execute(query, respmodel.model_dump())
            print('committed')


with DAG(
    'api_data_load',
    default_args=default_args,
    # start_date=datetime(2024, 1, 1),
    start_date=datetime(2024, 9, 18),
    catchup=True,
    schedule='@daily',
    max_active_runs=1,
) as dag:
    order_log = PythonOperator(
        task_id='order_log',
        python_callable=insert_user_order_log,
        op_kwargs={'ds': '{{ ds }}'},
    )

    activity_log = PythonOperator(
        task_id='activity_log',
        python_callable=insert_user_activity_log,
        op_kwargs={'ds': '{{ ds }}'},
    )

    order_log >> activity_log

#

# import requests
# import psycopg
# import json
# import pydantic
# from datetime import datetime, timedelta
# from urllib.parse import urljoin
#
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.utils.dates import days_ago
#
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
# API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'
# payload = {'limit': '2', 'offset': 1, 'filter': {'date': '2024-09-19'}}
#
# PG_CONNECTION = {
#     'dbname': 'playground_etl_20261204_5a9406f514',
#     'user': 'de_etl_20261204_5a9406f514',
#     'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#     'password': 'ff38751bac264c43af8bff30cf932ed7',
#     'port': 6432
# }
#
#
# class UserActivityModel(pydantic.BaseModel):
#     id: int
#     uniq_id: str
#     date_time: datetime
#     action_id: int
#     customer_id: int
#     quantity: int
#
# class UserOrderModel(pydantic.BaseModel):
#     id: int
#     uniq_id: str
#     date_time: datetime
#     city_id: int
#     city_name: str
#     customer_id: int
#     first_name: str
#     last_name: str
#     item_id: int
#     item_name: str
#     quantity: int
#     payment_amount: int
#
# def parse_user_order_log():
#     payload = {'limit': '20000000', 'filter': {'date': '2024-09-19'}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     msg = resp.json()
#     for row in msg:
#         respmodel = UserOrderModel(**row)
#         print(*respmodel.model_dump().values())
#
#
# def parse_user_activity_log():
#     payload = {'limit': '20000000', 'filter': {'date': '2024-09-19'}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     msg = resp.json()
#     for row in msg:
#         respmodel = UserActivityModel(**row)
#         print(*respmodel.model_dump().values())
#
# with DAG('api_data_load',
#          default_args=default_args,
#          start_date=datetime(2024, 1, 1),
#          catchup=False,
#          schedule_interval='@once',
#          max_active_runs=1) as dag:
#     user_order_task = PythonOperator(
#         task_id='user_order_task',
#         python_callable=parse_user_order_log,
#         provide_context=True
#     )
#
#
#     user_activity_task = PythonOperator(
#         task_id='user_activity_task',
#         python_callable=parse_user_activity_log,
#         provide_context=True
#     )
#
#     user_order_task >> user_activity_task

# import requests
# import psycopg
# import json
# import pydantic
# from datetime import datetime, timedelta
# from urllib.parse import urljoin
#
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.utils.dates import days_ago
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 2,
#     'retry_delay': timedelta(minutes=5),
# }
#
# API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'
# payload = {'limit': '2', 'offset': 1, 'filter': {'date': '2024-09-19'}}
#
# PG_CONNECTION = {
#     'dbname': 'playground_etl_20261204_5a9406f514',
#     'user': 'de_etl_20261204_5a9406f514',
#     'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#     'password': 'ff38751bac264c43af8bff30cf932ed7',
#     'port': 6432
# }
#
#
# class UserActivityModel(pydantic.BaseModel):
#     id: int
#     uniq_id: str
#     date_time: datetime
#     action_id: int
#     customer_id: int
#     quantity: int
#
# def execute_query(query_to_execute, value):
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query_to_execute, [value])
#
#
# def print_user_order_log():
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     print(resp.text)
#
#
# def insert_user_order_log():
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     query = """INSERT INTO user_order_log(response)
#     VALUES (%s)"""
#     execute_query(query, resp.text)
#     print(resp.text)
#
#
# def print_user_activity_log():
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     print(resp.text)
#
#
# def insert_user_activity_log():
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     query = """INSERT INTO public.user_activity_log(response)
#     VALUES (%s)"""
#     execute_query(query, resp.text)
#     print(resp.text)
#
#
# with DAG(
#         dag_id='api_data_load',
#         default_args=default_args,
#         start_date=days_ago(1),
#         max_active_runs=1,
#         catchup=False,
#         schedule_interval='@daily',
#         tags=['API', 'Postgres']
# ) as dag:
#     print_order_task = PythonOperator(
#         task_id='print_order_task',
#         python_callable=print_user_order_log
#     )
#
#     user_order_task = PythonOperator(
#         task_id='user_order_task',
#         python_callable=insert_user_order_log
#     )
#
#     print_activity_task = PythonOperator(
#         task_id='print_activity_task',
#         python_callable=print_user_activity_log
#     )
#
#     user_activity_task = PythonOperator(
#         task_id='user_activity_task',
#         python_callable=insert_user_activity_log
#     )
#
#     user_order_task >> user_activity_task

    # print_order_task >> user_order_task >> print_activity_task >> user_activity_task



# import requests
# import psycopg
# import json
# from datetime import datetime, timedelta
# from urllib.parse import urljoin
#
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.utils.dates import days_ago
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 2,
#     'retry_delay': timedelta(minutes=5),
# }
#
# API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'
#
# payload = {'limit': '2', 'offset': 1, 'filter': {'date': '2024-09-19'}}
#
# PG_CONNECTION = {
#         'dbname': 'playground_etl_20261204_5a9406f514',
#         'user': 'de_etl_20261204_5a9406f514',
#         'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#         'password': 'ff38751bac264c43af8bff30cf932ed7',
#         'port': 6432
#  }

#
# def execute_query(query_to_execute, value):
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query_to_execute, [value])
#
# def insert_user_order_log():
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     query = """INSERT INTO user_order_log(response)
#     VALUES (%s)"""
#     execute_query(query, resp.text)
#     print(resp.text)
#
#
# def print_user_activity_log():
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     print(resp.text)
#
#
# with DAG(
#         dag_id='api_data_load',
#         default_args=default_args,
#         start_date=days_ago(1),
#         max_active_runs=1,
#         catchup=False,
#         schedule_interval='@daily',
#         tags=['API', 'Postgres']
# ) as dag:
#     user_order_task = PythonOperator(
#         task_id='user_order_task',
#         python_callable=insert_user_order_log
#     )
#
#     user_activity_task = PythonOperator(
#         task_id='user_activity_task',
#         python_callable=print_user_activity_log
#     )
#
#     user_order_task >> user_activity_task
#
#     PG_CONNECTION = {
#         'dbname': 'playground_etl_20261204_5a9406f514',
#         'user': 'de_etl_20261204_5a9406f514',
#         'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#         'password': 'ff38751bac264c43af8bff30cf932ed7',
#         'port': 6432
#     }
#
