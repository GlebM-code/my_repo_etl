import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator

default_args = {
    'owner': 'airflow',
    'concurrency': 1,
    'retries': 3,
    'retry_delay': timedelta(seconds=10),
}

with DAG('http_operator_example',
         default_args=default_args,
         start_date=datetime(2024, 9, 10),
         schedule_interval='@daily',
         catchup=True,
         max_active_runs=1) as dag:
    order_log_query = HttpOperator(
        task_id='order_log_query',
        http_conn_id='api_conn',
        endpoint='user_order_log',
        method='POST',
        data=json.dumps({'limit': '20000000', 'filter': {'date': '{{ ds }}'}}),
        headers={'Content-Type': 'application/json'},
        log_response=True
    )

    activity_log_query = HttpOperator(
        task_id='activity_log_query',
        http_conn_id='api_conn',
        endpoint='user_activity_log',
        method='POST',
        data=json.dumps({'limit': '20000000', 'filter': {'date': '{{ ds }}'}}),
        headers={'Content-Type': 'application/json'},
        log_response=True,
    )

    order_log_query  >> activity_log_query

