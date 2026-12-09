from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.dummy import DummyOperator
from data_models.dag_default_args import default_args
from datasets.datasets import (activity_log_dataset, customer_dataset,
                               order_log_dataset)

with DAG('load_customer_report_dag',
         default_args=default_args,
         start_date=datetime(2024, 9, 1),
         schedule_interval=[activity_log_dataset, customer_dataset, order_log_dataset],
         # schedule=[activity_log_dataset, customer_dataset, order_log_dataset],
         max_active_runs=1) as dag:
    start_task = DummyOperator(task_id='start_task')
    end_task = DummyOperator(task_id='end_task')

    customer_report = PostgresOperator(task_id='load_customer_report',
                                       postgres_conn_id='conn_pg',
                                       sql='sql/insert_customer_report.sql',
                                       )

    start_task >> customer_report >> end_task