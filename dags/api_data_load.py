import json
from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from data_models.dag_default_args import default_args
from utils.parsing_utils import (get_insert_user_activity_log,
                                 get_insert_user_order_log)
from data_models.api_pipeline_config import pipeline_config


def response_check(response):
    response = json.loads(response.text)
    return response['status'] == 'OK'


with DAG('api_data_load',
         default_args=default_args,
         # start_date=datetime(2024, 1, 1),
         start_date=datetime(2024, 9, 1),
         schedule_interval='@daily',
         tags=['API', 'Postgres'],
         catchup=True,
         max_active_runs=1) as dag:
    check_api = HttpSensor(
        task_id='check_api',
        http_conn_id=pipeline_config['api_connection'],
        endpoint='healthcheck',
        method='GET',
        headers={'Content-Type': 'application/json'},
        response_check=response_check,
        poke_interval=60 * 3,
        timeout=60 * 24,
        mode='reschedule',
        pool='API_pool'
    )

    clean_order_log = SQLExecuteQueryOperator(
        task_id='clean_order_log',
        conn_id=pipeline_config['db_connection'],
        sql="""DELETE FROM raw.user_order_log
               WHERE date_time::date='{{ ds }}'"""
    )

    order_log_query = HttpOperator(
        task_id='order_log_query',
        http_conn_id=pipeline_config['api_connection'],
        endpoint='user_order_log',
        method='POST',
        data=json.dumps({'limit': '20000000', 'filter': {'date': '{{ ds }}'}}),
        headers={'Content-Type': 'application/json'},
        log_response=True,
        pool='API_pool'
    )

    order_log = PythonOperator(
        task_id='order_log',
        python_callable=get_insert_user_order_log,
        provide_context=True
    )

    delete_from_order_log_ods = SQLExecuteQueryOperator(
        task_id='delete_from_order_log_ods',
        conn_id=pipeline_config['db_connection'],
        sql="""DELETE FROM ods.user_order_log
               WHERE date_time::date='{{ ds }}'"""
    )

    load_order_log_ods = SQLExecuteQueryOperator(
        task_id='load_order_log_ods',
        conn_id=pipeline_config['db_connection'],
        sql='sql/insert_ods_user_order_log.sql'
    )

    clean_activity_log = SQLExecuteQueryOperator(
        task_id='clean_activity_log',
        conn_id=pipeline_config['db_connection'],
        sql="""DELETE FROM raw.user_activity_log
               WHERE date_time::date='{{ ds }}'"""
    )

    activity_log_query = HttpOperator(
        task_id='activity_log_query',
        http_conn_id=pipeline_config['api_connection'],
        endpoint='user_activity_log',
        method='POST',
        data=json.dumps({'limit': '20000000', 'filter': {'date': '{{ ds }}'}}),
        headers={'Content-Type': 'application/json'},
        log_response=True,
        pool='API_pool'
    )

    activity_log = PythonOperator(
        task_id='activity_log',
        python_callable=get_insert_user_activity_log,
        provide_context=True
    )

    delete_from_activity_log_ods = SQLExecuteQueryOperator(
        task_id='delete_from_activity_log_ods',
        conn_id=pipeline_config['db_connection'],
        sql="""DELETE FROM ods.user_activity_log
               WHERE date_time::date='{{ ds }}'"""
    )

    load_activity_log_ods = SQLExecuteQueryOperator(
        task_id='load_activity_log_ods',
        conn_id=pipeline_config['db_connection'],
        sql='sql/insert_ods_user_activity_log.sql'
    )

    # (clean_order_log >> order_log_query >> order_log >>
    #  delete_from_order_log_ods >> load_order_log_ods >>
    #  clean_activity_log >> activity_log_query >> activity_log >>
    #  delete_from_activity_log_ods >> load_activity_log_ods)

    check_api >> clean_order_log >> order_log_query >> order_log >> clean_activity_log >> activity_log_query >> activity_log

# import json
# from datetime import datetime, timedelta
#
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
# from airflow.providers.http.operators.http import HttpOperator
# from utils.parsing_utils import (get_insert_user_activity_log,
#                                  get_insert_user_order_log)
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
# with DAG('api_data_load',
#          default_args=default_args,
#          start_date=datetime(2024, 1, 1),
#          schedule_interval='@daily',
#          catchup=True,
#          max_active_runs=1) as dag:
#     clean_order_log = SQLExecuteQueryOperator(
#         task_id='clean_order_log',
#         conn_id='conn_pg',
#         sql=""" DELETE FROM raw.user_order_log
#                WHERE date_time::date='{{ ds }}'"""
#     )
#
#     order_log_query = HttpOperator(
#         task_id='order_log_query',
#         http_conn_id='api_conn',
#         endpoint='user_order_log',
#         method='POST',
#         data=json.dumps({'limit': '20000000', 'filter': {'date': '{{ ds }}'}}),
#         headers={'Content-Type': 'application/json'},
#         log_response=True
#     )
#
#     order_log = PythonOperator(
#         task_id='order_log',
#         python_callable=get_insert_user_order_log,
#         provide_context=True
#     )
#
#     delete_from_order_log_ods = SQLExecuteQueryOperator(
#         task_id='delete_from_order_log_ods',
#         conn_id='conn_pg',
#         sql="""DELETE FROM ods.user_order_log
#                WHERE date_time::date='{{ ds }}'"""
#     )
#
#     load_order_log_ods = SQLExecuteQueryOperator(
#         task_id='load_order_log_ods',
#         conn_id='conn_pg',
#         sql='sql/insert_ods_user_order_log.sql'
#     )
#
#     clean_activity_log = SQLExecuteQueryOperator(
#         task_id='clean_activity_log',
#         conn_id='conn_pg',
#         sql=""" DELETE FROM raw.user_activity_log
#                  WHERE date_time::date='{{ ds }}'"""
#     )
#
#     activity_log_query = HttpOperator(
#         task_id='activity_log_query',
#         http_conn_id='api_conn',
#         endpoint='user_activity_log',
#         method='POST',
#         data=json.dumps({'limit': '20000000', 'filter': {'date': '{{ ds }}'}}),
#         headers={'Content-Type': 'application/json'},
#         log_response=True
#     )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=get_insert_user_activity_log,
#         provide_context=True
#     )
#
#     delete_from_activity_log_ods = SQLExecuteQueryOperator(
#         task_id='delete_from_activity_log_ods',
#         conn_id='conn_pg',
#         sql="""DELETE FROM ods.user_activity_log
#                WHERE date_time::date='{{ds}}'"""
#     )
#
#     load_activity_log_ods = SQLExecuteQueryOperator(
#         task_id='load_activity_log_ods',
#         conn_id='conn_pg',
#         sql='sql/insert_ods_user_activity_log.sql'
#     )
#
#     clean_d_customer_stg = SQLExecuteQueryOperator(
#         task_id='clean_d_customer_stg',
#         conn_id='conn_pg',
#         sql="TRUNCATE stg.d_customer"
#     )
#
#     d_customer_stg = SQLExecuteQueryOperator(
#         task_id='d_customer_stg',
#         conn_id='conn_pg',
#         sql="sql/insert_d_customer_stg.sql"
#     )
#
#     d_customer = SQLExecuteQueryOperator(
#         task_id='load_d_customer',
#         conn_id='conn_pg',
#         sql="sql/insert_d_customer.sql"
#     )
#
#     clean_d_city_stg = SQLExecuteQueryOperator(
#         task_id='clean_d_city_stg',
#         conn_id='conn_pg',
#         sql="TRUNCATE stg.d_city"
#     )
#
#     d_city_stg = SQLExecuteQueryOperator(
#         task_id='d_city_stg',
#         conn_id='conn_pg',
#         sql="sql/insert_d_city_stg.sql"
#     )
#
#     d_city = SQLExecuteQueryOperator(
#         task_id='load_d_city',
#         conn_id='conn_pg',
#         sql="sql/insert_d_city.sql"
#     )
#
#     clean_d_item_stg = SQLExecuteQueryOperator(
#         task_id='clean_d_item_stg',
#         conn_id='conn_pg',
#         sql="TRUNCATE stg.d_item"
#     )
#
#     d_item_stg = SQLExecuteQueryOperator(
#         task_id='d_item_stg',
#         conn_id='conn_pg',
#         sql="sql/insert_d_item_stg.sql"
#     )
#
#     d_item = SQLExecuteQueryOperator(
#         task_id='load_d_item',
#         conn_id='conn_pg',
#         sql="sql/insert_d_item.sql"
#     )
#
#     clean_f_order = SQLExecuteQueryOperator(
#         task_id='clean_f_order',
#         conn_id='conn_pg',
#         sql="""DELETE FROM cdm.f_order
#                WHERE create_date::date='{{ ds }}'"""
#     )
#
#     f_order = SQLExecuteQueryOperator(
#         task_id='load_f_order',
#         conn_id='conn_pg',
#         sql='sql/insert_f_order.sql'
#     )
#
#     clean_f_activity = SQLExecuteQueryOperator(
#         task_id='clean_f_activity',
#         conn_id='conn_pg',
#         sql="""DELETE FROM cdm.f_activity
#                WHERE create_date::date='{{ ds }}'"""
#     )
#
#     f_activity = SQLExecuteQueryOperator(
#         task_id='load_f_activity',
#         conn_id='conn_pg',
#         sql='sql/insert_f_activity.sql'
#     )
#
#     customer_report = SQLExecuteQueryOperator(
#         task_id='load_customer_report',
#         conn_id='conn_pg',
#         sql='sql/insert_customer_report.sql'
#     )
#
#     (clean_order_log >> order_log_query >> order_log >>
#      delete_from_order_log_ods >> load_order_log_ods >>
#      clean_activity_log >> activity_log_query >> activity_log >>
#      delete_from_activity_log_ods >> load_activity_log_ods >>
#      clean_d_customer_stg >> d_customer_stg >> d_customer >>
#      clean_d_city_stg >> d_city_stg >> d_city >>
#      clean_d_item_stg >> d_item_stg >> d_item >>
#      clean_f_order >> f_order >>
#      clean_f_activity >> f_activity >>
#      customer_report)


# import json
#
# from datetime import datetime, timedelta
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
# from airflow.providers.http.operators.http import HttpOperator
#
# from utils.parsing_utils import (
#     get_insert_user_activity_log,
#     get_insert_user_order_log,
# )
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
# with DAG(
#     'api_data_load',
#     default_args=default_args,
#     start_date=datetime(2024, 1, 1),
#     schedule_interval='@daily',
#     catchup=True,
#     max_active_runs=1,
# ) as dag:
#
#     order_log_query = HttpOperator(
#         task_id='order_log_query',
#         http_conn_id='api_conn',
#         endpoint='user_order_log',
#         method='POST',
#         data=json.dumps({"limit": "20000000", "filter": {"date": '{{ ds }}'}}),
#         headers={"Content-Type": "application/json"},
#         log_response=True,
#     )
#
#     clean_order_log = SQLExecuteQueryOperator(
#         task_id='clean_order_log',
#         conn_id='SPRINT_POSTGRES',
#         sql="""DELETE FROM public.user_order_log
#                WHERE date_time::date='{{ ds }}'""",
#     )
#
#     order_log = PythonOperator(
#         task_id='order_log',
#         python_callable=get_insert_user_order_log,
#         provide_context=True,
#     )
#
#     activity_log_query = HttpOperator(
#         task_id='activity_log_query',
#         http_conn_id='api_conn',
#         endpoint='user_activity_log',
#         method='POST',
#         data=json.dumps({"limit": "20000000", "filter": {"date": '{{ ds }}'}}),
#         headers={"Content-Type": "application/json"},
#         log_response=True,
#     )
#
#
#     clean_activity_log = SQLExecuteQueryOperator(
#         task_id='clean_activity_log',
#         conn_id='SPRINT_POSTGRES',
#         sql="""DELETE FROM public.user_activity_log
#                WHERE date_time::date='{{ ds }}'""",
#     )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=get_insert_user_activity_log,
#         provide_context=True,
#     )
#
#     clean_d_customer_stg = SQLExecuteQueryOperator(
#         task_id='clean_d_customer_stg',
#         conn_id='SPRINT_POSTGRES',
#         sql='TRUNCATE d_customer_stg',
#     )
#
#     d_customer_stg = SQLExecuteQueryOperator(
#         task_id='d_customer_stg',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_d_customer_stg.sql',
#     )
#
#     d_customer = SQLExecuteQueryOperator(
#         task_id='load_d_customer',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_d_customer.sql',
#     )
#
#     clean_d_city_stg = SQLExecuteQueryOperator(
#         task_id='clean_d_city_stg',
#         conn_id='SPRINT_POSTGRES',
#         sql='TRUNCATE d_city_stg',
#     )
#
#     d_city_stg = SQLExecuteQueryOperator(
#         task_id='d_city_stg',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_d_city_stg.sql',
#     )
#
#     d_city = SQLExecuteQueryOperator(
#         task_id='load_d_city',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_d_city.sql',
#     )
#
#     clean_d_item_stg = SQLExecuteQueryOperator(
#         task_id='clean_d_item_stg',
#         conn_id='SPRINT_POSTGRES',
#         sql='TRUNCATE d_item_stg',
#     )
#
#     d_item_stg = SQLExecuteQueryOperator(
#         task_id='d_item_stg',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_d_item_stg.sql',
#     )
#
#     d_item = SQLExecuteQueryOperator(
#         task_id='load_d_item',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_d_item.sql',
#     )
#
#     clean_f_order = SQLExecuteQueryOperator(
#         task_id='clean_f_order',
#         conn_id='SPRINT_POSTGRES',
#         sql="""DELETE FROM public.f_order
#                WHERE create_date::date='{{ ds }}'""",
#     )
#
#     f_order = SQLExecuteQueryOperator(
#         task_id='load_f_order',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_f_order.sql',
#     )
#
#     clean_f_activity = SQLExecuteQueryOperator(
#         task_id='clean_f_activity',
#         conn_id='SPRINT_POSTGRES',
#         sql="""DELETE FROM public.f_activity
#                WHERE create_date::date='{{ ds }}'""",
#     )
#
#     f_activity = SQLExecuteQueryOperator(
#         task_id='load_f_activity',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_f_activity.sql',
#     )
#
#     customer_report = SQLExecuteQueryOperator(
#         task_id='load_customer_report',
#         conn_id='SPRINT_POSTGRES',
#         sql='sql/insert_customer_report.sql',
#     )
#
#     (
#         clean_order_log
#         >> order_log_query
#         >> order_log
#         >> clean_activity_log
#         >> activity_log_query
#         >> activity_log
#         >> clean_d_customer_stg
#         >> d_customer_stg
#         >> d_customer
#         >> clean_d_city_stg
#         >> d_city_stg
#         >> d_city
#         >> clean_d_item_stg
#         >> d_item_stg
#         >> d_item
#         >> clean_f_order
#         >> f_order
#         >> clean_f_activity
#         >> f_activity
#         >> customer_report
#     )


# from datetime import datetime, timedelta
#
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.providers.postgres.operators.postgres import PostgresOperator
#
# from my_repo_etl.queries import (
#     customer_report_query,
#     d_city_query,
#     d_city_stg_query,
#     d_customer_query,
#     d_customer_query_stg,
#     d_item_query,
#     d_item_stg_query,
#     f_activity_query,
#     f_order_query,
# )
# from utils.parsing_utils import (
#     get_insert_user_activity_log,
#     get_insert_user_order_log,
# )
# from utils.postgres_utils import execute_postgres_query
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
# with DAG(
#     'api_data_load',
#     default_args=default_args,
#     start_date=datetime(2024, 1, 1),
#     schedule_interval='@daily',
#     catchup=True,
#     max_active_runs=1,
# ) as dag:
#     clean_order_log = PostgresOperator(
#         task_id='clean_order_log',
#         postgres_conn_id='SPRINT_POSTGRES',
#         sql="""
#             DELETE FROM public.user_order_log
#             WHERE date_time::date='{{ ds }}'
#         """,
#     )
#
#     order_log = PythonOperator(
#         task_id='order_log',
#         python_callable=get_insert_user_order_log,
#         provide_context=True,
#     )
#
#     clean_activity_log = PostgresOperator(
#         task_id='clean_activity_log',
#         postgres_conn_id='SPRINT_POSTGRES',
#         sql="""
#             DELETE FROM public.user_activity_log
#             WHERE date_time::date='{{ ds }}'
#         """,
#     )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=get_insert_user_activity_log,
#         provide_context=True,
#     )
#
#     clean_d_customer_stg = PythonOperator(
#         task_id='clean_d_customer_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': 'TRUNCATE d_customer_stg;'},
#     )
#
#     d_customer_stg = PythonOperator(
#         task_id='d_customer_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_customer_query_stg},
#     )
#
#     d_customer = PostgresOperator(
#         task_id='load_d_customer',
#         postgres_conn_id='SPRINT_POSTGRES',
#         sql=d_customer_query,
#     )
#
#     clean_d_city_stg = PythonOperator(
#         task_id='clean_d_city_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': 'TRUNCATE d_city_stg;'},
#     )
#
#     d_city_stg = PythonOperator(
#         task_id='d_city_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_city_stg_query},
#     )
#
#     d_city = PythonOperator(
#         task_id='load_d_city',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_city_query},
#     )
#
#     clean_d_item_stg = PythonOperator(
#         task_id='clean_d_item_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': 'TRUNCATE d_item_stg;'},
#     )
#
#     d_item_stg = PythonOperator(
#         task_id='d_item_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_item_stg_query},
#     )
#
#     d_item = PythonOperator(
#         task_id='load_d_item',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_item_query},
#     )
#
#     clean_f_order = PythonOperator(
#         task_id='clean_f_order',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={
#             'query': """
#                 DELETE FROM public.f_order
#                 WHERE create_date::date='{{ ds }}'
#             """
#         },
#     )
#
#     f_order = PythonOperator(
#         task_id='load_f_order',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': f_order_query},
#     )
#
#     clean_f_activity = PythonOperator(
#         task_id='clean_f_activity',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={
#             'query': """
#                 DELETE FROM public.f_activity
#                 WHERE create_date::date='{{ ds }}'
#             """
#         },
#     )
#
#     f_activity = PythonOperator(
#         task_id='load_f_activity',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': f_activity_query},
#     )
#
#     customer_report = PostgresOperator(
#         task_id='load_customer_report',
#         postgres_conn_id='SPRINT_POSTGRES',
#         sql=customer_report_query,
#     )
#
#     (
#         clean_order_log
#         >> order_log
#         >> clean_activity_log
#         >> activity_log
#         >> clean_d_customer_stg
#         >> d_customer_stg
#         >> d_customer
#         >> clean_d_city_stg
#         >> d_city_stg
#         >> d_city
#         >> clean_d_item_stg
#         >> d_item_stg
#         >> d_item
#         >> clean_f_order
#         >> f_order
#         >> clean_f_activity
#         >> f_activity
#         >> customer_report
#     )
#


# from datetime import datetime, timedelta
# from airflow import DAG
# from airflow.operators.python import PythonOperator
#
# from utils.parsing_utils import get_insert_user_order_log, get_insert_user_activity_log
# from utils.postgres_utils import execute_postgres_query
#
# from sql.queries import (
#     d_customer_query,
#     d_customer_stg_query,
#     d_item_stg_query,
#     d_item_query,
#     d_city_stg_query,
#     d_city_query,
#     f_order_query,
#     f_activity_query,
#     customer_report_query,
# )
#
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
#
# with DAG('api_data_load',
#          default_args=default_args,
#          start_date=datetime(2024, 1, 1),
#          # start_date=datetime(2024, 9, 1),
#          schedule_interval='@daily',
#          catchup=True,
#          max_active_runs=1) as dag:
#     clean_order_log = PythonOperator(
#         task_id='clean_order_log',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': """
#                                 DELETE FROM public.user_order_log
#                                 WHERE date_time::date='{{ ds }}'"""},  # новый оператор с запросом
#     )
#
#     order_log = PythonOperator(
#         task_id='order_log',
#         python_callable=get_insert_user_order_log,
#         provide_context=True,
#     )
#
#     clean_activity_log = PythonOperator(
#         task_id='clean_activity_log',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': """
#                             DELETE FROM public.user_activity_log
#                             WHERE date_time::date='{{ ds }}'"""},
#     )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=get_insert_user_activity_log,
#         provide_context=True,
#     )
#
#     clean_d_customer_stg = PythonOperator(
#         task_id='clean_d_customer_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': 'TRUNCATE TABLE public.d_customer_stg;'},
#     )
#
#     d_customer_stg = PythonOperator(
#         task_id='d_customer_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_customer_stg_query}
#     )
#
#     d_customer = PythonOperator(
#         task_id='load_d_customer',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_customer_query}
#     )
#
#     clean_d_city_stg = PythonOperator(
#         task_id='clean_d_city_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': 'TRUNCATE TABLE public.d_city_stg;'},
#     )
#
#     d_city_stg = PythonOperator(
#         task_id='d_city_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_city_stg_query}
#     )
#
#     d_city = PythonOperator(
#         task_id='load_d_city',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_city_query}
#     )
#
#     clean_d_item_stg = PythonOperator(
#         task_id='clean_d_item_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': 'TRUNCATE d_item_stg;'},
#     )
#
#     d_item_stg = PythonOperator(
#         task_id='d_item_stg',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_item_stg_query}
#     )
#
#     d_item = PythonOperator(
#         task_id='load_d_item',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': d_item_query}
#     )
#
#     clean_f_order = PythonOperator(
#         task_id='clean_f_order',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': """
#                             DELETE FROM public.f_order
#                             WHERE create_date::date='{{ ds }}'"""},
#     )
#
#     f_order = PythonOperator(
#         task_id='load_f_order',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': f_order_query}
#     )
#
#     clean_f_activity = PythonOperator(
#         task_id='clean_f_activity',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': """
#                             DELETE FROM public.f_activity
#                             WHERE create_date::date='{{ ds }}'"""},
#     )
#
#     f_activity = PythonOperator(
#         task_id='load_f_activity',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': f_activity_query}
#     )
#
#     customer_report = PythonOperator(
#         task_id='load_customer_report',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': customer_report_query}
#     )
#
#     (clean_order_log >> order_log >> clean_activity_log >> activity_log >>
#        clean_d_customer_stg >> d_customer_stg >> d_customer >>
#        clean_d_city_stg >> d_city_stg >> d_city >>
#        clean_d_item_stg >> d_item_stg >> d_item >>
#        clean_f_order >> f_order >> f_activity >> customer_report)


##############################################################################
#  Импорты и константы
##############################################################################


# def insert_user_order_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = f"""INSERT INTO public.user_order_log( uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# def insert_user_activity_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = f"""INSERT INTO public.user_activity_log( uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# def load_d_customer(**kwargs):
#     ds = kwargs['ds']
#     query = f"""
# WITH
#      api_data AS ( --актуальные на дату расчёта данные в источнике
#          SELECT DISTINCT
#          ON (uol.customer_id)
#              uol.customer_id,
#              uol.first_name,
#              uol.last_name
#          FROM public.user_order_log uol
#          WHERE
#              uol.date_time::date = '{ds}'::date
#          ORDER BY uol.customer_id, date_time DESC
# )
# INSERT INTO public.d_customer_stg (id, customer_id, first_name, last_name)
# SELECT --получаем дельту и вставляем данные
#        dim.id,
#        uol.customer_id,
#        uol.first_name,
#        uol.last_name
# FROM api_data uol
#          LEFT JOIN public.d_customer dim ON dim.customer_id = uol.customer_id
#     AND '{ds}'::date BETWEEN start_date AND end_date
# WHERE ((uol.first_name != dim.first_name
#     OR uol.last_name != dim.last_name) and dim.end_date='9999-12-31'::date) -- and dim.end_date='9999-12-31'::date условие нужно, чтобы не менять историю, даже если на источнике поменялось
#    OR dim.customer_id IS NULL;
#
# BEGIN TRANSACTION;
#
# UPDATE public.d_customer
# set end_date = '{ds}'::date - interval '1 day'
# WHERE id IN (SELECT id
#              FROM public.d_customer_stg
#              WHERE id IS NOT NULL); --обновляем end_date
#
# INSERT INTO public.d_customer(customer_id, first_name, last_name, start_date, end_date)
# SELECT stg.customer_id,
#        stg.first_name,
#        stg.last_name,
#        '{ds}'::date,
#        '9999-12-31'::date
# FROM public.d_customer_stg stg; -- вставляем актуальное инфо
#
# INSERT INTO public.d_customer(customer_id, first_name, last_name,start_date, end_date)
#     SELECT DISTINCT
#         customer_id,
#         'неизвестно',
#         'неизвестно' ,
#        '{ds}'::date,
#        '9999-12-31'::date
#     FROM public.user_activity_log uol
#     LEFT JOIN public.d_customer dim USING (customer_id)
#     WHERE dim.id IS NULL; --добавляем клиентов, которые пока не совершали заказов
#
# COMMIT TRANSACTION;
#     """
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query)
#
#
# def load_d_city(**kwargs):
#     ds = kwargs['ds']
#     query = f"""
# WITH
#      api_data AS ( --актуальные на дату расчёта данные в источнике
#          SELECT DISTINCT
#          ON (uol.city_id)
#              uol.city_id,
#              uol.city_name
#          FROM public.user_order_log uol
#          WHERE
#              uol.date_time::date = '{ds}'::date
#          ORDER BY uol.city_id, date_time DESC
# )
# INSERT INTO public.d_city_stg (id, city_id, city_name)
# SELECT --получаем дельту и вставляем данные
#        dim.id,
#        uol.city_id,
#        uol.city_name
# FROM api_data uol
#          LEFT JOIN  public.d_city dim on dim.city_id = uol.city_id
#          and '{ds}'::date BETWEEN start_date AND end_date
# WHERE (uol.city_name != dim.city_name and dim.end_date='9999-12-31'::date) -- and dim.end_date='9999-12-31'::date условие нужно, чтобы не менять историю, даже если на источнике поменялось
#    OR dim.city_id IS NULL;
#
#      BEGIN TRANSACTION;
#
#       UPDATE public.d_city
#       set end_date = '{ds}'::date - interval '1 day'
#       WHERE id IN (SELECT id
#              FROM public.d_city_stg
#              WHERE id IS NOT NULL); --обновляем end_date
#
#       INSERT INTO public.d_city(city_id, city_name, start_date, end_date)
#         SELECT stg.city_id,
#            stg.city_name,
#            '{ds}'::date,
#            '9999-12-31'::date
#         FROM public.d_city_stg stg; -- вставляем актуальное инфо
#
#       COMMIT TRANSACTION;
#     """  # задаём наш запрос
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:  # подключаемся к БД
#         with conn.cursor() as cur:
#             cur.execute(query)  # выполняем скрипт
#
#
# def load_d_item(**kwargs):
#     ds = kwargs['ds']
#     query = f"""
# WITH
#      api_data AS ( --актуальные на дату расчёта данные в источнике
#          SELECT DISTINCT
#          ON (uol.item_id)
#              uol.item_id,
#              uol.item_name
#          FROM public.user_order_log uol
#          WHERE
#              uol.date_time::date = '{ds}'::date
#          ORDER BY uol.item_id, date_time DESC
# )
# INSERT INTO public.d_item_stg (id, item_id, item_name)
# SELECT --получаем дельту и вставляем данные
#        dim.id,
#        uol.item_id,
#        uol.item_name
# FROM api_data uol
#          LEFT join public.d_item dim on dim.item_id = uol.item_id
#          and '{ds}'::date BETWEEN start_date AND end_date
# WHERE (uol.item_name != dim.item_name and dim.end_date='9999-12-31'::date) -- and dim.end_date='9999-12-31'::date условие нужно, чтобы не менять историю, даже если на источнике поменялось
# OR dim.item_id IS NULL;
#
#
# BEGIN TRANSACTION;
#
# UPDATE public.d_item
# set end_date = '{ds}'::date - interval '1 day'
# WHERE id IN (SELECT id
#              FROM public.d_item_stg
#              WHERE id IS NOT NULL); --обновляем end_date
#
# INSERT INTO public.d_item(item_id, item_name, start_date, end_date)
# SELECT stg.item_id,
#        stg.item_name,
#        '{ds}'::date,
#        '9999-12-31'::date
# FROM public.d_item_stg stg; -- вставляем актуальное инфо
#
# COMMIT TRANSACTION;
#     """
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query)
#
#
# def load_f_order(**kwargs):
#     ds = kwargs['ds']
#     query = f"""
# INSERT INTO public.f_order (order_id, create_date, customer_id, city_id, item_id, quantity, payment_amount)
# SELECT DISTINCT ON (uniq_id)
#        uniq_id         AS order_id,
#        date_time::date AS create_date,
#        cus.id          AS customer_id,
#        c.id            AS city_id,
#        it.id           AS item_id,
#        quantity,
#        payment_amount
# FROM public.user_order_log uol
#          JOIN public.d_city c on c.city_id = uol.city_id and '{ds}' BETWEEN c.start_date AND c.end_date
#          JOIN public.d_customer cus ON cus.customer_id = uol.customer_id and '{ds}' BETWEEN cus.start_date AND cus.end_date
#          JOIN public.d_item it on it.item_id = uol.item_id and '{ds}' BETWEEN it.start_date AND it.end_date
# WHERE uol.date_time::date = '{ds}'
# ORDER BY uniq_id, date_time DESC
# ON CONFLICT (order_id) DO UPDATE SET
#     create_date    = EXCLUDED.create_date,
#     customer_id    = EXCLUDED.customer_id,
#     city_id        = EXCLUDED.city_id,
#     item_id        = EXCLUDED.item_id,
#     quantity       = EXCLUDED.quantity,
#     payment_amount = EXCLUDED.payment_amount;
#     """
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query)
#
#
# def load_f_activity(**kwargs):
#     query = """
# INSERT INTO public.f_activity (activity_id, create_date, customer_id, action_id, quantity)
# SELECT DISTINCT ON (uniq_id)
#        uniq_id         AS activity_id,
#        date_time::date AS create_date,
#        cus.id          AS customer_id,
#        ual.action_id,
#        quantity
# FROM public.user_activity_log ual
#          INNER JOIN public.d_customer cus
#              ON cus.customer_id = ual.customer_id AND '{ds}' BETWEEN cus.start_date AND cus.end_date
# WHERE ual.date_time::date = '{ds}'
# ORDER BY uniq_id, date_time DESC
# ON CONFLICT (activity_id) DO UPDATE SET
#     create_date = EXCLUDED.create_date,
#     customer_id = EXCLUDED.customer_id,
#     action_id   = EXCLUDED.action_id,
#     quantity    = EXCLUDED.quantity;
#     """
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query)
#
#
# def load_report():
#     query = """
# INSERT INTO customer_report (
#     customer_id,
#     first_name,
#     last_name,
#     uniq_actions,
#     different_actions,
#     days_with_actions,
#     total_actions,
#     uniq_orders,
#     days_with_orders,
#     cities_visited,
#     different_items_bought,
#     money_spent
# )
# WITH
#     agg_actions AS (
#         SELECT customer_id,
#                COUNT(DISTINCT ual.activity_id) AS uniq_actions,
#                COUNT(DISTINCT action_id)       AS different_actions,
#                COUNT(DISTINCT ual.create_date) AS days_with_actions,
#                SUM(ual.quantity)               AS total_actions
#         FROM f_activity ual
#         GROUP BY customer_id
#     ),
#     agg_orders AS (
#         SELECT customer_id,
#                COUNT(DISTINCT uol.order_id)    AS uniq_orders,
#                COUNT(DISTINCT uol.create_date) AS days_with_orders,
#                COUNT(DISTINCT city_id)         AS cities_visited,
#                COUNT(DISTINCT item_id)         AS different_items_bought,
#                SUM(payment_amount)             AS money_spent
#         FROM f_order uol
#         GROUP BY customer_id
#     )
# SELECT dc.id,
#        dc.first_name,
#        dc.last_name,
#        uniq_actions,
#        different_actions,
#        days_with_actions,
#        total_actions,
#        uniq_orders,
#        days_with_orders,
#        cities_visited,
#        different_items_bought,
#        money_spent
# FROM agg_actions ual
#          FULL JOIN agg_orders uol USING (customer_id)
#          INNER JOIN d_customer dc
#              ON dc.id = coalesce(uol.customer_id, ual.customer_id)
# ON CONFLICT (customer_id) DO UPDATE SET
#     first_name             = EXCLUDED.first_name,
#     last_name              = EXCLUDED.last_name,
#     uniq_actions           = EXCLUDED.uniq_actions,
#     different_actions      = EXCLUDED.different_actions,
#     days_with_actions      = EXCLUDED.days_with_actions,
#     total_actions          = EXCLUDED.total_actions,
#     uniq_orders            = EXCLUDED.uniq_orders,
#     days_with_orders       = EXCLUDED.days_with_orders,
#     cities_visited         = EXCLUDED.cities_visited,
#     different_items_bought = EXCLUDED.different_items_bought,
#     money_spent            = EXCLUDED.money_spent;
#     """
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query)
#

# def load_report():
#     query = """
# INSERT INTO public.customer_report (
#     customer_id,
#     first_name,
#     last_name,
#     uniq_actions,
#     different_actions,
#     days_with_actions,
#     total_actions,
#     uniq_orders,
#     days_with_orders,
#     cities_visited,
#     different_items_bought,
#     money_spent
# )
# WITH
#     agg_actions AS (
#         SELECT customer_id,
#                COUNT(DISTINCT ual.activity_id) AS uniq_actions,
#                COUNT(DISTINCT action_id)       AS different_actions,
#                COUNT(DISTINCT ual.create_date) AS days_with_actions,
#                SUM(ual.quantity)               AS total_actions
#         FROM public.f_activity ual
#         GROUP BY customer_id
#     ),
#     agg_orders AS (
#         SELECT customer_id,
#                COUNT(DISTINCT uol.order_id)    AS uniq_orders,
#                COUNT(DISTINCT uol.create_date) AS days_with_orders,
#                COUNT(DISTINCT city_id)         AS cities_visited,
#                COUNT(DISTINCT item_id)         AS different_items_bought,
#                SUM(payment_amount)             AS money_spent
#         FROM public.f_order uol
#         GROUP BY customer_id
#     )
# SELECT dc.id,
#        dc.first_name,
#        dc.last_name,
#        uniq_actions,
#        different_actions,
#        days_with_actions,
#        total_actions,
#        uniq_orders,
#        days_with_orders,
#        cities_visited,
#        different_items_bought,
#        money_spent
# FROM agg_actions ual
#          FULL JOIN agg_orders uol USING (customer_id)
#          INNER JOIN public.d_customer dc
#              ON dc.id = coalesce(uol.customer_id, ual.customer_id)
# ON CONFLICT (customer_id) DO UPDATE SET
#     first_name             = EXCLUDED.first_name,
#     last_name              = EXCLUDED.last_name,
#     uniq_actions           = EXCLUDED.uniq_actions,
#     different_actions      = EXCLUDED.different_actions,
#     days_with_actions      = EXCLUDED.days_with_actions,
#     total_actions          = EXCLUDED.total_actions,
#     uniq_orders            = EXCLUDED.uniq_orders,
#     days_with_orders       = EXCLUDED.days_with_orders,
#     cities_visited         = EXCLUDED.cities_visited,
#     different_items_bought = EXCLUDED.different_items_bought,
#     money_spent            = EXCLUDED.money_spent;
#     """
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             cur.execute(query)
#
#


##############################################################################
#  Импорты и константы
##############################################################################


# (clean_order_log >> order_log >> clean_activity_log >> activity_log >>
#  clean_d_customer_stg >> d_customer_stg >> d_customer >>
#  clean_d_city_stg >> d_city_stg >> d_city >>
#  clean_d_item_stg >> d_item_stg >> d_item >>
#  clean_f_order >> f_order >>
#  clean_f_activity >> f_activity >>
#  customer_report)


# with DAG('api_data_load',
#          default_args=default_args,
#          start_date=datetime(2024, 1, 1),
#          # start_date=datetime(2024, 9, 1),
#          schedule_interval='@daily',
#          catchup=True,
#          max_active_runs=1) as dag:
#     clean_order_log = PythonOperator(
#         task_id='clean_order_log',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': """
#                                     DELETE FROM public.user_order_log
#                                     WHERE date_time::date='{{ ds }}'"""},  # новый оператор с запросом
#     )
#
#     order_log = PythonOperator(task_id='order_log',
#                                python_callable=insert_user_order_log,
#                                provide_context=True,
#                                )
#
#     clean_activity_log = PythonOperator(
#         task_id='clean_activity_log',
#         python_callable=execute_postgres_query,
#         provide_context=True,
#         op_kwargs={'query': """
#                             DELETE FROM public.user_activity_log
#                             WHERE date_time::date='{{ ds }}'"""},
#     )
#
#     activity_log = PythonOperator(task_id='activity_log',
#                                   python_callable=insert_user_activity_log,
#                                   provide_context=True,
#                                   )
#     d_customer = PythonOperator(task_id='d_customer',
#                                 python_callable=load_d_customer,
#                                 provide_context=True,
#                                 )
#     d_city = PythonOperator(task_id='d_city',
#                             python_callable=load_d_city,
#                             provide_context=True,
#                             )
#
#     d_item = PythonOperator(task_id='d_item',
#                             python_callable=load_d_item,
#                             provide_context=True,
#                             )
#
#     f_order = PythonOperator(task_id='f_order',
#                              python_callable=load_f_order,
#                              provide_context=True,
#                              )
#     f_activity = PythonOperator(task_id='f_activity',
#                                 python_callable=load_f_activity,
#                                 provide_context=True,
#                                 )
#
#     customer_report = PythonOperator(
#         task_id='customer_report',
#         python_callable=load_report,
#     )
#
#     (order_log >> activity_log >> d_customer >> d_city >>
#      d_item >> f_order >> f_activity >> customer_report)

# 321


# import json
# from datetime import datetime, timedelta
# from urllib.parse import urljoin
#
# import psycopg
# import requests
# from airflow import DAG
# from airflow.operators.python import PythonOperator
#
# from data_models.user_activity_log_model import UserActivityModel
# from data_models.user_order_log_model import UserOrderModel
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
# API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'
#
# PG_CONNECTION = {
#     'dbname': 'playground_etl_20261204_5a9406f514',
#     'user': 'de_etl_20261204_5a9406f514',
#     'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#     'password': 'ff38751bac264c43af8bff30cf932ed7',
#     'port': 6432
# }
#

# def insert_user_order_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = f"""INSERT INTO public.user_order_log( uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')


# def insert_user_activity_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = f"""INSERT INTO public.user_activity_log( uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# with DAG('api_data_load',
#          default_args=default_args,
#          start_date=datetime(2024, 1, 1),
#          schedule_interval='@daily',
#          catchup=True,
#          max_active_runs=1) as dag:
#     # order_log = PythonOperator(
#     #     task_id='order_log',
#     #     python_callable=insert_user_order_log,
#     #     provide_context=True
#     # )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=insert_user_activity_log,
#         provide_context=True
#     )
#
#     activity_log
#     # order_log >> activity_log
#

#

# import json
# from datetime import datetime, timedelta
# from urllib.parse import urljoin
#
# import psycopg
# import requests
# from airflow import DAG
# from airflow.operators.python import PythonOperator
#
# from data_models.user_activity_log_model import UserActivityModel
# from data_models.user_order_log_model import UserOrderModel
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
#
# API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'
#
# PG_CONNECTION = {
#     'dbname': 'playground_etl_20261204_5a9406f514',
#     'user': 'de_etl_20261204_5a9406f514',
#     'host': 'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
#     'password': 'ff38751bac264c43af8bff30cf932ed7',
#     'port': 6432
# }
#
# def insert_user_order_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = f"""INSERT INTO public.user_order_log( uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# def insert_user_activity_log(**kwargs):
#     ds = kwargs['ds']
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = f"""INSERT INTO public.user_activity_log( uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#     with psycopg.connect(
#             **PG_CONNECTION
#     ) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# with DAG('api_data_load',
#          default_args=default_args,
#          start_date=datetime(2024, 1, 1),
#          schedule_interval='@daily',
#          catchup=True,
#          max_active_runs=1) as dag:
#     order_log = PythonOperator(
#         task_id='order_log',
#         python_callable=insert_user_order_log,
#         provide_context=True
#     )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=insert_user_activity_log,
#         provide_context=True
#     )
#
#     order_log >> activity_log
#

#

# import json
# from datetime import datetime, timedelta
# from urllib.parse import urljoin
#
# import psycopg
# import pydantic
# import requests
# from airflow import DAG
# from airflow.operators.python import PythonOperator
#
# from data_models.user_order_log_model import UserOrderModel
# from data_models.user_activity_log_model import UserActivityModel
#
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 3,
#     'retry_delay': timedelta(seconds=10),
# }
#
#
#
# API_host = 'https://de-start-sprint-etl-airflow-api.de.education-services.ru'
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
# def insert_user_order_log(ds):
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_order_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_order_log( uniq_id, date_time, city_id, city_name, customer_id, first_name, last_name, item_id, item_name, quantity, payment_amount)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(city_id)s, %(city_name)s, %(customer_id)s, %(first_name)s, %(last_name)s, %(item_id)s, %(item_name)s, %(quantity)s, %(payment_amount)s);"""
#     with psycopg.connect(**PG_CONNECTION) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserOrderModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# def insert_user_activity_log(ds):
#     payload = {'limit': '20000000', 'filter': {'date': ds}}
#     resp = requests.post(urljoin(API_host, 'user_activity_log'), data=json.dumps(payload))
#     resp.raise_for_status()
#     data = resp.json()
#     query = """INSERT INTO public.user_activity_log( uniq_id, date_time, action_id, customer_id, quantity)
#     VALUES ( %(uniq_id)s, %(date_time)s, %(action_id)s, %(customer_id)s, %(quantity)s);"""
#     with psycopg.connect(**PG_CONNECTION) as conn:
#         with conn.cursor() as cur:
#             for row in data:
#                 respmodel = UserActivityModel(**row)
#                 cur.execute(query, respmodel.model_dump())
#             print('committed')
#
#
# with DAG(
#     'api_data_load',
#     default_args=default_args,
#     # start_date=datetime(2024, 1, 1),
#     start_date=datetime(2024, 9, 18),
#     catchup=True,
#     schedule='@daily',
#     max_active_runs=1,
# ) as dag:
#     order_log = PythonOperator(
#         task_id='order_log',
#         python_callable=insert_user_order_log,
#         op_kwargs={'ds': '{{ ds }}'},
#     )
#
#     activity_log = PythonOperator(
#         task_id='activity_log',
#         python_callable=insert_user_activity_log,
#         op_kwargs={'ds': '{{ ds }}'},
#     )
#
#     order_log >> activity_log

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
