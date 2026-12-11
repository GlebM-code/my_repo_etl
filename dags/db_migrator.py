from datetime import timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

MIGRATION_FOLDER = 'migrations'

UPDATE_VERSION_QUERY = """INSERT INTO meta.table_info (version)
                            VALUES (%s)"""

META_SCHEMA_DDL = 'CREATE SCHEMA IF NOT EXISTS meta'

META_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS meta.table_info
(
    version BIGINT,
    change_date TIMESTAMP DEFAULT current_timestamp,
    PRIMARY KEY (version)
);
"""

default_args = {
    'owner': 'airflow',
    'concurrency': 1,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def run_migration(**kwargs):
    repo = kwargs.get('repo', None)
    if repo is None:
        from repository.shop_api_postgres_repository import ShopAPIPostgresRepository
        repo = ShopAPIPostgresRepository()
    repo.execute_postgres_query(query=META_SCHEMA_DDL, params=[])
    repo.execute_postgres_query(query=META_TABLE_DDL, params=[])
    current_version = repo.get_db_version()
    if Path('dags') in [i for i in Path('.').iterdir()]:
        FOLDER = Path('dags').joinpath(MIGRATION_FOLDER)
    else:
        FOLDER = MIGRATION_FOLDER
    for file in sorted(Path(FOLDER).glob('*.sql')):
        version = int(file.stem)
        if current_version is None or version > int(current_version):
            print('Updating database to version: ', version)
            query = get_sql_query_from_file(file)
            print('executing query \n', query)
            repo.execute_postgres_query_batch(queries_list=[query, UPDATE_VERSION_QUERY],
                                              params_list=[[], [version]])
            print('done')


def get_sql_query_from_file(file_path):
    with open(file_path, 'r', encoding='utf-8') as f:
        query = f.read()
    return query


with DAG(
        dag_id='db_migrator',
        default_args=default_args,
        start_date=days_ago(2),
        schedule_interval='@once',
        max_active_runs=1,
        catchup=False,
        tags=['Postgres']
) as dag:
    db_task = PythonOperator(
        task_id='db_task',
        python_callable=run_migration,
    )

    db_task

# from datetime import timedelta
# from pathlib import Path
#
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.utils.dates import days_ago
# from my_repo_etl.previous_modules.postgres_utils import (execute_postgres_query_batch,
#                                                          execute_postgres_query_with_result)
#
# MIGRATION_FOLDER = 'dags/migrations'
#
# VERSION_QUERY = """SELECT max(version)
#                         FROM meta.table_info
#                 """
#
# UPDATE_VERSION_QUERY = """INSERT INTO meta.table_info (version)
#                             VALUES (%s)"""
#
# default_args = {
#     'owner': 'airflow',
#     'concurrency': 1,
#     'retries': 2,
#     'retry_delay': timedelta(minutes=5),
# }
#
#
# def run_migration(**kwargs):
#     current_version = get_db_version()
#     for file in Path(MIGRATION_FOLDER).glob('*.sql'):
#         version = int(file.stem)
#         if current_version is None or version > int(current_version):
#             print('Updating database to version: ', version)
#             query = get_sql_query_from_file(file)
#             print('executing query \n', query)
#             execute_postgres_query_batch(queries_list=[query, UPDATE_VERSION_QUERY],
#                                          params_list=[[], [version]])
#             print('done')
#
#
# def get_db_version():
#     data = execute_postgres_query_with_result(query=VERSION_QUERY)
#     return data[0][0]
#
#
# def get_sql_query_from_file(sql_file):
#     with open(sql_file, 'r') as f:
#         query = f.read()
#     return query
#
#
# with DAG(
#         dag_id='db_migrator',
#         default_args=default_args,
#         start_date=days_ago(2),
#         schedule_interval='@once',
#         max_active_runs=1,
#         catchup=False,
#         tags=['Postgres']
# ) as dag:
#     db_task = PythonOperator(
#         task_id='db_task',
#         python_callable=run_migration,
#     )
#
#     db_task
#
# # from datetime import datetime, timedelta
# # from pathlib import Path
# #
# # from airflow import DAG
# # from airflow.operators.python import PythonOperator
# # from utils.postgres_utils import (
# #     # execute_postgres_query,
# #     execute_postgres_query_with_result,
# #     get_sql_query_from_file, execute_postgres_query_batch,
# # )
# #
# # MIGRATION_FOLDER = 'dags/migrations'
# # VERSION_QUERY = """SELECT max(version) FROM meta.table_info;"""
# # UPDATE_VERSION_QUERY = """INSERT INTO meta.table_info (version) VALUES (%s)"""
# #
# # default_args = {
# #     'owner': 'airflow',
# #     'retries': 3,
# #     'retry_delay': timedelta(seconds=10),
# # }
# #
# #
# # def get_db_version():
# #     data = execute_postgres_query_with_result(query=VERSION_QUERY)
# #     return data[0][0]
# #
# #
# # # def run_migration(**kwargs):
# # #     current_version = get_db_version()
# # #     for file in sorted(Path(MIGRATION_FOLDER).glob('*.sql')):
# # #         version = int(file.stem)
# # #         if current_version is None or version > int(current_version):
# # #             print('Updating database to version: ', version)
# # #             query = get_sql_query_from_file(file)
# # #             print('executing query \n', query)
# # #             execute_postgres_query(query=query)
# # #             print('updating versions in metadata...')
# # #             execute_postgres_query(query=UPDATE_VERSION_QUERY, params=[version])
# # #             print('done')
# # #
# #
# # def run_migration(**kwargs):
# #     current_version = get_db_version()
# #     for file in sorted(Path(MIGRATION_FOLDER).glob('*.sql')):
# #         version = int(file.stem)
# #         if current_version is None or version > int(current_version):
# #             print('Updating database to version: ', version)
# #             query = get_sql_query_from_file(file)
# #             print('executing query \n', query)
# #             execute_postgres_query_batch(queries_list=[query, UPDATE_VERSION_QUERY],
# #                                          params_list=[[], [version]])
# #             print('done')
# #
# # with DAG(
# #         'db_migrator',
# #         default_args=default_args,
# #         # start_date=datetime(2024, 1, 1),
# #         schedule_interval='@once',
# #         catchup=False,
# # ) as dag:
# #     migrate_task = PythonOperator(
# #         task_id='run_migration',
# #         python_callable=run_migration,
# #     )
#
# # from datetime import timedelta
# #
# # import psycopg
# # from airflow import DAG
# # from airflow.operators.python import PythonOperator
# # from airflow.utils.dates import days_ago
# #
# # default_args = {
# #     'owner': 'airflow',
# #     'concurrency': 1,
# #     'retries': 2,
# #     'retry_delay': timedelta(minutes=5),
# # }
# #
# # PG_CONNECTION = {
# #     'dbname':'playground_etl_20261204_5a9406f514',
# #     'user':'de_etl_20261204_5a9406f514',
# #     'host':'rc1d-lrnjl47orhgcgfb9.mdb.yandexcloud.net',
# #     'password':'ff38751bac264c43af8bff30cf932ed7',
# #     'port':6432
# #  }
# # query_to_execute = """
# # CREATE TABLE IF NOT EXISTS public.user_activity_log(
# #     response text
# # )
# # """
# #
# # def execute_query():
# #     with psycopg.connect(
# #             **PG_CONNECTION
# #     ) as conn:
# #         with conn.cursor() as cur:
# #             cur.execute(query_to_execute)
# #
# #
# # with DAG(
# #         dag_id='db_migrator',
# #         default_args=default_args,
# #         start_date=days_ago(1),
# #         max_active_runs=1,
# #         catchup=False,
# #         schedule_interval='@once',
# #         tags=['Postgres']
# # ) as dag:
# #     db_task = PythonOperator(
# #         task_id='db_task',
# #         python_callable=execute_query
# #     )
# #
# #     db_task
