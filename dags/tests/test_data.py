import pytest
from string import Template
from db_migrator import get_sql_query_from_file, run_migration
from tests.fakes.ShopApiTestRepository import ShopAPITestPostgresRepository


def prepare_data(repo, scripts=[]):
    for script in scripts:
        script = 'tests/test_data/' + script
        query = get_sql_query_from_file(script)
        repo.execute_postgres_query(query=query, params=[])


@pytest.fixture(scope='class')
def test_repo():
    repo = ShopAPITestPostgresRepository()
    repo.create_test_db()
    run_migration(repo=repo)
    yield repo
    repo.conn_info['dbname'] = 'airflow'
    repo.execute_postgres_query(query=f'DROP DATABASE {repo.dbid};', params=[])


@pytest.fixture(scope='class')
def test_date():
    test_date = '2024-09-01'
    return test_date


@pytest.fixture(scope='class')
def run_scripts(test_repo, test_date):
    prepare_data(test_repo, scripts=['order_log.sql', 'activity_log.sql'])
    query = get_sql_query_from_file('sql/insert_ods_user_order_log.sql').replace('{{ ds }}', test_date)
    test_repo.execute_postgres_query(query=query, params=[])

    query = get_sql_query_from_file('sql/insert_ods_user_activity_log.sql').replace('{{ ds }}', test_date)
    test_repo.execute_postgres_query(query=query, params=[])

    query_templ = get_sql_query_from_file('sql/insert_d_customer_stg.sql').replace('{{ ds }}', test_date)
    query = Template(query_templ).safe_substitute(ds=test_date)
    test_repo.execute_postgres_query(query=query, params=[])





@pytest.mark.usefixtures('run_scripts')
class TestPostgresScript:

    def test_dedup_orders(self, test_repo):
        test_query_1 = """
        SELECT count(1) FROM ods.user_order_log
        WHERE uniq_id = '4ed55d5f4d8d0a65fcbb5a6209b0f3c5'
        """
        res = test_repo.execute_postgres_query_with_result(query=test_query_1)

        assert res[0][0] == 1

    def test_dedup_activity(self, test_repo):
        test_query_2 = """
        SELECT count(1) FROM ods.user_activity_log
        WHERE uniq_id = '3fad646208167a268255b5b16e30b9ba'
        """
        res = test_repo.execute_postgres_query_with_result(query=test_query_2)

        assert res[0][0] == 1



# import pytest
# from db_migrator import run_migration
# from tests.fakes.ShopApiTestRepository import ShopAPITestPostgresRepository
#
#
# @pytest.fixture(scope='class')
# def test_repo():
#     repo = ShopAPITestPostgresRepository()
#     repo.create_test_db()
#     run_migration(repo=repo)
#     yield repo
#     repo.conn_info['dbname'] = 'airflow'
#     repo.execute_postgres_query(query=f"DROP DATABASE {repo.dbid};", params=[])
#
#
# # @pytest.fixture(scope='class')
# # def test_date():
# #     return '2024-09-01'
#
#
# @pytest.fixture(scope='class')
# def test_date():
#     test_date = '2024-09-01'
#     return test_date
#
#
