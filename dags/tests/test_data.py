import pytest
from db_migrator import run_migration
from tests.fakes.ShopApiTestRepository import ShopAPITestPostgresRepository


# @pytest.fixture(scope='class')
# def test_repo():
#     repo = ShopAPITestPostgresRepository()
#     repo.create_test_db()
#     run_migration(repo=repo)
#     yield repo
#     repo.conn_info['dbname'] = 'airflow'
#     repo.execute_postgres_query(query=f"DROP DATABASE {repo.dbid};", params=[])


@pytest.fixture(scope='class')
def test_date():
    return '2024-09-01'
