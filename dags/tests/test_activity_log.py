from datetime import datetime

from tests.fakes.ShopApiRepositoryFake import ShopAPIRepositoryFake
from utils.api_config import get_insert_user_activity_log


class TestActivityLog:
    def test_insert_user_activity_log(self, mocker):
        mock_get = mocker.patch('utils.api_config.get_activity_log')
        mock_get.return_value = """[{"id":1,
                        "uniq_id":"4149ac3e97de5958678cef7aedc3caf0",
                        "date_time":"2024-08-29T00:00:00",
                        "action_id":1,
                        "customer_id":361,
                        "quantity":12},
                        {"id":2,
                        "uniq_id":"886e4d57606ad8d00e82a7e84b6d4594",
                        "date_time":"2024-08-29T00:00:00",
                        "action_id":2,
                        "customer_id":791,
                        "quantity":10}]"""

        repo = ShopAPIRepositoryFake()
        get_insert_user_activity_log(repo=repo)

        assert len(repo.activity_logs) == 2

        first_log = repo.activity_logs[0]
        assert first_log.id == 1
        assert first_log.customer_id == 361
        assert first_log.uniq_id == "4149ac3e97de5958678cef7aedc3caf0"

        second_log = repo.activity_logs[1]
        assert second_log.action_id == 2
        assert second_log.date_time == datetime(2024, 8, 29, 0, 0)
