## Загрузка данных исследования рынка и витрина 

### Добавленные и обновлённые компоненты
- **Миграции БД (`migrations/008.sql` – `011.sql`):** созданы таблица(ы) по схемам `raw.customer_research`, `ods.customer_research`, таблица фактов `cdm.f_customer_research` и витрина `rep.market_share_report`.
- **Загрузка из API (`api_data_load`):** добавлены Pydantic-модель `CustomerResearchModel`, методы репозитория и задачи выгрузки данных эндпоинта `customer_research` в слой `raw`.
- **Слои ODS и CDM (`datamarts_load`):** настроена дедупликация данных в `ods.customer_research` и загрузка фактов в `cdm.f_customer_research`.
- **Витрина доли рынка (`load_market_share`):** реализован DAG, запускающийся по обновлению датасетов `order_log_dataset` и `customer_research_dataset`, для расчёта метрик `qty_share` и `amt_share`.
- **Тесты (`tests/`):** добавлены юнит-тесты парсинга API (`tests/test_customer_research.py`) и интеграционные тесты расчёта витрины (`tests/test_postgres_scripts.py`).
