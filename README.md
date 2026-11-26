

DAG: [dags/mariia_timofieieva_hw07_dag.py](dags/mariia_timofieieva_hw07_dag.py) (`mariia_timofieieva_medals_dag`)

```
create_table -> pick_medal -> pick_medal_task ─┬─> calc_Bronze ─┐
                                               ├─> calc_Silver ─┼─> generate_delay -> check_for_correctness
                                               └─> calc_Gold ───┘
```

| # | Task | Оператор | Що робить |
|---|------|----------|-----------|
| 1 | `create_table` | `SQLExecuteQueryOperator` | `CREATE TABLE IF NOT EXISTS olympic_dataset.mariia_timofieieva_medal_counts (id, medal_type, count, created_at)` |
| 2 | `pick_medal` | `PythonOperator` | `random.choice(['Bronze', 'Silver', 'Gold'])` → XCom |
| 3 | `pick_medal_task` | `BranchPythonOperator` | обирає `calc_<medal>` |
| 4 | `calc_Bronze` / `calc_Silver` / `calc_Gold` | `SQLExecuteQueryOperator` | `INSERT ... SELECT '<medal>', COUNT(*), NOW() FROM olympic_dataset.athlete_event_results WHERE medal = '<medal>'` |
| 5 | `generate_delay` | `PythonOperator` (`trigger_rule=one_success`) | `time.sleep(delay_seconds)` |
| 6 | `check_for_correctness` | `SqlSensor` | перевіряє, що `MAX(created_at)` не старший за 30 с |

## Запуск

- Connection: `goit_mysql_db_mariia_timofieieva` (MySQL), створюється в Airflow UI → Admin → Connections (дані доступу до MySQL видає курс).
- Затримка задається параметром `delay_seconds` (Trigger DAG w/ config):
  - `{"delay_seconds": 35}` (за замовчуванням): сенсор **падає**, бо запис старший за 30 с;
  - `{"delay_seconds": 5}`: сенсор **успішний**.

## Локальний запуск (Docker)

```bash
docker compose up airflow-init   # один раз: БД Airflow + користувач airflow/airflow
docker compose up -d             # запуск
# UI: http://localhost:8080  (airflow / airflow)
docker compose down              # зупинка
```

`docker-compose.yaml` монтує `./dags` у контейнери, тож DAG підхоплюється автоматично.

Перед першим запуском:

1. Створіть `.env`:
   ```
   AIRFLOW_UID=50000
   _PIP_ADDITIONAL_REQUIREMENTS=mysql-connector-python==8.0.33
   ```
   На ARM (Apple Silicon) образ `apache/airflow:2.5.0` не має драйвера `MySQLdb`, тому підключення працює через `mysql-connector-python`.
2. Після `docker compose up -d` виконайте `./add_mysql_connection.sh` і введіть дані доступу до MySQL. Скрипт створить connection `goit_mysql_db_mariia_timofieieva` і перевірить його.
