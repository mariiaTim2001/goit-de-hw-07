import random
import time
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

MYSQL_CONN_ID = "goit_mysql_db_mariia_timofieieva"
SOURCE_TABLE = "olympic_dataset.athlete_event_results"
TARGET_TABLE = "olympic_dataset.mariia_timofieieva_medal_counts"
MEDALS = ["Bronze", "Silver", "Gold"]
MAX_RECORD_AGE_SEC = 30
DEFAULT_DELAY_SEC = 35


def pick_medal() -> str:
    medal = random.choice(MEDALS)
    print(f"Обрано медаль: {medal}")
    return medal


def pick_medal_task(ti) -> str:
    medal = ti.xcom_pull(task_ids="pick_medal")
    return f"calc_{medal}"


def generate_delay(params) -> None:
    delay = int(params["delay_seconds"])
    print(f"Затримка {delay} с ...")
    time.sleep(delay)


default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="mariia_timofieieva_medals_dag",
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=["goit", "hw-07"],
    params={
        "delay_seconds": Param(
            DEFAULT_DELAY_SEC,
            type="integer",
            minimum=0,
            description="Затримка (с) перед сенсором. >30 -> сенсор падає.",
        ),
    },
) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=MYSQL_CONN_ID,
        sql=f"""
            CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(10) NOT NULL,
                count INT NOT NULL,
                created_at DATETIME NOT NULL
            );
        """,
    )

    pick_medal_op = PythonOperator(
        task_id="pick_medal",
        python_callable=pick_medal,
    )

    pick_medal_task_op = BranchPythonOperator(
        task_id="pick_medal_task",
        python_callable=pick_medal_task,
    )

    calc_tasks = [
        SQLExecuteQueryOperator(
            task_id=f"calc_{medal}",
            conn_id=MYSQL_CONN_ID,
            sql=f"""
                INSERT INTO {TARGET_TABLE} (medal_type, count, created_at)
                SELECT '{medal}', COUNT(*), NOW()
                FROM {SOURCE_TABLE}
                WHERE medal = '{medal}';
            """,
        )
        for medal in MEDALS
    ]

    generate_delay_op = PythonOperator(
        task_id="generate_delay",
        python_callable=generate_delay,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=MYSQL_CONN_ID,
        sql=f"""
            SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= {MAX_RECORD_AGE_SEC}
            FROM {TARGET_TABLE};
        """,
        mode="poke",
        poke_interval=5,
        timeout=6,
    )

    create_table >> pick_medal_op >> pick_medal_task_op >> calc_tasks
    calc_tasks >> generate_delay_op >> check_for_correctness
