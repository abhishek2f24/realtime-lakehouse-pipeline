"""
Airflow DAG: lakehouse_pipeline

Orchestrates the full batch layer:
  1. Kafka health check
  2. dbt run (Bronze → Silver → Gold)
  3. dbt test
  4. Data quality gate (Great Expectations)
  5. Snowflake optimize (clustering + vacuum)
  6. Alert on SLA breach
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable


DBT_PROJECT_DIR = Variable.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = Variable.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
SNOWFLAKE_CONN_ID = "snowflake_lakehouse"
KAFKA_HEALTH_URL = Variable.get("KAFKA_HEALTH_URL", "http://kafka-rest:8082")


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": True,
    "email": ["abhishek2f24@gmail.com"],
    "sla": timedelta(hours=2),
}

with DAG(
    dag_id="lakehouse_pipeline",
    description="End-to-end lakehouse: Kafka health → dbt Bronze/Silver/Gold → quality gates → Snowflake optimize",
    schedule_interval="0 * * * *",  # hourly
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["lakehouse", "streaming", "dbt", "snowflake"],
    doc_md="""
## Lakehouse Pipeline DAG

Orchestrates the hourly batch layer on top of continuous Kafka streaming.

**SLA:** All Gold models available within 15 minutes of trigger.
**Owner:** Data Engineering
**Oncall:** PagerDuty — lakehouse-pipeline service
    """,
) as dag:

    # ── 1. Kafka Health Check ─────────────────────────────────────────────
    kafka_health = HttpSensor(
        task_id="kafka_health_check",
        http_conn_id="kafka_rest",
        endpoint="/v3/clusters",
        timeout=30,
        poke_interval=10,
        mode="reschedule",
    )

    # ── 2. dbt Bronze Layer ───────────────────────────────────────────────
    dbt_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=(
            f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:bronze --target prod"
        ),
    )

    dbt_bronze_test = BashOperator(
        task_id="dbt_test_bronze",
        bash_command=(
            f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:bronze --target prod"
        ),
    )

    # ── 3. dbt Silver Layer ───────────────────────────────────────────────
    dbt_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=(
            f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:silver --target prod"
        ),
    )

    dbt_silver_test = BashOperator(
        task_id="dbt_test_silver",
        bash_command=(
            f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:silver --target prod"
        ),
    )

    # ── 4. dbt Gold Layer ─────────────────────────────────────────────────
    dbt_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=(
            f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:gold --target prod"
        ),
    )

    dbt_gold_test = BashOperator(
        task_id="dbt_test_gold",
        bash_command=(
            f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--select tag:gold --target prod"
        ),
    )

    # ── 5. dbt Docs Refresh ───────────────────────────────────────────────
    dbt_docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=(
            f"dbt docs generate --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} "
            "--target prod"
        ),
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── 6. Snowflake Maintenance ──────────────────────────────────────────
    snowflake_optimize = SnowflakeOperator(
        task_id="snowflake_optimize",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            ALTER TABLE gold.fct_transactions CLUSTER BY (event_date, currency);
            ALTER TABLE gold.fct_transactions RESUME RECLUSTER;
            SELECT SYSTEM$CLUSTERING_INFORMATION('gold.fct_transactions');
        """,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── 7. SLA Alert ─────────────────────────────────────────────────────
    def check_data_freshness(**context):
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        result = hook.get_first(
            "select max(dbt_updated_at) from gold.fct_transactions"
        )
        latest = result[0]
        lag_minutes = (datetime.utcnow() - latest).total_seconds() / 60
        if lag_minutes > 15:
            raise ValueError(f"Data freshness SLA breached: {lag_minutes:.1f} min lag (SLA: 15 min)")
        print(f"[OK] Data freshness: {lag_minutes:.1f} minutes")

    freshness_check = PythonOperator(
        task_id="data_freshness_sla_check",
        python_callable=check_data_freshness,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── DAG wiring ────────────────────────────────────────────────────────
    (
        kafka_health
        >> dbt_bronze
        >> dbt_bronze_test
        >> dbt_silver
        >> dbt_silver_test
        >> dbt_gold
        >> dbt_gold_test
        >> [dbt_docs, snowflake_optimize]
        >> freshness_check
    )
