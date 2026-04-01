"""
Airflow DAG: Snowflake ELT orchestration
Runs dbt transformations and data quality checks on a daily schedule.
"""
from __future__ import annotations
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-alerts@company.com"],
    "sla": timedelta(hours=2),
}

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
SNOWFLAKE_CONN_ID = "snowflake_default"


def check_pipeline_health(**context):
    """Validate that Snowpipe is running and recent data has arrived."""
    import snowflake.connector
    conn_params = context["task_instance"].xcom_pull(key="snowflake_params")
    # Placeholder: in production would check INFORMATION_SCHEMA.COPY_HISTORY
    print("Pipeline health check passed")


with DAG(
    dag_id="snowflake_elt_pipeline",
    description="Daily Snowflake ELT: Snowpipe → dbt staging → dbt mart → DQ checks",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    default_args=DEFAULT_ARGS,
    catchup=False,
    tags=["snowflake", "dbt", "elt", "data-quality"],
    max_active_runs=1,
) as dag:

    # ── 1. Check Snowpipe ingestion health ───────────────────────────────
    check_ingestion = SnowflakeOperator(
        task_id="check_snowpipe_health",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            SELECT COUNT(*) as rows_loaded
            FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'raw.orders_raw',
                START_TIME => DATEADD('hour', -6, CURRENT_TIMESTAMP())
            ))
            WHERE STATUS = 'Loaded'
            HAVING COUNT(*) > 0;
        """,
        autocommit=True,
    )

    # ── 2. dbt staging layer ─────────────────────────────────────────────
    with TaskGroup("dbt_staging") as staging_group:
        run_staging = BashOperator(
            task_id="run_stg_models",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                "dbt run --select staging --profiles-dir . --target prod"
            ),
            env={"DBT_PROFILES_DIR": DBT_PROJECT_DIR},
        )
        test_staging = BashOperator(
            task_id="test_stg_models",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                "dbt test --select staging --profiles-dir . --target prod"
            ),
        )
        run_staging >> test_staging

    # ── 3. dbt mart layer ────────────────────────────────────────────────
    with TaskGroup("dbt_mart") as mart_group:
        run_mart = BashOperator(
            task_id="run_mart_models",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                "dbt run --select mart --profiles-dir . --target prod"
            ),
        )
        test_mart = BashOperator(
            task_id="test_mart_models",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                "dbt test --select mart --profiles-dir . --target prod"
            ),
        )
        run_mart >> test_mart

    # ── 4. dbt snapshots (SCD Type 2) ───────────────────────────────────
    run_snapshots = BashOperator(
        task_id="run_snapshots",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt snapshot --profiles-dir . --target prod"
        ),
    )

    # ── 5. Data quality validation ───────────────────────────────────────
    run_dq = BashOperator(
        task_id="run_data_quality",
        bash_command="python /opt/airflow/data_quality/run_checks.py --env prod",
    )

    # ── 6. Warehouse suspend (cost control) ─────────────────────────────
    suspend_warehouse = SnowflakeOperator(
        task_id="suspend_warehouse",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="ALTER WAREHOUSE elt_wh SUSPEND;",
        trigger_rule="all_done",  # runs even if upstream fails
    )

    # ── DAG dependency chain ─────────────────────────────────────────────
    check_ingestion >> staging_group >> mart_group >> run_snapshots >> run_dq >> suspend_warehouse
