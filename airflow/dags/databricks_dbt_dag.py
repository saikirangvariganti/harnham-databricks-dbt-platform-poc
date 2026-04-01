"""
databricks_dbt_dag.py — Airflow DAG orchestrating Databricks + dbt pipeline.

Demonstrates:
- DatabricksRunNowOperator for Databricks job triggers
- BashOperator for dbt commands (staging, mart, snapshot, test)
- SLA monitoring with callback alerting
- Dependency graphs across data domains
- Backfill-safe design with catchup=False
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

# ------------------------------------------------------------------ #
# SLA Miss Callback                                                    #
# ------------------------------------------------------------------ #
def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Triggered when a task misses its SLA — sends Slack alert."""
    missed = [str(sla) for sla in slas]
    print(f"SLA BREACH — DAG: {dag.dag_id}, Tasks: {missed}")
    # Production: post to Slack webhook or PagerDuty


# ------------------------------------------------------------------ #
# Default Args                                                         #
# ------------------------------------------------------------------ #
default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

# ------------------------------------------------------------------ #
# DAG Definition                                                       #
# ------------------------------------------------------------------ #
with DAG(
    dag_id="harnham_databricks_dbt_pipeline",
    default_args=default_args,
    description="Databricks Delta Lake ingest + dbt transformation + quality gate",
    schedule_interval="0 3 * * *",   # Daily at 03:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["databricks", "dbt", "data-platform", "harnham"],
    sla_miss_callback=sla_miss_callback,
) as dag:

    # ------------------------------------------------------------------ #
    # Step 1: Databricks — Kafka consumer job (Structured Streaming batch) #
    # ------------------------------------------------------------------ #
    run_kafka_ingest = DatabricksRunNowOperator(
        task_id="databricks_kafka_ingest",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.KAFKA_INGEST_JOB_ID }}",
        notebook_params={
            "processing_date": "{{ ds }}",
            "mode": "batch_trigger",
        },
        sla=timedelta(minutes=30),
        do_xcom_push=True,
    )

    # ------------------------------------------------------------------ #
    # Step 2: Databricks — Delta Lake pipeline (Bronze → Silver)          #
    # ------------------------------------------------------------------ #
    run_delta_pipeline = DatabricksRunNowOperator(
        task_id="databricks_delta_pipeline",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.DELTA_PIPELINE_JOB_ID }}",
        notebook_params={
            "processing_date": "{{ ds }}",
            "upstream_run_id": "{{ ti.xcom_pull('databricks_kafka_ingest', key='run_id') }}",
        },
        sla=timedelta(hours=1),
    )

    # ------------------------------------------------------------------ #
    # Step 3: dbt — Staging layer                                         #
    # ------------------------------------------------------------------ #
    dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt run --select staging --target prod "
            "--vars '{\"execution_date\": \"{{ ds }}\"}'"
        ),
        sla=timedelta(minutes=20),
    )

    # ------------------------------------------------------------------ #
    # Step 4: dbt — Snapshot (SCD Type 2)                                 #
    # ------------------------------------------------------------------ #
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt snapshot --target prod"
        ),
        sla=timedelta(minutes=10),
    )

    # ------------------------------------------------------------------ #
    # Step 5: dbt — Mart layer                                            #
    # ------------------------------------------------------------------ #
    dbt_mart = BashOperator(
        task_id="dbt_run_mart",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt run --select mart --target prod "
            "--vars '{\"execution_date\": \"{{ ds }}\"}'"
        ),
        sla=timedelta(minutes=30),
    )

    # ------------------------------------------------------------------ #
    # Step 6: dbt — Test suite (generic + singular)                       #
    # ------------------------------------------------------------------ #
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt test --target prod --store-failures"
        ),
        sla=timedelta(minutes=15),
    )

    # ------------------------------------------------------------------ #
    # Step 7: Data quality gate                                           #
    # ------------------------------------------------------------------ #
    run_quality_checks = BashOperator(
        task_id="data_quality_gate",
        bash_command=(
            "python /opt/airflow/scripts/run_quality_checks.py "
            "--table fact_events --date {{ ds }} --fail-on-critical"
        ),
        sla=timedelta(minutes=10),
    )

    # ------------------------------------------------------------------ #
    # Step 8: Databricks — Gold aggregation + Snowflake export            #
    # ------------------------------------------------------------------ #
    run_gold_layer = DatabricksRunNowOperator(
        task_id="databricks_gold_optimize",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.GOLD_OPTIMIZE_JOB_ID }}",
        notebook_params={"processing_date": "{{ ds }}"},
        sla=timedelta(minutes=45),
    )

    # ------------------------------------------------------------------ #
    # Dependency Graph                                                     #
    # ------------------------------------------------------------------ #
    (
        run_kafka_ingest
        >> run_delta_pipeline
        >> dbt_staging
        >> dbt_snapshot
        >> dbt_mart
        >> dbt_test
        >> run_quality_checks
        >> run_gold_layer
    )
