"""Hourly gold refresh with dbt v2, against the live lakehouse in docker compose.

Bronze, silver and the 5-minute live table are streams in the `spark` service; they do
not need a scheduler. What does is the batch side: check the sources are fresh, then
rebuild the gold models and run every dbt test (including the cross-layer checks on
quarantine rate and GTFS coverage). A failed test fails the run, so stale or bad gold
shows up in Airflow instead of in a dashboard.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

DBT = "dbt {cmd} --project-dir /opt/lakehouse/dbt --profiles-dir /opt/lakehouse/dbt --target docker"

with DAG(
    dag_id="hsl_gold",
    description="dbt v2: source freshness, then gold models and tests over Spark Thrift",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "dbt", "hsl"],
) as dag:
    freshness = BashOperator(
        task_id="source_freshness",
        bash_command=DBT.format(cmd="source freshness --select source:silver.stop_events"),
    )
    build = BashOperator(task_id="dbt_build", bash_command=DBT.format(cmd="build"))
    freshness >> build
