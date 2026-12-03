"""Run the project's BTS synchronizer once a day."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG("bts_2026", schedule="0 3 * * *", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
         catchup=False, max_active_runs=1) as dag:
    BashOperator(
        task_id="sync_and_process",
        bash_command='cd "$FLIGHT_ROOT" && exec "$FLIGHT_PYTHON" -u sync_bts.py',
        retries=2, retry_delay=timedelta(minutes=15), do_xcom_push=False,
    )
