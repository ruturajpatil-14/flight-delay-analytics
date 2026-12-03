"""Refresh the 2026 lakehouse on the locally hosted scheduler."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def task(step, *, timeout=15, retries=1, trigger_rule="all_success"):
    return BashOperator(
        task_id=step,
        bash_command=f'cd "$FLIGHT_ROOT" && exec "$FLIGHT_PYTHON" -u -m orchestration.refresh {step} '
                     '--dag-run "$FLIGHT_DAG_RUN_ID"',
        env={"FLIGHT_DAG_RUN_ID": "{{ run_id }}",
             "FLIGHT_DAG_THROUGH_MONTH": "{{ dag_run.conf.get('through_month') or '' }}",
             "FLIGHT_DAG_RETRY_SUFFIX": "{{ dag_run.conf.get('retry_suffix') or '' }}"},
        append_env=True,
        skip_on_exit_code=99,
        execution_timeout=timedelta(minutes=timeout),
        retries=retries,
        retry_delay=timedelta(minutes=15),
        trigger_rule=trigger_rule,
        do_xcom_push=False,
    )


with DAG("bts_2026", schedule="0 3 * * *", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
         catchup=False, max_active_runs=1) as dag:
    discover = task("discover_sources", timeout=30, retries=2)
    detect = task("detect_changes")
    process = task("process", timeout=115)
    verify = task("verify_release", timeout=25)
    deploy = task("deploy_dashboard", timeout=25, retries=0)
    cleanup = task("cleanup", timeout=25, retries=2, trigger_rule="all_done")
    record = task("record_execution", retries=0, trigger_rule="all_done")

    discover >> detect >> process >> verify >> deploy >> cleanup >> record
