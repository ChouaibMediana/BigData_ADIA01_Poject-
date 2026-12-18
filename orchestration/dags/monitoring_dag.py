"""ADIA-01 monitoring DAG: is the live system fresh?

Streaming runs forever OUTSIDE Airflow. This DAG wakes up every
15 minutes, checks Salah's analytics report, reloads the KPIs
with the idempotent loader, and verifies the freshness stamp.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "adia",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="adia01_monitoring",
    description="Check streaming output and refresh Grafana KPIs",
    start_date=datetime(2026, 12, 18),
    schedule="*/15 * * * *",
    catchup=False,
    default_args=default_args,
    params={
        "source": "live_streaming",
        "analytics": "/opt/adia/output/reports/spark_sql_analytics.json",
        "evaluation": "/opt/adia/output/reports/evaluation.json",
    },
    tags=["adia-01", "monitoring"],
) as dag:

    check_analytics = BashOperator(
        task_id="check_analytics",
        bash_command='test -f "{{ params.analytics }}" && echo "found: {{ params.analytics }}"',
    )

    load_kpis = BashOperator(
        task_id="load_kpis",
        bash_command=(
            "python /opt/adia/dashboard/loader/load_kpis.py "
            "--source {{ params.source }} "
            "--analytics {{ params.analytics }} "
            "--evaluation {{ params.evaluation }}"
        ),
    )

    check_analytics >> load_kpis