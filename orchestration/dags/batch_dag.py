"""ADIA-01 batch DAG: rebuild everything correctly, in order.

Bronze->Silver and Clean->Train are independent, so Airflow runs
them in parallel. Scoring Silver needs BOTH Silver and the trained
model, so the branches join there. Streaming is NOT here: it runs
forever outside Airflow and is watched by the monitoring DAG.

The Spark tasks are docker compose commands, so this DAG needs
Docker access where Airflow runs. Manual trigger only.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "adia",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def compose_task(task_id, profile, service):
    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"cd /opt/adia && docker compose --profile {profile} "
            f"run --rm {service}"
        ),
    )


with DAG(
    dag_id="adia01_batch",
    description="Bronze/Silver + Clean/Train, join at scoring, then KPIs",
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["adia-01", "batch"],
) as dag:

    preflight = BashOperator(
        task_id="preflight",
        bash_command="test -f /opt/adia/docker-compose.yml && echo repo ok",
    )

    bronze = compose_task("bronze", "lakehouse", "spark-bronze")
    silver = compose_task("silver", "lakehouse", "spark-silver")
    clean = compose_task("clean", "clean", "spark-clean")
    train = compose_task("train", "train", "spark-train")
    score_silver = compose_task("score_silver", "lakehouse", "spark-score-silver")
    gold = compose_task("gold", "lakehouse", "spark-gold")
    analytics = compose_task("analytics", "analytics", "spark-analytics")

    load_kpis = BashOperator(
        task_id="load_kpis",
        bash_command=(
            "python /opt/adia/dashboard/loader/load_kpis.py "
            "--source gold_ml_batch"
        ),
    )

    preflight >> [bronze, clean]
    bronze >> silver
    clean >> train
    [silver, train] >> score_silver >> gold >> analytics >> load_kpis