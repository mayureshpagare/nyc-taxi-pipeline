from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_ROOT = "/opt/project"

with DAG(
    dag_id="nyc_taxi_zones",
    schedule=None,
    start_date= datetime(2024,1,1, tzinfo=timezone.utc),
    catchup=False,
    tags=["nyc-taxi"],
) as dag:
    ingest_zones = BashOperator(
        task_id="ingest_zones",
        bash_command="python -m src.ingest.zones",
        cwd=PROJECT_ROOT,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    silver_zones = BashOperator(
        task_id="silver_zones",
        bash_command="python -m src.silver.zones",
        cwd=PROJECT_ROOT
    )

    ingest_zones >> silver_zones