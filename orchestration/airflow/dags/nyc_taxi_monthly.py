from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, task

PROJECT_ROOT = "/opt/project"

MONTH_ARGS = (
    "--year {{ ti.xcom_pull(task_ids='resolve_month')['year']}} "
    "--month {{ ti.xcom_pull(task_ids='resolve_month')['month']}}"
)

def layer_task(module:str, **kwargs) -> BashOperator:
    return BashOperator(
        task_id=module.split(".")[-1],
        bash_command=f"python -m {module} {MONTH_ARGS}",
        cwd = PROJECT_ROOT,
        **kwargs,
    )

with DAG(
    dag_id="nyc_taxi_monthly",
    schedule="0 6 5 * *",
    start_date= datetime(2024,1,1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries":0,"execution_timeout":timedelta(minutes=30)},
    params={
        "year": Param(None, type=["null", "integer"], minimum=2009),
        "month": Param(None, type=["null", "integer"], minimum=1, maximum=12)
    },
    tags=["nyc-taxi"],
) as dag:

    @task
    def resolve_month(**context) -> dict[str, int]:
        """Manual params win; otherwise run date minus the publication lag"""
        from src.common import load_config, target_month

        year, month = context["params"].get("year"),context["params"].get("month")
        if (year is None) != (month is None):
            raise ValueError("Give both year and month, or neither")
        if year is None:
            run_date = context.get("logical_date") or context["dag_run"].run_after
            lag = load_config()["orchestration"]["publish_lag_months"]
            year, month = target_month(run_date, lag)
        print(f"Processing {year}-{month:02d}")
        return {"year": year, "month":month}

    ingest = layer_task("src.ingest", retries=2, retry_delay=timedelta(minutes=5))
    bronze = layer_task("src.bronze")
    silver = layer_task("src.silver")
    gold = layer_task("src.gold")
    quality = layer_task("src.quality")

    resolve_month() >> ingest >> bronze >> silver >> gold >> quality