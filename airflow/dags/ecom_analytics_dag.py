from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "yaswanth",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="ecommerce_analytics_pipeline",
    description="ETL pipeline to build curated analytics tables",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
) as dag:

    run_aggregation = BashOperator(
        task_id="run_aggregation",
        bash_command="python /opt/airflow/analytics/aggregate_metrics.py"
    )

    run_aggregation
