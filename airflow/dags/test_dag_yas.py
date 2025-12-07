from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def hello():
    print("Hello from Yaswanth's test DAG!")


default_args = {
    "owner": "yaswanth",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="yas_test_dag",
    description="Simple test DAG to verify Airflow setup",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    task = PythonOperator(
        task_id="say_hello",
        python_callable=hello,
    )
