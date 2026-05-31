from airflow.sdk import DAG, task
from datetime import datetime

with DAG(
    dag_id="test_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
):

    @task
    def hello():
        print("Hello Airflow 3")

    hello()