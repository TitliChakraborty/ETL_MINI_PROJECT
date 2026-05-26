from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os
import glob
import json
import logging

# Get the absolute path to the project code folder
PROJECT_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "ProjectCode")

# Add it to sys.path
sys.path.append("/home/tiyasa/airflow/ProjectCode")

# Now imports will work
from input import load
from transform import edit
from output import save_data   # fixed typo

# Load config
config_path = os.path.join("/home/tiyasa/airflow/ProjectCode", "config.json")
with open(config_path) as f:
    config = json.load(f)

# Logging setup
logging.basicConfig(
    filename=config["logging"]["log_file"],
    level=logging.INFO,
    format="%(asctime)s -%(levelname)s -%(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    force=True
)
logger = logging.getLogger(__name__)

# --- Default DAG arguments ---
default_args = {
    "owner": "tiyasa",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Define DAG
with DAG(
    dag_id="etl_pipeline_dag",
    default_args=default_args,
    description="ETL pipeline DAG for main.py",
    schedule="@daily",   # runs once per day
    start_date=datetime(2026, 5, 22),
    catchup=False,
    tags=["etl", "airflow"],
) as dag:
    
    def load_task(**kwargs):
        csv_pattern = os.path.join(config["input"]["csv_folder"], "*.csv")
        files = glob.glob(csv_pattern)
        api_url = config["input"]["api_url"]
        data = load(files, api_url)
        logger.info("Data Loaded")
        return data

    def transform_task(**kwargs):
        ti = kwargs["ti"]
        data = ti.xcom_pull(task_ids="load_data")
        transformed = edit(data)
        logger.info("Data Transformed")
        return transformed

    def save_task(**kwargs):
        ti = kwargs["ti"]
        transformed_data = ti.xcom_pull(task_ids="transform_data")
        output_folder = config["output"]["output_path"]
        output_file = config["output"]["output_file"]
        save_data(transformed_data, output_folder, output_file)
        logger.info("Pipeline executed")

    load_data = PythonOperator(
        task_id="load_data",
        python_callable=load_task,
    )

    transform_data = PythonOperator(
        task_id="transform_data",
        python_callable=transform_task,
    )

    save_data_task = PythonOperator(
        task_id="save_data",
        python_callable=save_task,
    )

    # Set dependencies
    load_data >> transform_data >> save_data_task

