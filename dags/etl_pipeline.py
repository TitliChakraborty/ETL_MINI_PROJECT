print("ETL DAG PARSED SUCCESSFULLY")

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os
import glob
import json
import logging

#{"admin": "UyggMWbzbTe8BqNv"}{"admin": "UyggMWbzbTe8BqNv"}



#source airflow311_env/bin/activate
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
        temp_file = "/home/tiyasa/airflow/temp/raw_data.csv"
        data.to_csv(temp_file, index=False)
        return temp_file
        #return data
     


    def transform_task(**kwargs):
        import pandas as pd
        ti = kwargs["ti"]
        file_path = ti.xcom_pull(task_ids="load_data")
        data = pd.read_csv(file_path)
        transformed = edit(data)
        transformed_file = "/home/tiyasa/airflow/temp/transformed_data.csv"
        transformed.to_csv(transformed_file, index=False)
        return transformed_file



    def save_task(**kwargs):
            import pandas as pd
            from datetime import datetime
            ti = kwargs["ti"]
            # Get transformed file path from previous task
            transformed_file = ti.xcom_pull(task_ids="transform_data")
            # Read transformed data
            transformed_data = pd.read_csv(transformed_file)
            # Output details from config
            timestamp=datetime.now().strftime("%Y%m%d_%H%M%S")
            output_folder = config["output"]["output_path"]
            output_file = config["output"]["output_file"]
            base_name=output_file.replace(".csv","")
            new_output_file=f"{base_name}_{timestamp}.csv"
            # Save final output
            save_data(transformed_data, output_folder, new_output_file)

            logger.info("Pipeline executed successfully")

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

