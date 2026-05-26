import sys
import os

sys.path.append("/home/tiyasa/airflow/ProjectCode")
from input import load
from transform import edit
from output import sava_data
import pandas as pd
import glob
import logging
import json


#airflow scheduler

#airflow api-server --port 8080

# airflow scheduler &
#airflow api-server &



#{"admin": "UyggMWbzbTe8BqNv"}

BASE_DIR=os.path.dirname(os.path.abspath(__file__))

config_path=os.path.join(BASE_DIR,"config.json")


with open(config_path) as f:
    config=json.load(f)

logging.basicConfig(filename=config["logging"]["log_file"], 
                    level=logging.INFO, 
                    format='%(asctime)s -%(levelname)s -%(message)s',
                    datefmt='%Y-%m-%d %H:%M:%S',
                    force=True
                    )
logger=logging.getLogger(__name__)



def main():

    output_folder=config["output"]["output_path"]
    output_path=config["output"]["output_file"]
    csv_pattern = os.path.join(config["input"]["csv_folder"], "*.csv")
    files = glob.glob(csv_pattern)
    files=glob.glob(csv_pattern)
    api_url=config["input"]["api_url"]
    data=load(files,api_url)
    print("Data Loaded")

    transformed_data=edit(data)
    print("Data Transformed")

    sava_data(transformed_data,output_folder,output_path)
    logger.info("pipeline executed")

if __name__ =="__main__":

    main()



