import pandas as pd
import glob
import logging
import requests



logger = logging.getLogger(__name__)





def load_csv_data(files):
            df= pd.concat([pd.read_csv(file)for file in files ], ignore_index=True)
            if df.empty:
                raise Exception("Source file contains no data")
            logger.info("All files loaded and combined successfully.")
            return df
        

def load_api_data(api_url):
                response=requests.get(api_url)
                response.raise_for_status()

                data=response.json()
                df=pd.DataFrame(data)

                logger.info("API Data extracted")
                #df.to_csv("api_output.csv",index=False)
                #logger.info("API Data Saved")
          

def load(files,api_url):
          csv_df=load_csv_data(files)
          api_df=load_api_data(api_url)
          
          combined_df=pd.concat([csv_df, api_df],ignore_index=True)

          logger.info("CSV and API data merged")

          return combined_df

