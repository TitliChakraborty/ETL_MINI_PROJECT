import os



#logging.basicConfig(filename="pipeline.log", level=logging.INFO)
#logger=logging.getLogger(__name__)

import logging
logger = logging.getLogger(__name__)


def save_data(df,output_folder,file_name):

    os.makedirs(output_folder,exist_ok=True)
    output_path=os.path.join(output_folder,file_name)
    df.to_csv(output_path,index=False)

    logger.info(f"Data save Successfully at: {output_path}")
    