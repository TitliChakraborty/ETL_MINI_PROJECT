import pandas as pd 

from input import load




#logging.basicConfig(filename="pipeline.log", level=logging.INFO)
#logger=logging.getLogger(__name__)
import logging
logger = logging.getLogger(__name__)


def edit(df):
    #df=load()
    df=df.drop_duplicates()

    def assign_level(salary):
        if salary<50000:
            return "Junior"
        elif salary<70000:
            return "Associate"
        else:
            return "Senior"
        
    df['Employee_level'] =df['Salary'].apply(assign_level)
    logger.info("Your Data is transformed")
    return df


        

    






