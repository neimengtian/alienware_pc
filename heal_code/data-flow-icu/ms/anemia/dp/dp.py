import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
from anemia.dp import dp_lib
from loguru import logger
from utils import timer


def load_db(ids, con):
    hist_df_dict = {}
    for table in dp_lib.all_tables:
        cl_func = eval(f'dp_lib.cl_{table}')
        load_func = eval(f'dp_lib.load_patient_{table}')
        df = load_func(ids, con, table)
        if df.empty:
            logger.warning(f'{table} is empty!!!')
        hist_df_dict[table] = cl_func(df)
    return hist_df_dict

def dp_func(ids, con):
    'mimic dp func'
    hist_df_dict = {}
    with timer(f'Reading SQL'):
        hist_df_dict = load_db(ids, con)
    with timer(f'Merging ...'):
        df_final = dp_lib.merge_data(hist_df_dict)
        logger.info(len(df_final))
    return df_final
