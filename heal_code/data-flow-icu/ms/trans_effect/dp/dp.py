import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
from trans_effect.dp import dp_lib
from loguru import logger
from utils import timer

all_tables = [
    'TRF_BLD_SEND_REC', 'TRF_BASE_INFO', 'TRF_OP_INFO_HAPPEN',
    'TRF_LAB_BLD_ROUTINE']

def load_db(ids, con, tables):
    hist_df_dict = {}
    for table in tables:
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
        hist_df_dict = load_db(ids, con, all_tables)
    with timer(f'Merging ...'):
        df_final = dp_lib.merge_data(hist_df_dict)
    return df_final