# -*- coding: utf-8 -*-
import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
from sofa.dp import dp_lib
from loguru import logger
from utils import timer

all_tables = ['ICU_INOUT_INFO', 'GLB_IN_HOS_INFO', 'GLB_LAB_DETAIL_RESULT', 'GLB_LAB_RESULT', 'ICU_NURSING_RECORD', 'ICU_MONITOR_RECORD','GLB_VITAL_SIGNS']

def load_db(ids, con):
    hist_df_dict = {}
    for table in all_tables:
        cl_func = eval(f'dp_lib.cl_{table}')
        load_func = eval(f'dp_lib.load_patient_{table}')
        df = load_func(ids, con, table)
        if df.empty:
            logger.warning(f'{table} is empty!!!')
        hist_df_dict[table] = cl_func(df)
    return hist_df_dict

def dp_nearby_func(ids, others, con):
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, con)
    with timer('Merging ...'):
        df_final = dp_lib.get_nearby(hist_df_dict,others)
        logger.info(len(df_final))
    return df_final

def dp_worst_func(ids, others, con,sepsis=False):
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, con)
    with timer('Merging ...'):
        df_final = dp_lib.get_worst(hist_df_dict,others,sepsis)
        logger.info(len(df_final))
    return df_final
