# -*- coding: utf-8 -*-
"""
Created on Wed Jul 24 17:20:33 2019

@author: liumn
"""

import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
# from recyb.dp import dp_lib
from loguru import logger
from utils import timer
from sqlalchemy import create_engine
from trans.dp.dp import dp_func
from trans.dp import dp_lib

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
'''
def dp_func(ids, con):
    'xiangya2 dp func'
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, con)
    with timer('Merging ...'):
        df_final = dp_lib.merge_data(hist_df_dict)
        logger.info(len(df_final))
    return df_final
'''