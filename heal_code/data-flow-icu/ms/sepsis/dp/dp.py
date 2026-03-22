# -*- coding: utf-8 -*-
import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
from sepsis.dp import dp_lib
from loguru import logger
from utils import timer
from sqlalchemy import create_engine

from sofa.dp.dp import dp_worst_func as sofa_dp_worst_func
from sofa.inference.models import  worst_score as sofa_worst_score

all_tables = ['ICU_INOUT_INFO', 'GLB_IN_HOS_INFO', 'GLB_LAB_DETAIL_RESULT', 'GLB_LAB_RESULT', \
              'ICU_NURSING_RECORD', 'ICU_MONITOR_RECORD','GLB_DRUG_REC','GLB_LAB_LARDRU','GLB_VITAL_SIGNS']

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

def sepsis_dp_func(ids, others, con):
    'sepsis dp func'
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, con)

    with timer('Get Sofa API'): 
        df_sofa_data = sofa_dp_worst_func(ids, others, con, sepsis=True)
        df_sofa = sofa_worst_score(df_sofa_data, ids)
        hist_df_dict['SOFA_DATA'] = df_sofa

    with timer('Merging ...'):
        # todo sofa merge
        df_final = dp_lib.merge_data(hist_df_dict, others)
        logger.info(len(df_final))
    return df_final



