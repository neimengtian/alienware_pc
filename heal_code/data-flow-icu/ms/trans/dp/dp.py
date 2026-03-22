import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
from trans.dp import dp_lib_xiangya as dp_lib
from loguru import logger
from utils import timer


def load_db(ids, con, is_after_op=False):
    hist_df_dict = {}
    for table in dp_lib.all_tables:
        cl_func = eval(f'dp_lib.cl_{table}')
        load_func = eval(f'dp_lib.load_patient_{table}')
        df = load_func(ids, con, table)
        if df.empty:
            logger.warning(f'{table} is empty!!!')
        # # 对已完成手术进行数据提取
        if is_after_op:
            if table=='TRF_OP_INFO_HAPPEN':
                cl_func = eval(f'dp_lib.cl_TRF_OP_INFO')
        hist_df_dict[table] = cl_func(df)
    if is_after_op: # 对已完成手术进行重命名
        hist_df_dict['TRF_OP_INFO'] = hist_df_dict['TRF_OP_INFO_HAPPEN'].copy()
        hist_df_dict['TRF_OP_INFO_HAPPEN'] = pd.DataFrame()
    return hist_df_dict


def dp_func(ids, con):
    'mimic dp func'
    hist_df_dict = {}
    with timer(f'Reading SQL'):
        hist_df_dict = load_db(ids, con)
    with timer(f'Merging ...'):
        df_final = dp_lib.merge_data(hist_df_dict)
    return df_final

def dp_after_func(ids, con):
    'after op dp func'
    hist_df_dict = {}
    with timer(f'Reading SQL'):
        hist_df_dict = load_db(ids, con, is_after_op=True)
    with timer(f'Merging ...'):
        df_final = dp_lib.merge_data(hist_df_dict)
    return df_final
# df_final['OP_DTIME'] = pd.Timestamp(2013,5,1,12,12,12)
 