# -*- coding: utf-8 -*-
import pandas as pd
import time
import logging
import numpy as np
import pandas as pd
from aki.dp import dp_lib
from loguru import logger
from utils import timer

# all_tables = ['GLB_IN_HOS_INFO', 'ICU_INOUT_INFO', 'GLB_VITAL_SIGNS', 'ICU_MONITOR_RECORD',
#             'GLB_LAB_DETAIL_RESULT','GLB_LAB_RESULT','GLB_DRUG_REC', 'ICU_NURSING_RECORD'
#             , 'GLB_DIAG_INFO','GLB_ORDER_REC']

#暂时不读取 ICU_MONITOR_RECORD、ICU_NURSING_RECORD
all_tables = ['GLB_IN_HOS_INFO', 'ICU_INOUT_INFO', 'GLB_VITAL_SIGNS',
            'GLB_LAB_DETAIL_RESULT','GLB_LAB_RESULT','GLB_DRUG_REC',
            'GLB_DIAG_INFO','GLB_ORDER_REC']

def load_db(ids, df_patient_bid, con):
    hist_df_dict = {}
    for table in all_tables:
        cl_func = eval(f'dp_lib.cl_{table}')
        load_func = eval(f'dp_lib.load_patient_{table}')
        df = load_func(ids, con, table)
        if df.empty:
            logger.warning(f'{table} is empty!!!')
        df_clean = cl_func(df)

        if 'PATIENT_ID' in df_clean.columns.tolist():
            hist_df_dict[table] = pd.merge(df_patient_bid, df_clean, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
        else:
            hist_df_dict[table] = df_clean
    return hist_df_dict

# todo test aki diag
def dp_aki_diag_func(ids, df_kafka_message, con):
    df_kafka_message.drop_duplicates(subset=['PATIENT_ID','SCHEDULED_TIME'])
    df_kafka_message['SCHEDULED_TIME'] = pd.to_datetime(df_kafka_message['SCHEDULED_TIME'].tolist(), errors='coerce', utc=False)

    df_patient_bid = df_kafka_message[['PATIENT_ID','SCHEDULED_TIME']]
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, df_patient_bid, con)
    with timer('Merging ...'):
        df_final = dp_lib.merge_aki_diag_data(hist_df_dict,df_kafka_message)
        logger.info(len(df_final))
    return df_final


# todo test aki pred
def dp_aki_pred_func(ids, df_kafka_message, con):
    df_kafka_message.drop_duplicates(subset=['PATIENT_ID','SCHEDULED_TIME'])
    df_kafka_message['SCHEDULED_TIME'] = pd.to_datetime(df_kafka_message['SCHEDULED_TIME'].tolist(), errors='coerce', utc=False)

    df_patient_bid = df_kafka_message[['PATIENT_ID','SCHEDULED_TIME']]
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, df_patient_bid, con)
    with timer('Merging ...'):
        df_final = dp_lib.merge_aki_pred_data(hist_df_dict,df_kafka_message)
        logger.info(len(df_final))
    return df_final


def dp_aki_func(ids, df_kafka_message, con):
    logger.info(f'dp_aki_func ids length = {len(ids)}, df_kafka_message length = {len(df_kafka_message)}')
    df_kafka_message.drop_duplicates(subset=['PATIENT_ID','SCHEDULED_TIME'],inplace=True)
    df_kafka_message['SCHEDULED_TIME'] = pd.to_datetime(df_kafka_message['SCHEDULED_TIME'].tolist(), errors='coerce', utc=False)

    df_patient_bid = df_kafka_message[['PATIENT_ID','SCHEDULED_TIME']]
    with timer('Reading SQL'):
        hist_df_dict = load_db(ids, df_patient_bid, con)
    with timer('Merging ...'):
        df_final = dp_lib.merge_aki_data(hist_df_dict,df_kafka_message)
        logger.info(len(df_final))
    return df_final
