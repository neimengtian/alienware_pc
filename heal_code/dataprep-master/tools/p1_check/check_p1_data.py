# -*- coding: utf-8 -*-
"""
Created on Mon May 27 16:43:43 2019
@author: songyb
"""
import time
import sys
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import pymysql

p1_db_name='persistence_raw'

mysql_url = f'mysql+pymysql://root:bigdata@192.168.1.203:3308/{p1_db_name}?charset=utf8'
# 大表检查部分重要字段
lab_detail_result_cols = ['BID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES',
               'APPLY_NO','REPORT_NO','REPORT_SEQ','REPORT_DTIME','DATA_DTIME','ITEM_CODE','LAB_VALUE','LAB_RESULT'
               ]
vital_signs_cols = ['BID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES',
               'MEASURING_TIME','VITAL_TYPE','VITAL_VALUE','DATA_DTIME']


# tables_of_p1 = ['DICT_BLD_TYPE','DICT_DEPT','DICT_DOCTOR',
#                'GLB_BASE_INFO','GLB_IN_HOS_INFO','GLB_OUT_HOS_INFO',
#                'GLB_OP_INFO','GLB_OP_APPLY_INFO',
#                'TRF_BLD_APP_REC','TRF_BLD_APP_CAP','TRF_BLD_SEND_REC','TRF_BLD_TRANS_REC',
#                'GLB_VITAL_SIGNS',
#                'GLB_LAB_RESULT','GLB_LAB_DETAIL_RESULT',
#                'GLB_ORDER_REC',
#                'GLB_OP_ASSESS','GLB_OP_TUM',
#                'GLB_RIS_REPORT_DETAIL','GLB_RIS_REPORT_INFO',
#                'TRF_BLD_MATCH_REC','TRF_BLD_TRANS_ADV_REACT','TRF_ICU_BASE_INFO',
#                'TRF_ICU_EVENT_RECORD','TRF_ICU_MONITOR_RECORD','GLB_ADVERSE_EVENT',
#                'GLB_ANES_EVENT','GLB_CURE_VALUATION','GLB_DIAG_INFO','GLB_DRUG_TREAT',
#                'GLB_FOLLOW_RECORD','GLB_HISTORY_INFO','GLB_LAB_LARDRU','GLB_LAB_LARGERM']

# 检查输血项目需要的表
tables_of_p1 = ['DICT_BLD_TYPE','DICT_DEPT','DICT_DOCTOR',
               'GLB_BASE_INFO','GLB_IN_HOS_INFO','GLB_OUT_HOS_INFO',
               'GLB_OP_INFO','GLB_OP_APPLY_INFO',
               'TRF_BLD_APP_REC','TRF_BLD_APP_CAP','TRF_BLD_SEND_REC','TRF_BLD_TRANS_REC',
               'GLB_VITAL_SIGNS',
               'GLB_LAB_RESULT','GLB_LAB_DETAIL_RESULT']
               
exclude_field_list = ['ID','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER', 'UPDATE_USER']               


def fetch_data(sql, url):
    conn = create_engine(url, echo=False, pool_recycle=60*60*2).connect()
    try:
        print(sql)
        df = pd.read_sql(sql, conn)
    except Exception as e:
        print('异常断开链接')
        df = pd.DataFrame()
        print(e)
    finally:
        conn.close()
    return df.reset_index(drop=True)

def check_persistence_columns(url, lab_detail_result_cols, start_time, end_time):
    df_p1 = pd.DataFrame(columns=['表名','字段名','数量','非空数量'])
    for tablename in tables_of_p1:
        sql_cols = f'select column_name from information_schema.columns where table_schema="{p1_db_name}" and table_name="{tablename}"'
        df = fetch_data(sql_cols, url)
        cols_name = df['column_name'].tolist()
        if tablename == 'GLB_LAB_DETAIL_RESULT':
            cols_name = lab_detail_result_cols
        elif tablename == 'GLB_VITAL_SIGNS':
            cols_name = vital_signs_cols
        if tablename.startswith('DICT_'):
            sql_count_all = f"select count(1) as NUM from {tablename}"
        else:
            sql_count_all = f"select count(1) as NUM from {tablename} where DATA_DTIME>='{start_time}' AND DATA_DTIME<'{end_time}'"
        df_count_all = fetch_data(sql_count_all, url)
        count_all = int(df_count_all['NUM'])
        for col in cols_name:
            if col in exclude_field_list:
                continue
            if tablename.startswith('DICT_'):
                sql_count = f"select count(1) as NUM from {tablename} where {col} is not null "
            else:
                sql_count = f"select count(1) as NUM from {tablename} where DATA_DTIME>='{start_time}' AND DATA_DTIME<'{end_time}' and {col} is not null"
            df_count = fetch_data(sql_count, url)
            count = int(df_count['NUM'])
            df_each = pd.DataFrame({'表名':f'{tablename}','字段名':f'{col}','数量':count_all,'非空数量':count},index=['0'])
            df_p1 = df_p1.append(df_each,ignore_index=True)

    def apply_columns(df):
        if df['数量'] == 0:
            df['缺失比例'] = ''
        else:
            df['空数量'] = df['数量'] - df['非空数量']
            df['缺失比例'] = df['空数量'] / df['数量']
        return df
    df_p1_miss = df_p1.apply(apply_columns, axis=1)
    df_p1_miss = df_p1_miss.round(2)
    cols_order = ['表名','字段名','数量','非空数量','空数量','缺失比例']
    df_p1_miss_order = df_p1_miss[cols_order].reset_index(drop=True)
    return df_p1_miss_order

if __name__ == '__main__':
    start = time.time()
    start_time = sys.argv[1]
    end_time = sys.argv[2]
    df_p1_check = check_persistence_columns(mysql_url, lab_detail_result_cols, start_time, end_time)
    df_p1_check.to_csv('persistence_raw_check.csv', encoding='utf_8_sig',index=False)
    end = time.time()
    cost = round((end - start),2)
    print(f'P1数据检查用时{cost}s')

# python check_p1_data.py 2019-01-01 2019-04-01