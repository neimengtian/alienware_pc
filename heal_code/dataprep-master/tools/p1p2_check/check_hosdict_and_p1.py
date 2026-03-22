# -*- coding: utf-8 -*-
"""
Created on Mon May 27 16:43:43 2019

@author: songyb
"""
import time

import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import pymysql

url = 'mysql+pymysql://root:bigdata@192.168.1.182:3308/persistence_row?charset=utf8'
hos_config_dict = 'LAB_CONFIG'
detail_cols = ['ID','BID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES',
               'APPLY_NO','REPORT_NO','REPORT_SEQ','REPORT_DTIME','DATA_DTIME',
               'HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER',
               'UPDATE_USER']
tables_of_p1 = ['DICT_BLD_TYPE','DICT_DEPT','DICT_DOCTOR','GLB_ADVERSE_EVENT',
               'GLB_ANES_EVENT','GLB_BASE_INFO','GLB_CURE_VALUATION',
               'GLB_DIAG_INFO','GLB_DRUG_TREAT','GLB_FOLLOW_RECORD',
               'GLB_HISTORY_INFO','GLB_IN_HOS_INFO','GLB_LAB_DETAIL_RESULT',
               'GLB_LAB_LARDRU','GLB_LAB_LARGERM','GLB_LAB_RESULT',
               'GLB_OP_APPLY_INFO','GLB_OP_ASSESS','GLB_OP_INFO','GLB_OP_TUM',
               'GLB_ORDER_REC','GLB_OUT_HOS_INFO','GLB_RIS_REPORT_DETAIL',
               'GLB_RIS_REPORT_INFO','GLB_VITAL_SIGNS','TRF_BLD_APP_CAP',
               'TRF_BLD_APP_REC','TRF_BLD_MATCH_REC','TRF_BLD_SEND_REC',
               'TRF_BLD_TRANS_ADV_REACT','TRF_BLD_TRANS_REC','TRF_ICU_BASE_INFO',
               'TRF_ICU_EVENT_RECORD','TRF_ICU_MONITOR_RECORD','TRF_LAB_ANT_SCR',
               'TRF_LAB_DIR_ANT'
               ]

def create_conn_mysql(host = None, 
                      user = None,
                      password = None,
                      database = None,
                      port = None,
                      charset = None,
                      url=None):
    if url:
        conn_mysql = create_engine(url)
        print(f'mysql- {url} connected')
        return conn_mysql
    else:
        conn_upsert = pymysql.connect(host,
                                      user,
                                      password,
                                      database,
                                      int(port),
                                      charset
                                        )
        return conn_upsert

def check_hos_dict(tablename,url):
    dict_des = {}
    sql = f"select * from {tablename}"
    conn = create_conn_mysql(url=url)
    df_dict = pd.read_sql(sql,conn)
    conn.dispose()
    dict_code = {}
    df_dict_notnull = df_dict[df_dict['原始CODE'].notnull()]
    for val in df_dict_notnull.values.tolist():
        dict_code[int(val[3])] = val[1]
    df_dict_loss_orgcode = df_dict[(df_dict['原始CODE'].isnull()) & (df_dict['原始NAME'].notnull())]
    #print(df_dict_loss_orgcode)
    for val in df_dict_loss_orgcode.values.tolist():
        dict_des[val[0]] = f'{val[0]}字段存在原始NAME但没有原始CODE,需要补足'
    df_code = df_dict[df_dict['原始CODE'].notnull()]
    org_code = df_code['原始CODE'].tolist()
    org_code = list(set(org_code))
    #print(org_code)
    for code in org_code:
        df_code = df_dict.loc[df_dict['原始CODE']==int(code),'原始单位']
        df_code_list = df_code.tolist()
        sql1 = f"select VALUE_UNIT from GLB_LAB_DETAIL_RESULT where ITEM_CODE = '{int(code)}' group by VALUE_UNIT"
        conn = create_conn_mysql(url=url)
        df_unit = pd.read_sql(sql1,conn)
        conn.dispose()
        tb_code_list = df_unit['VALUE_UNIT'].tolist()
        for tb_code in tb_code_list:
            if tb_code not in df_code_list:
                dict_des[dict_code[int(code)]] = f"{int(code)}缺失单位配置'{tb_code}'"
    df_coe = df_dict[(df_dict['原始CODE'].notnull()) & (df_dict['转换系数'] != 1)]
    for coe in df_coe.values.tolist():
        if coe[6] == None or coe[6] == '' or np.isnan(coe[6]):
            dict_des[coe[1]] = f"转换单位为{coe[2]},原始单位为{coe[5]},转换系数为{float(coe[6])},需要确认转换系数,如果为定性结果,或确实为空,请填1"
        else:
            dict_des[coe[1]] = f"转换单位为{coe[2]},原始单位为{coe[5]},转换系数为{float(coe[6])},需要确认转换系数正确"
    df = pd.Series(dict_des)
    df.to_excel('../outputs/dict_config_check.xlsx',encoding='utf_8_sig')
    return df

def check_persistence_columns(url,detail_cols):
    df_p1 = pd.DataFrame(columns=['表名','字段名','缺失比例','数量','非空数量'])
    for tablename in tables_of_p1:
        sql_cols = f'select column_name from information_schema.columns where table_schema="persistence_row" and table_name="{tablename}"'
        conn = create_conn_mysql(url=url)
        df = pd.read_sql(sql_cols,conn)
        conn.dispose()
        cols_name = df['column_name'].tolist()
        if tablename == 'GLB_LAB_DETAIL_RESULT':
            cols_name = detail_cols
        for col in cols_name:
            sql_count_all = f"select count(1) from {tablename}"
            sql_count = f"select count(1) from {tablename} where {col} is not null"
            conn = create_conn_mysql(url=url)
            df_count_all = pd.read_sql(sql_count_all,conn)
            df_count = pd.read_sql(sql_count,conn)
            conn.dispose()
            count_all = int(df_count_all['count(1)'])
            count = int(df_count['count(1)'])
            if count != count_all:
                data_loss = round(((int(count_all) - int(count)) / int(count_all)) * 100,2)
                df_each = pd.DataFrame({'表名':f'{tablename}','字段名':f'{col}','缺失比例':f'{data_loss}','数量':f'{count_all}','非空数量':f'{count}'},index=['0'])
                df_p1 = df_p1.append(df_each,ignore_index=True)  
    order = ['表名','字段名','缺失比例','数量','非空数量']
    df_p1 = df_p1[order]
    df_p1.to_excel('../outputs/persistence_raw_check.xlsx',encoding='utf_8_sig')
    return df_p1

if __name__ == '__main__':
    start_dic_check = time.time()
    df_hosdict_check = check_hos_dict(hos_config_dict,url)
    end_dic_check = time.time()
    start_p1_check = time.time()
    df_p1_check = check_persistence_columns(url,detail_cols)
    end_p1_check = time.time()
    dic_check_cost = round((end_dic_check - start_dic_check),2)
    p1_check_cost = round((end_p1_check - start_p1_check),2)
    print(f'字典检查用时{dic_check_cost}s')
    print(f'P1数据检查用时{p1_check_cost}s')
