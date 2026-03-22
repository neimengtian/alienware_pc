import datetime
import gc
import os
import pickle
import sys
import time
from loguru import logger
import arrow
import numpy as np
import pandas as pd
from dateutil import tz
from hs_etl.extract import clean_df_meta, clean_df_range
from sqlalchemy import create_engine
from utils import (
    load_all, load_patient_base, ids2query, TBL_NAME_MAP,
    get_df_first as get_df_first
)


all_tables = [
    'TRF_OP_INFO','TRF_LAB_BLD_ROUTINE',
    'TRF_LAB_BCM','TRF_LAB_TUM_MARK',]

def load_inhos_patient(ids, conn):
    # url = 'mysql+mysqldb://root:bigdata@192.168.1.180:3308/persistence_crf?charset=utf8'
    # engine = create_engine(url,echo=False)
    # conn = engine.connect()
    # todo 
    # error here 
    sql = f"select * from A_IN_HOS_PATIENT WHERE {ids2query(ids)}"
    df = pd.read_sql(sql,conn)
    return df

def cl_inhos_patient(df):
    cols = ['OP_DTIME']
    for col in cols:
        if 'DTIME' in col:
            utc_times = pd.to_datetime(df[col].tolist(), errors='coerce', utc=False)
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            df[col] = utc_times
    df['AGE']=df['AGE'].apply(lambda x:int(x) if x != None else np.NaN)
    df.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
    return df

def load_patient_TRF_OP_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)
def cl_TRF_OP_INFO(df):
    cols = [
        'ID','PATIENT_ID','INP_ID','INHOS_TIMES','OP_DTIME','OP_DEPT_CODE','OP_DOCT_NAME','OP_NAME','OP_LEVEL',
        'INCI_LEVEL_CODE','OP_BEGIN_DTIME', 'OP_END_DTIME','PRE_DIAG_NAME','AFTER_DIAG_NAME','OP_APPLY_NO','OP_RECORD_NO',
        'PART_NAME','ISOLATION_FLAG','ANES_WAY_CODE','ICU_DAYS','INFECT_FLAG','OP_BLD_LOSE','OP_BLD_SELF','HOS_CODE']
    df_loc = df.loc[:, cols]
    df_result = clean_df_meta(df_loc, 'TRF_OP_INFO', cols)
    df_result.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
    return df_result

def load_patient_TRF_LAB_BLD_ROUTINE(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_BLD_ROUTINE(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'REPORT_DTIME','LAB_MCV','LAB_MCHC','LAB_MCH','LAB_PDW','LAB_N','LAB_M',
            'LAB_MPV','LAB_RET','LAB_EO','LAB_BA','LAB_EOS','LAB_RWD']
    cols_range= ['LAB_WBC', 'LAB_PLT', 'LAB_L', 'LAB_RBC', 'LAB_HB', 'LAB_HCT']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_BLD_ROUTINE', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'REPORT_DTIME': 'XCG_REPORT_DTIME'}, inplace=True)
    return df_result

def load_patient_TRF_LAB_BCM(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_BCM(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'REPORT_DTIME','LAB_IP', 'LAB_UA', 'LAB_GGT', 'LAB_GSP', 'LAB_TIBC',
            'LAB_APOA1', 'LAB_TCH', 'LAB_CO2CP', 'LAB_HCY', 'LAB_LP_A', 'LAB_MG', 'LAB_HBDH', 'LAB_NA', 'LAB_TG',
            'LAB_HDL_C', 'LAB_APOA2', 'LAB_FE', 'LAB_IGA', 'LAB_APOB', 'LAB_FCA2', 'LAB_UIBC', 'LAB_LDL_C', 'LAB_TBA',
            'LAB_AST','LAB_APOC2', 'LAB_TP', 'LAB_C4', 'LAB_TSA', 'LAB_SOD', 'LAB_IGG', 'LAB_C3', 'LAB_GLO', 'LAB_TCO2',
            'LAB_DBIL', 'LAB_CYC', 'LAB_ALP', 'LAB_APOC3', 'LAB_CK', 'LAB_APOE', 'LAB_BUN', 'LAB_P']
    cols_range = ['LAB_ALB', 'LAB_GLU', 'LAB_CK_MB', 'LAB_K', 'LAB_TBIL', 'LAB_CR', 'LAB_ALT', 'LAB_LDH', 'LAB_CL',
                    'LAB_CA', 'LAB_UREA', 'LAB_CRP']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_BCM', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'REPORT_DTIME': 'SH_REPORT_DTIME'}, inplace=True)
    return df_result

def load_patient_TRF_LAB_TUM_MARK(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_TUM_MARK(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'REPORT_DTIME','LAB_CEA','LAB_AFP','LAB_HCG','LAB_CA_125','LAB_CA19_9','LAB_CA15_3','LAB_CYFRA21_1',\
            'LAB_SCC','LAB_CA_724','LAB_NSE']
    cols_range = ['LAB_SF']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_TUM_MARK', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'REPORT_DTIME': 'ZL_REPORT_DTIME'}, inplace=True)
    return df_result

def load_patient_TRF_BASE_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_BASE_INFO(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'BLD_GROUP_CODE','BIRTH_DATE','BLD_RH_TYPE','DATA_DTIME']
    cols_range = ['AGE','HEIGHT', 'WEIGHT', 'BSA', ]
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_BASE_INFO', cols)
    df_result = clean_df_range(df_clean, cols_range)
    return df_result

def load_patient_TRF_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_IN_HOS_INFO(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'INHOS_DEPT_NAME', 'INHOS_DIAG_NAME', 'INHOS_DTIME','INHOS_WARD_NAME','INHOS_SOURCE','NURSING_LEVEL']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_IN_HOS_INFO', cols)
    return df_clean

def load_patient_TRF_BLD_SEND_REC(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_BLD_SEND_REC(df):
    df_filter = df[(df['BLD_SEND_NO'].notna()) & (df['BLD_SEND_NO'] !='')]
    cols = ['PATIENT_ID','BLD_NO','BLD_INUSE','APPLY_NO','BLD_SEND_NO','BLD_SEND_DTIME','BLD_COLLECT_TIME']
    df_loc = df_filter.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_BLD_SEND_REC', cols)
    df_clean = df_clean.reset_index().drop(['index'], axis=1)
    return df_clean

def load_patient_TRF_BLD_TRANS_REC(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_BLD_TRANS_REC(df):
    cols = ['BLD_NO', 'REAL_INPUT_COUNT', 'TRAS_BEGIN_DTIME', 'BLD_TYPES']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_BLD_TRANS_REC', cols)
    return df_clean

def load_patient_DICT_BLD_TYPE(ids, conn, table_name):
    return load_all(ids, conn, table_name)

def cl_DICT_BLD_TYPE(df):
    cols = ['BLD_TYPE_NAME', 'BLD_TYPES_CODE', 'BLD_TYPES_NAME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'DICT_BLD_TYPE', cols)
    return df_clean

def merge_data(hist_df_dict):
# 筛选出实验室检验中 靠近手术最近的一次检查， 
    def get_af_op(t_left, t_right, op_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
        def get_first(df, op_var, ms_var, grp_key, sort_asc):
            df_filter = df.loc[(df[op_var] < df[ms_var])]
            if df_filter.empty:
                df_filter = df.head(1).copy()
                df_filter[grp_key] = np.NaN
                return df_filter
            return get_df_first(df_filter, ms_var, grp_key, sort_asc)
        if left_cols:
            t_left = t_left[left_cols]
        if right_cols:
            t_right = t_right[right_cols]
        df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
        df_one = get_first(df, op_var, ms_var, grp_key, sort_asc)
        not_in_left = list( set(df_one.columns) - set(t_left.columns))
        not_in_left.append(grp_key)
        return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)
    #筛选出最新的一次检验报告
    def get_be_op(t_left, t_right, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
        def get_first(df, ms_var, grp_key, sort_asc):
            return get_df_first(df, ms_var, grp_key, sort_asc)
        if left_cols:
            t_left = t_left[left_cols]
        if right_cols:
            t_right = t_right[right_cols]
        df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
        df_one = get_first(df, ms_var, grp_key, sort_asc)
        not_in_left = list( set(df_one.columns) - set(t_left.columns))
        not_in_left.append(grp_key)
        return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)

    #手术表信息处理    
    logger.debug(f'PROCESS A_IN_HOS_PATIENT length={len(hist_df_dict["A_IN_HOS_PATIENT"])}')
    df_inhos_op = hist_df_dict['A_IN_HOS_PATIENT']
    df_final = pd.DataFrame()
    if len(df_inhos_op) ==0:
        return df_final

    df_inhos_op_be = df_inhos_op[df_inhos_op['INHOS_STATUS'] == 2]
    #聚合血常规信息表
    if len(df_inhos_op_be)>0:
        logger.debug(f'PROCESS TRF_LAB_BLD_ROUTINE before op length={len(hist_df_dict["TRF_LAB_BLD_ROUTINE"])}', )
        df_xuecg_data = get_be_op(
            df_inhos_op_be,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
            
        #聚合生化表
        logger.debug(f'PROCESS TRF_LAB_BCM before op length={len(hist_df_dict["TRF_LAB_BCM"])}')
        df_sh_data = get_be_op(
            df_xuecg_data,
            hist_df_dict['TRF_LAB_BCM'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
            
        #聚合肿瘤标识物表
        logger.debug(f'PROCESS TRF_LAB_TUM_MARK before op length={len(hist_df_dict["TRF_LAB_TUM_MARK"])}')
        df_zl_data = get_be_op(
            df_sh_data,
            hist_df_dict['TRF_LAB_TUM_MARK'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            ms_var='ZL_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        df_final = pd.concat([df_final,df_zl_data])
    
    df_inhos_op_af = df_inhos_op[df_inhos_op['INHOS_STATUS'] == 3]
    if len(df_inhos_op_af)>0:
        #聚合血常规信息表
        logger.debug(f'PROCESS TRF_LAB_BLD_ROUTINE before op length={len(hist_df_dict["TRF_LAB_BLD_ROUTINE"])}', )
        df_xuecg_data = get_af_op(
            df_inhos_op_af,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            op_var = 'OP_DTIME',
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
            
        #聚合生化表
        logger.debug(f'PROCESS TRF_LAB_BCM before op length={len(hist_df_dict["TRF_LAB_BCM"])}')
        df_sh_data = get_af_op(
            df_xuecg_data,
            hist_df_dict['TRF_LAB_BCM'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            op_var = 'OP_DTIME', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
            
        #聚合肿瘤标识物表
        logger.debug(f'PROCESS TRF_LAB_TUM_MARK before op length={len(hist_df_dict["TRF_LAB_TUM_MARK"])}')
        df_zl_data = get_af_op(
            df_sh_data,
            hist_df_dict['TRF_LAB_TUM_MARK'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            op_var = 'OP_DTIME', 
            ms_var='ZL_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        df_final = pd.concat([df_final,df_zl_data])
    df_final = df_final.reindex(sorted(df_final.columns), axis=1)
    return df_final
