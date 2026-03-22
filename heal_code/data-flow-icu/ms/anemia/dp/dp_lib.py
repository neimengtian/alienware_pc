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
from config import config_cls
config = config_cls[os.getenv('ENV', 'default')]()

all_tables = ['TRF_OP_INFO_HAPPEN', 'TRF_IN_HOS_INFO', 'TRF_BASE_INFO',
    'TRF_LAB_BLD_ROUTINE', 'TRF_LAB_BCM', 'TRF_LAB_TUM_MARK']

def load_patient_TRF_OP_INFO_HAPPEN(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_OP_INFO_HAPPEN(df):
    cols = ['PATIENT_ID','INHOS_TIMES','OP_DTIME']
    df_loc = df.loc[:, cols]
    df_result = clean_df_meta(df_loc, 'TRF_OP_INFO', cols)
    # 根据DISABLE_OP_TIME_FLT的标识确定是否筛选已经发生的手术
    if not config.DISABLE_OP_TIME_FLT:
        curr = datetime.datetime.now()
        curr = pd.to_datetime(curr).tz_localize('Asia/Shanghai')
        df_result = df_result[df_result['OP_DTIME']<curr]
        # 同一次住院多次手术取最后一次手术记录
        df_result = df_result.sort_values('OP_DTIME', ascending=False) 
        df_result['FLAG'] = 'happen'
        df_result.drop_duplicates(subset=['PATIENT_ID', 'INHOS_TIMES'],keep='first',inplace=True)
        df_result = df_result.reset_index(drop=True)
    else:
        df_result = pd.DataFrame()
    return df_result

def load_patient_TRF_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_IN_HOS_INFO(df):
    cols = ['ID', 'PATIENT_ID', 'INHOS_TIMES', 'INHOS_DEPT_NAME', 'INHOS_DTIME', 'INHOS_DIAG_NAME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_IN_HOS_INFO', cols)
    df_clean.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
    return df_clean

def load_patient_TRF_BASE_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_BASE_INFO(df):
    df['BIRTH_DATE']=pd.to_datetime(df['BIRTH_DATE'].tolist())
    ####
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'DATA_DTIME']

    cols_range= ['AGE']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    # todo
    df_loc.AGE = df_loc.AGE.astype('str')
    df_clean = clean_df_meta(df_loc, 'TRF_BASE_INFO', cols)
    df_base = clean_df_range(df_clean, cols_range)
    return df_base

def load_patient_TRF_LAB_BLD_ROUTINE(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_BLD_ROUTINE(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'REPORT_DTIME']
    cols_range= ['LAB_HB', 'LAB_MCV','LAB_MCHC','LAB_MCH', 'LAB_WBC', 'LAB_PLT']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_BLD_ROUTINE', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'REPORT_DTIME': 'XCG_REPORT_DTIME'}, inplace=True)
    return df_result

def load_patient_TRF_LAB_BCM(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_BCM(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'REPORT_DTIME']
    cols_range = ['LAB_CRP', 'LAB_TIBC', 'LAB_FE'] # LAB_TIBC-总铁结合力 LAB_FE-铁
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_BCM', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'REPORT_DTIME': 'SH_REPORT_DTIME'}, inplace=True)
    return df_result


def load_patient_TRF_LAB_TUM_MARK(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_TUM_MARK(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'REPORT_DTIME']
    cols_range = ['LAB_SF']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_TUM_MARK', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'REPORT_DTIME': 'ZL_REPORT_DTIME'}, inplace=True)
    return df_result

def merge_data(hist_df_dict):
    def merge_filter_group(t_left, t_right, start_var,  ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
        def get_first(df, start_var, ms_var, grp_key, sort_asc):
            df_filter = df.loc[(df[start_var] < df[ms_var])]
            if df_filter.empty:
                df_filter = df.head(1).copy()
                df_filter[grp_key] = np.NaN
                return df_filter
            return get_df_first(df_filter, ms_var, grp_key, sort_asc)
        if left_cols:
            t_left = t_left[left_cols]
        if right_cols:
            t_right = t_right[right_cols]
        try:
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
        except IndexError:
            df = t_left.reindex_axis(t_left.columns.union(t_right.columns), axis=1)
        df_one = get_first(df, start_var, ms_var, grp_key, sort_asc)
        not_in_left = list( set(df_one.columns) - set(t_left.columns))
        not_in_left.append(grp_key)
        return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)
    #处理入院记录    
    logger.debug(f'PROCESS TRF_IN_HOS_INFO length={len(hist_df_dict["TRF_IN_HOS_INFO"])}')
    df_inhos = hist_df_dict['TRF_IN_HOS_INFO']
    
    df_final = pd.DataFrame()
    if len(df_inhos) ==0:
        return df_final
    else:
        df_op = hist_df_dict['TRF_OP_INFO_HAPPEN']
        if not df_op.empty:
            # 只做第一次术前评估
            logger.debug(f"dp anemia input length{df_inhos.shape}")
            df_op = df_op[['PATIENT_ID', 'INHOS_TIMES', 'FLAG']]
            df_inhos = df_inhos.reset_index(drop=True)
            # 只处理第一次术前的评估结果，如果第一次术前以后在触发消息则不进行评估,
            # merge 'PATIENT_ID', 'INHOS_TIMES', 找到Flag不为空的记录，FLAG有值代表已经改手术已经发生过
            df_inhos = df_inhos.merge(df_op, on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
            df_inhos = df_inhos[df_inhos.FLAG.isnull()]
            df_inhos = df_inhos.reset_index(drop=True)
            logger.debug(f"dp anemia after filter hanppened op left length{df_inhos.shape}")
        
    #聚合血常规信息表
    if len(df_inhos)>0:
        logger.debug('PROCESS TRF_BASE_INFO length=', len(hist_df_dict['TRF_BASE_INFO']))
        df_merge_base = pd.merge(df_inhos, hist_df_dict['TRF_BASE_INFO'], on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
        df_base_info = df_merge_base.sort_values(['UPDATE_KEY','DATA_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index().drop(['DATA_DTIME'], axis=1)
        logger.debug(f'PROCESS TRF_LAB_BLD_ROUTINE before op length={len(hist_df_dict["TRF_LAB_BLD_ROUTINE"])}', )
        df_xuecg_data = merge_filter_group(
        df_base_info,
        hist_df_dict["TRF_LAB_BLD_ROUTINE"],
        left_on=['PATIENT_ID', 'INHOS_TIMES'],
        right_on=['PATIENT_ID', 'INHOS_TIMES'],
        start_var='INHOS_DTIME',
        ms_var='XCG_REPORT_DTIME',
        grp_key='UPDATE_KEY',
        sort_asc=False
        )
        add_cols = list(set(df_xuecg_data.columns.tolist()) - set(df_base_info.columns.tolist()))
        for col in add_cols:
            df_xuecg_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)
        #聚合生化表
        logger.debug(f'PROCESS TRF_LAB_BCM before op length={len(hist_df_dict["TRF_LAB_BCM"])}')
        df_sh_data = merge_filter_group(
            df_xuecg_data,
            hist_df_dict['TRF_LAB_BCM'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='INHOS_DTIME',
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_sh_data.columns.tolist()) - set(df_xuecg_data.columns.tolist()))
        for col in add_cols:
            df_sh_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)
        #聚合肿瘤标志物获取铁蛋白
        logger.debug(f'PROCESS TRF_LAB_TUM_MARK before op length={len(hist_df_dict["TRF_LAB_TUM_MARK"])}')
        df_zl_data = merge_filter_group(
            df_sh_data,
            hist_df_dict['TRF_LAB_TUM_MARK'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='INHOS_DTIME',
            ms_var='ZL_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )  
        add_cols = list(set(df_zl_data.columns.tolist()) - set(df_sh_data.columns.tolist()))
        for col in add_cols:
            df_zl_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)
        df_final = pd.concat([df_final,df_zl_data])
        # BE_LAB_TSAT = LAB_FE铁 / LAB_TIBC总铁结合力
        df_final[['BE_LAB_FE', 'BE_LAB_TIBC']] = df_final[['BE_LAB_FE', 'BE_LAB_TIBC']].astype('float')
        df_final = df_final.assign(BE_LAB_TSAT=round((100*df_final['BE_LAB_FE'] / (df_final['BE_LAB_TIBC']+1e-6)), 2) )
        df_final = df_final.reindex(sorted(df_final.columns), axis=1)
    return df_final

