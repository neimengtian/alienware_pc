# -*- coding: utf-8 -*-
"""
Created on Wed Jul 24 17:21:10 2019

@author: liumn
"""
import re
import os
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
from config import config_cls
from hs_etl.extract import clean_df_meta, clean_df_range
from sqlalchemy import create_engine
from utils import load_all, load_patient_base, ids2query, TBL_NAME_MAP
from trans.dp.dp_lib_xiangya import (
                cl_TRF_LAB_BCM,cl_TRF_LAB_BLD_ROUTINE, cl_TRF_VITAL_SIGNS,
                cl_TRF_LAB_BLD_COAGULATION, cl_TRF_LAB_FLESH,
                merge_filter_group,merge_filter_max_min,
                load_patient_TRF_IN_HOS_INFO, load_patient_TRF_BASE_INFO,
                load_patient_TRF_OP_INFO,load_patient_TRF_LAB_BLD_ROUTINE,
                load_patient_TRF_LAB_BLD_COAGULATION,load_patient_TRF_LAB_BCM,
                load_patient_TRF_VITAL_SIGNS, load_patient_TRF_BLD_SEND_REC,
                load_patient_TRF_LAB_FLESH, load_patient_TRF_OP_INFO_HAPPEN,
                cl_TRF_OP_INFO_HAPPEN
                )
config = config_cls[os.getenv('ENV', 'default')]()

all_tables = [
    'TRF_OP_INFO_HAPPEN',
    'TRF_IN_HOS_INFO','TRF_LAB_BLD_ROUTINE',
    'TRF_OP_INFO', 'TRF_BASE_INFO',
    'TRF_LAB_FLESH', 'TRF_LAB_BCM',
    'TRF_VITAL_SIGNS', 'TRF_BLD_SEND_REC',
    'TRF_LAB_BLD_COAGULATION']

def cl_TRF_IN_HOS_INFO(df):
    if len(df)>0:
        cols = [col for col in df.columns if col not in ['PRE_DIAG_NAME', 'DATA_DTIME']]
        df = df.loc[:, cols]
        cols_clean = ['PATIENT_ID', 'INHOS_TIMES', 'INHOS_DEPT_NAME', 'INHOS_DIAG_NAME', 'INHOS_DTIME','INHOS_WARD_NAME','INHOS_SOURCE','NURSING_LEVEL']
        df_clean = clean_df_meta(df, 'TRF_IN_HOS_INFO', cols_clean)
        df_clean['INHOS_DIAG_NAME']=df_clean['INHOS_DIAG_NAME'].astype(str)
        df_clean['PREGNANT'] = df_clean['INHOS_DIAG_NAME'].apply(lambda x: 1 if "妊娠" in x or "孕" in x else 0)  #是否为孕妇
        df_clean.rename(columns={'ID':'UPDATE_KEY','INHOS_DEPT_NAME':'DEPT_NAME','HEIGHT':'HEIGHT_IN_HOS','WEIGHT':'WEIGHT_IN_HOS'}, inplace=True)
        df_clean.drop(['TEMPERATURE'],axis=1, inplace=True)
        return df_clean
    else:
        return pd.DataFrame()

def cl_TRF_BASE_INFO(df):
    cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'BLD_GROUP_CODE','BIRTH_DATE','BLD_RH_TYPE','DATA_DTIME']
    cols_range = ['AGE','HEIGHT', 'WEIGHT', 'BSA']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_BASE_INFO', cols)
    # df_clean = df_loc
    df_result = clean_df_range(df_clean, cols_range)
    df_result.rename(columns={'WEIGHT':'WEIGHT_BASE','HEIGHT':'HEIGHT_BASE'},inplace=True)
    return df_result

def cl_TRF_OP_INFO(df):
    cols = ['PATIENT_ID','INHOS_TIMES','PRE_DIAG_NAME','OP_APPLY_DTIME','OP_DOCT_NAME','OP_NAME','OP_LEVEL','INCI_LEVEL_CODE']
    df_loc = df.loc[:, cols]
    df_loc['OP_NAME'] = df_loc['OP_NAME'].astype(str)
    df_result = clean_df_meta(df_loc, 'TRF_OP_INFO', cols)
    return df_result

def cl_TRF_BLD_SEND_REC(df):
    df_filter = df[(df['BLD_SEND_NO'].notna()) & (df['BLD_SEND_NO'] !='')]
    cols = ['PATIENT_ID','INHOS_TIMES','BLD_SEND_DTIME','BLD_TYPES_NAME','BLD_UNIT','BLD_GROUP_CODE']
    df_loc = df_filter.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_BLD_SEND_REC', cols)
    df_clean = df_clean.loc[df_clean['PATIENT_ID'].notna()]
    return df_clean

def merge_data(hist_df_dict):
    # 入院诊断表
    logger.debug(f'PROCESS TRF_IN_HOS_INFO length={len(hist_df_dict["TRF_IN_HOS_INFO"])}')
    df_inhos = hist_df_dict['TRF_IN_HOS_INFO']
    df_final = pd.DataFrame()
    df_op = hist_df_dict['TRF_OP_INFO_HAPPEN']
    if not df_op.empty:
        # 只做第一次术前评估
        logger.debug(f"dp autob input length{df_inhos.shape}")
        df_inhos = df_inhos.reset_index(drop=True)
        # 只处理第一次术前的评估结果，如果第一次术前以后在触发消息则不进行评估,
        # merge 'PATIENT_ID', 'INHOS_TIMES', 找到Flag不为空的记录，FLAG有值代表已经改手术已经发生过
        df_inhos = df_inhos.merge(df_op, on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
        df_inhos = df_inhos[df_inhos.FLAG.isnull()]
        df_inhos = df_inhos.reset_index(drop=True)
        logger.debug(f"dp autob after filter hanppened op left length{df_inhos.shape}")
    if len(df_inhos) == 0:
        return df_final
    logger.debug(f"入院表数据 length={len(df_inhos)}")

    # 聚合基本信息表
    logger.debug(f'PROCESS TRF_BASE_INFO length={len(hist_df_dict["TRF_BASE_INFO"])}')
    df_merge_base = pd.merge(
        df_inhos, 
        hist_df_dict['TRF_BASE_INFO'], 
        on=['PATIENT_ID', 'INHOS_TIMES'], 
        how='left'
        )
    logger.debug(f"聚合基本信息后的数据length={len(df_merge_base)}")
    df_base_info = df_merge_base.sort_values(['UPDATE_KEY'],ascending=False).groupby("UPDATE_KEY").first().reset_index()

    #聚合血常规信息表 距当前最近一次血常规
    logger.debug(f'PROCESS TRF_LAB_BLD_ROUTINE latest length={len(hist_df_dict["TRF_LAB_BLD_ROUTINE"])}', )
    df_xuecg_be_data = merge_filter_group(
                df_base_info,
                hist_df_dict['TRF_LAB_BLD_ROUTINE'],
                start_var='INHOS_DTIME',
                ms_var='XCG_REPORT_DTIME',
                grp_key='UPDATE_KEY',
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                sort_asc=False
            )

    add_cols = list(set(df_xuecg_be_data.columns.tolist()) - set(df_base_info.columns.tolist()))
    df_xuecg_be_data = df_xuecg_be_data.rename(
            {
                col: 'BE_'+col
                for col in add_cols
            },axis=1)
    logger.debug(f"聚合血常规后的数据length={len(df_xuecg_be_data)}")

    #聚合凝血信息表 距当前最近一次凝血
    logger.debug(f'PROCESS TRF_LAB_BLD_COAGULATION latest length={len(hist_df_dict["TRF_LAB_BLD_COAGULATION"])}', )
    df_ningxue_be_data = merge_filter_group(
                df_xuecg_be_data,
                hist_df_dict['TRF_LAB_BLD_COAGULATION'],
                start_var='INHOS_DTIME',
                ms_var='NX_REPORT_DTIME',
                grp_key='UPDATE_KEY',
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                sort_asc=False
            )
    
    add_cols = list(set(df_ningxue_be_data.columns.tolist()) - set(df_xuecg_be_data.columns.tolist()))
    df_ningxue_be_data = df_ningxue_be_data.rename(
            {
                col: 'BE_'+col
                for col in add_cols
            },axis=1)
    logger.debug(f"聚合凝血后的数据length={len(df_ningxue_be_data)}")

    #聚合生化信息表 距当前最近一次生化
    logger.debug(f'PROCESS TRF_LAB_BCM latest length={len(hist_df_dict["TRF_LAB_BCM"])}')
    df_sh_be_data = merge_filter_group(
                df_ningxue_be_data,
                hist_df_dict['TRF_LAB_BCM'],
                start_var='INHOS_DTIME',
                ms_var='SH_REPORT_DTIME',
                grp_key='UPDATE_KEY',
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                sort_asc=False
            )
    add_cols = list(set(df_sh_be_data.columns.tolist()) - set(df_ningxue_be_data.columns.tolist()))
    df_sh_be_data = df_sh_be_data.rename(
            {
                col: 'BE_'+col
                for col in add_cols
            },axis=1)
    logger.debug(f"聚合生化后的数据length={len(df_sh_be_data)}")

    #聚合血气信息表 术前指标，术前检查次数，术后指标
    logger.debug(f'PROCESS TRF_LAB_FLESH latest length={len(hist_df_dict["TRF_LAB_FLESH"])}', )
    df_xueqi_be_data = merge_filter_group(
                df_sh_be_data,
                hist_df_dict['TRF_LAB_FLESH'],
                start_var='INHOS_DTIME',
                ms_var='XQ_REPORT_DTIME',
                grp_key='UPDATE_KEY',
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                sort_asc=False
            )
    add_cols = list(set(df_xueqi_be_data.columns.tolist()) - set(df_sh_be_data.columns.tolist()))
    df_xueqi_be_data = df_xueqi_be_data.rename(
            {
                col: 'BE_'+col
                for col in add_cols
            },axis=1)
    logger.debug(f"聚合血气后的数据length={len(df_xueqi_be_data)}")

    #聚合生命体征信息表 距当前最近一次检验
    logger.debug(f'PROCESS TRF_VITAL_SIGNS latest length={len(hist_df_dict["TRF_VITAL_SIGNS"])}', )
    df_smtz_be_data = merge_filter_group(
                df_xueqi_be_data,
                hist_df_dict['TRF_VITAL_SIGNS'],
                start_var='INHOS_DTIME',
                ms_var='MEASURING_TIME',
                grp_key='UPDATE_KEY',
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                sort_asc=False
            )
    add_cols = list(set(df_smtz_be_data.columns.tolist()) - set(df_xueqi_be_data.columns.tolist()))
    df_smtz_be_data = df_smtz_be_data.rename(
            {
                col: 'BE_'+col
                for col in add_cols
            },axis=1)
    logger.debug(f"聚合生命体征后的数据length={len(df_smtz_be_data)}")
    #聚合血压最大值
    logger.debug('PROCESS TRF_VITAL_SIGNS before op max PRESSURE')
    df_smtz_be_max_data = merge_filter_max_min(
        df_smtz_be_data,
        hist_df_dict['TRF_VITAL_SIGNS'],
        right_cols = ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME', 'SYSTOLIC_PRESSURE', 'DIASTOLIC_PRESSURE'],
        left_on=['PATIENT_ID', 'INHOS_TIMES'],
        right_on=['PATIENT_ID', 'INHOS_TIMES'],
        start_var='INHOS_DTIME',
        ms_var='MEASURING_TIME',
        grp_key='UPDATE_KEY',
        is_max=True
    )
    add_cols = list(set(df_smtz_be_max_data.columns.tolist()) - set(df_smtz_be_data.columns.tolist()))
    df_smtz_be_max_data = df_smtz_be_max_data.rename(
            {
                col: 'BE_'+col+'_MAX'
                for col in add_cols
            },axis=1)
    df_smtz_be_max_data = df_smtz_be_max_data.drop(['BE_MEASURING_TIME_MAX'], axis=1)
    logger.debug(f"聚合血压最大值后的数据length={len(df_smtz_be_max_data)}")

    # 手术表聚合    
    logger.debug(f'PROCESS TRF_OP_INFO length={len(hist_df_dict["TRF_OP_INFO"])}')
    logger.debug(f"Input shape: {df_smtz_be_max_data.shape}")
    df_op_info = hist_df_dict['TRF_OP_INFO']
    df_merge_op = pd.merge(df_smtz_be_max_data,df_op_info,how='left',on=['PATIENT_ID','INHOS_TIMES'])
    df_merge_op = df_merge_op.sort_values(['OP_APPLY_DTIME'],ascending=True).groupby(['UPDATE_KEY']).first().reset_index()
    logger.debug(f"Output shape: {df_merge_op.shape}")
    logger.debug(f"聚合手术表后的数据length={len(df_merge_op)}")

    # 聚合发血表，得到患者这次住院后的输血总量
    logger.debug('PROCESS BLD SEND')
    logger.debug(f"Input shape: {df_merge_op.shape}")
    send_rec = hist_df_dict['TRF_BLD_SEND_REC']
    send_rbc = send_rec.loc[(send_rec['BLD_TYPES_NAME'] == "红细胞") | (send_rec['BLD_TYPES_NAME'] == "全血")]
    send_rbc['BLD_SEND_DTIME'] = send_rbc['BLD_SEND_DTIME'].astype('str')
    df_merge_trans = pd.merge(df_merge_op,send_rbc,how='left',on=['PATIENT_ID','INHOS_TIMES'])
    df_merge_trans = df_merge_trans.loc[(df_merge_trans['BE_XCG_REPORT_DTIME']>=df_merge_trans['BLD_SEND_DTIME']) & (df_merge_trans['BLD_SEND_DTIME']>=df_merge_trans['INHOS_DTIME'])]
    df_sum_count = df_merge_trans.groupby(['UPDATE_KEY']).agg({'BLD_UNIT':['sum','count']}).reset_index()
    df_sum_count.columns = ['_'.join(col) for col in df_sum_count.columns]
    df_sum_count.rename(columns={
                'UPDATE_KEY_':'UPDATE_KEY',
                'BLD_UNIT_sum':'BE_OP_TRANS_RBC',
                'BLD_UNIT_count':'BE_OP_TRANS_RBC_BE_TIMES'
            }, inplace=True)
    df_merge_trans = pd.merge(df_merge_op,df_sum_count,how='left',on=['UPDATE_KEY'])
    logger.debug(f"聚合发血表后的数据length={len(df_merge_trans)}")
    df_merge_trans['AUTO_BLD_NORMAL'] = 0
    df_merge_trans['AUTO_BLD_ABNORMAL'] = 0
    logger.debug(f"Output shape: {df_merge_trans.shape}")

    #统一入院表、基本信息表和生命体征检查中的身高体重
    def col_merge(x,col_name):
        if x[col_name+'_IN_HOS']==x[col_name+'_IN_HOS'] and x[col_name+'_IN_HOS']:
            return x[col_name+'_IN_HOS']
        elif x[col_name+'_BASE']==x[col_name+'_BASE'] and x[col_name+'_BASE']:
            return x[col_name+'_BASE']
        elif col_dict[col_name] in cols:
            return x[col_dict[col_name]]
        else:
            return np.NaN
    df_final = df_merge_trans.copy()
    cols = df_final.columns.tolist()
    col_dict = {"WEIGHT":"BE_体重","HEIGHT":"BE_身高"}
    if len(df_final) > 0:
        df_final['WEIGHT'] = df_final.apply(lambda x:col_merge(x,"WEIGHT"),axis=1)
        df_final['HEIGHT'] = df_final.apply(lambda x:col_merge(x,"HEIGHT"),axis=1)
    else:
        df_final['WEIGHT'],df_final['HEIGHT'] = None, None
    df_final.drop(['WEIGHT_BASE','WEIGHT_IN_HOS','HEIGHT_BASE','HEIGHT_IN_HOS'],axis=1,inplace=True)
    if 'BE_体重' in cols:
        df_final.drop(['BE_体重'],axis=1,inplace=True)
    if 'BE_身高' in cols:
        df_final.drop(['BE_身高'],axis=1,inplace=True)
    
    #缺失值处理
    df_final['INCI_LEVEL_CODE'] = df_final['INCI_LEVEL_CODE'].fillna(4)
    df_final['SEX_CODE'] = df_final['SEX_CODE'].fillna(0)
    df_final['BLD_GROUP_CODE'] = df_final['BLD_GROUP_CODE'].fillna(5)
    df_final['OP_LEVEL'] = df_final['OP_LEVEL'].fillna("未知")

    # 术前诊断与入院诊断结合
    df_final[['INHOS_DIAG_NAME', 'PRE_DIAG_NAME']] = df_final[['INHOS_DIAG_NAME', 'PRE_DIAG_NAME']].fillna('')
    df_final['INHOS_DIAG_NAME'] = df_final['INHOS_DIAG_NAME'] + df_final['PRE_DIAG_NAME']
    return df_final
