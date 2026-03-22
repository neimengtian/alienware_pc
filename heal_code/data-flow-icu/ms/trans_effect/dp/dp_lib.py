from hs_etl.extract import clean_df_meta, clean_df_range
import numpy as np
import pandas as pd
from dateutil import tz
import datetime
import os
from loguru import logger
from functools import partial
from utils import (
    load_all, load_patient_base, ids2query, TBL_NAME_MAP,
    get_df_first as get_df_first
)
from config import config_cls
config = config_cls[os.getenv('ENV', 'default')]()

# 性别缺失则取平均值
WEIGHT_NULL_WOMAN = 55
WEIGHT_NULL_MAN = 65
WEIGHT_NULL_SEX = (WEIGHT_NULL_WOMAN + WEIGHT_NULL_MAN) / 2
# 来源《中国居民营养与慢性病状况报告（２０１５年）》身高：成年男女平均身高１６７．１厘米、１５５．８厘米
HEIGHT_NULL_WOMAN = 155.8
HEIGHT_NULL_MAN = 167.1
HEIGHT_NULL_SEX = (HEIGHT_NULL_WOMAN + HEIGHT_NULL_MAN) / 2

OP_START_OFFICT = 0
OP_STOP_OFFICT = 0
LAB_BE_OFFICT = 48
LAB_AF_OFFICT = 48
TRANS_BE_OFFICT = 24

def load_patient_TRF_BLD_SEND_REC(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_BLD_SEND_REC(df):
    cols = ['ID','PATIENT_ID','INHOS_TIMES','BLD_SEND_NO','BLD_SEND_DTIME']
    cols_range = ['BLD_NO','BLD_UNIT','BLD_TYPE_CODE','BLD_TYPE_NAME']
    df_loc = df.loc[:, cols+cols_range]
    df_clean = clean_df_meta(df_loc, 'TRF_BLD_SEND_REC', cols)
    df_clean['BLD_UNIT'] = pd.to_numeric(df_clean['BLD_UNIT'], errors='coerce')
    df_clean = df_clean[(df_clean['BLD_SEND_NO'] != '') & (df_clean['BLD_SEND_NO'].notna()) & (df_clean['BLD_UNIT'].notna())& (df_clean['BLD_SEND_DTIME'].notna())& (df_clean['BLD_SEND_DTIME']!='')]
    df_clean = df_clean[(df_clean['BLD_TYPE_NAME']=='红细胞') | (df_clean['BLD_TYPE_NAME']=='血小板')]
    return df_clean

def load_patient_TRF_LAB_BLD_ROUTINE(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_LAB_BLD_ROUTINE(df):
    cols = ['PATIENT_ID','INHOS_TIMES','REPORT_DTIME']
    cols_range= ['LAB_HB','LAB_PLT']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_LAB_BLD_ROUTINE', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_xcg=df_result.loc[(df_result['LAB_HB'].notna()) | (df_result['LAB_PLT'].notna())]
    return df_xcg

def load_patient_TRF_BASE_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_BASE_INFO(df):
    cols = ['PATIENT_ID','INHOS_TIMES', 'DATA_DTIME']
    cols_range= ['WEIGHT', 'BSA','HEIGHT','SEX_CODE']
    cols.extend(cols_range)
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_BASE_INFO', cols)
    df_result = clean_df_range(df_clean, cols_range)
    df_result.loc[(df_result['WEIGHT'] <= 0) | (df_result['WEIGHT'] >= 300) ,'WEIGHT']=np.NaN
    df_result.loc[(df_result['HEIGHT'] <= 0) | (df_result['HEIGHT'] >= 300) ,'HEIGHT']=np.NaN
    return df_result

def load_patient_TRF_OP_INFO_HAPPEN(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_TRF_OP_INFO_HAPPEN(df):
    cols = ['PATIENT_ID','INHOS_TIMES','OP_BEGIN_DTIME', 'OP_END_DTIME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'TRF_OP_INFO', cols)
    return df_clean

def merge_data(hist_df_dict):
    # get first or last lab
    def merge_filter_group(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
        def get_first(df, start_var, end_var, ms_var, grp_key, sort_asc):
            df_filter = df.loc[(df[start_var] <= df[ms_var]) & (df[ms_var] <= df[end_var])]
            if df_filter.empty:
                df_filter = df.head(1).copy()
                df_filter[grp_key] = np.NaN
                return df_filter
            df_fill = df_filter.sort_values([grp_key,ms_var],ascending=sort_asc).set_index(grp_key).groupby(grp_key).head(1)
            df_first = df_fill.groupby(grp_key).first().reset_index()
            return df_first
        if left_cols:
            t_left = t_left[left_cols]
        if right_cols:
            t_right = t_right[right_cols]
        df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
        df_one = get_first(df, start_var, end_var, ms_var, grp_key, sort_asc)
        not_in_left = list( set(df_one.columns) - set(t_left.columns))
        not_in_left.append(grp_key)
        return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)
    
    # Series to list
    def get_groupby_list(df,*keys):
        dct = {}
        for key in keys:
            if key in df.columns:
                dct[f'{key}_LIST'] = ','.join(df[key].astype('str').tolist())
        return  pd.DataFrame([dct])

    ### data processing
    now = datetime.datetime.now().strftime(format='%Y-%m-%d %H:%M:%S')
    # set op_begin_time/op_end_time
    hist_df_dict['TRF_OP_INFO_HAPPEN']['OP_BEGIN_DTIME'] = hist_df_dict['TRF_OP_INFO_HAPPEN']['OP_BEGIN_DTIME'] - datetime.timedelta(hours=OP_START_OFFICT)
    hist_df_dict['TRF_OP_INFO_HAPPEN']['OP_END_DTIME'] = hist_df_dict['TRF_OP_INFO_HAPPEN']['OP_END_DTIME'] + datetime.timedelta(hours=OP_STOP_OFFICT)
    df_result = pd.DataFrame()
    if len(hist_df_dict['TRF_BLD_SEND_REC'])==0:
        logger.warning('TRF_BLD_SEND_REC length = 0')
        return df_result
    # get treat trans
    logger.info('set now datetime')
    df_treat_trans = hist_df_dict['TRF_BLD_SEND_REC']
    df_treat_trans['NOW'] = now
    utc_times = pd.to_datetime(df_treat_trans['NOW'].tolist(), errors='coerce', utc=False)
    utc_times = utc_times.tz_localize('Asia/Shanghai')
    df_treat_trans['NOW'] = utc_times
    logger.info('get lastest trans(not op) for inhos-times')
    df_treat_trans = df_treat_trans[(df_treat_trans['BLD_SEND_DTIME']<=df_treat_trans['NOW']) & (df_treat_trans['BLD_SEND_DTIME']>=df_treat_trans['NOW']-datetime.timedelta(hours=LAB_BE_OFFICT))]
    df_treat_trans = df_treat_trans.sort_values(['BLD_SEND_DTIME'],ascending=False).groupby(['PATIENT_ID','INHOS_TIMES']).head(1)
    df_treat_trans = pd.merge(df_treat_trans,hist_df_dict['TRF_OP_INFO_HAPPEN'],on=['PATIENT_ID','INHOS_TIMES'],how='left')
    df_treat_trans = df_treat_trans[(df_treat_trans['BLD_SEND_DTIME']<df_treat_trans['OP_BEGIN_DTIME']) |\
        (df_treat_trans['BLD_SEND_DTIME']>df_treat_trans['OP_END_DTIME'])]
    df_treat_trans = df_treat_trans[hist_df_dict['TRF_BLD_SEND_REC'].columns.tolist()]
    # set start/end time
    logger.info('set start/end time')
    df_treat_trans['trans_start'] = df_treat_trans['BLD_SEND_DTIME'] - datetime.timedelta(hours=LAB_BE_OFFICT)
    df_treat_trans['trans_end'] = df_treat_trans['BLD_SEND_DTIME'] + datetime.timedelta(hours=LAB_AF_OFFICT)

    logger.info('get lab-data of be-trans')
    df_trans_rou_be = merge_filter_group(
        df_treat_trans,
        hist_df_dict['TRF_LAB_BLD_ROUTINE'],
        left_on=['PATIENT_ID','INHOS_TIMES'],
        right_on=['PATIENT_ID','INHOS_TIMES'],
        start_var='trans_start',
        end_var='BLD_SEND_DTIME', 
        ms_var='REPORT_DTIME',
        grp_key='ID',
        sort_asc=False
    )
    add_cols = list(set(df_trans_rou_be.columns.tolist()) - set(df_treat_trans.columns.tolist()))
    for col in add_cols:
        df_trans_rou_be.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

    # adjust start_time
    logger.info('adjust start time by lab')
    df_trans_rou_be.loc[(df_trans_rou_be['BE_REPORT_DTIME']>=df_trans_rou_be['BLD_SEND_DTIME']-datetime.timedelta(hours=TRANS_BE_OFFICT))&(df_trans_rou_be['BE_REPORT_DTIME']<=df_trans_rou_be['BLD_SEND_DTIME']),'trans_start'] = \
        df_trans_rou_be.loc[(df_trans_rou_be['BE_REPORT_DTIME']>=df_trans_rou_be['BLD_SEND_DTIME']-datetime.timedelta(hours=TRANS_BE_OFFICT))&(df_trans_rou_be['BE_REPORT_DTIME']<=df_trans_rou_be['BLD_SEND_DTIME']),'BE_REPORT_DTIME']
    
    df_trans_rou_be.loc[(df_trans_rou_be['BE_REPORT_DTIME']<=df_trans_rou_be['BLD_SEND_DTIME']-datetime.timedelta(hours=TRANS_BE_OFFICT)),'trans_start'] = df_trans_rou_be['BLD_SEND_DTIME']-datetime.timedelta(hours=TRANS_BE_OFFICT)

    logger.debug(df_trans_rou_be.columns.tolist())
    logger.info('get lab-data of af-trans')
    df_trans_rou_af = merge_filter_group(
        df_trans_rou_be,
        hist_df_dict['TRF_LAB_BLD_ROUTINE'],
        left_on=['PATIENT_ID','INHOS_TIMES'],
        right_on=['PATIENT_ID','INHOS_TIMES'],
        start_var='BLD_SEND_DTIME',
        end_var='trans_end', 
        ms_var='REPORT_DTIME',
        grp_key='ID',
        sort_asc=True
    )
    add_cols = list(set(df_trans_rou_af.columns.tolist()) - set(df_trans_rou_be.columns.tolist()))
    for col in add_cols:
        df_trans_rou_af.rename(columns={col: 'AF_{}'.format(col)}, inplace=True)

    df_trans_rou_af.loc[df_trans_rou_af['AF_REPORT_DTIME'].notna(),'trans_end'] = df_trans_rou_af.loc[df_trans_rou_af['AF_REPORT_DTIME'].notna(),'AF_REPORT_DTIME']
    df_trans_rou_af.loc[df_trans_rou_af['AF_REPORT_DTIME'].isna(),'trans_end'] = df_trans_rou_af.loc[df_trans_rou_af['AF_REPORT_DTIME'].isna(),'BLD_SEND_DTIME']

    logger.debug(df_trans_rou_af.columns.tolist())

    # filter by op 
    logger.info('adjust start time by op')
    df_filter_byop = pd.merge(df_trans_rou_af, hist_df_dict['TRF_OP_INFO_HAPPEN'], on=['PATIENT_ID','INHOS_TIMES'], how='left')
    df_filter_byop.loc[(df_filter_byop['OP_END_DTIME']>=df_filter_byop['trans_start']) & (df_filter_byop['OP_END_DTIME']<=df_filter_byop['trans_end']), 'trans_start'] = \
        df_filter_byop.loc[(df_filter_byop['OP_END_DTIME']>=df_filter_byop['trans_start']) & (df_filter_byop['OP_END_DTIME']<=df_filter_byop['trans_end']), 'OP_END_DTIME']

    df_filter_byop = df_filter_byop[(set(df_filter_byop.columns.tolist()) - set(hist_df_dict['TRF_BLD_SEND_REC'].columns.tolist())).union(set(['PATIENT_ID','INHOS_TIMES']))]
    
    df_send_rou = pd.merge(hist_df_dict['TRF_BLD_SEND_REC'],df_filter_byop, on=['PATIENT_ID','INHOS_TIMES'], how='left')
    # screening effective send-blood
    df_send_rou = df_send_rou[(df_send_rou['BLD_SEND_DTIME']>=df_send_rou['trans_start'])&(df_send_rou['BLD_SEND_DTIME']<=df_send_rou['trans_end'])]
    logger.info(f'screening effective send-blood length = {str(len(df_send_rou))}')
    logger.info(f'patient count = {str(len(df_send_rou.groupby(["PATIENT_ID","INHOS_TIMES"]).count().reset_index()))}')
    if len(df_send_rou)==0:
        logger.warning('screening effective send-blood length = 0')
        return df_result
    else:
        # line to row
        df_pivot = df_send_rou.pivot_table('BLD_UNIT',['PATIENT_ID','INHOS_TIMES','BLD_SEND_NO'],'BLD_TYPE_NAME',aggfunc='sum').reset_index()
        df_pivot.rename(columns={'红细胞':'HXB_UNIT', '血小板':'XXB_UNIT'},inplace=True)
        df_date = df_send_rou.sort_values(['PATIENT_ID','INHOS_TIMES','BLD_SEND_DTIME'],ascending=True).pivot_table('BLD_SEND_DTIME',['PATIENT_ID','INHOS_TIMES','BLD_SEND_NO'],'BLD_TYPE_NAME',aggfunc='first').reset_index()
        df_date.rename(columns={'红细胞':'HXB_TRANS_DTIME', '血小板':'XXB_TRANS_DTIME'},inplace=True)
        df_send_rou = pd.merge(df_pivot, df_date, on=['PATIENT_ID','INHOS_TIMES','BLD_SEND_NO'])
        for col in ['HXB_UNIT','HXB_TRANS_DTIME','XXB_UNIT','XXB_TRANS_DTIME']:
            if col not in df_send_rou.columns:
                if col.endswith('DTIME'):
                    df_send_rou[col] = None
                else:
                    df_send_rou[col] = np.NAN

        logger.info('agg infomation of send-boold')
        if len(df_send_rou)==1:
            df_list = df_send_rou.copy()
            df_list = df_list[['PATIENT_ID','INHOS_TIMES','HXB_TRANS_DTIME','XXB_TRANS_DTIME','BLD_SEND_NO']].rename(columns={'HXB_TRANS_DTIME':'HXB_TRANS_DTIME_LIST','XXB_TRANS_DTIME':'XXB_TRANS_DTIME_LIST','BLD_SEND_NO':'BLD_SEND_NO_LIST'})
        else:
            df_list = df_send_rou.groupby(['PATIENT_ID','INHOS_TIMES']).apply(lambda x : get_groupby_list(x, 'HXB_TRANS_DTIME','XXB_TRANS_DTIME','BLD_SEND_NO')).reset_index()
        for col in df_list.columns:
            if (col.startswith('level_')) | (col=='index'):
                df_list.drop([col], axis=1, inplace=True)
        df_count = df_send_rou.groupby(['PATIENT_ID','INHOS_TIMES']).agg({'HXB_UNIT':'sum', 'XXB_UNIT':'sum', 'HXB_TRANS_DTIME':'first', 'XXB_TRANS_DTIME':'first'}).reset_index()
        df_sta = pd.merge(df_count,df_list,on=['PATIENT_ID','INHOS_TIMES'],how='left')
        # get lab-values
        df_result_1 = pd.merge(df_sta, df_trans_rou_af, on=['PATIENT_ID','INHOS_TIMES'], how='left')
        df_result_1.loc[df_result_1['HXB_UNIT']==0,['HXB_UNIT','BE_LAB_HB','AF_LAB_HB']] = np.NAN
        df_result_1.loc[df_result_1['XXB_UNIT']==0,['XXB_UNIT','BE_LAB_PLT','AF_LAB_PLT']] = np.NAN
        # get weight and bsa
        logger.info('merge TRF_BASE_INFO')
        def get_bsa(row):
            if row['SEX_CODE'] in [1,2]:
                if pd.notna(row['HEIGHT']) & pd.notna(row['WEIGHT']):
                    if row['SEX_CODE']==1:
                        row['BSA'] = 0.0057 * row['HEIGHT'] + 0.0121 * row['WEIGHT'] - 0.0882
                    else:
                        row['BSA'] = 0.0073 * row['HEIGHT'] + 0.0127 * row['WEIGHT'] - 0.2106
            else:
                if pd.notna(row['HEIGHT']) & pd.notna(row['WEIGHT']):
                    row['BSA'] = 0.0061 * row['HEIGHT'] + 0.0124 * row['WEIGHT'] - 0.0099
            return row
        df_result_base = pd.merge(df_result_1, hist_df_dict['TRF_BASE_INFO'], on=['PATIENT_ID','INHOS_TIMES'],how='left')
        df_result_base = df_result_base.sort_values(['PATIENT_ID','INHOS_TIMES','DATA_DTIME'],ascending=False).groupby(['PATIENT_ID','INHOS_TIMES']).first().reset_index()
        df_result_base['SEX_CODE'] = df_result_base['SEX_CODE'].map({'男':1, '1':1, '女':2, '2':2})
        df_result_base.loc[(df_result_base['WEIGHT'].isna())&(df_result_base['SEX_CODE']==1), 'WEIGHT'] = WEIGHT_NULL_MAN
        df_result_base.loc[(df_result_base['WEIGHT'].isna())&(df_result_base['SEX_CODE']==2), 'WEIGHT'] = WEIGHT_NULL_WOMAN
        df_result_base.loc[(df_result_base['WEIGHT'].isna())&(df_result_base['SEX_CODE'].isna()), 'WEIGHT'] = WEIGHT_NULL_SEX
        df_result_base.loc[(df_result_base['HEIGHT'].isna())&(df_result_base['SEX_CODE']==1), 'HEIGHT'] = HEIGHT_NULL_MAN
        df_result_base.loc[(df_result_base['HEIGHT'].isna())&(df_result_base['SEX_CODE']==2), 'HEIGHT'] = HEIGHT_NULL_WOMAN
        df_result_base.loc[(df_result_base['HEIGHT'].isna())&(df_result_base['SEX_CODE'].isna()), 'HEIGHT'] = HEIGHT_NULL_SEX
        df_result = df_result_base.apply(get_bsa,axis=1)
        
    return df_result
