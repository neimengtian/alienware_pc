import pandas as pd
import numpy as np
import os
import re
import datetime
import warnings
warnings.filterwarnings('ignore')
from loguru import logger

from sofa.dp import (match_value_dtime, match_lab_dtime, match_worst_dtime,
    matchGcs, matchVent, matchFIO2, matchO2Method, matchO2flow, add_column,
    matchBp, matchMedicalRecords, matchCrrt, matchRate)
from hs_etl.extract import clean_df_meta, clean_df_range
from utils import (
    load_all, load_patient_base, ids2query, TBL_NAME_MAP,
    get_df_first as get_df_first
)
from config import config_cls
config = config_cls[os.getenv('ENV', 'default')]()

lab_dict = {
        'TBIL':["总胆红素","总胆红素(TBIL)"],
        'PAO2': ["校正氧分压","校正氧分压      (PO2t)",            "校正氧分压 (PO2t)"],
        'CR': ["肌酐","肌酐(Cr)","肌酐(急诊)","血肌酐"],
        'PLT': ["血小板计数","血小板计数(PLT)"]
        }
lab_cols = [col for key, col_val in lab_dict.items() for col in col_val]

def load_patient_ICU_INOUT_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_INOUT_INFO(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','DEPT_CODE_FROM','DEPT_NAME_FROM','DEPT_CODE_TO','DEPT_NAME_TO','BED_NO','IN_ICU_DATETIME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'ICU_INOUT_INFO', cols)
    df_clean = df_clean[(~df_clean['BED_NO'].str.contains('出院')) | (~df_clean['BED_NO'].str.contains('走'))]
    df_clean = df_clean.sort_values(['PATIENT_ID','INP_ID','IN_ICU_DATETIME'], ascending=False).groupby(['PATIENT_ID','INP_ID']).head(1)
    # df_clean = df_clean[df_clean['DEPT_CODE_TO'].isna()]
    return df_clean

def load_patient_GLB_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_IN_HOS_INFO(df):
    cols = ['PATIENT_ID','INP_ID','AGE','SEX_CODE','BIRTH_DATE','HEIGHT','INHOS_DTIME']
    df_loc = df.loc[:, cols]
    df_loc = df_loc.sort_values(['PATIENT_ID','INP_ID','INHOS_DTIME'], ascending=False).groupby(['PATIENT_ID','INP_ID']).head(1)
    df_clean = clean_df_meta(df_loc, 'GLB_IN_HOS_INFO', cols)
    return df_clean

def load_patient_GLB_VITAL_SIGNS(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_VITAL_SIGNS(df):
    cols = ['PATIENT_ID','INP_ID','MEASURING_TIME','VITAL_TYPE','VITAL_VALUE']
    df_loc = df.loc[:, cols]
    df_loc = df_loc[df_loc['VITAL_TYPE'] == '体重']
    df_clean = clean_df_meta(df_loc, 'GLB_VITAL_SIGNS', cols)
    if len(df_clean)>0:
        df_clean = df_clean.pivot_table(values='VITAL_VALUE', index=['PATIENT_ID','INP_ID','MEASURING_TIME'], columns='VITAL_TYPE', aggfunc='first').reset_index()
        df_clean.rename(columns={'体重':'WEIGHT'}, inplace=True)
    else:
        df_clean = pd.DataFrame(columns=['PATIENT_ID','INP_ID','MEASURING_TIME','WEIGHT'])
    return df_clean

def load_patient_GLB_LAB_DETAIL_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_DETAIL_RESULT(df):
    cols = ['PATIENT_ID','INP_ID','REPORT_NO','ITEM_CODE','ITEM_NAME','LAB_VALUE','SAMP_TYPE_NAME']
    df_loc = df.loc[:, cols]
    def dict_transpose(dict_):
        result = {}
        for key, values in dict_.items():
            for value in values:
                result[value] = key
        return result
    df_loc = df_loc[df_loc['ITEM_NAME'].isin(lab_cols)]
    df_loc['ITEM_NAME'] = df_loc['ITEM_NAME'].map(dict_transpose(lab_dict))
    df_clean = clean_df_meta(df_loc, 'GLB_LAB_DETAIL_RESULT', cols)
    return df_clean

def load_patient_GLB_LAB_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_RESULT(df):
    cols = ['REPORT_NO','SEND_DTIME','GET_DTIME','TEST_DTIME','REPORT_DTIME','TEST_NAME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'GLB_LAB_RESULT', cols)
    return df_clean

def load_patient_ICU_NURSING_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_NURSING_RECORD(df):
    cols = ['PATIENT_ID','INP_ID','NURSING_STARTTIME','NURSING_ENDTIME','NURSING_DESC']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'ICU_NURSING_RECORD', cols)
    return df_clean

def load_patient_ICU_MONITOR_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_MONITOR_RECORD(df):
    cols = ['PATIENT_ID','INP_ID','MONITOR_TYPE','MONITOR_VALUE','MONITOR_TIME']
    df_loc = df.loc[:, cols]
    df_loc = df_loc[df_loc['MONITOR_TYPE'].isin(['BP','USER_STR'])]
    df_clean = clean_df_meta(df_loc, 'ICU_MONITOR_RECORD', cols)
    return df_clean

def merge_data(hist_df_dict, mode, scheduled_df,sepsis):  
    scheduled_df['SCHEDULED_TIME'] = pd.to_datetime(scheduled_df['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')
    scheduled_df['IN_ICU_TIME'] = pd.to_datetime(scheduled_df['IN_ICU_TIME'].tolist()).tz_localize('Asia/Shanghai')
    scheduled_df.drop_duplicates(keep= 'first',inplace=True)
    if mode == 'nearby' or sepsis:
        scheduled_df['start_time'] = scheduled_df['SCHEDULED_TIME'] - datetime.timedelta(hours=24)
        scheduled_df['end_time'] = scheduled_df['SCHEDULED_TIME']
    elif mode == 'worst' and not sepsis :
        scheduled_df['start_time'] = (scheduled_df['SCHEDULED_TIME'] - datetime.timedelta(days=1)).apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')).tz_localize('Asia/Shanghai'))
        scheduled_df['end_time'] = scheduled_df['SCHEDULED_TIME'].apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')).tz_localize('Asia/Shanghai'))

    if len(hist_df_dict['ICU_INOUT_INFO'])>0:
        filter_icu = pd.merge(hist_df_dict['ICU_INOUT_INFO'], scheduled_df, left_on=['PATIENT_ID','IN_ICU_DATETIME'], right_on=['PATIENT_ID','IN_ICU_TIME'], how='inner')
        hist_df_dict['ICU_INOUT_INFO'] = filter_icu[hist_df_dict['ICU_INOUT_INFO'].columns.tolist() + ['SCHEDULED_TIME']]
        scheduled_df = filter_icu[scheduled_df.columns.tolist()]
    else:
        hist_df_dict['ICU_INOUT_INFO']['SCHEDULED_TIME'] = pd.NaT
    filter_nursing = pd.merge(scheduled_df, hist_df_dict['ICU_NURSING_RECORD'], on=['PATIENT_ID'], how='left')
    filter_nursing = filter_nursing[(filter_nursing['start_time']<=filter_nursing['NURSING_ENDTIME']) & (filter_nursing['NURSING_ENDTIME']<filter_nursing['end_time'])]
    hist_df_dict['ICU_NURSING_RECORD'] = filter_nursing[hist_df_dict['ICU_NURSING_RECORD'].columns.tolist() + ['SCHEDULED_TIME']]
    filter_monitor = pd.merge(scheduled_df, hist_df_dict['ICU_MONITOR_RECORD'], on=['PATIENT_ID'], how='left')
    filter_monitor = filter_monitor[(filter_monitor['start_time']<=filter_monitor['MONITOR_TIME']) & (filter_monitor['MONITOR_TIME']<filter_monitor['end_time'])]
    hist_df_dict['ICU_MONITOR_RECORD'] = filter_monitor[hist_df_dict['ICU_MONITOR_RECORD'].columns.tolist() + ['SCHEDULED_TIME']]

    df_patient_info = pd.merge(hist_df_dict['ICU_INOUT_INFO'], hist_df_dict['GLB_IN_HOS_INFO'],on=['PATIENT_ID','INP_ID'],how='left')
    #df_patient_info = df_patient_info[df_patient_info['INHOS_DTIME']<=df_patient_info['IN_ICU_DATETIME']]
    # merge vital_signs
    df_merge_weight = pd.merge(df_patient_info, hist_df_dict['GLB_VITAL_SIGNS'], on=['PATIENT_ID','INP_ID'], how='left')
    df_merge_weight = df_merge_weight[df_merge_weight['MEASURING_TIME'] < df_merge_weight['SCHEDULED_TIME']]
    df_merge_weight = df_merge_weight.sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','MEASURING_TIME'], ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).head(1)
    df_patient_info = pd.merge(df_patient_info, df_merge_weight[['PATIENT_ID','INP_ID','SCHEDULED_TIME','WEIGHT']], on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')

    # 实验室检验表预处理
    df_lab_all = pd.merge(hist_df_dict['GLB_LAB_DETAIL_RESULT'], hist_df_dict['GLB_LAB_RESULT'], on=['REPORT_NO'],how='left')
    # filter data
    filter_lab = pd.merge(scheduled_df, df_lab_all, on=['PATIENT_ID'], how='left')
    filter_lab = filter_lab[(filter_lab['start_time']<=filter_lab['REPORT_DTIME']) & (filter_lab['REPORT_DTIME']<filter_lab['end_time'])]
    df_lab_all = filter_lab[df_lab_all.columns.tolist() + ['SCHEDULED_TIME']]
    df_patient_lab = pd.merge(df_patient_info[['PATIENT_ID','INP_ID','IN_ICU_DATETIME']], df_lab_all, on=['PATIENT_ID','INP_ID'],how='left')
    df_patient_lab['TIME_INTERVAL'] = df_patient_lab['REPORT_DTIME'] - df_patient_lab['IN_ICU_DATETIME']
    df_patient_lab = df_patient_lab[df_patient_lab['TIME_INTERVAL'].notnull()]
    df_patient_lab['HOURS'] = df_patient_lab['TIME_INTERVAL'].apply(lambda x : int(x.seconds / 3600 + x.days * 24))
    # 提取入ICU前24小时的检验数据
    df_patient_lab['HOURS'] = pd.to_numeric(df_patient_lab['HOURS'])
    df_patient_lab = df_patient_lab[(df_patient_lab['HOURS'] >= -24)]
    
    if len(df_patient_lab)>0:
        df_lab_value = df_patient_lab.sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','REPORT_DTIME'], ascending=False).pivot_table('LAB_VALUE',['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],'ITEM_NAME',aggfunc=[np.max,np.min]).reset_index()
        df_lab_value.columns = ['_'.join(col) for col in df_lab_value.columns]
        df_lab_value.rename(columns={
            'PATIENT_ID_':'PATIENT_ID',
            'INP_ID_':'INP_ID',
            'HOURS_':'HOURS',
            'SCHEDULED_TIME_':'SCHEDULED_TIME',
            'amax_TBIL':'TBIL',
            'amin_PLT':'PLT',
            'amax_CR':'CR',
            'amin_PAO2':'PAO2'
        }, inplace=True)
        for col in lab_dict.keys():
            if col not in df_lab_value.columns:
                df_lab_value[col] = -1
        df_lab = match_lab_dtime(df_lab_value, df_patient_lab, grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'], dtime_var='REPORT_DTIME', val_var=lab_dict.keys())
    else:
        logger.warning('No lab in this patients')
        df_lab = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'] + list(lab_dict.keys()) + [f'{col}_REPORT_DTIME' for col in lab_dict.keys()])
        df_lab['SCHEDULED_TIME'] = pd.to_datetime(df_lab['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')

    #护理表预处理
    df_nursing_all = hist_df_dict['ICU_NURSING_RECORD']
    df_nursing_all['GCS'] = df_nursing_all['NURSING_DESC'].apply(matchGcs)
    df_nursing_all['fio2'] = df_nursing_all['NURSING_DESC'].apply(matchVent)
    df_nursing_all['O2mothod'] = df_nursing_all['NURSING_DESC'].apply(matchO2Method)
    df_nursing_all['O2flow'] = df_nursing_all['NURSING_DESC'].apply(matchO2flow)
    df_nursing_all = df_nursing_all[df_nursing_all['GCS'].notna() | df_nursing_all['fio2'].notna() | df_nursing_all['O2mothod'].notna() | df_nursing_all['O2flow'].notna()]
    if len(df_nursing_all)>0:
        df_nursing_all['FIO2'] = df_nursing_all.apply(matchFIO2,axis=1)
    else:
        df_nursing_all['FIO2'] = np.NaN
    df_patient_nursing = pd.merge(df_patient_info[['PATIENT_ID','INP_ID','IN_ICU_DATETIME']], df_nursing_all, on=['PATIENT_ID','INP_ID'],how='left')
    df_patient_nursing['TIME_INTERVAL'] = df_patient_nursing['NURSING_ENDTIME'] - df_patient_nursing['IN_ICU_DATETIME']
    df_patient_nursing = df_patient_nursing[df_patient_nursing['TIME_INTERVAL'].notnull()]
    df_patient_nursing['HOURS'] = df_patient_nursing['TIME_INTERVAL'].apply(lambda x : int(x.seconds / 3600 + x.days * 24))
    df_patient_nursing['HOURS'] = pd.to_numeric(df_patient_nursing['HOURS'])
    df_patient_nursing = df_patient_nursing[(df_patient_nursing['HOURS'] >= -24) ]
    if len(df_patient_nursing)>0:
        df_nursing = df_patient_nursing.sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','NURSING_ENDTIME']).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME', 'HOURS']).agg({'GCS':'min','FIO2':'min'}).reset_index()
        df_nursing = df_nursing[df_nursing['GCS'].notna() | df_nursing['FIO2'].notna()]
        df_nursing = match_value_dtime(
            df_nursing, 
            df_patient_nursing[['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS','NURSING_ENDTIME','GCS','FIO2']], 
            grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'], 
            dtime_var='NURSING_ENDTIME', 
            val_var=['GCS','FIO2'])
    else:
        logger.warning('No nursing in this patients')
        df_nursing = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS', 'GCS', 'GCS_NURSING_ENDTIME', 'FIO2', 'FIO2_NURSING_ENDTIME'])
        df_nursing['SCHEDULED_TIME'] = pd.to_datetime(df_nursing['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')
     # 监控表预处理
     ## BP
    df_bp_all = hist_df_dict['ICU_MONITOR_RECORD'][hist_df_dict['ICU_MONITOR_RECORD']['MONITOR_TYPE']=='BP']
    df_bp_all['SysBp'] = df_bp_all['MONITOR_VALUE'].apply(lambda x : matchBp(x, 'SysBp'))
    df_bp_all['DiasBp'] = df_bp_all['MONITOR_VALUE'].apply(lambda x : matchBp(x, 'DiasBp'))
    df_bp_all['MAP'] = round(1/3 * df_bp_all['SysBp'] + 2/3 * df_bp_all['DiasBp'], 2)
    df_patient_bp = pd.merge(df_patient_info[['PATIENT_ID','INP_ID','IN_ICU_DATETIME']], df_bp_all, on=['PATIENT_ID','INP_ID'],how='left')
    df_patient_bp['TIME_INTERVAL'] = df_patient_bp['MONITOR_TIME'] - df_patient_bp['IN_ICU_DATETIME']
    df_patient_bp = df_patient_bp[df_patient_bp['TIME_INTERVAL'].notnull()]
    df_patient_bp['HOURS'] = df_patient_bp['TIME_INTERVAL'].apply(lambda x : int(x.seconds / 3600 + x.days * 24))
    df_patient_bp['HOURS'] = pd.to_numeric(df_patient_bp['HOURS'])
    df_patient_bp = df_patient_bp[(df_patient_bp['HOURS'] >= -24) ]
    if len(df_patient_bp)>0:
        df_bp = df_patient_bp.sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','MONITOR_TIME']).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS']).agg({'MAP':'min'}).reset_index()
        df_bp = match_value_dtime(df_bp, df_patient_bp, grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'], dtime_var='MONITOR_TIME', val_var=['MAP'])
    else:
        logger.warning('No bp in this patients')
        df_bp = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS','MAP' ,'MAP_MONITOR_TIME'])
        df_bp['SCHEDULED_TIME'] = pd.to_datetime(df_bp['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')
    # 用药
    df_fluid_all = hist_df_dict['ICU_MONITOR_RECORD'][hist_df_dict['ICU_MONITOR_RECORD']['MONITOR_TYPE']=='USER_STR']
    df_fluid_all['GET_NOREPINEPHRINE_RATE'] = df_fluid_all['MONITOR_VALUE'].apply(lambda x : matchMedicalRecords(x,'去甲肾上腺素'))
    df_fluid_all['GET_DOPAMINE_RATE'] = df_fluid_all['MONITOR_VALUE'].apply(lambda x : matchMedicalRecords(x,'多巴胺'))
    df_fluid_all['GET_DOBUTAMINE_RATE'] = df_fluid_all['MONITOR_VALUE'].apply(lambda x : matchMedicalRecords(x,'多巴酚丁胺'))
    df_fluid_all['CRRT'] = df_fluid_all['MONITOR_VALUE'].apply(matchCrrt)
    df_fluid_all = df_fluid_all[df_fluid_all['GET_NOREPINEPHRINE_RATE'].notna() | df_fluid_all['GET_DOPAMINE_RATE'].notna() | df_fluid_all['GET_DOBUTAMINE_RATE'].notna() | df_fluid_all['CRRT'].notna()]

    df_patient_fluid = pd.merge(df_patient_info[['PATIENT_ID', 'INP_ID','INHOS_TIMES','IN_ICU_DATETIME', 'WEIGHT', 'SEX_CODE']], df_fluid_all, on=['PATIENT_ID', 'INP_ID'],how='left')
    # 流值单位处理
    if len(df_patient_fluid)>0:
        df_patient_fluid['NOREPINEPHRINE_RATE'] = df_patient_fluid.apply(lambda x: matchRate(
            x,
            var='GET_NOREPINEPHRINE_RATE',
            func= 60 * 2 / 50 * 1000,
            male_func=60 / 70 * 2 / 50 * 1000,
            female_func=60 / 55 * 2 / 50 * 1000,
            unSex_func=60 / 60 * 2 / 50 * 1000),axis=1) 
        df_patient_fluid['DOPAMINE_RATE'] = df_patient_fluid.apply(lambda x: matchRate(
            x,
            var='GET_DOPAMINE_RATE',
            func= 60 * 10 / 50 * 1000,
            male_func=60 / 70 * 10 / 50 * 1000,
            female_func=60 / 55 * 10 / 50 * 1000,
            unSex_func=60 / 60 * 10 / 50 * 1000
        ),axis=1) 

        df_patient_fluid['DOBUTAMINE_RATE'] = df_patient_fluid.apply(lambda x: matchRate(
            x,
            var='GET_DOBUTAMINE_RATE',
            func= 60 * 10 / 50 * 1000,
            male_func=60 / 70 * 10 / 50 * 1000,
            female_func=60 / 55 * 10 / 50 * 1000,
            unSex_func=60 / 60 * 10 / 50 * 1000
        ),axis=1)
    else:
        df_patient_fluid['NOREPINEPHRINE_RATE'] = df_patient_fluid['DOPAMINE_RATE'] = df_patient_fluid['DOBUTAMINE_RATE'] = np.NaN
    df_patient_fluid['TIME_INTERVAL'] = df_patient_fluid['MONITOR_TIME'] - df_patient_bp['IN_ICU_DATETIME']
    df_patient_fluid = df_patient_fluid[df_patient_fluid['TIME_INTERVAL'].notnull()]
    df_patient_fluid['HOURS'] = df_patient_fluid['TIME_INTERVAL'].apply(lambda x : int(x.seconds / 3600 + x.days * 24))
    df_patient_fluid['HOURS'] = pd.to_numeric(df_patient_fluid['HOURS'])
    df_patient_fluid = df_patient_fluid[(df_patient_fluid['HOURS'] >= -24) ]
    if len(df_patient_fluid)>0:
        df_fluid = df_patient_fluid.sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','MONITOR_TIME'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS']).agg({'NOREPINEPHRINE_RATE':'max','DOPAMINE_RATE':'max', 'DOBUTAMINE_RATE':'max','CRRT':'max'}).reset_index()
        df_fluid = match_value_dtime(df_fluid, df_patient_fluid, grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'], dtime_var='MONITOR_TIME', val_var=['NOREPINEPHRINE_RATE','DOPAMINE_RATE','DOBUTAMINE_RATE','CRRT'])
    else:
        logger.warning('No fluid in this patients')
        df_fluid = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS','NOREPINEPHRINE_RATE','DOPAMINE_RATE','DOBUTAMINE_RATE','CRRT',
            'NOREPINEPHRINE_RATE_MONITOR_TIME', 'DOPAMINE_RATE_MONITOR_TIME', 'DOBUTAMINE_RATE_MONITOR_TIME', 'CRRT_MONITOR_TIME'])
        df_fluid['SCHEDULED_TIME'] = pd.to_datetime(df_fluid['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')
    result = {}
    result['PATIENT_INFO'] = df_patient_info
    result['LAB'] = df_lab
    result['NURSING'] = df_nursing
    result['BP'] = df_bp
    result['FLUID'] = df_fluid
    return result

def get_nearby(hist_df_dict, kafka_other_vars):
    hist_df_dict = merge_data(hist_df_dict, mode='nearby', scheduled_df=kafka_other_vars[['PATIENT_ID','IN_ICU_TIME','SCHEDULED_TIME']],sepsis=False)
    lab_math_dict = {'TBIL':'first','TBIL_REPORT_DTIME':'first','PAO2':'first', 'PAO2_REPORT_DTIME':'first','CR':'first', 'CR_REPORT_DTIME':'first','PLT':'first','PLT_REPORT_DTIME':'first'}
    if len(hist_df_dict['LAB'])>0:
        df_lab = hist_df_dict['LAB'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(lab_math_dict).reset_index()
    else:
        df_lab = hist_df_dict['LAB'][['PATIENT_ID','INP_ID','SCHEDULED_TIME']]
        df_lab = add_column(df_lab, lab_math_dict.keys())
    
    nursing_math_dict = {'GCS':'first','GCS_NURSING_ENDTIME':'first','FIO2':'first','FIO2_NURSING_ENDTIME':'first'}
    if len(hist_df_dict['NURSING'])>0:
        df_nursing= hist_df_dict['NURSING'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(nursing_math_dict).reset_index()
    else:
        df_nursing = hist_df_dict['NURSING'][['PATIENT_ID','INP_ID','SCHEDULED_TIME']]
        df_nursing = add_column(df_nursing, nursing_math_dict.keys())

    bp_math_dict = {'MAP':'first', 'MAP_MONITOR_TIME':'first'}
    if len(hist_df_dict['BP'])>0:
        df_bp = hist_df_dict['BP'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(bp_math_dict).reset_index()
    else:
        df_bp = hist_df_dict['BP'][['PATIENT_ID','INP_ID','SCHEDULED_TIME']]
        df_bp = add_column(df_bp, bp_math_dict.keys())

    fluid_math_dict = {'NOREPINEPHRINE_RATE':'first', 'NOREPINEPHRINE_RATE_MONITOR_TIME':'first', 'DOPAMINE_RATE':'first', 'DOPAMINE_RATE_MONITOR_TIME':'first', 
        'DOBUTAMINE_RATE':'first', 'DOBUTAMINE_RATE_MONITOR_TIME':'first', 'CRRT':'first','CRRT_MONITOR_TIME':'first'}
    if len(hist_df_dict['FLUID'])>0:
        df_fluid = hist_df_dict['FLUID'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(fluid_math_dict).reset_index()
    else:
        df_fluid = hist_df_dict['FLUID'][['PATIENT_ID','INP_ID','SCHEDULED_TIME']]
        df_fluid = add_column(df_fluid, fluid_math_dict.keys())
    logger.info(f'patient num = {str(len(hist_df_dict["PATIENT_INFO"]))}')
    if len(hist_df_dict['PATIENT_INFO'])>0:
        df_result= pd.merge(hist_df_dict['PATIENT_INFO'], df_lab, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        df_result= pd.merge(df_result, df_nursing, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        df_result['PAO2FIO2'] = df_result['PAO2'] / df_result['FIO2']
        df_result= pd.merge(df_result, df_bp, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        df_result= pd.merge(df_result, df_fluid, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        for col in set(df_result.columns.tolist())-set(hist_df_dict['PATIENT_INFO'].columns.tolist()):
            if col.endswith('TIME'):
                df_result[col] = df_result[col].fillna(pd.NaT)
            else:
                df_result[col] = df_result[col].fillna(-1)
        df_result.rename(columns={
            'TBIL':'TBIL_MAX_24H',
            'TBIL_REPORT_DTIME':'TBIL_MAX_24H_TIME',
            'CR':'CR_MAX_24H',
            'CR_REPORT_DTIME':'CR_MAX_24H_TIME',
            'PLT':'PLT_MIN_24H',
            'PLT_REPORT_DTIME':'PLT_MIN_24H_TIME',
            'GCS':'GCS_MIN_24H',
            'GCS_NURSING_ENDTIME':'GCS_MIN_24H_TIME',
            'PAO2FIO2':'PAO2FIO2_MIN_24H',
            'MAP':'MAP_MIN_24H',
            'MAP_MONITOR_TIME':'MAP_MIN_24H_TIME',
            'NOREPINEPHRINE_RATE':'NOREPINEPHRINE_RATE_24H',
            'NOREPINEPHRINE_RATE_MONITOR_TIME':'NOREPINEPHRINE_RATE_24H_TIME',
            'DOPAMINE_RATE':'DOPAMINE_RATE_24H',
            'DOPAMINE_RATE_MONITOR_TIME':'DOPAMINE_RATE_24H_TIME',
            'DOBUTAMINE_RATE':'DOBUTAMINE_RATE_24H',
            'DOBUTAMINE_RATE_MONITOR_TIME':'DOBUTAMINE_RATE_24H_TIME'
        },inplace=True)
        if len(df_result)>0:
            df_result['PAO2FIO2_MIN_24H_TIME'] = df_result.apply(lambda x :max(x['PAO2_REPORT_DTIME'], x['FIO2_NURSING_ENDTIME']), axis=1)
        else:
            df_result['PAO2FIO2_MIN_24H_TIME'] = pd.NaT

        time_cols = [col for col in df_result.columns.tolist() if col.endswith('TIME')]
        if len(df_result)>0:
            df_result[time_cols] = df_result[time_cols].apply(lambda x: pd.to_datetime(x.tolist()).strftime('%Y-%m-%d %H:%M:%S')).replace({'NaT':''})
        return df_result
    return pd.DataFrame()

def get_worst(hist_df_dict, kafka_other_vars, sepsis):
    hist_df_dict = merge_data(hist_df_dict, mode='worst', scheduled_df=kafka_other_vars[['PATIENT_ID','IN_ICU_TIME','SCHEDULED_TIME']], sepsis=sepsis)
    lab_math_dict = {'TBIL':'min', 'PAO2':'min', 'CR':'min', 'PLT':'min'}
    if len(hist_df_dict['LAB'])>0:
        df_lab = hist_df_dict['LAB'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(lab_math_dict).reset_index()
        df_lab = match_worst_dtime(df_lab, hist_df_dict['LAB'], grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], dtime_var='REPORT_DTIME', val_var=['TBIL','PAO2','CR','PLT'])
    else:
        df_lab = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME']+list(lab_math_dict.keys())+[f'{col}_REPORT_DTIME' for col in lab_math_dict.keys()])

    nursing_math_dict = {'GCS':'min', 'FIO2':'min'}
    if len(hist_df_dict['NURSING'])>0:
        df_nursing = hist_df_dict['NURSING'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(nursing_math_dict).reset_index()
        df_nursing = match_worst_dtime(df_nursing, hist_df_dict['NURSING'], grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], dtime_var='NURSING_ENDTIME', val_var=['GCS','FIO2'])
    else:
        df_nursing = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME']+list(nursing_math_dict.keys())+[f'{col}_NURSING_ENDTIME' for col in nursing_math_dict.keys()])

    bp_math_dict = {'MAP':'min'}
    if len(hist_df_dict['BP'])>0:
        df_bp = hist_df_dict['BP'].sort_values(['PATIENT_ID', 'INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(bp_math_dict).reset_index()
        df_bp = match_worst_dtime(df_bp, hist_df_dict['BP'], grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], dtime_var='MONITOR_TIME', val_var=['MAP'])
    else:
        df_bp = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME']+list(bp_math_dict.keys())+[f'{col}_NURSING_ENDTIME' for col in bp_math_dict.keys()])

    fluid_math_dict = {'NOREPINEPHRINE_RATE':'min', 'DOPAMINE_RATE':'min', 'DOBUTAMINE_RATE':'min', 'CRRT':'min'}
    if len(hist_df_dict['FLUID'])>0:
        df_fluid = hist_df_dict['FLUID'].sort_values(['PATIENT_ID','INP_ID','SCHEDULED_TIME','HOURS'],ascending=False).groupby(['PATIENT_ID','INP_ID','SCHEDULED_TIME']).agg(fluid_math_dict).reset_index()
        df_fluid = match_worst_dtime(df_fluid, hist_df_dict['FLUID'], grp_var=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], dtime_var='MONITOR_TIME', val_var=['NOREPINEPHRINE_RATE','DOPAMINE_RATE','DOBUTAMINE_RATE','CRRT'])
    else:
        df_fluid = pd.DataFrame(columns=['PATIENT_ID','INP_ID','SCHEDULED_TIME']+list(fluid_math_dict.keys())+[f'{col}_NURSING_ENDTIME' for col in fluid_math_dict.keys()])
    logger.info(f'patient num = {str(len(hist_df_dict["PATIENT_INFO"]))}')
    if len(hist_df_dict['PATIENT_INFO'])>0:
        df_result= pd.merge(hist_df_dict['PATIENT_INFO'], df_lab, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        df_result= pd.merge(df_result, df_nursing, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        df_result['PAO2FIO2'] = df_result['PAO2'] / df_result['FIO2']
        df_result= pd.merge(df_result, df_bp, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        df_result= pd.merge(df_result, df_fluid, on=['PATIENT_ID','INP_ID','SCHEDULED_TIME'], how='left')
        # fillna gcs if gcs is empty and patient the first day in icu
        df_result.loc[(df_result['GCS'].isna()) & ((df_result['SCHEDULED_TIME'] - df_result['IN_ICU_DATETIME']) < datetime.timedelta(days=1)), 'GCS'] = 15
        df_result.loc[(df_result['GCS'].isna()) & ((df_result['SCHEDULED_TIME'] - df_result['IN_ICU_DATETIME']) < datetime.timedelta(days=1)), 'GCS_NURSING_ENDTIME'] = \
            df_result.loc[(df_result['GCS'].isna()) & ((df_result['SCHEDULED_TIME'] - df_result['IN_ICU_DATETIME']) < datetime.timedelta(days=1)), 'SCHEDULED_TIME']

        for col in set(df_result.columns.tolist())-set(hist_df_dict['PATIENT_INFO'].columns.tolist()):
            if col.endswith('TIME'):
                df_result[col] = df_result[col].fillna(pd.NaT)
            else:
                df_result[col] = df_result[col].fillna(-1)
        df_result.rename(columns={
            'TBIL':'TBIL_MAX_WORST',
            'TBIL_REPORT_DTIME':'TBIL_MAX_WORST_TIME',
            'CR':'CR_MAX_WORST',
            'CR_REPORT_DTIME':'CR_MAX_WORST_TIME',
            'PLT':'PLT_MIN_WORST',
            'PLT_REPORT_DTIME':'PLT_MIN_WORST_TIME',
            'GCS':'GCS_MIN_WORST',
            'GCS_NURSING_ENDTIME':'GCS_MIN_WORST_TIME',
            'PAO2FIO2':'PAO2FIO2_MIN_WORST',
            'MAP':'MAP_MIN_WORST',
            'MAP_MONITOR_TIME':'MAP_MIN_WORST_TIME',
            'NOREPINEPHRINE_RATE':'NOREPINEPHRINE_RATE_WORST',
            'NOREPINEPHRINE_RATE_MONITOR_TIME':'NOREPINEPHRINE_RATE_WORST_TIME',
            'DOPAMINE_RATE':'DOPAMINE_RATE_WORST',
            'DOPAMINE_RATE_MONITOR_TIME':'DOPAMINE_RATE_WORST_TIME',
            'DOBUTAMINE_RATE':'DOBUTAMINE_RATE_WORST',
            'DOBUTAMINE_RATE_MONITOR_TIME':'DOBUTAMINE_RATE_WORST_TIME'
        },inplace=True)
        if len(df_result)>0:
            df_result['PAO2FIO2_MIN_WORST_TIME'] = df_result.apply(lambda x :max(x['PAO2_REPORT_DTIME'], x['FIO2_NURSING_ENDTIME']), axis=1)
        else:
            df_result['PAO2FIO2_MIN_WORST_TIME'] = pd.NaT

        time_cols = [col for col in df_result.columns.tolist() if col.endswith('TIME')]
        if len(df_result)>0:
            df_result[time_cols] = df_result[time_cols].apply(lambda x: pd.to_datetime(x.tolist()).strftime('%Y-%m-%d %H:%M:%S')).replace({'NaT':''})
        return df_result
    return pd.DataFrame()
