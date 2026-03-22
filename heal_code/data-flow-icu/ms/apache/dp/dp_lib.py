# -*- coding: utf-8 -*-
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
from utils import (load_all, load_patient_base, ids2query, TBL_NAME_MAP)

from apache.dp import (matchInDiagnose, matchNa, matchK, matchSysbp, matchDiasbp, matchGcs, matchVent, 
    matchPcv, matchWbc, matchPaco2, matchPao2, matchPh, matchHco3,matchO2Method, matchO2flow, matchFIO2,
    matchScr, matchStay, matchType, matchValue,matchApsIndex, matchAps)
#
from config import config_cls
config = config_cls[os.getenv('ENV', 'default')]()

all_tables = ['GLB_IN_HOS_INFO',\
     'GLB_LAB_DETAIL_RESULT', 'GLB_LAB_RESULT', \
         'ICU_NURSING_RECORD', 'ICU_MONITOR_RECORD','GLB_OP_INFO']


def load_patient_GLB_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_IN_HOS_INFO(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','AGE','SEX_NAME','INHOS_DTIME','INHOS_DIAG_NAME']
    df_loc = df.loc[:, cols]
    df_loc = df_loc.sort_values(['PATIENT_ID','INP_ID', 'INHOS_DTIME'], ascending=False).groupby(['PATIENT_ID']).head(1)
    df_clean = clean_df_meta(df_loc, 'GLB_IN_HOS_INFO', cols)
    return df_clean

def load_patient_GLB_LAB_DETAIL_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_DETAIL_RESULT(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','REPORT_NO','ITEM_CODE','ITEM_NAME','LAB_VALUE','SAMP_TYPE_NAME','REPORT_DTIME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'GLB_LAB_DETAIL_RESULT', cols)
    return df_clean

def load_patient_GLB_LAB_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_RESULT(df):
    cols = ['REPORT_NO','PATIENT_ID','INHOS_TIMES','TEST_DTIME','REPORT_DTIME','TEST_NAME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'GLB_LAB_RESULT', cols)
    return df_clean

def load_patient_ICU_NURSING_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_NURSING_RECORD(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES' ,'NURSING_STARTTIME','NURSING_ENDTIME','NURSING_DESC']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'ICU_NURSING_RECORD', cols)
    return df_clean

def load_patient_ICU_MONITOR_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_MONITOR_RECORD(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TYPE','MONITOR_VALUE','MONITOR_TIME']
    df_loc = df.loc[:, cols]
    data_BP = df_loc.loc[df_loc['MONITOR_TYPE']=='BP'].rename(columns = {'MONITOR_VALUE':'BP'}).drop(columns = ['MONITOR_TYPE'])
    data_TEMPERATURE = df_loc.loc[df_loc['MONITOR_TYPE']=='TEMPERATURE'].rename(columns = {'MONITOR_VALUE':'TEMPERATURE'}).drop(columns = ['MONITOR_TYPE'])
    data_HEART_RATE = df_loc.loc[df_loc['MONITOR_TYPE']=='HEART_RATE'].rename(columns = {'MONITOR_VALUE':'HEART_RATE'}).drop(columns = ['MONITOR_TYPE'])
    data_BREATHE =  df_loc.loc[df_loc['MONITOR_TYPE']=='BREATHE'].rename(columns = {'MONITOR_VALUE':'BREATHE'}).drop(columns = ['MONITOR_TYPE'])
    _data_zero = df_loc.merge(data_BP, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    _data_one = _data_zero.merge(data_TEMPERATURE, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    _data_two = _data_one.merge(data_HEART_RATE, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    df_clean = _data_two.merge(data_BREATHE, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    return df_clean

def load_patient_GLB_OP_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_OP_INFO(df):
    cols = ['PATIENT_ID','INP_ID','OP_NAME']
    df_clean = df.loc[:, cols]
    return df_clean

def merge_data(hist_df_dict, df_kafka_message):
    
    lab_data = hist_df_dict['GLB_LAB_DETAIL_RESULT']
    lab_category_data = hist_df_dict['GLB_LAB_RESULT']
    monitor_record = hist_df_dict['ICU_MONITOR_RECORD']
    nursing_record = hist_df_dict['ICU_NURSING_RECORD']

    # 检查计算评分业务表    
    data_list = ['lab_data','lab_category_data','monitor_record','nursing_record']
    for key in data_list:
        if eval(f'{key}.empty'):
            return pd.DataFrame(columns=['PATIENT_ID', 'INHOS_TIMES', 'IN_ICU_TIME', 'SCHEDULED_TIME'])          
             
    
    #时间筛选数据
    df_kafka_message['SCHEDULED_TIME'] = pd.to_datetime(df_kafka_message['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')
    df_kafka_message['IN_ICU_TIME'] = pd.to_datetime(df_kafka_message['IN_ICU_TIME'].tolist()).tz_localize('Asia/Shanghai')
    df_kafka_message.drop_duplicates(keep= 'first',inplace=True)
    
    df_kafka_message['start_time'] = (df_kafka_message['SCHEDULED_TIME'] - datetime.timedelta(days=1)).apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')).tz_localize('Asia/Shanghai'))
    df_kafka_message['end_time'] = df_kafka_message['SCHEDULED_TIME'].apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')).tz_localize('Asia/Shanghai'))   
    
    logger.info(f'{lab_data.shape} is Original GLB_LAB_DETAIL_RESULT~~!')
    logger.info(f'{monitor_record.shape} is Original ICU_MONITOR_RECORD~~!')
    logger.info(f'{lab_category_data.shape} is Original lab_category_data~~!')
    logger.info(f'{nursing_record.shape} is Original ICU_NURSING_RECORD~~!')
    logger.info(f'{lab_data.shape} is Original lab_data~~!')
    
    # 0.1 手术信息
    op_data = hist_df_dict['GLB_OP_INFO']
    vid_op = {}
    patient_id_list = []
    visit_id_list = []
    op_name_list = []
    for index,item in op_data.groupby(['PATIENT_ID']):
        op_name = item['OP_NAME'].tolist()
        op_concat = '/'.join(op_name)
        patient_id_list.append(index[0])
        visit_id_list.append(index[1])
        op_name_list.append(op_concat)
    vid_op['PATIENT_ID'] = patient_id_list
    vid_op['INP_ID'] = visit_id_list
    vid_op['OP_NAME'] = op_name_list
    op_concat_data = pd.DataFrame(vid_op)

    # 0.2 入院信息(诊断信息)    
    inhos_info = hist_df_dict['GLB_IN_HOS_INFO']
    inhos_info = inhos_info[['PATIENT_ID','INP_ID','AGE','SEX_NAME','INHOS_DIAG_NAME']]
    inhos_info.rename(columns={'INHOS_DIAG_NAME':'IN_DIAGNOSE'},inplace=True)

    #################1. 检验数据
    #logger.info(f'{lab_data.shape} is lab_data!!!')
    lab_data = pd.merge(df_kafka_message[['PATIENT_ID','SCHEDULED_TIME','start_time','end_time']], lab_data, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    lab_data = lab_data[(lab_data['start_time']<=lab_data['REPORT_DTIME']) & (lab_data['REPORT_DTIME']<lab_data['end_time'])]
    lab_data.drop(columns=['start_time','end_time'],inplace=True)
    
    lab_data = lab_data[lab_data['ITEM_NAME'].isin(['校正二氧化碳分压','血液酸碱度','钠','钾','红细胞压积','实际碳酸氢根浓度','校正氧分压','白细胞计数','肌酐'])].reset_index(drop=True)
    lab_data = lab_data.merge(lab_category_data,on=['REPORT_NO'],how= 'left')   
    
    logger.info(f'{lab_data.shape} is after filter time lab_data~!!')
    
    if lab_data.empty:
        return pd.DataFrame(columns=['PATIENT_ID', 'INHOS_TIMES', 'IN_ICU_TIME', 'SCHEDULED_TIME'])
    

    #筛选非空检验值
    lab_data = lab_data[lab_data['LAB_VALUE'].notnull()]
        
    #匹配血钠

    lab_data['NA'] = lab_data.apply(matchNa,axis = 1)
    #匹配血钾
    lab_data['K'] = lab_data.apply(matchK,axis = 1) 
    # 红细胞压积
    lab_data['PCV'] = lab_data.apply(matchPcv,axis = 1)
    #白细胞计数
    lab_data['WBC'] = lab_data.apply(matchWbc,axis = 1)
    #校正二氧化碳分压
    lab_data['PACO2'] = lab_data.apply(matchPaco2,axis = 1)
    #校正氧分压
    lab_data['PAO2'] = lab_data.apply(matchPao2,axis = 1)
    #血液酸碱度
    lab_data['PH'] = lab_data.apply(matchPh,axis = 1)
    #实际碳酸氢根浓度
    lab_data['HCO3'] = lab_data.apply(matchHco3,axis = 1)
    #肌酐
    lab_data['SCR'] = lab_data.apply(matchScr,axis = 1)
    #去掉指标不符合筛选条件的数据
    lab_data['stay'] = lab_data.apply(matchStay,axis = 1)

    

    #改变字段类型
    lab_data['PACO2'] = lab_data['PACO2'].apply(matchType)
    lab_data['PAO2'] = lab_data['PAO2'].astype(float)
    lab_data['PH'] = lab_data['PH'].astype(float)
    lab_data['HCO3'] = lab_data['HCO3'].astype(float)
    lab_data['NA'] = lab_data['NA'].apply(matchType)
    lab_data['K'] = lab_data['K'].apply(matchType)
    lab_data['PCV'] = lab_data['PCV'].apply(matchValue)
    lab_data['WBC'] = lab_data['WBC'].apply(matchValue)
    lab_data['SCR'] = lab_data['SCR'].apply(matchValue)
    #分组聚合计算最大最小值
    lab_data = lab_data.drop(columns=['PATIENT_ID_x','INHOS_TIMES_x','REPORT_DTIME_x']).rename(columns={'PATIENT_ID_y':'PATIENT_ID','INHOS_TIMES_y':'INHOS_TIMES','REPORT_DTIME_y':'REPORT_DTIME'})
    jianyan_data_group = lab_data.groupby(['PATIENT_ID','SCHEDULED_TIME']).agg({'PACO2':[max,min],'PAO2':[max,min],'PH':[max,min],'HCO3':[max,min], 'NA':[max,min],'K':[max,min],'PCV':[max,min],'WBC': [max,min],'SCR':[max,min]}).reset_index()

    ################# 2. 监控数据
    monitor_record = pd.merge(df_kafka_message[['PATIENT_ID','SCHEDULED_TIME','start_time','end_time']], monitor_record, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    monitor_record['MONITOR_TIME'] =pd.to_datetime(monitor_record['MONITOR_TIME'].tolist()).tz_localize('Asia/Shanghai')
    monitor_record = monitor_record[(monitor_record['start_time']<=monitor_record['MONITOR_TIME']) & (monitor_record['MONITOR_TIME']<monitor_record['end_time'])]
    monitor_record.drop(columns=['start_time','end_time'],inplace=True)
    logger.info(f'{monitor_record.shape} is after filter time monitor_record~~!')
    
    if monitor_record.empty:
        return pd.DataFrame(columns=['PATIENT_ID', 'INHOS_TIMES', 'IN_ICU_TIME', 'SCHEDULED_TIME']) 
    #计算平均动脉压
    monitor_record['SysBp'] = monitor_record['BP'].apply(matchSysbp)
    monitor_record['DiasBp'] = monitor_record['BP'].apply(matchDiasbp)
    monitor_record['MAP'] = 1/3 * monitor_record['SysBp'] + 2/3 * monitor_record['DiasBp']
    monitor_record['MAP'] = monitor_record['MAP'].apply(lambda x : round(x,2))
    #改变字段类型
    monitor_record['TEMPERATURE'] = monitor_record['TEMPERATURE'].astype(float)
    monitor_record['BREATHE'] = monitor_record['BREATHE'].astype(float)
    monitor_record['HEART_RATE'] = monitor_record['HEART_RATE'].astype(float)
    monitor_data_group = monitor_record.groupby(['PATIENT_ID','SCHEDULED_TIME']).agg({'TEMPERATURE':[max,min],'BREATHE':[max,min],'HEART_RATE':[max,min], 'MAP':[max,min]}).reset_index()
    


    
    ################# 3. 护理数据
    nursing_record = pd.merge(df_kafka_message[['PATIENT_ID','SCHEDULED_TIME','start_time','end_time']], nursing_record, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    nursing_record = nursing_record[(nursing_record['start_time']<=nursing_record['NURSING_ENDTIME']) & (nursing_record['NURSING_ENDTIME']<nursing_record['end_time'])]
    nursing_record.drop(columns=['start_time','end_time'],inplace=True)
    
    logger.info(f'{nursing_record.shape} is after filter time nursing_record~~!')
    
    if nursing_record.empty:
        return pd.DataFrame(columns=['PATIENT_ID', 'INHOS_TIMES', 'IN_ICU_TIME', 'SCHEDULED_TIME'])        
    nursing_record['GCS'] = nursing_record['NURSING_DESC'].apply(matchGcs)      
    #在护理记录中提取吸入氧浓度
    nursing_record['vent'] = nursing_record['NURSING_DESC'].apply(matchVent)
    nursing_record['O2mothod'] = nursing_record['NURSING_DESC'].apply(matchO2Method)
    nursing_record['O2flow'] = nursing_record['NURSING_DESC'].apply(matchO2flow)
    nursing_record['FIO2'] = nursing_record.apply(matchFIO2,axis=1)
    #分组求护理表最大最小值
    nurse_data_group = nursing_record.groupby(['PATIENT_ID','SCHEDULED_TIME']).agg({'GCS':[max,min],'FIO2':[max,min]}).reset_index() 
#     logger.info(f'{nurse_data_group} is 护理表~~!')

    
    ################# 4. 最终结果
    monitor_merge_record = monitor_data_group.merge(nurse_data_group, on =['PATIENT_ID','SCHEDULED_TIME'],how='left' )
    nurse_jianyan_merge = pd.merge(jianyan_data_group,monitor_merge_record,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    
    nurse_jianyan_merge['A-ADO2_max'] = nurse_jianyan_merge['FIO2']['max'] * 713 - nurse_jianyan_merge['PACO2']['max'] / 0.8 - nurse_jianyan_merge['PAO2']['max']
    nurse_jianyan_merge['A-ADO2_min'] = nurse_jianyan_merge['FIO2']['max'] * 713 - nurse_jianyan_merge['PACO2']['min'] / 0.8 - nurse_jianyan_merge['PAO2']['min']
    
    if len(nurse_jianyan_merge)>0:
        nurse_jianyan_merge['INDEX_SCORE'] = nurse_jianyan_merge.apply(matchAps,axis = 1)
    else:
        nurse_jianyan_merge['INDEX_SCORE'] = np.NaN
    nurse_jianyan_merge_new = pd.DataFrame({'INDEX_SCORE':nurse_jianyan_merge['INDEX_SCORE']})
    #需要把INDEX_SCORE中的最大分、最小分和最终得分拆开
    nurse_jianyan_merge_new['TEMPERATURE_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['TEMPERATURE_SCORE'][0])
    nurse_jianyan_merge_new['TEMPERATURE_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['TEMPERATURE_SCORE'][1])
    nurse_jianyan_merge_new['TEMPERATURE_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['TEMPERATURE_SCORE'][2])

    nurse_jianyan_merge_new['MAP_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['MAP_SCORE'][0])
    nurse_jianyan_merge_new['MAP_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['MAP_SCORE'][1])
    nurse_jianyan_merge_new['MAP_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['MAP_SCORE'][2])

    nurse_jianyan_merge_new['HEART_RATE_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['HEART_RATE_SCORE'][0])
    nurse_jianyan_merge_new['HEART_RATE_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['HEART_RATE_SCORE'][1])
    nurse_jianyan_merge_new['HEART_RATE_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['HEART_RATE_SCORE'][2])

    nurse_jianyan_merge_new['BREATHE_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['BREATHE_SCORE'][0])
    nurse_jianyan_merge_new['BREATHE_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['BREATHE_SCORE'][1])
    nurse_jianyan_merge_new['BREATHE_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['BREATHE_SCORE'][2])

    nurse_jianyan_merge_new['HCO3_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['HCO3_SCORE'][0])
    nurse_jianyan_merge_new['HCO3_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['HCO3_SCORE'][1])
    nurse_jianyan_merge_new['HCO3_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['HCO3_SCORE'][2])

    nurse_jianyan_merge_new['NA_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['NA_SCORE'][0])
    nurse_jianyan_merge_new['NA_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['NA_SCORE'][1])
    nurse_jianyan_merge_new['NA_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['NA_SCORE'][2])

    nurse_jianyan_merge_new['K_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['K_SCORE'][0])
    nurse_jianyan_merge_new['K_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['K_SCORE'][1])
    nurse_jianyan_merge_new['K_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['K_SCORE'][2])

    nurse_jianyan_merge_new['PCV_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['PCV_SCORE'][0])
    nurse_jianyan_merge_new['PCV_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['PCV_SCORE'][1])
    nurse_jianyan_merge_new['PCV_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['PCV_SCORE'][2])

    nurse_jianyan_merge_new['WBC_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['WBC_SCORE'][0])
    nurse_jianyan_merge_new['WBC_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['WBC_SCORE'][1])
    nurse_jianyan_merge_new['WBC_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['WBC_SCORE'][2])

    nurse_jianyan_merge_new['FIO2_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['FIO2_SCORE'][0])
    nurse_jianyan_merge_new['FIO2_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['FIO2_SCORE'][1])
    nurse_jianyan_merge_new['FIO2_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['FIO2_SCORE'][2])

    nurse_jianyan_merge_new['PH_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['PH_SCORE'][0])
    nurse_jianyan_merge_new['PH_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['PH_SCORE'][1])
    nurse_jianyan_merge_new['PH_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['PH_SCORE'][2]) 

    nurse_jianyan_merge_new['SCR_MAX_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['SCR_SCORE'][0])
    nurse_jianyan_merge_new['SCR_MIN_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['SCR_SCORE'][1])
    nurse_jianyan_merge_new['SCR_SCORE'] = nurse_jianyan_merge_new['INDEX_SCORE'].apply(lambda x:x['SCR_SCORE'][2]) 

    #拆分最大、最小值
#     nurse_jianyan_merge_new['INP_ID'] = nurse_jianyan_merge[('INP_ID', '')]
    nurse_jianyan_merge_new['PATIENT_ID'] = nurse_jianyan_merge[('PATIENT_ID', '')]
    nurse_jianyan_merge_new['SCHEDULED_TIME'] = nurse_jianyan_merge[('SCHEDULED_TIME', '')]
    nurse_jianyan_merge_new['AADO2_MAX_VALUE'] = nurse_jianyan_merge[('A-ADO2_max', '')]
    nurse_jianyan_merge_new['AADO2_MIN_VALUE'] = nurse_jianyan_merge[('A-ADO2_min', '')]

    nurse_jianyan_merge_new['PACO2_MAX_VALUE'] = nurse_jianyan_merge[('PACO2','max')]
    nurse_jianyan_merge_new['PACO2_MIN_VALUE'] = nurse_jianyan_merge[('PACO2','min')]
    nurse_jianyan_merge_new['PAO2_MAX_VALUE'] = nurse_jianyan_merge[('PAO2','max')]
    nurse_jianyan_merge_new['PAO2_MIN_VALUE'] = nurse_jianyan_merge[('PAO2','min')]
    nurse_jianyan_merge_new['TEMPERATURE_MAX_VALUE'] = nurse_jianyan_merge[('TEMPERATURE','max')]
    nurse_jianyan_merge_new['TEMPERATURE_MIN_VALUE'] = nurse_jianyan_merge[('TEMPERATURE','min')]
    nurse_jianyan_merge_new['MAP_MAX_VALUE'] = nurse_jianyan_merge[('MAP','max')]
    nurse_jianyan_merge_new['MAP_MIN_VALUE'] = nurse_jianyan_merge[('MAP','min')]
    nurse_jianyan_merge_new['HEART_RATE_MAX_VALUE'] = nurse_jianyan_merge[('HEART_RATE','max')]
    nurse_jianyan_merge_new['HEART_RATE_MIN_VALUE'] = nurse_jianyan_merge[('HEART_RATE','min')]
    nurse_jianyan_merge_new['BREATHE_MAX_VALUE'] = nurse_jianyan_merge[('BREATHE','max')]
    nurse_jianyan_merge_new['BREATHE_MIN_VALUE'] = nurse_jianyan_merge[('BREATHE','min')]
    nurse_jianyan_merge_new['HCO3_MAX_VALUE'] = nurse_jianyan_merge[('HCO3','max')]
    nurse_jianyan_merge_new['HCO3_MIN_VALUE'] = nurse_jianyan_merge[('HCO3','min')]
    nurse_jianyan_merge_new['NA_MAX_VALUE'] = nurse_jianyan_merge[('NA','max')]
    nurse_jianyan_merge_new['NA_MIN_VALUE'] = nurse_jianyan_merge[('NA','min')]
    nurse_jianyan_merge_new['K_MAX_VALUE'] = nurse_jianyan_merge[('K','max')]
    nurse_jianyan_merge_new['K_MIN_VALUE'] = nurse_jianyan_merge[('K','min')]
    nurse_jianyan_merge_new['PCV_MAX_VALUE'] = nurse_jianyan_merge[('PCV','max')]
    nurse_jianyan_merge_new['PCV_MIN_VALUE'] = nurse_jianyan_merge[('PCV','min')]
    nurse_jianyan_merge_new['FIO2_MAX_VALUE'] = nurse_jianyan_merge[('FIO2','max')]
    nurse_jianyan_merge_new['FIO2_MIN_VALUE'] = nurse_jianyan_merge[('FIO2','min')]
    nurse_jianyan_merge_new['PH_MAX_VALUE'] = nurse_jianyan_merge[('PH','max')]
    nurse_jianyan_merge_new['PH_MIN_VALUE'] = nurse_jianyan_merge[('PH','min')]
    nurse_jianyan_merge_new['SCR_MAX_VALUE'] = nurse_jianyan_merge[('SCR','max')]
    nurse_jianyan_merge_new['SCR_MIN_VALUE'] = nurse_jianyan_merge[('SCR','min')]
    nurse_jianyan_merge_new['GCS_MAX_VALUE'] = nurse_jianyan_merge[('GCS','max')]
    nurse_jianyan_merge_new['GCS_MIN_VALUE'] = nurse_jianyan_merge[('GCS','min')]
    nurse_jianyan_merge_new['WBC_MAX_VALUE'] = nurse_jianyan_merge[('WBC','max')]
    nurse_jianyan_merge_new['WBC_MIN_VALUE'] = nurse_jianyan_merge[('WBC','min')]
    
    nurse_jianyan_merge_new = nurse_jianyan_merge_new.drop(columns = ['INDEX_SCORE'])
    
  

    final_data = nurse_jianyan_merge_new    
    final_data.drop('GCS_MAX_VALUE',axis=1,inplace=True)
    final_data = final_data.rename(columns={'GCS_MIN_VALUE':'GCS_SCORE'})
    
    final_data = pd.merge(final_data,op_concat_data[['PATIENT_ID','OP_NAME']],on='PATIENT_ID',how='left')
    final_data = pd.merge(final_data,inhos_info[['PATIENT_ID','AGE','IN_DIAGNOSE']],on='PATIENT_ID',how='left')
    
    df_final = final_data
        
    logger.info(f'{df_kafka_message.shape} is df_kafka_message~~!')
    logger.info(f'{df_final.shape} is before merge kafka msg --  df_final~~!')
    
    df_final = pd.merge(df_kafka_message,df_final,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    
    df_final.rename(columns={'INHOS_TIMES_x':'INHOS_TIMES'},inplace=True)
    
    logger.info(f'{df_final.shape} is df_final~~!')

    return df_final
