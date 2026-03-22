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

all_tables = ['ICU_INOUT_INFO','GLB_EMR_SET', 'GLB_IN_HOS_INFO',\
     'GLB_LAB_DETAIL_RESULT', 'GLB_LAB_RESULT', \
         'ICU_NURSING_RECORD', 'ICU_MONITOR_RECORD','GLB_OP_INFO']


def load_patient_ICU_INOUT_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_INOUT_INFO(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','DEPT_CODE_FROM','DEPT_NAME_FROM','DEPT_CODE_TO','DEPT_NAME_TO','BED_NO','IN_ICU_DATETIME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'ICU_INOUT_INFO', cols)
    df_clean = df_clean.sort_values(['IN_ICU_DATETIME'], ascending=False).groupby(['PATIENT_ID']).head(1)

    return df_clean

def load_patient_GLB_EMR_SET(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_EMR_SET(df):
    cols = ['PATIENT_ID','INP_ID','DOCTIME','DOCTITLE','DOCUMENT']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.loc[df_loc['DOCTITLE']=='首次病程记录']
    return df_clean

def load_patient_GLB_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_IN_HOS_INFO(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','AGE','SEX_NAME','INHOS_DTIME']
    df_loc = df.loc[:, cols]
    df_loc = df_loc.sort_values(['PATIENT_ID','INP_ID', 'INHOS_DTIME'], ascending=False).groupby(['PATIENT_ID','INP_ID']).head(1)
    df_clean = clean_df_meta(df_loc, 'GLB_IN_HOS_INFO', cols)
    return df_clean

def load_patient_GLB_LAB_DETAIL_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_DETAIL_RESULT(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','REPORT_NO','ITEM_CODE','ITEM_NAME','LAB_VALUE','SAMP_TYPE_NAME','DATA_DTIME','REPORT_DTIME']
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
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES' ,'NURSING_STARTTIME','NURSING_ENDTIME','NURSING_DESC','DATA_DTIME']
    df_loc = df.loc[:, cols]
    df_clean = clean_df_meta(df_loc, 'ICU_NURSING_RECORD', cols)
    return df_clean

def load_patient_ICU_MONITOR_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_MONITOR_RECORD(df):
    cols = ['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TYPE','MONITOR_VALUE','MONITOR_TIME']
    df_loc = df.loc[:, cols]
    #同一时间有两个值的话是取最大还是最小还是别的?
    df_clean = df_loc.pivot_table(values='MONITOR_VALUE',index=['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],columns='MONITOR_TYPE')
    # data_BP = df_loc.loc[df_loc['MONITOR_TYPE']=='BP'].rename(columns = {'MONITOR_VALUE':'BP'}).drop(columns = ['MONITOR_TYPE'])
    # data_TEMPERATURE = df_loc.loc[df_loc['MONITOR_TYPE']=='TEMPERATURE'].rename(columns = {'MONITOR_VALUE':'TEMPERATURE'}).drop(columns = ['MONITOR_TYPE'])
    # data_HEART_RATE = df_loc.loc[df_loc['MONITOR_TYPE']=='HEART_RATE'].rename(columns = {'MONITOR_VALUE':'HEART_RATE'}).drop(columns = ['MONITOR_TYPE'])
    # data_BREATHE =  df_loc.loc[df_loc['MONITOR_TYPE']=='BREATHE'].rename(columns = {'MONITOR_VALUE':'BREATHE'}).drop(columns = ['MONITOR_TYPE'])
    # _data_zero = df_loc.merge(data_BP, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    # _data_one = _data_zero.merge(data_TEMPERATURE, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    # _data_two = _data_one.merge(data_HEART_RATE, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    # df_clean = _data_two.merge(data_BREATHE, on =['PATIENT_ID','INP_ID','INHOS_TIMES','MONITOR_TIME'],how='left')
    return df_clean

def load_patient_GLB_OP_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_OP_INFO(df):
    cols = ['PATIENT_ID','INP_ID','OP_CODE','OP_NAME','HOS_CODE','DATA_DTIME']
    df_clean = df.loc[:, cols]
    return df_clean

def merge_data(hist_df_dict, df_kafka_message):
     
    icu_inout_info = hist_df_dict['ICU_INOUT_INFO']
    digtal_record = hist_df_dict['GLB_EMR_SET']
    jianyan_data = hist_df_dict['GLB_LAB_DETAIL_RESULT']
    jianyan_Category_data = hist_df_dict['GLB_LAB_RESULT']
    nursing_data = hist_df_dict['ICU_MONITOR_RECORD']
    NursingRecord = hist_df_dict['ICU_NURSING_RECORD']
    
    data_list = ['icu_inout_info','jianyan_data','jianyan_Category_data','nursing_data','NursingRecord']
    #logger.warning(f'{eval("len(NursingRecord)")} is eval')
    for key in data_list:
        if eval(f'{key}.empty'):
            df_f = pd.DataFrame(columns=['PATIENT_ID', 'INHOS_TIMES', 'IN_ICU_TIME', 'SCHEDULED_TIME'])
            logger.warning(f'{key} is empty dataframe')
            return df_f         
             
    #logger.warning(f'{nursing_data["TEMPERATURE"]} is orgin jianyan_data!!!')
    logger.warning(f'{icu_inout_info.shape} is orgin  ICU_INOUT_INFO~~1')
    logger.warning(f'{jianyan_Category_data.shape} is orgin jianyan_Category_data~~2')
    
    
    #时间筛选数据
    df_kafka_message['SCHEDULED_TIME'] = pd.to_datetime(df_kafka_message['SCHEDULED_TIME'].tolist()).tz_localize('Asia/Shanghai')
    df_kafka_message['IN_ICU_TIME'] = pd.to_datetime(df_kafka_message['IN_ICU_TIME'].tolist()).tz_localize('Asia/Shanghai')
    df_kafka_message.drop_duplicates(keep= 'first',inplace=True)
#     df_kafka_message['start_time'] = (df_kafka_message['SCHEDULED_TIME'] - datetime.timedelta(days=1)).apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')))
#     df_kafka_message['end_time'] = df_kafka_message['SCHEDULED_TIME'].apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')))
    df_kafka_message['start_time'] = (df_kafka_message['SCHEDULED_TIME'] - datetime.timedelta(days=1)).apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')).tz_localize('Asia/Shanghai'))
    df_kafka_message['end_time'] = df_kafka_message['SCHEDULED_TIME'].apply(lambda x : pd.to_datetime(x.strftime('%Y-%m-%d 00:00:00')).tz_localize('Asia/Shanghai'))   
    
    NursingRecord = NursingRecord.merge(df_kafka_message[['PATIENT_ID','INHOS_TIMES','start_time','end_time']],on=['PATIENT_ID','INHOS_TIMES'],how='left')
    nursing_data = nursing_data.merge(df_kafka_message[['PATIENT_ID','INHOS_TIMES','start_time','end_time']],on=['PATIENT_ID','INHOS_TIMES'],how='left')
    jianyan_data = jianyan_data.merge(df_kafka_message[['PATIENT_ID','INHOS_TIMES','start_time','end_time']],on=['PATIENT_ID','INHOS_TIMES'],how='left')


#     logger.warning(f'{NursingRecord["NURSING_ENDTIME"][0]} is after merge NursingRecord NURSING_ENDTIME~~1')
#     logger.warning(f'{jianyan_data["REPORT_DTIME"][0]} is  after merge jianyan_data REPORT_DTIME~~1')
#     logger.warning(f'{nursing_data["start_time"][0]} is  after merge nursing_data start_time~~2') 
#     logger.warning(f'{nursing_data["end_time"][0]} is  after merge nursing_data end_time~~3')

    
    nursing_data['MONITOR_TIME'] =pd.to_datetime(nursing_data['MONITOR_TIME'].tolist()).tz_localize('Asia/Shanghai')
    
    icu_patient = df_kafka_message
    icu_patient = icu_patient.merge(icu_inout_info[['PATIENT_ID','INP_ID','IN_ICU_DATETIME']],left_on =['PATIENT_ID','IN_ICU_TIME'],right_on=['PATIENT_ID','IN_ICU_DATETIME'],how='left')
    #logger.warning(f'{jianyan_data["start_time"]} is start_time~~!')
    
    NursingRecord = NursingRecord[(NursingRecord['start_time']<=NursingRecord['NURSING_ENDTIME']) & (NursingRecord['NURSING_ENDTIME']<NursingRecord['end_time'])]
    nursing_data = nursing_data[(nursing_data['start_time']<=nursing_data['MONITOR_TIME']) & (nursing_data['MONITOR_TIME']<nursing_data['end_time'])]
    jianyan_data = jianyan_data[(jianyan_data['start_time']<=jianyan_data['REPORT_DTIME']) & (jianyan_data['REPORT_DTIME']<jianyan_data['end_time'])]
    #jianyan_Category_data = jianyan_Category_data[(start_time<=jianyan_data['REPORT_DTIME']) & (jianyan_Category_data['REPORT_DTIME']<end_time)]

    logger.warning(f'{jianyan_data.shape} is GLB_LAB_DETAIL_RESULT~~1')
    logger.warning(f'{nursing_data.shape} is ICU_MONITOR_RECORD~~!')
    logger.warning(f'{jianyan_Category_data.shape} is jianyan_Category_data~~2')
    logger.warning(f'{NursingRecord.shape} is ICU_NURSING_RECORD~~!')
    logger.warning(f'{jianyan_data.shape} is jianyan_data~~2')
    
    data_list = ['icu_inout_info','jianyan_data','jianyan_Category_data','nursing_data','NursingRecord']
    #logger.warning(f'{eval("len(NursingRecord)")} is eval')
    for key in data_list:
        if eval(f'{key}.empty'):
            df_f = pd.DataFrame(columns=['PATIENT_ID', 'INHOS_TIMES', 'IN_ICU_TIME', 'SCHEDULED_TIME'])
            logger.warning(f'{key} is empty dataframe')
            return df_f   

    digtal_record['IN_DIAGNOSE'] = digtal_record['DOCUMENT'].apply(matchInDiagnose)
    digtal_record.drop_duplicates(keep='first',inplace=True)
    in_diagnose_data = digtal_record.drop(columns = ['DOCTIME','DOCTITLE','DOCUMENT'])

    #操作手术信息
    op_data = hist_df_dict['GLB_OP_INFO']
    vid_op = {}
    patient_id_list = []
    visit_id_list = []
    op_name_list = []
    for index,item in op_data.groupby(['PATIENT_ID','INP_ID']):
        op_name = item['OP_NAME'].tolist()
        op_concat = '/'.join(op_name)
        patient_id_list.append(index[0])
        visit_id_list.append(index[1])
        op_name_list.append(op_concat)
    vid_op['PATIENT_ID'] = patient_id_list
    vid_op['INP_ID'] = visit_id_list
    vid_op['OP_NAME'] = op_name_list
    op_concat_data = pd.DataFrame(vid_op)
    
    

    #合并患者列表与手术信息
    patient_list_merge_op = pd.merge(nursing_data,op_concat_data,on= ['PATIENT_ID'],how='left')
    In_hos = hist_df_dict['GLB_IN_HOS_INFO']
    In_hos = In_hos[['PATIENT_ID','INP_ID','AGE','SEX_NAME']]
    logger.warning(f'{patient_list_merge_op.shape} is patient_list_merge_op~~1')
        
    #聚合年龄性别字段
    patient_list_merge_op = patient_list_merge_op.rename(columns={'INP_ID_x':'INP_ID'}).drop(columns = 'INP_ID_y')
    patient_list_merge_op_merge_age = pd.merge(patient_list_merge_op,In_hos,on=['PATIENT_ID','INP_ID'],how='left')

    #聚合入院诊断信息
    patient_list_merge_op_merge_age_merge_diagnose = pd.merge(patient_list_merge_op_merge_age,in_diagnose_data,\
                                            on=['PATIENT_ID','INP_ID'],how='left')


    jianyan_data = jianyan_data[jianyan_data['ITEM_NAME'].isin(['校正二氧化碳分压','血液酸碱度','钠','钾','红细胞压积','实际碳酸氢根浓度',
                                                                '校正氧分压','白细胞计数','肌酐'])].reset_index(drop=True)
    logger.warning(f'{jianyan_data.shape} is jianyan_data~~!')
    jianyan_final_data = jianyan_data.merge(jianyan_Category_data,on=['REPORT_NO'],how= 'left')   
    jianyan_data = jianyan_final_data
    
    logger.warning(f'{jianyan_data.shape} is jianyan_data~!!')
    #筛选非空检验值
    #jianyan_data['LAB_VALUE'] = jianyan_data['LAB_VALUE'].apply(matchValue)
    jianyan_data = jianyan_data[jianyan_data['LAB_VALUE'].notnull()]

    
    #logger.warning(f'{jianyan_data.shape} is jianyan_data!!!')
    #匹配血钠
    if len(jianyan_data)>0:
        jianyan_pvt1 = jianyan_data[
                                    (jianyan_data['SAMP_TYPE_NAME']
                                    .isin(['血浆','血液','血清','LIS2607','LIS2655','LIS5003']))
                                    &(jianyan_data['ITEM_NAME']
                                      .isin(['钠','钾']))
                                    &(jianyan_data['TEST_NAME'] != '血气')
                                    ]
        jianyan_pvt1.loc[jianyan_pvt1['ITEM_NAME'] == '钠','ITEM_NAME'] == 'NA'
        jianyan_pvt1.loc[jianyan_pvt1['ITEM_NAME'] == '钾','ITEM_NAME'] == 'K'
        jianyan_pvt2 = jianyan_data[
                                    (jianyan_data['SAMP_TYPE_NAME']
                                    .isin(['血浆','血液','血清','LIS2607','LIS2655','LIS5003']))
                                    &(jianyan_data['ITEM_NAME']=='肌酐')
                                    ]
        jianyan_pvt2.loc[jianyan_pvt2['ITEM_NAME'] == '肌酐','ITEM_NAME'] == 'SCR'
        jianyan_pvt3 = jianyan_data[(jianyan_data['SAMP_TYPE_NAME'] == '动脉血')
                                    &(jianyan_data['ITEM_NAME']
                                      .isin(['校正二氧化碳分压','校正氧分压','血液酸碱度','实际碳酸氢根浓度']))
                                    &(jianyan_data['TEST_NAME'] == '血气')
                                    ]
        jianyan_pvt3.loc[jianyan_pvt3['ITEM_NAME'] == '校正二氧化碳分压','ITEM_NAME'] == 'PACO2'
        jianyan_pvt3.loc[jianyan_pvt3['ITEM_NAME'] == '校正氧分压','ITEM_NAME'] == 'PAO2'
        jianyan_pvt3.loc[jianyan_pvt3['ITEM_NAME'] == '血液酸碱度','ITEM_NAME'] == 'PH'
        jianyan_pvt3.loc[jianyan_pvt3['ITEM_NAME'] == '实际碳酸氢根浓度','ITEM_NAME'] == 'HCO3'
        jianyan_pvt4 = jianyan_data[jianyan_data['TEST_NAME'] == '血常规']
        jianyan_pvt4.loc[jianyan_pvt4['ITEM_NAME'] == '红细胞压积','ITEM_NAME'] == 'PCV'
        jianyan_pvt4.loc[jianyan_pvt4['ITEM_NAME'] == '白细胞计数','ITEM_NAME'] == 'WBC'
        jianyan_data = pd.concat([jianyan_pvt1,jianyan_pvt2,jianyan_pvt3,jianyan_pvt4])
        index_cols = [x for x in jianyan_data.columns.tolist() if x not in ['LAB_VALUE','ITEM_NAME']]
        jianyan_data = jianyan_data.pivot_table(
                                                values='LAB_VALUE',
                                                index = index_cols,
                                                columns='ITEM_NAME',
                                                aggfunc=max
                                                ).reset_index())
        lab_cols = [x for x in jianyan_data.columns.tolist() if x not in index_cols]
        jianyan_data = jianyan_data.dropna(subset=lab_cols,how='all')

        # jianyan_data['NA'] = jianyan_data.apply(matchNa,axis = 1)
        # #匹配血钾
        # jianyan_data['K'] = jianyan_data.apply(matchK,axis = 1) 
        # # 红细胞压积
        # jianyan_data['PCV'] = jianyan_data.apply(matchPcv,axis = 1)
        # #白细胞计数
        # jianyan_data['WBC'] = jianyan_data.apply(matchWbc,axis = 1)
        # #校正二氧化碳分压
        # jianyan_data['PACO2'] = jianyan_data.apply(matchPaco2,axis = 1)
        # #校正氧分压
        # jianyan_data['PAO2'] = jianyan_data.apply(matchPao2,axis = 1)
        # #血液酸碱度
        # jianyan_data['PH'] = jianyan_data.apply(matchPh,axis = 1)
        # #实际碳酸氢根浓度
        # jianyan_data['HCO3'] = jianyan_data.apply(matchHco3,axis = 1)
        # #肌酐
        # jianyan_data['SCR'] = jianyan_data.apply(matchScr,axis = 1)
        # #去掉指标不符合筛选条件的数据
        # jianyan_data['stay'] = jianyan_data.apply(matchStay,axis = 1)
    else:
        jianyan_data['NA'] = jianyan_data['K'] = jianyan_data['PCV'] = jianyan_data['WBC'] = jianyan_data['PACO2'] = np.NaN
        jianyan_data['PAO2'] = jianyan_data['PH'] = jianyan_data['HCO3'] = jianyan_data['SCR'] = jianyan_data['stay'] = np.NaN
    jianyan_data = jianyan_data[jianyan_data['stay'] == 1].reset_index()
    
    

    #改变字段类型
    jianyan_data['PACO2'] = jianyan_data['PACO2'].apply(matchType)
    jianyan_data['PAO2'] = jianyan_data['PAO2'].astype(float)
    jianyan_data['PH'] = jianyan_data['PH'].astype(float)
    jianyan_data['HCO3'] = jianyan_data['HCO3'].astype(float)
    jianyan_data['NA'] = jianyan_data['NA'].apply(matchType)
    jianyan_data['K'] = jianyan_data['K'].apply(matchType)
    jianyan_data['PCV'] = jianyan_data['PCV'].apply(matchValue)
    jianyan_data['WBC'] = jianyan_data['WBC'].apply(matchValue)
    jianyan_data['SCR'] = jianyan_data['SCR'].apply(matchValue)
    #分组聚合计算最大最小值
    jianyan_data = jianyan_data.drop(columns=['PATIENT_ID_x','INHOS_TIMES_x','REPORT_DTIME_x']).rename(columns={'PATIENT_ID_y':'PATIENT_ID','INHOS_TIMES_y':'INHOS_TIMES','REPORT_DTIME_y':'REPORT_DTIME'})
    jianyan_data_group = jianyan_data.groupby(['PATIENT_ID','INP_ID']).agg({'PACO2':[max,min],'PAO2':[max,min],'PH':[max,min],'HCO3':[max,min],
                                                         'NA':[max,min],'K':[max,min],'PCV':[max,min],'WBC':
                                                                      [max,min],'SCR':[max,min]}).reset_index()
  #  logger.warning(f'{jianyan_data_group} is jianyan_data_group~~!')
    # 2.2 操作护理记录
    #操作护理记录表

    
    if len(nursing_data) == 0:
        nursing_data =None
    #计算平均动脉压
    nursing_data['SysBp'] = nursing_data['BP'].apply(matchSysbp)
    nursing_data['DiasBp'] = nursing_data['BP'].apply(matchDiasbp)
    nursing_data['MAP'] = 1/3 * nursing_data['SysBp'] + 2/3 * nursing_data['DiasBp']
    nursing_data['MAP'] = nursing_data['MAP'].apply(lambda x : round(x,2))


    nursing_data = nursing_data.merge(NursingRecord, on =['PATIENT_ID','INHOS_TIMES'],how='left'  )
    #在护理记录中提取GCS
   # logger.warning(f'{nursing_data.shape} is nursing_data合并护理记录~~!')
    
    nursing_data['GCS'] = nursing_data['NURSING_DESC'].apply(matchGcs)      
    #在护理记录中提取吸入氧浓度
    nursing_data['vent'] = nursing_data['NURSING_DESC'].apply(matchVent)
    nursing_data['O2mothod'] = nursing_data['NURSING_DESC'].apply(matchO2Method)
    nursing_data['O2flow'] = nursing_data['NURSING_DESC'].apply(matchO2flow)
    nursing_data['FIO2'] = nursing_data.apply(matchFIO2,axis=1)

    #改变字段类型
    nursing_data['TEMPERATURE'] = nursing_data['TEMPERATURE'].astype(float)
    nursing_data['BREATHE'] = nursing_data['BREATHE'].astype(float)
    nursing_data['HEART_RATE'] = nursing_data['HEART_RATE'].astype(float)
    
    #nursing_data = nursing_data.drop(columns=['INP_ID_x','DATA_DTIME_x']).rename(columns={'INP_ID_y':'INP_ID','DATA_DTIME_y':'DATA_DTIME'})
    nursing_data = nursing_data.drop(columns=['INP_ID_x']).rename(columns={'INP_ID_y':'INP_ID'})

    #分组求护理表最大最小值
    nursing_data_group = nursing_data.groupby(['PATIENT_ID','INP_ID']).agg({'TEMPERATURE':[max,min],'BREATHE':[max,min],'HEART_RATE':[max,min], 'MAP':[max,min],'GCS':[max,min],'FIO2':[max,min]}).reset_index()            
    # 2.3 合并检验表与护理表
    nurse_jianyan_merge = pd.merge(jianyan_data_group,nursing_data_group,on=['PATIENT_ID','INP_ID'],how='inner')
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
    nurse_jianyan_merge_new['INP_ID'] = nurse_jianyan_merge[('INP_ID', '')]
    nurse_jianyan_merge_new['PATIENT_ID'] = nurse_jianyan_merge[('PATIENT_ID', '')]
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
    
#     logger.warning(f'{final_data["NA_MAX_VALUE"]} is df_final~~!')
#     logger.warning(f'{final_data["NA_MIN_VALUE"]} is df_final~~!')

    #logger.warning(f'{df_final.columns.tolist()} is df_final~~!')

       
    #final_data = final_data.merge(icu_patient[['PATIENT_ID','INP_ID','IN_ICU_DATETIME','INHOS_TIMES']],on=['PATIENT_ID','INHOS_TIMES'],how='left')
    final_data = pd.merge(final_data,patient_list_merge_op_merge_age_merge_diagnose[['PATIENT_ID','AGE','OP_NAME','IN_DIAGNOSE']],on='PATIENT_ID',how='left')

    
    final_data = final_data.groupby(['PATIENT_ID','INP_ID']).first().reset_index()
    df_final = final_data
        
    #logger.warning(f'{df_final.columns.tolist()} is df_final~~!')
    
    df_final = pd.merge(df_kafka_message,df_final,left_on=['PATIENT_ID'],right_on=['PATIENT_ID'],how='left')
    df_final.rename(columns={'INHOS_TIMES_x':'INHOS_TIMES'},inplace=True)
    
#     logger.warning(f'{df_final.head(1)} is df_final~~!')
    logger.warning(f'{final_data.shape} is df_final~~!')
    #logger.warning(f'{df_final.columns.tolist()} is df_final_end~~!')
    
    
    return df_final

