import pandas as pd
import numpy as np
import os
import re
import datetime
import warnings
import json
warnings.filterwarnings('ignore')
from loguru import logger

from hs_etl.extract import clean_df_meta, clean_df_range

# todo 补充TBL_NAME_MAP
from utils import (
    load_all, load_patient_base, ids2query, TBL_NAME_MAP,
    get_df_first as get_df_first, match_float
)
from config import config_cls
config = config_cls[os.getenv('ENV', 'default')]()


# 生命体征信息
# 1. 增加尿量、血压
vital_signs_type_dict = {
    # 'RESPIRATORY_RATE':['呼吸'],
    # 'SPHYGMUS':['脉搏'],
    # 'HEART_RATE':['心率'],
    'TEMPERATURE':['体温'],
    'WEIGHT':['体重'],
    'IN_LIQUID':['入量'],
    # 'OUT_LIQUID':['出量'],
    'URINE':['尿量'],
    'PRESSURE':['血压']
    }


icu_monitor_record_type_dict = {
    'DIASTOLIC_PRESSURE':['DIASTOLIC_PRESSURE'],
    'SYSTOLIC_PRESSURE':['SYSTOLIC_PRESSURE'],
    'SPO2':['SPO2']
    }


# 实验室血检验项字典
# 1. 增加活化凝血酶原时间、直接胆红素、总蛋白、氯、血氧饱和度、乳酸、谷丙转氨酶、
# 肌钙蛋白、红细胞比容、凝血酶时间、C-反应蛋白、淋巴细胞绝对值、钾离子
lab_item_bld_dict = {
    'LAB_CR': ['肌酐','肌酐(急诊)', '肌酐-M', '肌酐(Cr)'],
    # 'LAB_NEA': ['中性粒细胞绝对值','中性粒细胞绝对值(N          E#)'],
    # 'LAB_FBG': ['血浆纤维蛋白原','血浆纤维蛋白原(FBG)', '血浆纤维蛋白原(Fbg)'],
    # 'LAB_HB': ['血色素','血红蛋白  (Hb)', '血红蛋白(Hb)', '血红蛋白(HGB)', '血红蛋白F', '血红蛋白'],
    # 'LAB_WBC': ['白细胞计数','白细胞计数(WBC)'],
    # 'LAB_TBIL': ['总胆红素','总胆红素(TBIL)'],
    'LAB_GLU': ['葡萄糖','葡萄糖(急诊)', '葡萄糖(GLU)'],
    'LAB_CK': ['肌酸激酶','肌酸激酶(CK)'],
    'LAB_MCV': ['红细胞平均容积','红细胞平均容积(MCV)'],
    # 'LAB_MCH': ['红细胞平均血红蛋白量','红细胞平均血红蛋白量(MCH)'],
    # 'LAB_GLO': ['球蛋白','球蛋白(Glob)'],
    # 'LAB_L': ['淋巴细胞百分比','淋巴细胞百分比(LY%)'],
    'LAB_AG': ['阴离子隙','阴离子隙(AG)'],
    'LAB_CA': ['钙','尿钙'],
    'LAB_BUN': ['尿素氮','尿素氮(急诊)', '尿素氮(BUN)'],
    # 'LAB_PO2T': ['校正氧分压','校正氧分压 (PO2t)', '校正氧分压      (PO2t)'],
    # 'LAB_BEB': ['全血碱剩余','全血碱剩余(BEb)', '全血碱剩余(BE)'],
    # 'LAB_ALB': ['白蛋白','白蛋白(ALB)'],
    'LAB_NEP': ['中性粒细胞百分比','中性粒细胞百分比(NE%)'],
    # 'LAB_PAO2': ['氧分压','氧分压      (PO2)', '氧分压(PO2)', '氧分压      (pO2)'],
    'LAB_HCO3': ['标准碳酸氢根浓度','标准碳酸氢根浓度(SB)', '标准剩余碱'],
    # 'LAB_D_DIMER': ['D-二聚体','D-二聚体(D-D)'],
    # 'LAB_NTPROBNP': ['氨基端B型利钠肽原','氨基端B型利钠肽原(NT-proBNP)'],
    'LAB_RBC': ['红细胞计数','红细胞计数(RBC)'],
    'LAB_PH': ['血液酸碱度'],
    # 'LAB_CYC': ['血清胱抑素C','血清胱抑素C(CystC)'],
    # 'LAB_RBP': ['视黄醇结合蛋白','视黄醇结合蛋白(RBP)'],
    # 'LAB_BTMGLB': ['β2微球蛋白'],
    # 'LAB_UA': ['尿酸'],
    
    'LAB_APTT': ['部分凝血活酶时间(APTT)','活化部分凝血活酶时间','部分凝血活酶时间(APTT)'],
    'LAB_DBIL': ['直接胆红素', '直接胆红素(DBIL)'],
    'LAB_TP': ['总蛋白','总蛋白(TP)'],
    'LAB_CL': ['氯', '氯(Cl)', '氯(Cl-)'],
    'LAB_SO2': ['血氧饱和度', '血氧饱和度(S02)', '血氧饱和度(Sat.02)'],
    'LAB_LAC': ['乳酸', '乳酸(LAC)', '乳酸(干化学)', '全血乳酸', '全血乳酸(LAC)', '血乳酸'],
    'LAB_ALT': ['谷丙转氨酶', '谷丙转氨酶(ALT)'],
    'LAB_TROP': ['肌钙蛋白-I', '肌钙蛋白-I(Trop-I)', '肌钙蛋白-I(定量)', '肌钙蛋白-T'],
    'LAB_HCT': ['红细胞压积', '红细胞压积(HCT)'],
    'LAB_TT': ['凝血酶时间','凝血酶时间(TT)'],
    'LAB_CRP': ['C-反应蛋白','C-反应性蛋白','全血CRP', 'C-反应蛋白(CRP)', '超敏C-反应蛋白', '超敏C-反应蛋白(hs-CRP)', '高敏C-反应蛋白'], 
    'LAB_LYM': ['淋巴细胞绝对值', '淋巴细胞绝对值(LY#)'],
    'LAB_K': ['钾', '钾(K)', '钾(K+)','钾(急诊)']
    }

# 实验室尿检验项字典
lab_item_uri_dict = {
    'LAB_KLG': ['管型','管型(Cast)', '管型(cast)'],
    'LAB_UTRF': ['尿转铁蛋白','尿转铁蛋白(U-TRF)'],
    'LAB_Uα1MG': ['尿α1微球蛋白','尿α1微球蛋白(U-α1MG)', '尿a1微球蛋白', '尿ａ1微球蛋白'],
    'LAB_UMA': ['尿微量白蛋白','尿微量白蛋白(U-MA)']
}


drug_name_dict = {
    'DRUG_ADR': ['肾上腺素'],
    'DRUG_GLU': ['葡萄糖'],
    'DRUG_CEP': ['头霉素'],
    'DRUG_IOD': ['碘化醇']
    }

icu_nursing_record_dict = {
    'CVP': ['CVP']
    }


# 1.入院表
def load_patient_GLB_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_IN_HOS_INFO(df):
    # cols = ['PATIENT_ID','INHOS_DTIME','AGE','SEX_CODE','INHOS_DIAG_NAME','HEIGHT','DRINK_HD','SMOKE_HD','DIABETES_HD','HYPERTENSION_HD']
    cols = ['PATIENT_ID','INHOS_DTIME','AGE','SEX_CODE','INHOS_DIAG_NAME']
    df_loc = df.loc[:, cols]
    df_loc = df_loc.sort_values(['INHOS_DTIME'], ascending=False).groupby(['PATIENT_ID']).head(1)
    
    df_clean = df_loc    
    for col in ['INHOS_DTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    # df_clean = clean_df_meta(df_loc, 'GLB_IN_HOS_INFO', cols)
        
    return df_clean

# 2.ICU入出表
def load_patient_ICU_INOUT_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_INOUT_INFO(df):
    # cols = ['PATIENT_ID','INHOS_TIMES','DEPT_NAME_FROM','IN_ICU_DATETIME']
    cols = ['PATIENT_ID','DEPT_NAME_FROM','IN_ICU_DATETIME']
    df_loc = df.loc[:, cols]
    df_clean = df_loc
    for col in ['IN_ICU_DATETIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    
    # df_clean = clean_df_meta(df_loc, 'ICU_INOUT_INFO', cols)
    df_clean = df_clean.sort_values(['IN_ICU_DATETIME'], ascending=False).groupby(['PATIENT_ID']).head(1)

    return df_clean

# 3.生命体征表
def load_patient_GLB_VITAL_SIGNS(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_VITAL_SIGNS(df):
    # cols = ['PATIENT_ID','INHOS_TIMES','MEASURING_TIME','VITAL_TYPE','VITAL_VALUE']
    cols = ['PATIENT_ID','MEASURING_TIME','VITAL_TYPE','VITAL_VALUE']
    df_loc = df.loc[:, cols]
    df_loc['VITAL_VALUE'] = df_loc['VITAL_VALUE'].apply(match_float)
    df_loc = df_loc.loc[df_loc['VITAL_VALUE'].notna()]
    df_clean = df_loc
    for col in ['MEASURING_TIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)

    # df_clean = clean_df_meta(df_loc, 'GLB_VITAL_SIGNS', cols)
    return df_clean

#4. ICU监控表
def load_patient_ICU_MONITOR_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_MONITOR_RECORD(df):
    # cols = ['PATIENT_ID','INHOS_TIMES','MONITOR_TIME','MONITOR_TYPE','MONITOR_VALUE']
    # MONITOR_VALUE清洗按照str
    cols = ['PATIENT_ID','MONITOR_TIME','MONITOR_TYPE','MONITOR_VALUE']
    df_loc = df.loc[:, cols]

    df_clean = df_loc
    for col in ['MONITOR_TIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)

    # df_clean = clean_df_meta(df_loc, 'ICU_MONITOR_RECORD', cols)
    return df_clean


#5.1 检验详表
def load_patient_GLB_LAB_DETAIL_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_DETAIL_RESULT(df):
    # cols = ['PATIENT_ID','INHOS_TIMES','REPORT_NO','ITEM_CODE','ITEM_NAME','LAB_VALUE','SAMP_TYPE_NAME']
    cols = ['PATIENT_ID','REPORT_NO','ITEM_CODE','ITEM_NAME','LAB_VALUE','SAMP_TYPE_NAME', 'LAB_RESULT']
    df_loc = df.loc[:, cols]
    df_loc['LAB_VALUE'] = df_loc['LAB_VALUE'].apply(match_float)
    df_loc = df_loc.loc[df_loc['LAB_VALUE'].notna()]
    # df_clean = clean_df_meta(df_loc, 'GLB_LAB_DETAIL_RESULT', cols)
    df_clean = df_loc
    return df_clean

#5.2 检验主表
def load_patient_GLB_LAB_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_RESULT(df):
    cols = ['REPORT_NO','SEND_DTIME','GET_DTIME','TEST_DTIME','REPORT_DTIME','TEST_NAME']
    df_loc = df.loc[:, cols]
    df_clean = df_loc
    for col in ['REPORT_DTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)

    # df_clean = clean_df_meta(df_loc, 'GLB_LAB_RESULT', cols)
    return df_clean

#6. 用药表
def load_patient_GLB_DRUG_REC(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_DRUG_REC(df):
    # cols = ['PATIENT_ID','INHOS_TIMES','DRUG_NAME','DOSE_NUM','DRUG_NURSE_DTIME']
    cols = ['PATIENT_ID','DRUG_NAME','DOSE_NUM','DRUG_NURSE_DTIME']
    df_loc = df.loc[:, cols]
    df_loc['DOSE_NUM'] = df_loc['DOSE_NUM'].apply(match_float)
    df_loc = df_loc.loc[df_loc['DOSE_NUM'].notna()]

    df_clean = df_loc
    for col in ['DRUG_NURSE_DTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    # df_clean = clean_df_meta(df_loc, 'GLB_DRUG_REC', cols)

    return df_clean


#7. ICU护理表
def load_patient_ICU_NURSING_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_NURSING_RECORD(df):
    # cols = ['PATIENT_ID','INHOS_TIMES','NURSING_ENDTIME','NURSING_DESC']
    cols = ['PATIENT_ID','NURSING_ENDTIME','NURSING_DESC']
    df_loc = df.loc[:, cols]
    df_clean = df_loc
    for col in ['NURSING_ENDTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    # df_clean = clean_df_meta(df_loc, 'ICU_NURSING_RECORD', cols)

    return df_clean

#8. 诊断表
def load_patient_GLB_DIAG_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_DIAG_INFO(df):
    cols = ['PATIENT_ID','DIAG_NAME']
    df_loc = df.loc[:, cols]
    df_clean = df_loc
    # df_clean = clean_df_meta(df_loc, 'GLB_DIAG_INFO', cols)
    return df_clean



#9. 医嘱表
def load_patient_GLB_ORDER_REC(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_ORDER_REC(df):
    df = df.loc[df['ORDER_TEXT'] == '连续性血液净化（机器法）']
    cols = ['PATIENT_ID', 'ORDER_START_DTIME', 'ORDER_END_DTIME']
    df_loc = df.loc[:, cols]

    df_clean = df_loc
    for col in ['ORDER_START_DTIME','ORDER_END_DTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)

    # df_clean = clean_df_meta(df_loc, 'GLB_ORDER_REC', ['PATIENT_ID'])
    return df_clean


def extract_time_series_data(df_data,time_field,type_field, value_field,type_dict):
    '''
        反转字典
    '''
    def get_reverse_dict(normal_dict):
        result = {}
        for key,value_list in normal_dict.items():
            for value in value_list:
                result[value] = key
        return result

    '''
        替换字典,key/value的值相同，pandas的replace方法报错
    '''
    def get_replace_dict(normal_dict):
        result = {}
        for key,value in normal_dict.items():
            if key != value:
                result[key] = value
        return result

    '''
        基于df行组装key-value字典，key为时间字段
    '''
    def get_dict_str(row):
        result = {}
        result[str(row[time_field])] = row[value_field]
        return  json.dumps(result)
    '''
        分组后聚合列表
    '''
    def get_groupby_list(df):
        result = {}
        result['list'] = df['dict'].tolist()
        return  pd.DataFrame([result])

    reverse_dict = get_reverse_dict(type_dict)

    #1. 筛选满足条件的
    reverse_dict_key_list = list(reverse_dict.keys())
    df_data_filter = df_data.loc[df_data[type_field].isin(reverse_dict_key_list)]

    # 处理数据为空报异常
    if df_data_filter.empty:
        df_result = df_data_filter[['PATIENT_ID', 'SCHEDULED_TIME']]
        for col in type_dict.keys():
            df_result[col] = None
        return df_result

    #2. 替换成标准字段
    replace_dict = get_replace_dict(reverse_dict)
    if len(replace_dict) > 0:
        df_data_filter = df_data_filter.replace({type_field:replace_dict})

    #3. 增加个字段生成key-value 字典
    df_data_dict = df_data_filter.copy()
    df_data_dict['dict'] = df_data_filter.apply(get_dict_str,axis=1)

    #4. 相同vital_type的合并成list
    df_data_list = df_data_dict.sort_values([time_field], ascending=False).groupby(['PATIENT_ID','SCHEDULED_TIME',type_field]).apply(lambda df:get_groupby_list(df)).reset_index()

    #5. 数据拉横
    df_data_pivot = df_data_list.pivot_table('list',['PATIENT_ID','SCHEDULED_TIME'],type_field,aggfunc='first').reset_index()

    # 补齐由于数据缺失漏掉的列
    target_cols = df_data_pivot.columns.tolist()
    for src_col in type_dict.keys():
        if src_col not in target_cols:
            df_data_pivot[src_col] = None

    return df_data_pivot


def preprocess_icu_nursing_record(df):
    def matchCVP(x):
        result = re.findall(r'CVP\(ICU\):(.*?)mmHg',x)
        if len(result) > 0:
            return result[0]
        return ''

    # 提取CVP指标
    df = df.loc[df['NURSING_DESC'].notnull()]
    df['NURSING_VALUE'] = df['NURSING_DESC'].apply(matchCVP)
    df = df.loc[df['NURSING_VALUE'] != '']
    # 增加列，便于利用extract_time_series_data方法
    df['NURSING_TYPE'] = 'CVP'
    df.drop(columns=['NURSING_DESC'],inplace=True)
    return df


def preprocess_icu_monitor_record(df):
    df_xueya_low = df.loc[df['MONITOR_TYPE']=='BP']
    df_xueya_low['MONITOR_VALUE']=df_xueya_low['MONITOR_VALUE'].apply(lambda x : str(x).split('/')[-1]) #低
    df_xueya_low['MONITOR_TYPE']='DIASTOLIC_PRESSURE'
    if len(df_xueya_low) > 0 :
        df = pd.concat([df, df_xueya_low])

    df.loc[df['MONITOR_TYPE']=='BP','MONITOR_VALUE']=df.loc[df['MONITOR_TYPE']=='BP']['MONITOR_VALUE'].apply(lambda x : str(x).split('/')[0])#高
    df.loc[df['MONITOR_TYPE']=='BP','MONITOR_TYPE']='SYSTOLIC_PRESSURE'

    return df


def preprocess_glb_lab_info(df,lab_type='BLD'):
    if lab_type == 'BLD':
        result = df.loc[(df['SAMP_TYPE_NAME'].str.contains('血'))
                        & (df['TEST_NAME'].str.contains('常规|血气|凝血|生化'))]
    elif lab_type == 'URI':
        result = df.loc[(df['SAMP_TYPE_NAME'] == '尿液') & (df['TEST_NAME'].str.contains('常规|沉渣|肾功能'))]
    else:
        result = df
    return result


def filter_time_series_data(df_data,ms_var,before_hours=168,after_hours=0):
    df_filter = df_data.loc[((df_data['SCHEDULED_TIME'] - datetime.timedelta(hours=before_hours)) < df_data[ms_var])
                            & (df_data[ms_var] < (df_data['SCHEDULED_TIME'] + datetime.timedelta(hours=after_hours)))]
    return df_filter

def matchDay(x):
    if x is not None and x is not np.NaN :
        day = x.days
        return day
    return np.nan


def get_new_key_dict(old_dict,key_prefix = '',key_suffix=''):
    result = {}
    for key,value in old_dict.items():
        new_key = f'{key_prefix}{key}{key_suffix}'
        result[new_key] = value
    return result


def merge_aki_pred_data(hist_df_dict, df_kafka_message):
    ######### 考虑一批消息里面可能存在一个患者有两个不同预测时刻的message,提取数据以PATIENT_ID、SCHEDULED_TIME作为业务主键
    logger.info(f"DP kafka messages length={len(df_kafka_message)}")

    #1.入院信息
    df_glb_in_hos_info = hist_df_dict['GLB_IN_HOS_INFO']
    df_glb_in_hos_info.rename(columns={'DRINK_HD':'DRINK_HIS','SMOKE_HD':'SMOKE_HIS','DIABETES_HD':'DIABETES_HIS','HYPERTENSION_HD':'HYPERTENSION_HIS',},inplace=True)
    df_glb_in_hos_info['BI_INHOS_DAYS'] = (df_glb_in_hos_info['SCHEDULED_TIME']-df_glb_in_hos_info['INHOS_DTIME']).apply(matchDay)

    # df_glb_in_hos_info['IS_EMERGENCY'] = 0
    logger.info(f"DP df_glb_in_hos_info length={len(df_glb_in_hos_info)}")

    #2.ICU入出信息
    # df_icu_inout_info = hist_df_dict['ICU_INOUT_INFO'].drop(columns=['IN_ICU_DATETIME'])
    # df_icu_inout_info.rename(columns={'DEPT_NAME_FROM':'DEPT_NAME_TO'},inplace=True)
    # logger.info(f"DP icu_inout_info length={len(df_icu_inout_info)}")


    #3.生命体征信息
    df_glb_vital_signs = hist_df_dict['GLB_VITAL_SIGNS']
    df_glb_vital_signs = filter_time_series_data(df_glb_vital_signs,ms_var = 'MEASURING_TIME')
    df_glb_vital_signs = extract_time_series_data(df_glb_vital_signs,'MEASURING_TIME','VITAL_TYPE','VITAL_VALUE',get_new_key_dict(vital_signs_type_dict,key_suffix='_7D') )
    logger.info(f"DP df_glb_vital_signs length={len(df_glb_vital_signs)}")


    #4.ICU监控信息
    # df_icu_monitor_record = hist_df_dict['ICU_MONITOR_RECORD']
    # df_icu_monitor_record = filter_time_series_data(df_icu_monitor_record,ms_var = 'MONITOR_TIME')
    # df_icu_monitor_record = preprocess_icu_monitor_record(df_icu_monitor_record)
    # df_icu_monitor_record = extract_time_series_data(df_icu_monitor_record,'MONITOR_TIME','MONITOR_TYPE','MONITOR_VALUE',get_new_key_dict(icu_monitor_record_type_dict,key_suffix='_7D'))
    # logger.info(f"DP df_icu_monitor_record length={len(df_icu_monitor_record)}")

    #5.检验信息
    df_glb_lab_info = pd.merge(hist_df_dict['GLB_LAB_DETAIL_RESULT'], hist_df_dict['GLB_LAB_RESULT'], left_on=['REPORT_NO'], right_on=['REPORT_NO'], how='left')
    df_glb_lab_info = filter_time_series_data(df_glb_lab_info,ms_var = 'REPORT_DTIME')
    #5.1 检验血
    df_glb_lab_info_bld = preprocess_glb_lab_info(df_glb_lab_info,lab_type = 'BLD')
    df_glb_lab_info_bld = extract_time_series_data(df_glb_lab_info_bld,'REPORT_DTIME','ITEM_NAME','LAB_VALUE',get_new_key_dict(lab_item_bld_dict,key_suffix='_7D'))
    logger.info(f"DP df_glb_lab_info_bld length={len(df_glb_lab_info_bld)}")
    #5.2 检验尿
    # df_glb_lab_info_uri = preprocess_glb_lab_info(df_glb_lab_info,lab_type = 'URI')
    # df_glb_lab_info_uri = extract_time_series_data(df_glb_lab_info_uri,'REPORT_DTIME','ITEM_NAME','LAB_VALUE',get_new_key_dict(lab_item_uri_dict,key_suffix='_7D') )
    # logger.info(f"DP df_glb_lab_info_uri length={len(df_glb_lab_info_uri)}")

    #6.用药信息
    # df_glb_drug_rec = hist_df_dict['GLB_DRUG_REC']
    # df_glb_drug_rec = filter_time_series_data(df_glb_drug_rec,ms_var = 'DRUG_NURSE_DTIME')
    # df_glb_drug_rec = extract_time_series_data(df_glb_drug_rec,'DRUG_NURSE_DTIME','DRUG_NAME','DOSE_NUM',get_new_key_dict(drug_name_dict,key_suffix='_7D') )
    # logger.info(f"DP df_glb_drug_rec length={len(df_glb_drug_rec)}")

    #7.ICU护理信息
    # df_icu_nursing_record = hist_df_dict['ICU_NURSING_RECORD']
    # df_icu_nursing_record = filter_time_series_data(df_icu_nursing_record,ms_var='NURSING_ENDTIME')        
    # df_icu_nursing_record = preprocess_icu_nursing_record(df_icu_nursing_record)  
    # df_icu_nursing_record = extract_time_series_data(df_icu_nursing_record,'NURSING_ENDTIME','NURSING_TYPE','NURSING_VALUE',get_new_key_dict(icu_nursing_record_dict,key_suffix='_7D') )
    # logger.info(f"DP df_icu_nursing_record length={len(df_icu_nursing_record)}")
    
    # 聚合最终结果
    df_final = pd.merge(df_kafka_message,df_glb_in_hos_info,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    # df_final = pd.merge(df_final,df_icu_inout_info,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    df_final = pd.merge(df_final,df_glb_vital_signs,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    # df_final = pd.merge(df_final,df_icu_monitor_record,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    df_final = pd.merge(df_final,df_glb_lab_info_bld,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    # df_final = pd.merge(df_final,df_glb_lab_info_uri,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    # df_final = pd.merge(df_final,df_glb_drug_rec,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    # df_final = pd.merge(df_final,df_icu_nursing_record,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    logger.info(f"DP df_final length={len(df_final)}")

    return df_final



def merge_aki_diag_data(hist_df_dict,df_kafka_message):
    #基本信息    
    logger.info(f"DP kafka messages length={len(df_kafka_message)}")
    ckd_df = hist_df_dict['GLB_DIAG_INFO']
    if not ckd_df.empty:
        ckd_df['DIAG_NAME'] = ckd_df['DIAG_NAME'].astype(str)
        ckd_df = ckd_df.loc[ckd_df['DIAG_NAME'].str.contains('慢性肾|尿毒症|肾衰竭')]
        ckd_pids = ckd_df.PATIENT_ID.tolist()
    else:
        ckd_pids = []
    df_base_info = hist_df_dict['ICU_INOUT_INFO']
    df_base_info = df_base_info.loc[~df_base_info['PATIENT_ID'].isin(ckd_pids)]
    final_cols = ['PATIENT_ID','OUTP_ID','SCHEDULED_TIME','IN_ICU_HOURS','CRRT_STARTTIME','CRRT_ENDTIME','LAB_CR',
                     'LAB_CR_MIN_OR_IN_FIRST','LAB_CR_FLAG','LAB_CR_BASE_48H','LAB_CR_BASE_7D',
                     'URINE_24H','WEIGHT_RECENT','DIU_24H']
    if not df_base_info.empty:
        #补充基本信息
        logger.info(f"DP base info......")
        df_base_info['OUTP_ID'] = df_base_info['PATIENT_ID']
        df_base_info['BE_24H'] = df_base_info['SCHEDULED_TIME'] - datetime.timedelta(hours=24)
        df_base_info['BE_48H'] = df_base_info['SCHEDULED_TIME'] - datetime.timedelta(hours=48)
        df_base_info['BE_7D'] = df_base_info['SCHEDULED_TIME'] - datetime.timedelta(days=7)
        df_base_info['INICU_1D'] = df_base_info['IN_ICU_DATETIME'] + datetime.timedelta(days=1)


        #聚合患者crrt信息
        logger.info(f"DP crrt info......")
        crrt_df = hist_df_dict['GLB_ORDER_REC']
        crrt_df.loc[
                    crrt_df['ORDER_END_DTIME'].isna(),
                    'ORDER_END_DTIME'
                    ] = crrt_df.loc[
                                    crrt_df['ORDER_END_DTIME'].isna(),
                                    'SCHEDULED_TIME'
                                    ]
        crrt_df = crrt_df.sort_values('ORDER_START_DTIME').drop_duplicates('PATIENT_ID',keep='last')
        crrt_df = crrt_df.assign(
                                CRRT_STARTTIME = crrt_df.ORDER_START_DTIME,
                                CRRT_ENDTIME = crrt_df.ORDER_END_DTIME + datetime.timedelta(hours=48)
                                ).dropna(
                                        subset=["PATIENT_ID", "CRRT_STARTTIME", "CRRT_ENDTIME"]
                                        ).drop(
                                                ['ORDER_START_DTIME','ORDER_END_DTIME'],axis=1
                                                )
        merge_crrt = pd.merge(df_base_info,crrt_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')

        #聚合患者cr信息
        logger.info(f"DP cr info......")
        #1.提取最近一次cr值
        logger.info(f"DP cr latest info......")
        df_glb_lab_info = pd.merge(hist_df_dict['GLB_LAB_DETAIL_RESULT'], hist_df_dict['GLB_LAB_RESULT'], left_on=['REPORT_NO'], right_on=['REPORT_NO'], how='left')
        df_glb_lab_info_bld = preprocess_glb_lab_info(df_glb_lab_info,lab_type = 'BLD')
        df_glb_lab_info_bld = df_glb_lab_info_bld[df_glb_lab_info_bld['ITEM_NAME'].notnull()]
        lab_cols = ['PATIENT_ID','ITEM_NAME','LAB_VALUE','LAB_RESULT','REPORT_DTIME','SCHEDULED_TIME']
        df_glb_lab_info_bld = df_glb_lab_info_bld[lab_cols]
        cr_df = df_glb_lab_info_bld.loc[df_glb_lab_info_bld['ITEM_NAME'].isin(lab_item_bld_dict['LAB_CR'])]
        cr_df = cr_df.drop('ITEM_NAME',axis=1)
        cr_df = cr_df.dropna(subset=['REPORT_DTIME','LAB_VALUE']).rename(
                                    columns={
                                            'LAB_VALUE':'LAB_CR',
                                            'LAB_RESULT':'LAB_CR_FLAG'
                                            }
                                    )
        cr_df['LAB_CR'] = pd.to_numeric(cr_df['LAB_CR'],errors='coerce')
        cr_df = cr_df[cr_df['REPORT_DTIME']<=cr_df['SCHEDULED_TIME']]
        #logger.info(cr_df)
        if not cr_df.empty:
            recent_cr_df = cr_df.sort_values(
                                            'REPORT_DTIME',ascending=False
                                            ).groupby(
                                                    ['PATIENT_ID','SCHEDULED_TIME']
                                                    ).first().reset_index().drop('REPORT_DTIME',axis=1)
        else:
            recent_cr_df = cr_df.head(0).drop('REPORT_DTIME',axis=1)

        merge_cr = pd.merge(merge_crrt,cr_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')

        #2.提取入ICU前CR最小值或入ICU后第一次CR值
        logger.info(f"DP cr LAB_CR_MIN_OR_IN_FIRST......")
        beicu_min_cr = merge_cr[
                        merge_cr['REPORT_DTIME']<merge_cr['IN_ICU_DATETIME']
                            ].sort_values(
                                        'LAB_CR'
                                        ).groupby(
                                                ['PATIENT_ID','SCHEDULED_TIME']
                                                ).first(
                                                        ).reset_index(
                                                                        ).rename(
                                                                                columns={'LAB_CR':'LAB_CR_MIN_OR_IN_FIRST'}
                                                                                )
        beicu_cr_pids = beicu_min_cr.PATIENT_ID.drop_duplicates().tolist()
        aficu_cr = merge_cr[~merge_cr['PATIENT_ID'].isin(beicu_cr_pids)]
        aficu_min_cr = aficu_cr[
                                (aficu_cr.REPORT_DTIME >= aficu_cr.IN_ICU_DATETIME)
                                & (aficu_cr.REPORT_DTIME <= aficu_cr.INICU_1D)
                                ].sort_values(
                                            'REPORT_DTIME'
                                            ).groupby(
                                                    ['PATIENT_ID','SCHEDULED_TIME']
                                                    ).first(
                                                            ).reset_index(
                                                                            ).rename(
                                                                                    columns={'LAB_CR':'LAB_CR_MIN_OR_IN_FIRST'}
                                                                                    )
        aficu_cr_pids = aficu_min_cr.PATIENT_ID.drop_duplicates().tolist()
        non_cr = aficu_cr[~aficu_cr['PATIENT_ID'].isin(aficu_cr_pids)].rename(columns={'LAB_CR':'LAB_CR_MIN_OR_IN_FIRST'})
        non_cr['LAB_CR_MIN_OR_IN_FIRST'] = np.NaN
        non_cr = non_cr.drop_duplicates(['PATIENT_ID','SCHEDULED_TIME'],keep='first')
        min_cr_df = pd.concat(
                                [beicu_min_cr,aficu_min_cr,non_cr]
                                ).reset_index().drop(
                                                    'index',axis=1
                                                    ).drop(['REPORT_DTIME','LAB_CR_FLAG'],axis=1)
        #3. 提取当前时刻前48H(不满足则为当前时刻到入ICU时间)间CR最小值
        logger.info(f"DP cr LAB_CR_BASE_48H/LAB_CR_BASE_7D......")
        def get_min(df,ms_var,inicu_var,judge_var):
            min_cr = df[df[ms_var]<df[judge_var]]
            cr_cols = df.columns.tolist()
            if min_cr.empty:
    #             min_cr = pd.DataFrame(columns=cr_cols)
                min_cr = df.head(0)
                min_cr = min_cr.rename(columns={'LAB_CR':f'LAB_CR_BASE_{ms_var[-3:]}'})
            else:
                min_cr = min_cr.sort_values('LAB_CR')[['PATIENT_ID','SCHEDULED_TIME','LAB_CR']].groupby(
                                                        ['PATIENT_ID','SCHEDULED_TIME']
                                                        ).first(
                                                        ).reset_index(
                                                        ).rename(
                                                                columns={'LAB_CR':f'LAB_CR_BASE_{ms_var[-3:]}'}
                                                                )
            return min_cr
        min_cr_48h = get_min(
                            merge_cr,
                            'BE_48H',
                            'IN_ICU_DATETIME',
                            'REPORT_DTIME'
                            )[['PATIENT_ID','SCHEDULED_TIME','LAB_CR_BASE_48H']]
        min_cr_7d = get_min(
                            merge_cr,
                            'BE_7D',
                            'IN_ICU_DATETIME',
                            'REPORT_DTIME'
                            )[['PATIENT_ID','SCHEDULED_TIME','LAB_CR_BASE__7D']].rename(columns={'LAB_CR_BASE__7D':'LAB_CR_BASE_7D'})
        merge_recent = pd.merge(min_cr_df,recent_cr_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
        merge_48H = pd.merge(merge_recent,min_cr_48h,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
        final_cr_df = pd.merge(merge_48H,min_cr_7d,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
        final_cr_df.loc[
                    final_cr_df['BE_7D']<final_cr_df['IN_ICU_DATETIME'],
                    'LAB_CR_BASE_7D'
                    ] = final_cr_df.loc[
                                final_cr_df['BE_7D']<final_cr_df['IN_ICU_DATETIME'],
                                'LAB_CR_MIN_OR_IN_FIRST'
                                ]

        #提取患者尿量相关信息
        logger.info(f"DP URINE info......")
        glb_vital_signs = hist_df_dict['GLB_VITAL_SIGNS']
        glb_vital_signs = glb_vital_signs.loc[(glb_vital_signs['VITAL_TYPE'].notna()) &(glb_vital_signs['VITAL_TYPE'].str.contains('尿量|体重'))]
        glb_vital_signs.loc[((glb_vital_signs['VITAL_TYPE'] == '体重') & (glb_vital_signs['VITAL_VALUE'] == '0')),'VITAL_VALUE'] = None

        urine_df = glb_vital_signs.loc[glb_vital_signs.VITAL_TYPE == '尿量']
        urine_df = urine_df.drop('VITAL_TYPE',axis=1).rename(columns={'VITAL_VALUE':'URINE_24H'})
        merge_urine = pd.merge(final_cr_df,urine_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
        def get_sum(df,org_df,ms_var,inicu_var,judge_var,sum_cols):
            df.loc[df[ms_var]<df[inicu_var],ms_var] = df.loc[df[ms_var]<df[inicu_var],inicu_var]
            sum_df = df[df[judge_var]>df[ms_var]]
            if sum_df.empty:
                sum_df = org_df
                sum_df[sum_cols] = np.NaN
            else:
                sum_df = sum_df.groupby(
                                        ['PATIENT_ID','SCHEDULED_TIME']
                                        )[sum_cols].sum().reset_index()
                sum_df = pd.merge(org_df,sum_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
            return sum_df
        urine_24h = get_sum(merge_urine,final_cr_df,'BE_24H','IN_ICU_DATETIME','MEASURING_TIME','URINE_24H')

        #提取患者体重相关信息
        logger.info(f"DP WEIGHT info......")
        weight_df = glb_vital_signs.loc[glb_vital_signs.VITAL_TYPE == '体重']
        weight_df = weight_df.drop('VITAL_TYPE',axis=1).rename(columns={'VITAL_VALUE':'WEIGHT_RECENT'})
        weight_df = weight_df.sort_values(
                                            'MEASURING_TIME',ascending=False
                                            ).groupby(
                                                    ['PATIENT_ID','SCHEDULED_TIME']
                                                    ).first().reset_index().drop('MEASURING_TIME',axis=1)
        merge_weight = pd.merge(urine_24h,weight_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')

        #提取患者利尿剂相关信息
        logger.info(f"DP DIU info......")
        diu_df = hist_df_dict['GLB_DRUG_REC']
        diu_df = diu_df.loc[(diu_df['DRUG_NAME'].notna())&(diu_df['DRUG_NAME'].str.contains('呋塞米|托拉塞米'))]
        diu_df = diu_df.rename(columns={'DOSE_NUM':'DIU_24H'})

        merge_diu = pd.merge(merge_weight,diu_df,on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
        diu_24h = get_sum(merge_diu,merge_weight,'BE_24H','IN_ICU_DATETIME','DRUG_NURSE_DTIME','DIU_24H')

        diu_24h['IN_ICU_HOURS'] = (diu_24h['SCHEDULED_TIME'] - diu_24h['IN_ICU_DATETIME']).dt.total_seconds() / 3600.0

        diu_24h = diu_24h[final_cols]
        df_final = diu_24h.copy()
    else:
        df_final = pd.DataFrame(columns=final_cols)

    df_final = pd.merge(df_kafka_message[['PATIENT_ID','SCHEDULED_TIME']],df_final,left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    return df_final


def merge_aki_data(hist_df_dict,df_kafka_message):
    logger.info('merge aki diag data......')
    df_aki_diag_data = merge_aki_diag_data(hist_df_dict,df_kafka_message)
    logger.info(f'merge aki diag data length = {len(df_aki_diag_data)}')

    logger.info('merge aki pred data......')
    df_aki_pred_data = merge_aki_pred_data(hist_df_dict,df_kafka_message)
    logger.info(f'merge aki pred data length = {len(df_aki_pred_data)}')

    logger.info('merge aki diag & pred data......')
    df_final = pd.merge(df_aki_diag_data,df_aki_pred_data,
                        left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    df_final['SCHEDULED_TIME'] = df_final['SCHEDULED_TIME'].apply(lambda x:x.strftime('%Y-%m-%d %H:%M:%S'))
    logger.info(f'merge aki diag & pred data length = {len(df_final)}')
    
    return df_final

