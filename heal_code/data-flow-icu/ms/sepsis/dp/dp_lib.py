# -*- coding: utf-8 -*-
import re
import os
import datetime
import gc
import sys
import json
import numpy as np
import pandas as pd
from dateutil import tz
from config import config_cls
from sqlalchemy import create_engine
from loguru import logger

from hs_etl.extract import clean_df_meta, clean_df_range
from utils import load_all, load_patient_base, ids2query, TBL_NAME_MAP
#from sepsis.dp import (matchGcs, matchVent, matchFIO2, matchO2Method, matchO2flow, add_column, matchBp, matchMedicalRecords, matchCrrt, matchRate)
from sofa.dp.dp import dp_nearby_func, dp_worst_func
from sofa.inference.models import nearby_score, worst_score
# param :  df = dp_nearby_func(ids{df:pid,inhos_times}, others{all_param}, con):
# nearby_score(input_df: pd.DataFrame, pred_param_ids:List[List]=['PATIENT_ID']):
# 解析 json.load(RESULT)

import warnings
warnings.filterwarnings('ignore')

config = config_cls[os.getenv('ENV', 'default')]()


vital_signs_type_dict = {
    'RESPIRATORY_RATE':['呼吸'],
    'SPHYGMUS':['脉搏'],
    'HEART_RATE':['心率'],
    'TEMPERATURE':['体温'],
    'WEIGHT':['体重'],
    'IN_LIQUID':['入量'],
    'OUT_LIQUID':['出量']
}


icu_monitor_record_type_dict = {
    'DIASTOLIC_PRESSURE':['DIASTOLIC_PRESSURE'],
    'SYSTOLIC_PRESSURE':['SYSTOLIC_PRESSURE'],
    'SPO2':['SPO2']
    }


icu_nursing_record_dict = {
    'O2FLOW':['O2FLOW'],
    'PUPIL_LEFT':['PUPIL_LEFT'],
    'PUPIL_RIGHT':['PUPIL_RIGHT'],
    'GCS':['GCS'],
    'CVP':['CVP'],
    'VENT':['VENT'],
    #'WEIGHT':['WEIGHT'],
    #'HEIGHT':['HEIGHT'],
}


lab_item_bld_dict = {
    'LAB_AG'  : ['阴离子隙', '阴离子隙(AG)'],
    'LAB_ALT' : ['谷丙转氨酶', '谷丙转氨酶(ALT)'],
    'LAB_AST' : ['谷草转氨酶', '谷草转氨酶(AST)'],
    'LAB_ALB' : ['白蛋白','白蛋白(ALB)','白蛋白(EL-ALB)', '蛋白电泳-白蛋白','蛋白电泳-白蛋白(EL-ALB)','血白蛋白','血白蛋白(ALB)'],
    'LAB_BEB' : ['全血碱剩余', '全血碱剩余(BE)', '全血碱剩余(BEb)'],
    'LAB_BTMGLB' : ['β2微球蛋白'],
    'LAB_BUN' : ['尿素氮', '尿素氮(BUN)'],
    'LAB_CA' :  ['离子钙', '离子钙(iCa)'],
    'LAB_CK' : ['肌酸激酶'],
    'LAB_CK_MB' : ['肌酸激酶-MB', '肌酸激酶-MB(CK-MB)'],
    'LAB_CL' : ['氯', '氯(Cl)', '氯(Cl-)'],
    'LAB_CR' : ['肌酐', '肌酐(Cr)', '肌酐-M', '血肌酐'],
    'LAB_CRP' : ['C-反应蛋白', 'C-反应蛋白(CRP)', '超敏C-反应蛋白', '超敏C-反应蛋白(hs-CRP)', '高敏C-反应蛋白'],
    'LAB_CYC' : ['血清胱抑素C','血清胱抑素C(CystC)'],
    'LAB_D_DIMER' : ['D-二聚体','D-二聚体(D-D)'],
    'LAB_ESR' : ['红细胞沉降率', '红细胞沉降率(ESR)'],
    'LAB_FBG' : ['血浆纤维蛋白原','血浆纤维蛋白原(FBG)', '血浆纤维蛋白原(Fbg)'],
    'LAB_FIO2' : ['吸入氧浓度', '吸入氧浓度(FiO2)', '血氧浓度', '血氧浓度  (C-02)'],
    'LAB_GLO' : ['球蛋白','球蛋白(Glob)'],
    'LAB_GLU' : ['微量血糖(空腹)','微量血糖(空腹)(Glu-F)','空腹血糖','血糖'],
    'LAB_HCT' : ['红细胞压积', '红细胞压积(HCT)'],
    'LAB_HB' : ['血气血红蛋白', '血红蛋白', '血红蛋白  (Hb)', '血红蛋白(HGB)', '血红蛋白(Hb)', '血红蛋白F', '血红蛋白F(HbF)'],
    'LAB_K' : ['钾', '钾(K)', '钾(K+)'],
    'LAB_LAC' : ['乳酸', '乳酸(LAC)', '乳酸(干化学)', '全血乳酸', '全血乳酸(LAC)', '血乳酸'],
    'LAB_LDH' : ['乳酸脱氢酶', '乳酸脱氢酶(LDH)'],
    'LAB_L' : ['淋巴细胞百分比', '淋巴细胞百分比(CD45+)', '淋巴细胞百分比(LY)', '淋巴细胞百分比CD45+', '淋巴细胞百分比CD45+Lym'],
    'LAB_LYM' : ['淋巴细胞绝对值', '淋巴细胞绝对值(LY#)'],
    'LAB_MCH' : ['红细胞平均血红蛋白量','红细胞平均血红蛋白量(MCH)'],
    'LAB_MCV' : ['红细胞平均容积','红细胞平均容积(MCV)'],  
    'LAB_NA'  : ['钠', '钠(Na)', '钠(Na+)'],
    'LAB_NEA' : ['中性粒细胞绝对值', '中性粒细胞绝对值(NE#)', '中性粒细胞绝对值(NE)'],
    'LAB_NEP' : ['中性粒细胞百分比', '中性粒细胞百分比(NE)'],
    'LAB_NTPROBNP' : ['氨基端B型利钠肽原'],
    'LAB_PCT' : ['降钙素原', '降钙素原(PCT)'],
    'LAB_PCO2' : ['二氧化碳分压', '二氧化碳分压(PCO2)', '二氧化碳分压(pCO2)'],
    'LAB_TROP' : ['肌钙蛋白-I', '肌钙蛋白-I(Trop-I)', '肌钙蛋白-I(定量)', '肌钙蛋白-T'],
    'LAB_TCO2' : ['总二氧化碳', '总二氧化碳(TCO2)'],
    'LAB_PH' : ['血液酸碱度', '血液酸碱度  (PH)', '血液酸碱度(pH)','非呼吸因素酸碱度','非呼吸因素酸碱度(pHnr)'],
    'LAB_PT' : ['凝血酶原时间', '凝血酶原时间(PT)'],
    'LAB_APTT' : ['部分凝血活酶时间(APTT)','活化部分凝血活酶时间','部分凝血活酶时间(APTT)'],
    'LAB_INR' : ['PT国际标准化比率', 'PT国际标准化比率(INR)', '国际标准化比率'],
    'LAB_PLT' : ['血小板计数', '血小板计数(PLT)'],
    'LAB_PAO2' : ['氧分压', '氧分压      (PO2)', '氧分压      (pO2)', '氧分压(PO2)'],
    'LAB_PO2T' : ['校正氧分压', '校正氧分压      (PO2t)', '校正氧分压 (PO2t)'],   
    'LAB_RBC' : ['红细胞计数','红细胞计数(RBC)'],
    'LAB_RBP' : ['视黄醇结合蛋白','视黄醇结合蛋白(RBP)'], 
    'LAB_HCO3': ['标准碳酸氢根浓度', '标准碳酸氢根浓度(SB)'],
    'LAB_TBIL' : ['总胆红素','总胆红素(TBIL)'],
    'LAB_IBIL' : ['间接胆红素', '间接胆红素(IBIL)', '间接胆红素(UCB)'],
    'LAB_DBIL' : ['直接胆红素', '直接胆红素(DBIL)'],
    'LAB_UA' : ['尿酸'],
    'LAB_WBC' : ['白细胞计数','白细胞计数(WBC)'],
    'LAB_PALB' : ['前白蛋白', '前白蛋白(PAlb)'],
    'LAB_PCO2t' : ['校正二氧化碳分压', '校正二氧化碳分压(PCO2t)'],
    'LAB_PHT' : ['校正血液酸碱度', '校正血液酸碱度  (PHt)', '校正血液酸碱度  (pHt)'],
    'LAB_SO2' : ['血氧饱和度', '血氧饱和度(S02)', '血氧饱和度(Sat.02)'],
    'LAB_BNP' : ['B型利钠肽', 'B型利钠肽(BNP)'],
    'LAB_PBNP' : ['B型脑钠肽前体'],
    'LAB_A/G' : ['白蛋白/球蛋白', '白蛋白/球蛋白(A/G)', '蛋白电泳-白蛋白/球蛋白'],
    'LAB_PTP' : ['凝血酶原时间活动度', '凝血酶原时间活动度(PT)'],
    'LAB_AB' : ['实际碳酸氢根浓度', '实际碳酸氢根浓度(AB)']
    }

lab_item_uri_dict = {
    'LAB_KLG': ['管型','管型(Cast)', '管型(cast)'],
    'LAB_UTRF': ['尿转铁蛋白','尿转铁蛋白(U-TRF)'],
    'LAB_Uα1MG': ['尿α1微球蛋白','尿α1微球蛋白(U-α1MG)', '尿a1微球蛋白', '尿ａ1微球蛋白'],
    'LAB_UMA': ['尿微量白蛋白','尿微量白蛋白(U-MA)']
    }

lab_item_IgM_dict = {
    'LAB_IGM': ['LAB_IGM']
    }



#   ICU出入表
def load_patient_ICU_INOUT_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_INOUT_INFO(df):
    cols = ['PATIENT_ID','INHOS_TIMES','DEPT_CODE_FROM','DEPT_NAME_FROM','DEPT_CODE_TO','DEPT_NAME_TO','BED_NO','IN_ICU_DATETIME']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    df_clean = df_clean[(~df_clean['BED_NO'].str.contains('出院')) | (~df_clean['BED_NO'].str.contains('走'))]
    df_clean = df_clean.sort_values(['IN_ICU_DATETIME'], ascending=False).groupby(['PATIENT_ID']).head(1)
    for col in ['IN_ICU_DATETIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean




#   入院表
def load_patient_GLB_IN_HOS_INFO(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_IN_HOS_INFO(df):
    cols = ['PATIENT_ID','INP_ID','AGE','SEX_CODE','BIRTH_DATE','INHOS_DTIME','HEIGHT','INHOS_DIAG_NAME'] # INHOS_TIMES
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    df_clean = df_clean.sort_values(['PATIENT_ID','INP_ID'], ascending=False).groupby(['PATIENT_ID','INP_ID']).head(1)
    for col in ['INHOS_DTIME', 'BIRTH_DATE']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean

def preprocess_GLB_IN_HOS_INFO(df):   
    df['IS_EMERGENCY'] = 0
    df['DIAGNOSIS'] = None
    df['DRINK_HIS'] = None
    df['SMOKE_HIS'] = None
    df['DIABETES_HIS'] = None
    df['HYPERTENSION_HIS'] = None
    return df




#   药物信息表
def load_patient_GLB_DRUG_REC(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_DRUG_REC(df):
    cols = ['PATIENT_ID','DRUG_DTIME','DRUG_NAME','DOSE_NUM','DRUG_ADMINISTRATION',]
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    for col in ['DRUG_DTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean

def preprocess_GLB_DRUG_REC(df):   
    ###过滤用药方式
    in_DRUG_ADMINISTRATION  = ["副药","静滴","微泵静推(免费)","口服","术晨口服","微泵静推维持","肌肉注射","皮下注射",\
                               "静脉注射（10ML）","肌肉注射(免)","微泵静推","静推", "静脉注射","静滴免费","配置领药",\
                               "微泵免费","静脉注射免","静脉输液"]
    df_admin = df.loc[df['DRUG_ADMINISTRATION'].isin(in_DRUG_ADMINISTRATION)]
    
    ###过滤用药名称：分为2种，一种为对应名称固定，另一种匹配名称但要去除脏数据
    # 第一种，药物名称固定
    in_DRUG_NAME = ['复方新诺明','阿米卡星','氨曲南','利福平','克霉唑','替考拉宁','利奈唑胺','氨曲南(ATM)','阿米卡星(AMK)',\
                    '复方新诺明(SXT)','替考拉宁(TEC)','利奈唑胺(LNZ)','利福平(RIF)','5-氟胞嘧啶','特比奈芬']
    df_drug_equal = df_admin.loc[df['DRUG_NAME'].isin(in_DRUG_NAME)]
    # 第二种，药物名称不固定，进行匹配并过滤
    like_DRUG_NAME = ['头孢' ,'霉素' ,'沙星' ,'西林' ,'环素' ,'菌素' ,'培南' ,'康唑' ,'呋喃']
    like_DRUG_NAME_str =  '|'.join(like_DRUG_NAME)
    df_drug_like = df_admin[df_admin['DRUG_NAME'].str.contains(like_DRUG_NAME_str)]
    not_in_like_DRUG_NAME = ['(典必殊液)妥布霉素地塞米松滴眼液','复方庆大霉素膜','盐酸金霉素眼膏(北京)',\
                             '盐酸金霉素眼膏（北京）', '红霉素软膏','金霉素软膏','(泰利必妥)氧氟沙星滴眼液',\
                             '(益富清)曲安奈德益康唑乳膏','呋喃硫胺片']   
    df_drug_like = df_drug_like[~df_drug_like['DRUG_NAME'].isin(not_in_like_DRUG_NAME)]
    ###合并
    df = pd.concat([df_drug_equal,df_drug_like])
    return df





#   微生物信息表
def load_patient_GLB_LAB_LARDRU(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_LARDRU(df):
    cols = ['PATIENT_ID','SAMPLE','TEST_DTIME','BACTERIA_NAME']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    df_clean = df_clean[(df_clean['TEST_DTIME'].notna())&(df_clean['BACTERIA_NAME'].notna())]
    df_clean.rename(columns={'TEST_DTIME':'LARDRU_DTIME'},inplace=True)
    return df_clean




#   ICU监控信息表
def load_patient_ICU_MONITOR_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_MONITOR_RECORD(df):
    cols = ['PATIENT_ID','MONITOR_TIME','MONITOR_TYPE','MONITOR_VALUE']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    for col in ['MONITOR_TIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean

def preprocess_ICU_MONITOR_RECORD(df): 
    df_xueya_low = df.loc[df['MONITOR_TYPE']=='BP']
    df_xueya_low['MONITOR_VALUE'] = df_xueya_low['MONITOR_VALUE'].apply(lambda x : str(x).split('/')[-1]) #低
    df_xueya_low['MONITOR_TYPE'] = 'DIASTOLIC_PRESSURE' 
    if len(df_xueya_low) > 0:
        df = pd.concat([df, df_xueya_low])
    df.loc[df['MONITOR_TYPE']=='BP','MONITOR_VALUE']=df.loc[df['MONITOR_TYPE']=='BP']['MONITOR_VALUE'].apply(lambda x : str(x).split('/')[0])#高
    df.loc[df['MONITOR_TYPE']=='BP','MONITOR_TYPE']='SYSTOLIC_PRESSURE'
    return df




#   护理记录表
def load_patient_ICU_NURSING_RECORD(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_ICU_NURSING_RECORD(df):
    cols = ['PATIENT_ID','NURSING_STARTTIME','NURSING_ENDTIME','NURSING_DESC']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    for col in ['NURSING_STARTTIME','NURSING_ENDTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean

def preprocess_ICU_NURSING_RECORD(df):
    def matchCrrt(x):
        if x == x and x is not None:
            if 'CRRT' in x:
                return '1'
            return None
        return None
    df['CRRT'] = df['NURSING_DESC'].apply(matchCrrt)
    
  
    def matchVent(x):
        if x == x and x is not None:
            if '机械通气' in x:
                return '1'
            return None
        return None
    df['VENT'] = df['NURSING_DESC'].apply(matchCrrt)

    def matchO2flow(x):
        if x == x and x is not None:
            param_lst = x.split(';')
            for param in param_lst:
                if param.startswith('吸氧评估:'):
                    sub_param_list = param[5:].split(',')
                    for sub_param in sub_param_list:
                        if sub_param.startswith('给氧流量:'):
                            result = re.findall(r'([0-9]+)',sub_param)
                            if len(result) > 0 :
                                return float(result[0])
        return np.nan
    df['O2FLOW'] = df['NURSING_DESC'].apply(matchO2flow)

    def matchGcs(x):
        if x == x and x is not None:
            result = re.findall(r'GCS评分:([0-9]+)',x)
            if len(result) > 0:
                gcs = float(result[0])
                return gcs
        return np.NaN
    df['GCS'] = df['NURSING_DESC'].apply(matchGcs)

    def matchPupil(x, pos):
        if x == x and x is not None:
            result = re.findall(r'瞳孔.{1,30}%s:.{1,6}直径:([0-9]+\.?[0-9]?)mm' % pos,x)
            if len(result) > 0 and len(result[0]) > 0:
                return float(result[0])
            return np.NaN
        return np.NaN
    df['PUPIL_LEFT']  = df['NURSING_DESC'].apply(lambda x : matchPupil(x, '左'))
    df['PUPIL_RIGHT'] = df['NURSING_DESC'].apply(lambda x : matchPupil(x, '右'))
    
    def matchCVP(x):
        if x == x and x is not None:
            try:
                result = re.findall(r'CVP\(ICU\):(.*?)mmHg',x)
                if len(result) > 0:
                    return float(result[0])
            except:
                return np.NaN    
        return np.NaN
    df['CVP'] = df['NURSING_DESC'].apply(matchCVP)

    def matchHeight(x):
        if x == x and x is not None:
            try:
                result = re.findall(r'身高:(.*?)cm',x)
                if len(result) > 0:
                    return float(result[0])
            except:
                return np.NaN
        return np.NaN 
    df['HEIGHT'] = df['NURSING_DESC'].apply(matchHeight)


    def matchWeight(x):
        if x == x and x is not None:
            try:
                result = re.findall(r'体重:(.*?)kg',x)
                if len(result) > 0:
                    return float(result[0])
            except:
                return np.NaN
        return np.NaN 
    df['WEIGHT'] = df['NURSING_DESC'].apply(matchWeight)
    
    df_nurse = pd.DataFrame()
    for key in ['CRRT', 'VENT', 'O2FLOW', 'GCS', 'PUPIL_LEFT', 'PUPIL_RIGHT', 'CVP', 'HEIGHT', 'WEIGHT']:
        nurse_info = df.loc[df[key].notna()]
        nurse_info['NURSING_TYPE'] = key
        nurse_info['NURSING_VALUE'] = nurse_info[key]
        cols = ['PATIENT_ID', 'NURSING_ENDTIME', 'NURSING_TYPE','NURSING_VALUE']
        nurse_info = nurse_info.loc[:,cols]
        df_nurse = pd.concat([df_nurse, nurse_info])
    return df_nurse




#   生命体征表
def load_patient_GLB_VITAL_SIGNS(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_VITAL_SIGNS(df):
    cols = ['PATIENT_ID','MEASURING_TIME','VITAL_TYPE','VITAL_VALUE']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    for col in ['MEASURING_TIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean




#   检验明细表
def load_patient_GLB_LAB_DETAIL_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_DETAIL_RESULT(df):
    cols = ['PATIENT_ID','REPORT_NO','ITEM_CODE','ITEM_NAME','LAB_VALUE','LAB_RESULT','SAMP_TYPE_NAME'] # INHOS_TIMES
    df_loc = df.loc[:, cols]
    df_loc = df_loc[df_loc['ITEM_NAME'].notna()]
    df_clean = df_loc.drop_duplicates()
    return df_clean

#   检验主表
def load_patient_GLB_LAB_RESULT(ids, conn, table_name):
    return load_patient_base(ids, conn, table_name)

def cl_GLB_LAB_RESULT(df):
    cols = ['REPORT_NO','SEND_DTIME','GET_DTIME','TEST_DTIME','REPORT_DTIME','TEST_NAME']
    df_loc = df.loc[:, cols]
    df_clean = df_loc.drop_duplicates()
    for col in ['REPORT_DTIME']:
        df_clean[col] = pd.to_datetime(df_clean[col].tolist(), errors='coerce', utc=False)
    return df_clean

def preprocess_GLB_LAB_INFO(df, lab_type='BLD'):   
    if lab_type == 'BLD':
        result = df.loc[(df['SAMP_TYPE_NAME'].str.contains('血')) & (df['TEST_NAME'].str.contains('常规|血气|凝血|生化'))]  
    elif lab_type == 'URI':
        result = df.loc[(df['SAMP_TYPE_NAME'] == '尿液') & (df['TEST_NAME'].str.contains('常规|沉渣|肾功能'))]
    elif lab_type == 'IgM':
        df = df[df['ITEM_NAME'].notna()]
        df = df.loc[(df['ITEM_NAME'].str.contains('IgM'))]
        not_igm_list = ['IgM型M蛋白','IgM抗体(基底膜带)','IgM抗体(棘细胞间)','乙型肝炎核心抗体(HBc-IgM)','乙型肝炎核心抗体IgM',\
                        '乙肝核心IgM定量','乙肝核心IgM定量(HBcAb-IgM)','乙肝核心抗体IgM定量','免疫分型IgM','免疫固定分型IgM',\
                        '免疫球蛋白M(IgM)','戊型肝炎抗体(HEV-IgM)','戊型肝炎抗体-IgM','戊型肝炎抗体IgM','抗β2-糖蛋白Ⅰ-IgM',\
                        '抗β2-糖蛋白ⅠIgM','抗心磷脂抗体-IgM','抗心磷脂抗体IgM']
        df = df[~df['ITEM_NAME'].isin(not_igm_list)]
        df.loc[(df['LAB_RESULT']=='-')|(df['LAB_RESULT']=='h'),'ITEM_NAME'] ='LAB_IGM'
        df.loc[(df['ITEM_NAME']=='LAB_IGM'),'LAB_VALUE'] ='阳性'
        result= df.copy()
    else:
        result = df            
    return result



#   时间筛选
def filter_time_series_data(df,ms_var,before_hours=168,after_hours=0):
    df_filter = df.loc[((df['SCHEDULED_TIME'] - datetime.timedelta(hours=before_hours)) < df[ms_var]) & 
                       ((df['SCHEDULED_TIME'] + datetime.timedelta(hours=after_hours )) > df[ms_var])]
    return df_filter



# 列模式的数据汇总
def concat_time_series_data(df, key_field, value_field, return_field):
    #形成dict
    def get_dict_str(row, k, v):
        result = {}
        result[str(row[k])] = row[v]
        return  json.dumps(result)  
    df[return_field] = df.apply(lambda x : get_dict_str(x, key_field, value_field),axis=1)

    def concat_drug_name(x):
        return x.tolist()
    df_final = df.groupby(['PATIENT_ID','SCHEDULED_TIME']).agg({return_field: concat_drug_name }).reset_index()
    return df_final



# 行转列模式的数据数据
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


# 解析sofa api 返回值
def preprocess_SOFA_API_RESULT(df):
    #解析result字段
    if len(df)>0:
        def func_sofa_result(model_result_json):
            try:
                param_dict = json.loads(model_result_json)
                print(param_dict)
                ser = pd.Series({param:param_dict[param] for param in param_dict.keys()})
            except:
                ser = pd.Series({"PATIENT_ID":None, "SCHEDULED_TIME":pd.NaT, "SOFA_SCORE_WORST":np.NaN, 'SOFA_ASSESS_TIME':pd.NaT})
            return ser
        df_model_result = df['RESULT'].apply(func_sofa_result)
        print(df_model_result)
        common_cols = ['PATIENT_ID','SCHEDULED_TIME','SOFA_ASSESS_TIME']
        score_cols = ['COAGULATION_SCORE_WORST','LIVER_SCORE_WORST','RENAL_SCORE_WORST',
                      'CNS_SCORE_WORST','CARDIOVASCULAR_SCORE_WORST','RESPIRATION_SCORE_WORST']
        be_cal_cols = common_cols + score_cols
        df_sofa = df_model_result[be_cal_cols]
        df_sofa = df_sofa.replace(-1,0)
        cal_str = '+'.join(score_cols)
        df_sofa.eval(f'''SOFA_SCORE_WORST={cal_str}''',inplace=True)
        af_cal_cols = common_cols + ['SOFA_SCORE_WORST']
        df_sofa = df_sofa[af_cal_cols]
        df_sofa.rename(columns={'SOFA_SCORE_WORST': 'SOFA_24H','SOFA_ASSESS_TIME': 'SOFA_DTIME'},inplace=True)
        df_sofa['SCHEDULED_TIME'] = pd.to_datetime(df_sofa['SCHEDULED_TIME'].tolist(), errors='coerce', utc=False)
    else:
       df_sofa = pd.DataFrame({"PATIENT_ID":[None], "SCHEDULED_TIME":[pd.NaT], "SOFA_24H":[np.NaN], 'SOFA_DTIME':[pd.NaT]})
    return df_sofa


def merge_data(hist_df_dict, kafka_message):
    # 考虑一批消息里面可能存在一个患者有两个不同预测时刻的message,提取数据以PATIENT_ID、SCHEDULED_TIME作为业务主键 
    df_patient_info = kafka_message[['PATIENT_ID','SCHEDULED_TIME']]
    df_patient_info['SCHEDULED_TIME'] = pd.to_datetime(df_patient_info['SCHEDULED_TIME'].tolist(), errors='coerce', utc=False)
    logger.info(f"DP kafka messages length={len(df_patient_info)}")

    #0. sofa信息
    df_sofa = preprocess_SOFA_API_RESULT(hist_df_dict['SOFA_DATA'])
    logger.info(f"DP sofa_api length={len(df_sofa)}")

    #1.入院信息
    df_in_hos_info_data = preprocess_GLB_IN_HOS_INFO(hist_df_dict['GLB_IN_HOS_INFO']) #填补字段
    df_glb_in_hos_info = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], df_in_hos_info_data, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    logger.info(f"DP df_glb_in_hos_info length={len(df_glb_in_hos_info)}")

    #2.ICU入出信息
    df_icu_inout_info = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], hist_df_dict['ICU_INOUT_INFO'], left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    logger.info(f"DP icu_inout_info length={len(df_icu_inout_info)}")

    #3.用药信息
    df_drug_data = preprocess_GLB_DRUG_REC(hist_df_dict['GLB_DRUG_REC']) # 过滤药物
    df_glb_drug_rec = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], df_drug_data, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='inner')
    if len(df_glb_drug_rec)>0:
        df_glb_drug_rec = concat_time_series_data(df_glb_drug_rec,'DRUG_DTIME','DRUG_NAME', 'DRUG_DTIME_NAME')
    else:
        df_glb_drug_rec = df_patient_info.head(0)
        df_glb_drug_rec['DRUG_DTIME_NAME'] = None
    logger.info(f"DP df_glb_drug_rec length={len(df_glb_drug_rec)}")

    #4.微生物信息
    df_glb_lardru_rec = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], hist_df_dict['GLB_LAB_LARDRU'], left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='inner')
    if len(df_glb_lardru_rec)>0:
        df_glb_lardru_rec = concat_time_series_data(df_glb_lardru_rec,'LARDRU_DTIME','BACTERIA_NAME', 'LARDRU_DTIME_NAME')
    else:
        df_glb_lardru_rec = df_patient_info.head(0)
        df_glb_lardru_rec['LARDRU_DTIME_NAME'] = None
    logger.info(f"DP df_glb_lardru_rec length={len(df_glb_lardru_rec)}")

    #5.生命体征信息
    df_glb_vital_signs = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], hist_df_dict['GLB_VITAL_SIGNS'], left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    df_glb_vital_signs = filter_time_series_data(df_glb_vital_signs, ms_var='MEASURING_TIME', before_hours=24)        
    df_glb_vital_signs = extract_time_series_data(df_glb_vital_signs,'MEASURING_TIME','VITAL_TYPE','VITAL_VALUE',vital_signs_type_dict)
    logger.info(f"DP df_glb_vital_signs length={len(df_glb_vital_signs)}")
    
    #6.ICU监控信息 
    df_monitor_record_data = preprocess_ICU_MONITOR_RECORD(hist_df_dict['ICU_MONITOR_RECORD']) #拆分血压
    df_icu_monitor_record = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], df_monitor_record_data, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    df_icu_monitor_record = filter_time_series_data(df_icu_monitor_record, ms_var='MONITOR_TIME', before_hours=24)
    df_icu_monitor_record = extract_time_series_data(df_icu_monitor_record,'MONITOR_TIME','MONITOR_TYPE','MONITOR_VALUE',icu_monitor_record_type_dict)
    logger.info(f"DP df_icu_monitor_record length={len(df_icu_monitor_record)}")

    #7.ICU护理信息  ok
    df_nursing_record_data = preprocess_ICU_NURSING_RECORD(hist_df_dict['ICU_NURSING_RECORD']) #提取CRRT等指标
    df_icu_nursing_record = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], df_nursing_record_data, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    df_icu_nursing_record = filter_time_series_data(df_icu_nursing_record, ms_var='NURSING_ENDTIME', before_hours=24)       
    df_icu_nursing_record = extract_time_series_data(df_icu_nursing_record,'NURSING_ENDTIME','NURSING_TYPE','NURSING_VALUE',icu_nursing_record_dict)
    logger.info(f"DP df_icu_nursing_record length={len(df_icu_nursing_record)}")

    #8.检验信息
    df_glb_lab_info = pd.merge(hist_df_dict['GLB_LAB_DETAIL_RESULT'], hist_df_dict['GLB_LAB_RESULT'], left_on=['REPORT_NO'], right_on=['REPORT_NO'], how='left')
    df_glb_lab_info = pd.merge(df_patient_info[['PATIENT_ID','SCHEDULED_TIME']], df_glb_lab_info, left_on=['PATIENT_ID'], right_on=['PATIENT_ID'], how='left')
    df_glb_lab_info = filter_time_series_data(df_glb_lab_info, ms_var='REPORT_DTIME', before_hours=24) 
    #8.1 检验血
    df_glb_lab_info_bld = preprocess_GLB_LAB_INFO(df_glb_lab_info,lab_type='BLD')
    df_glb_lab_info_bld = extract_time_series_data(df_glb_lab_info_bld,'REPORT_DTIME','ITEM_NAME','LAB_VALUE',lab_item_bld_dict)
    logger.info(f"DP df_glb_lab_info_bld length={len(df_glb_lab_info_bld)}")
    #8.2 检验尿
    df_glb_lab_info_uri = preprocess_GLB_LAB_INFO(df_glb_lab_info,lab_type='URI')
    df_glb_lab_info_uri = extract_time_series_data(df_glb_lab_info_uri,'REPORT_DTIME','ITEM_NAME','LAB_VALUE',lab_item_uri_dict)
    logger.info(f"DP df_glb_lab_info_uri length={len(df_glb_lab_info_uri)}")
    #8.3 IgM
    df_glb_lab_info_IgM = preprocess_GLB_LAB_INFO(df_glb_lab_info,lab_type='IgM')
    df_glb_lab_info_IgM = extract_time_series_data(df_glb_lab_info_IgM,'REPORT_DTIME','ITEM_NAME','LAB_VALUE',lab_item_IgM_dict)
    logger.info(f"DP df_glb_lab_info_IgM length={len(df_glb_lab_info_IgM)}")


    # 聚合最终结果
    df_final = pd.merge(df_patient_info, df_sofa, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_in_hos_info, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_icu_inout_info, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_drug_rec, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_lardru_rec, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_vital_signs, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_icu_monitor_record, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_icu_nursing_record, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_lab_info_bld, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_lab_info_uri, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')
    df_final = pd.merge(df_final, df_glb_lab_info_IgM, on=['PATIENT_ID','SCHEDULED_TIME'], how='left')

    logger.info(f"DP df_final length={len(df_final)}")

    # 额外指标处理
    def matchYear(x):
        try:
            year = int(x.days / 365)
            year = float(year)
        except:
            year = np.nan
        return year
    def matchHour(x):
        try:
            hour = int(x.days * 24)
            hour = float(hour)
        except:
            hour = np.nan
        return hour

    if len(df_final) > 0:
        df_final['IN_HOS_HOURS'] = (df_final['SCHEDULED_TIME'] - df_final['INHOS_DTIME']).dt.total_seconds() / 3600.0
        df_final['IN_ICU_HOURS'] = (df_final['SCHEDULED_TIME'] - df_final['IN_ICU_DATETIME']).dt.total_seconds() / 3600.0
    else:
        df_final['IN_HOS_HOURS'] = np.nan
        df_final['IN_HOS_HOURS'] = np.nan
    df_final['SCHEDULED_TIME'] = df_final['SCHEDULED_TIME'].apply(lambda x:x.strftime('%Y-%m-%d %H:%M:%S'))
    return df_final
