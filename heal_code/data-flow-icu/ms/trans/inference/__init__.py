import os
from joblib import load
import functools
from trans.inference.feats_transform import *
# from inference.feats_eng import PreProcessing
# from inference.models import RandomForestClassifier, pred_func

INFERENCE_DIR = os.path.dirname(__file__)
# mustbe_vars = ['OP_NAME', 'BE_LAB_HB', 'AGE', 'SEX_CODE']
MUSTBE_VARS_MAPPING = {'OP_NAME':{'table':'手术申请表', 'disig':'手术名称'},
                       'BE_LAB_HB':{'table':'实验室检查血常规', 'disig':'血红蛋白'},
                       'AGE':{'table':'基本信息表', 'disig':'年龄'},
                       'SEX_CODE':{'table':'基本信息', 'disig':'性别'}
                       }
def load_model(modle_dir):
    'load predictive model'
    return load(modle_dir)

# transfusion ai models
@functools.lru_cache(maxsize=2^10)
def load_data(model_dir):
    return joblib.load(model_dir)

from sklearn.externals import joblib
REC_HB= 90 # 现在是按指南定义出的术后Hb达到90， 之前按年龄评估出的术后HB是301的意见，不是指南
UNIT = 150

# model_conf = 
SEX_AGE_DF = load_data(f"{INFERENCE_DIR}/models/hb_sex_age.pkl")
def load_pipe():
    info_dict = load_data(f"{INFERENCE_DIR}/models/GetModelsInfo.pkl")
    return info_dict


##血红蛋白经验值,中位数
def hb_equals(sex,min_age,max_age,df):
    df_hb = df.copy()
    df_hb = df_hb[(df_hb['age']>min_age)&(df_hb['age']<=max_age)]       
    if str(sex) in ['男', '1']:        
        df_male = df_hb[df_hb['sex']==sex]
        median  = df_male['blood5_target'].quantile(0.5)             
    elif str(sex) in ['女', '2']:       
        df_male = df_hb[df_hb['sex']==sex]
        median  = df_male['blood5_target'].quantile(0.5)          
    else:
        median  = df_hb['blood5_target'].quantile(0.5) 
    return median

def hb_empirical_cal(sex,age,df):
    
    if age>0 and age<=10:
        min_age = 0
        max_age = 10        
        hb = hb_equals(sex,min_age,max_age,df)
                 
    elif age>10 and age <=20:
        min_age = 10
        max_age = 20        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>20 and age<=30:
        min_age = 20
        max_age = 30        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>30 and age<=40:
        min_age = 30
        max_age = 40        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>40 and age <=50:
        min_age = 40
        max_age = 50        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>50 and age<=60:
        min_age = 50
        max_age = 60        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>60 and age<=70:
        min_age = 60
        max_age = 70        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>70 and age<=80:
        min_age = 70
        max_age = 80        
        hb = hb_equals(sex,min_age,max_age,df)
    elif age>80:
        min_age = 80
        max_age = 120        
        hb = hb_equals(sex,min_age,max_age,df)
    else:
        df_hb = df.copy()
        if str(sex) in ['男', '1']:        
            df_male = df_hb[df_hb['sex']==sex]
            hb  = df_male['blood5_target'].quantile(0.5)             
        elif str(sex) in ['女', '2']:       
            df_male = df_hb[df_hb['sex']==sex]
            hb  = df_male['blood5_target'].quantile(0.5)          
        else:
            hb  = df_hb['blood5_target'].quantile(0.5) 
         
    return hb

def hb_ideal_cal(age):
    if age>0 and age<=15:
        hb = 120
    elif age>15 and age<=60:
        hb = 90
    else:
        hb = 100
    return hb
from trans.inference.models import pred_func
from trans.inference.after_op_models import pred_after_func