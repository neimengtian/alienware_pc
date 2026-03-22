import os
import re
import time
import json
import numpy as np
import pandas as pd

from sklearn import linear_model
from sklearn.externals.joblib import load
from loguru import logger 
INFERENCE_DIR = os.path.dirname(__file__)
MUSTBE_VARS_MAPPING = {}

def data_clean(x):
    if x!=x:
        return np.nan
    try:
        return float(x)
    except:
        return np.nan
    

def time_to_stamp(t):
    try:
        #将字符串时间转换为时间数组 
        timeStruct = time.strptime(t, "%Y-%m-%d %H:%M:%S") 
        #转换为时间戳: 
        timeStamp = int(time.mktime(timeStruct)) 
        return timeStamp
    except:
        return np.nan
    

def stamp_to_time(timestamp):
    #转换成localtime
    time_local = time.localtime(timestamp)
    #转换成新的时间格式(2016-05-05 20:28:54)
    dt = time.strftime("%Y-%m-%d %H:%M:%S",time_local)
    return dt


def json_to_df(x, value_to_float=True):
    if x!=x or x is None:
        return pd.DataFrame([], columns=['TIME','VALUE'])
    df = [eval(x_i) for x_i in x]
    df = [list(x_i.items())[0] for x_i in df]
    df = pd.DataFrame(df, columns=['TIME', 'VALUE'])
    
    if value_to_float:
        df['VALUE'] = df['VALUE'].apply(data_clean)
    df['TIME'] = df['TIME'].apply(time_to_stamp)
    df = (
        df
        .dropna()
        .sort_values('TIME', ascending=True)
        .reset_index(drop=True)
    )
    return df


def to_win_feature(base):
    if len(base)==0:
        return [np.nan] * 6
    x = base['VALUE']
    clf = linear_model.LinearRegression() 
    clf.fit(np.reshape(base['TIME'].values / 3600,[-1,1]), base['VALUE'].values)     
    return [len(x), x.max(), x.min(), x.mean(), x.std(), clf.coef_[0]]
    

def get_infection_time(x):
    def time_is_infected(t, data, interval):
        if len(data.query('TIME>=%d & TIME <=%d' % (t, t+interval * 3600)))>0:
            return True
        else:
            return False
    drug = json_to_df(x['DRUG_DTIME_NAME'], False)
    drug = drug.drop_duplicates(subset=['TIME'], keep='first').reset_index(drop=True)
    lardru = json_to_df(x['LARDRU_DTIME_NAME'], False)
    lardru = lardru.drop_duplicates(subset=['TIME'], keep='first').reset_index(drop=True)
    if len(drug) * len(lardru) == 0:
        return []
    infection_time = [t for t in drug['TIME'] if time_is_infected(t, lardru, 24)] + [t for t in lardru['TIME'] if time_is_infected(t, drug, 72)]
    return infection_time


def test_data_proce(df, base_col, onehot_col, key_word, last_col, win_col):
    features = base_col
    df[base_col] = df[base_col].astype('float')
    for col in last_col:
        if col.find('_4H')>-1:
            new_col = '%s_LAST' % col[:col.find('_4H')]
        else:
            new_col = '%s_LAST' % col
        logger.info('Processing %s ...' % col)
        df[new_col] = df[col].apply(json_to_df).apply(lambda x : x['VALUE'].values[-1] if len(x)>0 else np.nan)
        features.append(new_col)
    for key in key_word:
        features.append('diag_%s' % key)
        df['diag_%s' % key] = (df[onehot_col].str.find(key)>-1).astype(float)
    features = features + ['MEAN_PRESSURE', 'ShockIndex', 'BilRate', 'BUN/CR', 'P/F', 'NLP','BMI']
    df['MEAN_PRESSURE'] = 1/3*df['SYSTOLIC_PRESSURE_LAST'] + 2/3*df['DIASTOLIC_PRESSURE_LAST']
    df['ShockIndex'] = df['HEART_RATE_LAST'] / df['SYSTOLIC_PRESSURE_LAST']
    df['BilRate'] = df['LAB_IBIL_LAST'] / df['LAB_TBIL_LAST']
    df['BUN/CR'] = df['LAB_BUN_LAST']/df['LAB_CR_LAST']
    df['P/F'] = df['LAB_PAO2_LAST'] / df['LAB_FIO2_LAST']
    df['NLP'] = df['LAB_NEA_LAST'] / df['LAB_LYM_LAST']
    df.loc[np.isinf(df['NLP']), 'NLP'] = np.nan
    df['BMI'] = df['WEIGHT_LAST'] / df['HEIGHT'] / df['HEIGHT']
    for col in win_col:
        new_col = col[:col.find('_4H')] if col.find('_4H')>-1 else col
        new_feas = ['%s_win_count' % new_col, '%s_win_max' % new_col, 
                     '%s_win_min' % new_col,'%s_win_mean' % new_col,
                    '%s_win_std' % new_col,
                    '%s_win_slope' % new_col]
        features = features + new_feas
        tmp = df[col].apply(json_to_df).apply(to_win_feature)
        for i, fea in enumerate(new_feas):
            df[fea] = np.array([x[i] for x in tmp])
    return df, features


from sepsis.inference.models import sepsis_model_func
