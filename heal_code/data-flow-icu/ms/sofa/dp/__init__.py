import pandas as pd
import numpy as np
import re

def add_column(df, cols):
    for col in cols:
        if 'TIME' in col:
            df[col] = pd.NaT
        else:
            df[col] = np.NaN
    return df

def match_worst_dtime(df1, df2, grp_var, dtime_var, val_var):
    result = df1[grp_var]
    for val in val_var:
        df2 = df2.rename(columns={val:val.lower()})
    df = pd.merge(df1, df2, on=grp_var, how='left')
    for val in val_var:
        tmp = df[grp_var + [val, val.lower(), f'{val}_{dtime_var}']]
        tmp = tmp[tmp[val]==tmp[val.lower()]]
        tmp = tmp.sort_values(grp_var + [f'{val}_{dtime_var}'], ascending=False).groupby(grp_var).head(1)
        tmp = tmp[grp_var + [val, f'{val}_{dtime_var}']]
        result = pd.merge(result, tmp, on=grp_var, how='left')
    return result

def match_value_dtime(df1, df2, grp_var, dtime_var, val_var):
    for val in val_var:
        df2 = df2.rename(columns={val:val.lower()})
    df = pd.merge(df1, df2, on=grp_var, how='left')
    result = df1[grp_var]
    for val in val_var:
        tmp = df[grp_var + [val, val.lower(), dtime_var]]
        tmp = tmp[tmp[val]==tmp[val.lower()]]
        tmp = tmp.sort_values(grp_var + [dtime_var], ascending=False).groupby(grp_var).head(1)
        tmp = tmp[grp_var + [val, dtime_var]]
        tmp.rename(columns={dtime_var:f'{val}_{dtime_var}'},inplace=True)
        result = pd.merge(result, tmp, on=grp_var, how='left')
    return result

def match_lab_dtime(df1, df2, grp_var, dtime_var, val_var):
    dtime_list = []
    df = pd.merge(df1, df2, on=grp_var, how='left')
    result = df1[grp_var]
    for val in val_var:
        tmp = df[df['ITEM_NAME']==val]
        tmp = tmp[tmp[val]==tmp['LAB_VALUE']]
        tmp = tmp.sort_values(grp_var + [dtime_var], ascending=False).groupby(grp_var).head(1)
        tmp = tmp[grp_var + [val, dtime_var]]
        tmp.rename(columns={dtime_var:f'{val}_{dtime_var}'},inplace=True)
        result = pd.merge(result, tmp, on=grp_var, how='left')
    return result

def matchBp(x,bp_type):
    if bp_type=='SysBp':
        bp = 0
    else:
        bp = -1
    if x == x and x is not None and x != 'None':
        x = x.strip()
        bp_lst = x.split('/')
        if (len(bp_lst[bp]) > 0):
            return float(bp_lst[bp])
        return np.nan
    return np.nan

def matchGcs(x):
    if x == x and x is not None:
        param_lst = x.split(';')
        for param in param_lst:
            if param.startswith('GCS评分:'):
                result = re.findall(r'GCS评分:([0-9]*)',param)
                if len(result) > 0:
                    return float(result[0])
                return np.NaN
        return np.NaN
    return np.NaN
#在护理记录中提取吸入氧浓度
def matchVent(x):
    if x == x and x is not None:
        result = re.findall(r'FiO2:([0-9]+)%',x)
        if len(result) > 0:
            return float(result[0])/100
        return np.nan
    return np.nan
def matchFIO2(x):
    if x['fio2'] == x['fio2']:
        return x['fio2'] 
    if x['O2mothod'] == x['O2mothod']:
        if x['O2mothod'] == '鼻塞':
            return 0.4
        if x['O2mothod'] == '面罩':
            return 0.6
        if x['O2mothod'] == '储氧面罩':
            return 0.8
        if x['O2mothod'] == '呼吸机辅助给氧':
            if pd.notna(x['O2flow']):
                return (x['O2flow'] * 4 + 21)/100
            return 0.21
    return 0.21

def matchO2Method(x):
    if x == x and x is not None:
        param_lst = x.split(';')
        for param in param_lst:
            if param.startswith('吸氧评估:'):
                sub_param_list = param[5:].split(',')
                for sub_param in sub_param_list:
                    if sub_param.startswith('给氧方式:'):
                        return sub_param[5:]
    return np.nan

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

#处理不规范流速值
def matchRateValue(x):
    if x == x and x is not None:
        std_rate = re.findall(r'(\d+)|(\d+\.\d+)',x)
        if len(std_rate) > 1:
            rate = float(std_rate[0][0] + '.' + std_rate[1][0])
            return rate
        elif len(std_rate) > 0:
            rate = float(std_rate[0][0])
            return rate
        return np.nan
    return np.nan

def matchMedicalRecords(x, context):
    if x == x and x is not None:
        if context in x:
            result = re.findall('('+context+'\S*?(\d*.{0,1}\d+\w+\/h))|('+context+'\S*?(\d*.{0,1}\d+\w+\/小时))',x)  
            if len(result) == 0:
                return np.nan
            result_str = ''
            if len(result[0][0]) == 0 and len(result[0][1]) == 0:
                result_str = result[0][3]
            if len(result[0][2]) == 0 and len(result[0][3]) == 0:
                result_str = result[0][1] 
            if result_str.endswith('/h'):
                if '泵' in result_str:
                    rate = re.findall(r'泵(.*?)ml\/h',result_str)
                    if len(rate) > 0:
                        return matchRateValue(rate[0])
                    return np.nan
                if 'mg' in result_str:
                    rate = re.findall(r'mg(.*?)ml\/h',result_str)
                    if len(rate) > 0:
                        return matchRateValue(rate[0])
                    return np.nan
                if 'ml/h' in result_str:
                    rate = re.findall(r'^[\u4e00-\u9fa5]*(\d*\S{0,1}\d+)ml/h',result_str)
                    if len(rate) > 0:
                        return matchRateValue(rate[0])
                    return np.nan
                return np.nan
            if result_str.endswith('/小时'):
                rate = re.findall(r'^[\u4e00-\u9fa5]*(\d*\S{0,1}\d+)ml/小时',result_str)
                if len(rate) > 0:
                    return matchRateValue(rate[0])
                return np.nan
        return np.nan 
    return np.nan 

def matchCrrt(x):
    if x == x and x is not None:
        if 'CRRT' in x:
            return 1
        return np.nan
    return np.nan

# 流值单位处理
def matchRate(x, var, func, male_func, female_func, unSex_func):
    if x[var] == x[var] and x[var] is not None:
        if pd.notna(x['WEIGHT']) and x['WEIGHT']!=0:
            rate = x[var] / x['WEIGHT'] / func
            return round(rate,2)
        if x['SEX_CODE'] == 1:
            rate = x[var] / male_func
            return round(rate,2)
        if x['SEX_CODE'] == 2:
            rate = x[var] / female_func
            return round(rate,2)
        else:
            rate = x[var] / unSex_func
            return round(rate,2) 
    return np.NaN
