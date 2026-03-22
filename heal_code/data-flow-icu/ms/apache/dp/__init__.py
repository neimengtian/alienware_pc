import re
import pandas as pd
import numpy as np

def matchInDiagnose(x):
    result = re.findall(r'AliasName="初步诊断" Type="2">(.*?)</Basic',x)
    if len(result) > 0:
        return result[0]
    return ''

def matchNa(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '钠' and x['SAMP_TYPE_NAME'] in ['血浆','血液','血清','LIS2607','LIS2655','LIS5003'] and '血气' not in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN
    return np.NaN

def matchK(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '钾' and x['SAMP_TYPE_NAME'] in ['血浆','血液','血清','LIS2607','LIS2655','LIS5003'] and '血气' not in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN
    return np.NaN

def matchPcv(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '红细胞压积' and '血常规' in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN
    return np.NaN

def matchWbc(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '白细胞计数' and '血常规' in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN
    return np.NaN 

def matchPaco2(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '校正二氧化碳分压' and x['SAMP_TYPE_NAME'] == '动脉血' and '血气' in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN 
    return np.NaN 

def matchPao2(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '校正氧分压' and x['SAMP_TYPE_NAME'] == '动脉血' and '血气' in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN
    return np.NaN 

def matchPh(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '血液酸碱度' and x['SAMP_TYPE_NAME'] == '动脉血' and '血气' in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN 
    return np.NaN 

def matchHco3(x):
    if x['TEST_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '实际碳酸氢根浓度' and x['SAMP_TYPE_NAME'] == '动脉血' and '血气' in x['TEST_NAME']:
            return x['LAB_VALUE']
        return np.NaN 
    return np.NaN 

def matchScr(x):
    if x['ITEM_NAME'] is not None and x['TEST_NAME'] is not None:
        if x['ITEM_NAME'] == '肌酐' and x['SAMP_TYPE_NAME'] in ['血浆','血液','血清','LIS2607','LIS2655','LIS5003']:
            return x['LAB_VALUE']
        return np.NaN
    return np.NaN

def matchStay(x):
    if x['PACO2'] == x['PACO2'] or x['PAO2'] == x['PAO2'] or x['PH'] == x['PH'] or x['HCO3'] == x['HCO3'] or \
    x['NA'] == x['NA'] or x['K'] == x['K'] or x['PCV'] == x['PCV'] or x['WBC'] == x['WBC'] or x['SCR'] == x['SCR']:
            return 1
    return 0

def matchType(x):
    if x == x or x is not None :
        if x != '.' and x != '*11' :
            return float(x)
        return np.nan
    return np.nan

def matchValue(x):
    if x == x:
        if x == '未做' or x == '.....' or x== '<1.7' or x == '`4.0' or x == '<1' or x == '*000' or x == '*11' or x == '*16'or x == '93.2*14'\
            or x == '76*14' or x == '聚集'  or x == '****':
                return np.nan
        return float(x)
    return np.nan

def matchSysbp(x):
    if x is not None and x == x:
        x = x.strip()
        bp_lst = x.split('/')
        if len(bp_lst[0]) > 0:
            return float(bp_lst[0])
        return np.nan
    return np.nan

def matchDiasbp(x):
    if x is not None and x == x:
        x = x.strip()
        bp_lst = x.split('/')
        if len(bp_lst[-1]) > 0:
            return float(bp_lst[-1]) 
        return np.nan
    return np.nan

def matchGcs(x):
    if x is not None:
        param_lst = x.split(';')
        for param in param_lst:
            if param.startswith('GCS评分:'):
                gcs_score_lst = re.findall(r'GCS评分:(\d+)分',param)
                if len(gcs_score_lst) > 0:
                    return float(gcs_score_lst[0])
                return np.NaN
        return np.NaN
    return np.NaN

def matchVent(x):
    if x is not None:
        result = re.findall(r'FiO2:([0-9]+)%',x)
        if len(result) > 0:
            return float(result[0])/100
        return np.nan
    return np.nan

def matchO2Method(x):
    if x is not None:
        param_lst = x.split(';')
        for param in param_lst:
            if param.startswith('吸氧评估:'):
                sub_param_list = param[5:].split(',')
                for sub_param in sub_param_list:
                    if sub_param.startswith('给氧方式:'):
                        return sub_param[5:]
    return np.nan

def matchO2flow(x):
    if x is not None:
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

def matchFIO2(x):
    if x['vent'] == x['vent']:
        return x['vent'] 
    if x['O2mothod'] == x['O2mothod']:
        if x['O2mothod'] == '鼻塞':
            return 0.4
        if x['O2mothod'] == '面罩':
            return 0.6
        if x['O2mothod'] == '储氧面罩':
            return 0.8
        if x['O2mothod'] == '呼吸机辅助给氧':
            if x['O2flow'] == x['O2flow']:
                return (x['O2flow'] * 4 + 21)/100
            return 0.21
    return 0.21
def matchApsIndex(x,max_index,min_index,temp_range):
    #max_index_value、min_index_value是实际测得的最大、最小值
    max_index_value = max_index
    min_index_value = min_index
    if type(max_index_value) == pd.Series:
        max_index_value = max_index_value.values[0]
    if type(min_index_value) == pd.Series:
        min_index_value = min_index_value.values[0]   

    if max_index_value == max_index_value:
        for i in temp_range[1:len(temp_range)-1]:
            if max_index_value >= i[0] and max_index_value <= i[1]:
                max_score = i[2]
        if max_index_value >= temp_range[-1][0]:
            max_score = temp_range[-1][1]
        if max_index_value <= temp_range[0][0]:
            max_score = temp_range[0][1]
    else:
        max_score = None

    if min_index_value == min_index_value:
        for i in temp_range[1:len(temp_range)-1]:
            if min_index_value >= i[0] and min_index_value <= i[1]:
                min_score = i[2]
        if min_index_value >= temp_range[-1][0]:
            min_score = temp_range[-1][1]
        if min_index_value <= temp_range[0][0]:
            min_score = temp_range[0][1]
    else:
        min_score = None

    if max_score is not None and min_score is not None:
        if max_score >= min_score:
            score = max_score
        else:
            score = min_score
        return (max_score,min_score,score)
    return (max_score,min_score,np.nan)

def matchAps(x):
    #温度
    temp_range = [(29.999,4),(30,31.999,3),(32,33.999,2),(34,35.999,1),(36,38.499,0),(38.5,38.999,1),(39,40.999,3),(41,4)]
    temp_score = matchApsIndex(x,x[('TEMPERATURE', 'max')],x[('TEMPERATURE', 'min')],temp_range)
    #平均动脉压
    map_range = [(49.999,4),(50,69.999,2),(70,109.999,0),(110,129.999,2),(130,159.999,3),(160,4)]
    map_score = matchApsIndex(x,x[('MAP', 'max')],x[('MAP', 'min')],map_range)
    #心率
    heartRate_range = [(39.999,4),(40,54.999,3),(55,69.999,2),(70,109.999,0),(110,139.999,2),(140,179.999,3),(180,4)]
    heartRate_score = matchApsIndex(x,x[('HEART_RATE', 'max')],x[('HEART_RATE', 'min')],heartRate_range)
    #呼吸
    breath_range = [(5.999,4),(6,9.999,2),(10,11.999,1),(12,24.999,0),(25,34.999,1),(35,49.999,3),(50,4)]
    breath_score = matchApsIndex(x,x[('BREATHE', 'max')],x[('BREATHE', 'min')],breath_range)
    #Fio2
    aDo2_range = [(200,0),(200,349.999,2),(350,499.999,3),(500,4)]
    pao2_range = [(55,4),(55,60.999,3),(61,70,1),(70,0)]
    if x[('FIO2', 'max')] >= 0.5:
        fio2_score = matchApsIndex(x,x['A-ADO2_max'],x['A-ADO2_min'],aDo2_range)
    else:
        fio2_score = matchApsIndex(x,x[('PAO2', 'max')],x[('PAO2', 'min')],pao2_range)
    #动脉血PH 
    ph_range = [(7.15,4),(7.15,7.249,3),(7.25,7.329,2),(7.33,7.499,0),(7.5,7.599,1),(7.6,7.699,3),(7.7,4)]
    ph_score = matchApsIndex(x,x[('PH', 'max')],x[('PH', 'min')],ph_range)
    #血HCO3
    hco3_range = [(15,4),(15,17.999,3),(18,21.999,2),(22,31.999,0),(32,40.999,1),(41,51.999,3),(52,4)]
    hco3_score = matchApsIndex(x,x[('HCO3', 'max')],x[('HCO3', 'min')],hco3_range)
    #Na
    na_range = [(110.999,4),(111,119.999,3),(120,129.999,2),(130,149.999,0),(150,154.999,1),(155,159.999,2),(160,179.999,3),(180,4)]
    na_score = matchApsIndex(x,x[('NA', 'max')],x[('NA', 'max')],na_range)
    #K
    k_range = [(2.5,4),(2.5,2.999,2),(3,3.499,1),(3.5,5.499,0),(5.5,5.999,1),(6,6.999,3),(7,4)]
    k_score = matchApsIndex(x,x[('K', 'max')],x[('K', 'min')],k_range)
    #血肌酐#需要判断急性肾衰与非急性肾衰
    #先计算非急性肾衰的得分，在最终结果表中判断是否急性后进行得分x2
    scr_range = [(53,2),(53,128.099,0),(128.1,172.499,2),(172.5,305,3),(305,4)]
    scr_score = matchApsIndex(x,x[('SCR', 'max')],x[('SCR', 'min')],scr_range)
    #PCV
    pcv_range = [(0.2,4),(0.2,0.299,2),(0.3,0.459,0),(0.46,0.499,1),(0.5,0.599,2),(0.6,4)]
    pcv_score = matchApsIndex(x,x[('PCV', 'max')],x[('PCV', 'min')],pcv_range)
    #WBC
    wbc_range = [(1,4),(1,2.999,2),(3,14.999,0),(15,19.999,1),(20,39.999,2),(40,4)]
    wbc_score = matchApsIndex(x,x[('WBC', 'max')],x[('WBC', 'min')],wbc_range)

    score_dic = {'TEMPERATURE_SCORE':temp_score,'MAP_SCORE':map_score,'HEART_RATE_SCORE':heartRate_score,'BREATHE_SCORE':breath_score,                      'HCO3_SCORE':hco3_score,'NA_SCORE':na_score,'K_SCORE':k_score,'PCV_SCORE':pcv_score,'WBC_SCORE':wbc_score,                        'FIO2_SCORE':fio2_score,'PH_SCORE':ph_score,'SCR_SCORE':scr_score}   
    return score_dic
