import json
import math, os
import numpy as np
import pandas as pd
import datetime
from typing import List
from utils import (
    df2json, glorify_float, glorify_dict, pred_func as pred_func_base_fn
)
from loguru import logger
from apache.inference import (matchApsIndex,matchAps,matchAcutePhyScore,matchAgeScore)
from config import __version__


MUSTBE_VARS_MAPPING = {}

def apache_score(input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.info(input_df.shape)
    final_data = input_df.copy() 
    #logger.warning(f'{final_data["SCHEDULED_TIME"].dtypes}!!model final_data.dtypes~~!')
    if final_data.empty:
        logger.warning('final_data is empty')
        result_effect = pd.DataFrame({'FINISH_STATUS': 0, 'WARNING_STATUS': 1,'IS_DELETE': 1},index=[0])
        return result_effect
        
    final_data['NERVOUS_SYS_SCORE'] = final_data['GCS_SCORE'].apply(lambda x : 15-x)
    
    final_data['ACUTE_PHY_SCORE'] = final_data.apply(matchAcutePhyScore,axis = 1)

    #填充慢性评分字段
    final_data['WETHER_CHRONIC'] = '缺乏足够信息，无法进行评估'
    final_data['CHRONIC_DIS_SCORE'] = ''
    final_data['BEFORE_ICU_OP_STATUS'] = '缺乏足够信息，无法进行评估'

    #年龄评分计算
    final_data['AGE'] = final_data['AGE'].astype('float')
    final_data['AGE_SCORE'] = final_data['AGE'].apply(matchAgeScore)
    
    MISSING_PARAMS = ['AADO2_MAX_VALUE','PACO2_MAX_VALUE','TEMPERATURE_MAX_VALUE','MAP_MAX_VALUE','HEART_RATE_MAX_VALUE',
                      'BREATHE_MAX_VALUE','HCO3_MAX_VALUE','NA_MAX_VALUE','K_MAX_VALUE','PCV_MAX_VALUE','FIO2_MAX_VALUE',
                     'PH_MAX_VALUE','SCR_MAX_VALUE','GCS_SCORE','WBC_MAX_VALUE','AGE']
    DICK_MISSING_PARAMS = { "AADO2":"肺泡-动脉氧分压差", "PACO2":"校正二氧化碳分压", "TEMPERATURE":"体温", "MAP":"计算平均动脉压", 
                "HEART":"心率", "BREATHE":"呼吸", "HCO3":"实际碳酸氢根浓度", "NA":"钠",
                 "K":"钾", "PCV":"红细胞压积", "FIO2":"吸入氧浓度", "PH":"血液酸碱度", "SCR":"肌酐", 
                 "GCS":"GCS评分", "WBC":"白细胞计数", "AGE":"年龄"}
    final_data['MIS_PARAM'] = None
    for i in range(0,len(final_data)):
        tmp_params = []
        for key in MISSING_PARAMS:
            if key in final_data.columns.tolist():
                if pd.isnull(final_data[key][i]):
                    #print(final_data[key][i],key,i)
                    tmp = key.split('_')[0]
                    tmp_params.append(DICK_MISSING_PARAMS[f'{tmp}'])
                    #ss = str(tmp_params)
                    final_data['MIS_PARAM'][i] = tmp_params
       # print(ss)                                       
        
    #apache 评分计算 ,暂不统计数慢性评分final_data['CHRONIC_DIS_SCORE']
    #logger.warning(f'{final_data.columns}["ACUTE_PHY_SCORE"]final_data[ACUTE_PHY_SCORE]~~!')
    final_data['APACHEII_SCORE'] = final_data['ACUTE_PHY_SCORE'] + final_data['AGE_SCORE'] 
#     final_data = final_data.groupby(['PATIENT_ID','INP_ID']).first().reset_index()
    
#     now = datetime.datetime.now()
#     now_time = now.strftime('%Y-%m-%d %H:%M:%S')
#     logger.warning(f'{final_data.dtypes}!!final_data.dtypes~~!')
#     logger.warning(f'{final_data["SCHEDULED_TIME"]}!!final_data.dtypes~~!')
    if final_data['SCHEDULED_TIME'].dtypes == 'object':
        final_data['SCHEDULED_TIME'] = pd.to_datetime(final_data['SCHEDULED_TIME'].tolist())
    else:
        pass

    final_data['SCHEDULED_TIME'] = final_data['SCHEDULED_TIME'].apply(lambda x:x.strftime('%Y-%m-%d %H:%M:%S'))
    final_data['IN_ICU_TIME'] = final_data['IN_ICU_TIME'].apply(lambda x:x.strftime('%Y-%m-%d %H:%M:%S'))

    #final_data = final_data.drop(columns = ['INDEX_SCORE','OP_NAME','IN_DIAGNOSE'])
    
    result_effect = pd.DataFrame(
    {
        'SCHEDULED_TIME': final_data['SCHEDULED_TIME'].tolist(),
        'IN_ICU_TIME': final_data['IN_ICU_TIME'].tolist(),
        'RESULT':  df2json(final_data), # '结果详情，json结构'
        'EXT': '', # '扩展字段，解决差异性'
        'PARAM_LOCATION_TYPE': 'mysql',
        **pred_param_ids,
        'PARAM': df2json(final_data),
        'MODEL_KEY': 'apache',  
        'DIAG_TYPE': 0, # 诊断类型
        'FINISH_STATUS': 1, # 完成状态
        'WARNING_STATUS': 0, # 评估是否异常
        'IS_DELETE': 0
     }
)
    #logger.warning(f'{result_effect}!!result_effect~~!')
    #print(result_effect.columns.tolist())
    return result_effect

def apache_pred_func(df, id_vars, **kwargs):
    mustbe_vars = []
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, apache_score, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='apache'
    )

