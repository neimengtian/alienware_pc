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
from sofa.inference import matchPltScore, matchTBilScore, matchCrScore, matchGcsScore, matchPio2Fio2Score, matchMapMediceRate, MUSTBE_VARS_MAPPING, cal_urine, get_sofa_score
from config import __version__

def nearby_score(input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.info(input_df.shape)
    if len(input_df)>0:
        df_result = input_df.copy()
        df_result['COAGULATION_SCORE_24H'] = df_result['PLT_MIN_24H'].apply(matchPltScore)
        df_result['LIVER_SCORE_24H'] = df_result['TBIL_MAX_24H'].apply(matchTBilScore)
        df_result['RENAL_SCORE_24H'] = df_result['CR_MAX_24H'].apply(matchCrScore)
        df_result['CNS_SCORE_24H'] = df_result['GCS_MIN_24H'].apply(matchGcsScore)
        df_result['CARDIOVASCULAR_SCORE_24H'] = df_result.apply(lambda x: matchMapMediceRate(x, '24H'),axis=1)
        df_result['RESPIRATION_SCORE_24H'] = df_result['PAO2FIO2_MIN_24H'].apply(matchPio2Fio2Score)

        df_result['SOFA_SCORE_NEAREST'] = df_result.apply(lambda x : get_sofa_score(x, '24H'), axis=1)
        
        now = datetime.datetime.now()
        df_result['SCHEDULED_DTIME'] = now.strftime('%Y-%m-%d %H:%M:%S')
        df_result['SOFA_ASSESS_TIME'] = now.strftime('%Y-%m-%d %H:%M:%S')
            
        result_effect = pd.DataFrame(
            {
                'IN_ICU_TIME': df_result['IN_ICU_DATETIME'].tolist(),
                'SCHEDULED_TIME': df_result['SCHEDULED_TIME'].tolist(),
                'RESULT': df2json(df_result), # '结果详情，json结构'
                'EXT': json.dumps({}), # '扩展字段，解决差异性'
                'PARAM_LOCATION_TYPE': 0, #0 mysql, 1 minio
                **pred_param_ids,
                #'PARAM': json.dumps({}),
                'MODEL_KEY': 'sofa-hour', 
                'FINISH_STATUS': 1, # 完成状态
                'WARNING_STATUS': 0 # 评估是否异常
            }
        )
        return result_effect
    return pd.DataFrame(columns=['IN_ICU_TIME','SCHEDULED_TIME','RESULT','EXT','PARAM_LOCATION_TYPE','MODEL_KEY','FINISH_STATUS','WARNING_STATUS'] + list(pred_param_ids.keys()))

def worst_score(input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.info(input_df.shape)
    if len(input_df)>0:
        df_result = input_df.copy()
        df_result['COAGULATION_SCORE_WORST'] = df_result['PLT_MIN_WORST'].apply(matchPltScore)
        df_result['LIVER_SCORE_WORST'] = df_result['TBIL_MAX_WORST'].apply(matchTBilScore)
        df_result['RENAL_SCORE_WORST'] = df_result['CR_MAX_WORST'].apply(matchCrScore)
        df_result['CNS_SCORE_WORST'] = df_result['GCS_MIN_WORST'].apply(matchGcsScore)
        df_result['CARDIOVASCULAR_SCORE_WORST'] = df_result.apply(lambda x: matchMapMediceRate(x, 'WORST'),axis=1)
        df_result['RESPIRATION_SCORE_WORST'] = df_result['PAO2FIO2_MIN_WORST'].apply(matchPio2Fio2Score)

        df_result['SOFA_SCORE_WORST'] = df_result.apply(lambda x : get_sofa_score(x, 'WORST'), axis=1)
        
        now = datetime.datetime.now()
        df_result['SCHEDULED_DTIME'] = now.strftime('%Y-%m-%d %H:%M:%S')
        df_result['SOFA_ASSESS_TIME'] = now.strftime('%Y-%m-%d %H:%M:%S')
            
        result_effect = pd.DataFrame(
            {
                'IN_ICU_TIME': df_result['IN_ICU_DATETIME'].tolist(),
                'SCHEDULED_TIME': df_result['SCHEDULED_TIME'].tolist(),
                'RESULT': df2json(df_result), # '结果详情，json结构'
                'EXT': json.dumps({}), # '扩展字段，解决差异性'
                'PARAM_LOCATION_TYPE': 0, #0 mysql, 1 minio
                **pred_param_ids,
                #'PARAM': json.dumps({}),
                'MODEL_KEY': 'sofa-day', 
                'FINISH_STATUS': 1, # 完成状态
                'WARNING_STATUS': 0 # 评估是否异常
            }
        )
        return result_effect
    return pd.DataFrame(columns=['IN_ICU_TIME','SCHEDULED_TIME','RESULT','EXT','PARAM_LOCATION_TYPE','MODEL_KEY','FINISH_STATUS','WARNING_STATUS'] + list(pred_param_ids.keys()))

def nearby_func(df, id_vars, **kwargs):
    mustbe_vars = []
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, nearby_score, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='sofaNearby'
    )

def worst_func(df, id_vars, **kwargs):
    mustbe_vars = []
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, worst_score, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='sofaWorst'
    )
