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
from aki.inference import MUSTBE_VARS_MAPPING
from config import __version__
from aki.inference.models_func import diag_pred_aki


def aki_pred(input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.info(f"input_df shape:{input_df.shape}")
    df_result = diag_pred_aki(input_df)
    result_effect = pd.DataFrame(
        {
            'IN_ICU_TIME': input_df['IN_ICU_TIME'].tolist(),
            'SCHEDULED_TIME': df_result['SCHEDULED_TIME'].tolist(),
            'RESULT': df2json(df_result), # '结果详情，json结构'
            'EXT': json.dumps({}), # '扩展字段，解决差异性'
            # 'PARAM_LOCATION_TYPE': 0,
            # 'PARAM': df2json(input_df),
            **pred_param_ids,
            'MODEL_KEY': 'aki',  
            'DIAG_TYPE': df_result['IS_AKI'].tolist(), # 诊断类型
            'FINISH_STATUS': 1, # 完成状态
            'WARNING_STATUS': df_result['WARNING_STATUS'].tolist(), #评估是否异常：0-否，1-是
        }
    )
    
    return result_effect

def aki_pred_func(df, id_vars, **kwargs):
    mustbe_vars = []
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, aki_pred, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='aki'
    )

