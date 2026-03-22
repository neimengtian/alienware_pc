import time
import warnings
import json
import pandas as pd
import re, os
from typing import List
import numpy as np
import pandas as pd
from xgboost import DMatrix
from loguru import logger 
from sklearn.externals import joblib
from auto_blood.inference import (base_assess, contraindication_assess,blood_loss,assess,MUSTBE_VARS_MAPPING)
from utils import (
    glorify_float, df2json,
    glorify_dict, pred_func as pred_func_base_fn
)
from config import __version__, WEIGHT_WOMAN, WEIGHT_MAN, TEMPERATURE, SYSTOLIC_PRESSURE


def auto_blood_func(pipe, df, id_vars, **kwargs):
    """[summary]
    
    Arguments:
        pipe {[dict]} -- [Load storage from files, and contruct an uniform API for prediction]
        input_df {[type]} -- [description]
    
    Returns:
        [type] -- [description]
    """
    mustbe_vars = ['SEX_CODE', 'INHOS_DIAG_NAME', 'BE_LAB_WBC', 'BE_LAB_HB', 'AGE', 'BE_LAB_HCT', 'BE_LAB_PT', 'BE_LAB_APTT', 'BE_LAB_PLT']
    float_vars = ['AGE','WEIGHT','BE_LAB_HB','BE_LAB_HCT','BE_LAB_PT','BE_LAB_APTT','BE_LAB_PLT','BE_TEMPERATURE','BE_SYSTOLIC_PRESSURE']
    str_vars = ['INHOS_DIAG_NAME','PAS_HD','PRE_HD']
    df[float_vars] = df[float_vars].astype(float)
    df[str_vars] = df[str_vars].astype(str)
    def weight_fill(record):
        if record['WEIGHT']!= None:
            return record['WEIGHT']
        if record['AGE'] <= 16:
            return record['AGE'] * 2 + 8
        if record['SEX_CODE']==2:
            return WEIGHT_WOMAN
        else:
            return WEIGHT_MAN
    df['WEIGHT'] = df.apply(weight_fill, axis=1)
    df['BE_TEMPERATURE'] = df['BE_TEMPERATURE'].fillna(TEMPERATURE)
    df['BE_SYSTOLIC_PRESSURE'] = df['BE_SYSTOLIC_PRESSURE'].fillna(SYSTOLIC_PRESSURE)
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, assess_func, pipe=pipe,
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='pepb'
    )

def assess_func(pipe, input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.debug(f"原始数据length={len(input_df)}")
    if len(input_df)>0:
        #失血量预测
        logger.debug("PROCESS BLOOD LOSS PREDICTION...")
        df_loss = input_df.copy()
        df_loss['BLOOD_LOSS'] = blood_loss(pipe, input_df)
        #修改columns name，去掉"BE_"
        df_loss = df_loss.rename(
            {
                col: col[3:]
                for col in df_loss.columns 
                if col.startswith('BE_')
            },axis=1)

        #结构化指标评估,增加一列BASE_ASSESS表示结构化指标评估是否合格
        logger.debug("PROCESS STRUCTURE INDICATOR EVALUATION...")
        df_base_assess = base_assess(df_loss)
        logger.debug(f"结构化评估后数据length={len(df_base_assess)}")
        #禁忌症判断，增加一列CONTRAINDICATION表示禁忌症评估是否合格
        logger.debug("PROCESS CONTRAINDICATION JUDGMENT...")
        df_contraindication = contraindication_assess(df_base_assess)
        logger.debug(f"禁忌症评估后数据length={len(df_contraindication)}")
        #综合判断患者是否满足自体输血要求以及建议
        logger.debug("PROCESS AUTOLOGOUS BLOOD COLLECTION ASSESSMENT")
        df_contraindication['ASSESS_RESULT'] = df_contraindication.apply(assess,axis=1)
        logger.debug(f"综合评估后数据length={len(df_contraindication)}")

        result_autob = df_contraindication[['BASE_ASSESS','BLOOD_LOSS','CONTRAINDICATION','ASSESS_RESULT','sepsis','kidney','heart','bp','epilepsy','congulation']]
        feats = input_df.columns.tolist()
        pred_autob = pd.DataFrame(
            {
                'RESULT': df2json(result_autob), # '结果详情，json结构'
                'EXT':  json.dumps({}), # '扩展字段，解决差异性'
                'FINISH_STATUS': 2, # '完成状态，1-未完成(缺乏预测参数)、2-已完成
                **pred_param_ids,
                'PARAM': df2json(input_df[feats]),
                'SUBJECT_KEY': 'pepb',  # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐',
                'WARNING_STATUS': ((result_autob['ASSESS_RESULT']=="不适合采集")|result_autob['ASSESS_RESULT'].isna()).map({True: 1, False: 2}).tolist() # 1-不提醒、2-需要管理
            }
        )
    else:
        pred_autob = pd.DataFrame()
    logger.debug(f"AUTOLOGOUS BLOOD ASSESSMENT RESULT:{pred_autob}")
    return pred_autob
