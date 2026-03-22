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
from auto_blood.inference import MUSTBE_VARS_MAPPING
from utils import (
    glorify_float, df2json,
    glorify_dict, pred_func as pred_func_base_fn
)
from config import __version__


def recycle_blood_func(df, id_vars, **kwargs):
    """[summary]
    
    Arguments:
        pipe {[dict]} -- [Load storage from files, and contruct an uniform API for prediction]
        input_df {[type]} -- [description]
    
    Returns:
        [type] -- [description]
    """
    mustbe_vars = ['INHOS_DIAG_NAME','BE_LAB_WBC','DEPT_NAME','OP_NAME']
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, assess_func,
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='recyb'
    )

def assess_func(input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.debug(f"原始数据length={len(input_df)}")
    if len(input_df) > 0:
        feats = input_df.columns.tolist()
        # 判断患者是否有外伤或创伤
        input_df['TRAUMA'] = (input_df['INHOS_DIAG_NAME'].str.contains("伤|肝破裂|脾|宫外孕")).map({True:1, False:0}).tolist()
        # 找出科室符合要求的患者
        dept_index =  input_df['DEPT_NAME'].isin(["心血管外科","脊柱外科","骨科","神经外科"])
        input_df.loc[dept_index, 'DEPT'] = 1      # 满足科室要求标记为1，否则为0
        input_df.loc[~dept_index, 'DEPT'] = 0
        # 排除患感染性心内膜炎的患者
        disease_index = input_df['INHOS_DIAG_NAME'].str.contains("感染性心内膜炎")
        input_df.loc[disease_index, 'DISEASE'] = 1     # 有感染性心内膜炎标记为1，否则为0
        input_df.loc[~disease_index, 'DISEASE'] = 0
        # 排除诊断或手术中存在占位、肿块、肿瘤、结核、感染的数据
        tumour_index = input_df['INHOS_DIAG_NAME'].str.contains("占位|肿块|肿瘤|结核|感染") | input_df['OP_NAME'].str.contains("占位|肿块|肿瘤|结核|感染")
        input_df.loc[tumour_index, 'TUMOUR'] = 1        #诊断或手术中有占位、肿块、肿瘤、结核、感染的标记为1，否则为0
        input_df.loc[~tumour_index, 'TUMOUR'] = 0
        # 排除白细胞不满足要求的患者
        plt_index = (input_df['BE_LAB_WBC']>=4) & (input_df['BE_LAB_WBC']<=10)
        input_df.loc[plt_index, 'WBC'] = 1        # 白细胞计数属于正常范围标记为1，否则为0
        input_df.loc[~plt_index, 'WBC'] = 0
        # 判断患者是否满足结构化指标，有则标记为1，无则标记为0
        contra_index = ((input_df['DEPT'] == 1) & (input_df['DISEASE'] == 0) &
                        (input_df['TUMOUR'] == 0) & (input_df['WBC'] == 1))
        input_df.loc[contra_index, 'BASE_RESULT'] = 1    #满足条件标记为1
        input_df.loc[~contra_index, 'BASE_RESULT'] = 0
        # 根据创伤和禁忌症综合判断患者是否适合自体血回输
        assess_index = ((input_df['TRAUMA']==0) & (input_df['BASE_RESULT']==1))
        input_df.loc[assess_index, 'ASSESS_RESULT'] = 1    # 适合自体血回输为1, 否则为0
        input_df.loc[~assess_index, 'ASSESS_RESULT'] = 0
        dtype = {
                 'TRAUMA':'int64',
                 'DEPT':'int64',
                 'DISEASE':'int64',
                 'WBC':'int64',
                 'TUMOUR':'int64',
                 'ASSESS_RESULT':'int64'
                 }
        input_df = input_df.astype(dtype)
        pred_recyb = pd.DataFrame(
            {
                'RESULT': df2json(input_df[['TRAUMA', 'DEPT', 'DISEASE', 'WBC', 'TUMOUR', 'BASE_RESULT', 'ASSESS_RESULT']]), # '结果详情，json结构'
                'EXT':  json.dumps({}), # '扩展字段，解决差异性'
                'FINISH_STATUS': 2, # '完成状态，1-未完成(缺乏预测参数)、2-已完成
                **pred_param_ids,
                'PARAM': df2json(input_df[feats]),
                'SUBJECT_KEY': 'recyb',  # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐',
                'WARNING_STATUS': 2 # 1-不提醒、2-需要管理
            }
        )
    else:
        pred_recyb = pd.DataFrame()
    logger.debug(f"AUTOLOGOUS BLOOD ASSESSMENT RESULT:{pred_recyb}")
    return pred_recyb