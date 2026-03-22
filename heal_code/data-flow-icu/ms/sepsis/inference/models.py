import time
import warnings
import re, os
import json
import math
import numpy as np
import pandas as pd
import datetime
from typing import List
from utils import (df2json, glorify_float, glorify_dict, pred_func as pred_func_base_fn)
from loguru import logger
import shap
import joblib
from sepsis.inference import data_clean, time_to_stamp, stamp_to_time, to_win_feature, get_infection_time, test_data_proce, MUSTBE_VARS_MAPPING
from config import __version__


def is_infect(x):
    infection_time = get_infection_time(x)
    if len(infection_time)==0:
        return 0
    last_infect = max(infection_time)
    now = x['SCHEDULED_TIME']
    now = time_to_stamp(str(now))
    if now-last_infect <= 24*3600:
        return 1
    return 0

def is_sepsis(x):
    if float(x['SOFA_24H']) < 2:
        return 0
    return x['IS_INFECT']


def sepsis_pred(input_df: pd.DataFrame):
    logger.info(f"input_df shape:{input_df.shape}")    
    # todo
    package = joblib.load('sepsis/inference/models/GetModelsInfo.pkl')
    model = package['model']
    base_col = package['base_col']
    onehot_col = package['onehot_col'][0]
    key_word = package['key_word']['关键词']
    last_col = package['last_col']
    win_col = package['win_col']
    best_cutoff = package['best_cutoff']
    feat_name_map = package['feat_name_map']
    feat_unit_map = package['feat_unit_map']
    feat_shortName = package['feat_shortName']
    feat_importance = package['feat_importance']
    
    test = input_df.copy()
    df, features = test_data_proce(test, base_col, onehot_col, key_word, last_col, win_col)

    def get_missing_features(x, features, feat_name_map, feat_shortName, feat_importance):
        missing_params = [ {
                        'name': feat_name_map[fea], 
                        'shortName': feat_shortName[fea], 
                        'importance':feat_importance[fea]} 
                         for fea in features if pd.isna(x[fea]) 
                    ]
        missing_params.sort(key=lambda x: -x['importance'])
        return missing_params[:10]
    test['MISSING_PARAMS'] = [get_missing_features(test.iloc[i], features, feat_name_map, feat_shortName, feat_importance) for i in range(len(test))]
    
    X_test = df[features].astype(float)
    test['SEPSIS_PR'] = model.predict_proba(X_test)[:,1]
    
    def text_generator(x, best_cutoff):
        if len(x['MISSING_PARAMS'])>100:
            return ''
        if x['SEPSIS_PR'] > best_cutoff:
            return '高风险'
        else:
            return '低风险'    
    test['SEPSIS_PR_TEXT'] = test.apply(lambda x: text_generator(x,best_cutoff), axis=1)
    
    explainer = shap.TreeExplainer(model)
    shap_values = explainer.shap_values(X_test[:1])
    shap_values = explainer.shap_values(X_test)
    
#     logger.info(f"shap shape:{shap_values.shape}")
    def feat_to_whole(f, name, unit):
        if unit!=unit or unit is None:
            return name
        return '%s (%s)' % (name, unit)

    def get_top_features(x, features, shap_values, feat_name_map, feat_unit_map, feat_shortName, N):
        df = pd.DataFrame()
        df['feature'] = features
        df['feature_value'] = x[features].values
        df['shap_value'] = np.abs(shap_values)
        df = (
            df
            .fillna('缺失')
            .sort_values('shap_value', ascending=False)
            .reset_index(drop=True)
            [:N]
        )
        
        topN = [
                {
                 'name': feat_name_map[df['feature'].iloc[i]],
                 'value': df['feature_value'].iloc[i],
                 'shortName': feat_shortName[df['feature'].iloc[i]],
                 'unit': feat_unit_map[df['feature'].iloc[i]]

                }
                for i in range(N)
            ]
#         df['feature'] = df['feature'].apply(lambda x: feat_to_whole(feat_name_map[x], feat_unit_map[x]))
        return topN # dict(zip(df['feature'], df['feature_value']))

    test['TOP5'] = [get_top_features(test.iloc[i], features, shap_values[i], feat_name_map, feat_unit_map, feat_shortName, 5) for i in range(len(test))]
    
    return test[['PATIENT_ID','INHOS_TIMES','IN_ICU_DATETIME','SCHEDULED_TIME','IS_INFECT', 'SOFA_24H','IS_SEPSIS','SEPSIS_PR', 'SEPSIS_PR_TEXT','TOP5','MISSING_PARAMS']]


def sepsis_diag_and_pred(input_df:pd.DataFrame, pred_param_ids:List[List]):
    logger.info(f"input_df shape:{input_df.shape}")    
    test = input_df.copy()
    test['SCHEDULED_TIME'] = pd.to_datetime(test['SCHEDULED_TIME'].tolist(), errors='coerce', utc=False)
    test.columns = [col[:col.find('_4H')] if col.find('_4H')>-1 else col for col in test.columns]
    test['IS_INFECT'] = test.apply(is_infect, axis=1)
    test['IS_SEPSIS'] = test.apply(is_sepsis, axis=1)
    result = test[['PATIENT_ID','INHOS_TIMES','IN_ICU_DATETIME','SCHEDULED_TIME','IS_INFECT','SOFA_24H','IS_SEPSIS']][test['IS_SEPSIS']==1]
    for col in ['SEPSIS_PR', 'SEPSIS_PR_TEXT', 'TOP5', 'MISSING_PARAMS']:
        result[col] = np.nan
    need_pred = test[test['IS_SEPSIS']==0]
    result = result.append(sepsis_pred(need_pred))
    result['WARNING_STATUS'] = 0 #默认不预警
    result.loc[(result['IS_SEPSIS']==1)|(result['SEPSIS_PR_TEXT']=='高风险'),'WARNING_STATUS'] = 1 #诊断为sepsis或者预测为高风险的调整为预警
    df_result= result

    result_effect = pd.DataFrame({
        'IN_ICU_TIME': df_result['IN_ICU_DATETIME'].tolist(),
        'SCHEDULED_TIME': df_result['SCHEDULED_TIME'].tolist(),
        'RESULT': df2json(df_result), # '结果详情，json结构'
        'EXT': json.dumps({}), # '扩展字段，解决差异性'
        'PARAM_LOCATION_TYPE': 0, #0 mysql, 1 minio
        **pred_param_ids,
        #'PARAM': json.dumps({}),
        'MODEL_KEY': 'sepsis', 
        'DIAG_TYPE': df_result['IS_SEPSIS'].tolist(), # 诊断类型
        'FINISH_STATUS': 1, # 完成状态
        'WARNING_STATUS': df_result['WARNING_STATUS'].tolist() # 评估是否异常
    })
    return result_effect


def sepsis_model_func(df, id_vars, **kwargs):
    mustbe_vars = []
    return pred_func_base_fn(
        df, 
        id_vars, 
        mustbe_vars, 
        sepsis_diag_and_pred, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, 
        sub_key='sepsis'
    )
