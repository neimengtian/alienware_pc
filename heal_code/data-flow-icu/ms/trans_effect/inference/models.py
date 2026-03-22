import json
import math, os
import numpy as np
import pandas as pd
from typing import List
from utils import (
    df2json, glorify_float, glorify_dict, pred_func as pred_func_base_fn
)
from loguru import logger
from trans_effect.inference import MUSTBE_VARS_MAPPING
from config import __version__

def hxb_rules(row):
    if pd.isna(row['HXB_UNIT']):
        row['HXB_EFFECT']=None
        row['HXB_SCORE']=np.NAN
        row['HXB_STATUS'] = 'na'
    elif (pd.isna(row['WEIGHT'])) | (row['WEIGHT'] == 0) | (pd.isna(row['BE_LAB_HB'])) | (pd.isna(row['AF_LAB_HB'])):
        row['HXB_EFFECT']='无法判断'
        row['HXB_SCORE']=np.NAN
        row['HXB_STATUS'] = 'unfinished'
    else:
        row['HXB_SCORE']=round((row['AF_LAB_HB'] - row['BE_LAB_HB']) * 60/row['WEIGHT']/row['HXB_UNIT'],2)
        row['HXB_STATUS'] = 'finished'
        if row['HXB_SCORE'] >= 5:
            row['HXB_EFFECT'] = '有效'
        elif (row['HXB_SCORE'] > 0) & (row['HXB_SCORE'] < 5):
            row['HXB_EFFECT'] = '部分有效'
        elif row['HXB_SCORE'] <= 0:
            row['HXB_EFFECT'] = '无效'
        else:
            row['HXB_EFFECT'] = '无法判断'
            row['HXB_STATUS'] = 'unfinished'
    return row

def xxb_rules(row):
    if pd.isna(row['XXB_UNIT']):
        row['XXB_EFFECT']=None
        row['XXB_SCORE']=np.NAN
        row['XXB_STATUS'] = 'na'
    elif pd.isna(row['BE_LAB_PLT']) | (pd.isna(row['BSA'])) | (row['BSA'] == 0) | pd.isna(row['AF_LAB_PLT']):
        row['XXB_EFFECT']='无法判断'
        row['XXB_SCORE']=np.NAN
        row['XXB_STATUS'] = 'unfinished'
    else:
        row['XXB_SCORE']=round((row['AF_LAB_PLT'] - row['BE_LAB_PLT'])*row['BSA']/row['XXB_UNIT'], 2)
        row['XXB_STATUS'] = 'finished'
        if row['XXB_SCORE'] >= 4.5:
            row['XXB_EFFECT'] = '有效'
        elif (row['XXB_SCORE'] > 0) & (row['XXB_SCORE'] < 4.5):
            row['XXB_EFFECT'] = '部分有效'
        elif row['XXB_SCORE'] <= 0:
            row['XXB_EFFECT'] = '无效'
        else:
            row['XXB_EFFECT'] = '无法判断'
            row['XXB_STATUS'] = 'unfinished'
    return row

def miss_params(row,var_dict):
    miss_list = []
    for col in var_dict.keys():
        if pd.isna(row[col]):
            type_ = var_dict[col]['item']
            if type_=='hxbEffect':
                if row['HXB_STATUS']=='unfinished':
                    miss_list.append(col)
            elif type_=='xxbEffect':
                if row['XXB_STATUS']=='unfinished':
                    miss_list.append(col)     
    if len(miss_list)==1:
        miss = miss_list[0]
    elif len(miss_list)==0:
        miss = ''
    else:
        miss = ', '.join(miss_list)
    return miss

def pred_effect(input_df: pd.DataFrame, pred_param_ids:List[List]):
    logger.info(input_df.shape)
    feats = input_df.columns.tolist()
    result_cols = ['HXB_EFFECT','HXB_SCORE','HXB_STATUS','XXB_EFFECT','XXB_SCORE','XXB_STATUS'] 
    # hxb trans effect
    if len(input_df)==0:
        df_result = pd.DataFrame(columns=input_df.columns.tolist()+result_cols)
    else:
        df_hxb = input_df.apply(hxb_rules,axis=1)
        df_result = df_hxb.apply(xxb_rules,axis=1)
        df_result['need_params'] = df_result.apply(lambda x : miss_params(x, MUSTBE_VARS_MAPPING), axis=1)
        
    result_effect = pd.DataFrame(
        {
            'RESULT': df2json(df_result[result_cols]), # '结果详情，json结构'
            'EXT': [json.dumps({'need_params': v}, ensure_ascii=False) for v in df_result['need_params'].tolist()], # '扩展字段，解决差异性'
            'FINISH_STATUS': 
            (
                ((df_result['HXB_STATUS']=='unfinished')&(df_result['XXB_STATUS']!='unfinished')) | \
                ((df_result['HXB_STATUS']!='unfinished')&(df_result['XXB_STATUS']=='unfinished')) | \
                ((df_result['HXB_STATUS']=='unfinished')&(df_result['XXB_STATUS']=='unfinished'))
            ).map({True: 1, False: 2}).tolist(), # '完成状态，1-未完成(缺乏预测参数)、2-已完成
            **pred_param_ids,
            'PARAM': df2json(input_df[feats]),
            'SUBJECT_KEY': 'transEffect',  # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐'
            # WARNING_STATUS 正常和异常是用来判断患者的情况而不是用来判定数据的质量问题。例当贫血为空时是因为有缺失数据，这种情况应该是正常的，不应该把患者纳入异常的行列
            'WARNING_STATUS': ((df_result['HXB_EFFECT']=='无效')|(df_result['XXB_EFFECT'].isna()=='无效')).map({True: 2, False: 1}).tolist() # 异常状态，1-正常，2-异常
        }
    )
    return result_effect

def effect_func(df, id_vars, **kwargs):

    mustbe_vars = []
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, pred_effect, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='transEffect'
    )