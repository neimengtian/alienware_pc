import json
import math, os
import numpy as np
import pandas as pd
from typing import List
from utils import (
    df2json, glorify_float, glorify_dict, pred_func as pred_func_base_fn
)
from loguru import logger
from anemia.inference import MUSTBE_VARS_MAPPING
from config import __version__


TEXT = '缺失参数，暂时无法评估'
ANEMIA_NORMAL_TEXT = 'AI评估该患者不贫血'
def light_anemia(df, hb):
    age, sex, diag = 'AGE', 'SEX_CODE', 'INHOS_DIAG_NAME'
    anemia_mustbe_vars = [age, sex, diag]
    if df[anemia_mustbe_vars].isna().any():
        return f'{TEXT}||{vars_join(df, anemia_mustbe_vars)}'
    if (df[age]<6)&(df[age]>=0):
        x = '轻度' if df[hb]<=110 else ANEMIA_NORMAL_TEXT
    elif df[age]<=14:
        x = '轻度'
    else:
        if df[sex]==1:
            x = '轻度'
        else:
            if (df[diag].find('孕')>-1) | (df[diag].find('妊娠')>-1):
                x = '轻度' if df[hb]<=100 else ANEMIA_NORMAL_TEXT
            else:
                x = '轻度' if df[hb]<=110 else ANEMIA_NORMAL_TEXT
    return x

# 评估贫血等级
def anemia_level(df):
    '''
    后期会加上年龄、诊断的判断
    '''
    hb = 'BE_LAB_HB'
    if df[hb]<30:
        x = '极重度'
    elif (df[hb]>=30) & (df[hb]<60):
        x = '重度'
    elif (df[hb]>=60) & (df[hb]<90):
        x = '中度'
    elif (df[hb]>=90) & (df[hb]<=120):
        x = light_anemia(df, hb)
    else:
        x = ANEMIA_NORMAL_TEXT
    return x

def anemia_mcv_class(df):
    
    mcv, mch, mchc = 'BE_LAB_MCV', 'BE_LAB_MCH', 'BE_LAB_MCHC'
    mcv_mustbe_vars = [mcv, mch, mchc]
    if df[mcv_mustbe_vars].isna().any():
        return f'{TEXT}||{vars_join(df, mcv_mustbe_vars)}'
    if (df[mcv]>=80)&(df[mcv]<=100)&(df[mch]>=27)&(df[mch]<=34)&(df[mchc]>=320)&(df[mchc]<=360):
        x = '正常细胞性贫血'
    elif (df[mcv]>100)&(df[mch]>34)&(df[mchc]>=320)&(df[mchc]<=360):
        x = '大细胞性贫血'
    elif (df[mcv]<80)&(df[mch]<27)&(df[mchc]>=320)&(df[mchc]<=360):
        x = '单纯小细胞性贫血'
    elif (df[mcv]<80)&(df[mch]<27)&(df[mchc]<320):
        x = '小细胞低色素性贫血'
    else:
        x = '检验结果与分类标准不匹配，请结合临床判断'
        logger.debug(f'贫血形态学分类中df[mcv]:{df[mcv]}, df[mch]:{df[mch]}, df[mchc]:{df[mchc]} 不在评估区间')
    return x

def vars_join(df, var_list):
    nan_val = '||'.join([x for x in var_list if pd.isna(df[x])]) 
    return nan_val
# 评估铁代谢是否异常
def fe_metabolism(df):
    wbc, plt = 'BE_LAB_WBC', 'BE_LAB_PLT'
    fe, tsat, crp,  = 'BE_LAB_SF', 'BE_LAB_TSAT', 'BE_LAB_CRP',  # 血清铁蛋白 转铁蛋白饱和度 C反应蛋白
    fe_mustbe_vars = [fe, tsat, crp]
    if df[[wbc, plt]].isna().any():
        return f'{TEXT}||{vars_join(df, [wbc, plt])}'
    else:
        if df[wbc]<3.5 or df[plt]<100:
            return '贫血合并白细胞和（或）血小板减少，须请血液科会诊'
        elif df[fe_mustbe_vars].isna().any():
            return f'{TEXT}||{vars_join(df, fe_mustbe_vars)}'
        elif df[fe]<30:
            x = '缺铁性贫血'
        elif (df[fe]>=30)&(df[fe]<=100)&(df[tsat]<20)&(df[crp]>5):
            x = '急慢性炎症伴缺铁'
        elif (df[fe]>100)&(df[crp]>5):
            x = '急慢性炎症'
        else:
            x = '铁代谢正常'
    return x

def anemia_func(df, id_vars, **kwargs):
    """[summary]
    
    Arguments:
        pipe {[dict]} -- [Load storage from files, and contruct an uniform API for prediction]
        input_df {[type]} -- [description]
    
    Returns:
        [type] -- [description]
    """
    mustbe_vars = ['BE_LAB_HB'] #
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, pred_anemia, 
        mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='anemia',
        sub_key2='anemiaRecommend'
    )

def pred_anemia(input_df: pd.DataFrame, pred_param_ids:List[List]):
    if not input_df.empty:
        feats = input_df.columns.tolist()
        # 评估贫血等级
        input_df['anemiaLevel'] = input_df.apply(lambda x :anemia_level(x), axis=1)
        def split(x):
            try:
                x = x.split('||')
                x.pop(0)
                x = ", ".join(x)
            except:
                x = ""
            return x

        def merge_split(dict_):
            st = ""
            for v in dict_.values():
                st = st + split(v)
            return st
        input_df['need_params'] = input_df['anemiaLevel'].apply(lambda x: split(x))
        input_df['anemiaLevel'] = input_df['anemiaLevel'].apply(lambda x: np.nan if x.find('缺失')>-1 else x)
        # 评估铁代谢是否异常
        input_df['feMetabolism'] = input_df.apply(lambda x :fe_metabolism(x), axis=1)
        
        # 评估贫血形态学分类
        input_df['anemiaMcvClass'] = input_df.apply(lambda x :anemia_mcv_class(x), axis=1)
        input_df['anemiaMcvClass'] = input_df['anemiaMcvClass'].apply(lambda x: TEXT if x.find('缺失')>-1 else x)
        # 当铁代谢无法评估时，且形态学分类结果为“单纯小细胞性贫血”或者“小细胞低色素性贫血”时，
        # 修正结果为“单纯小细胞性贫血,请进一步确认铁代谢是否异常”或者“小细胞低色素性贫血,请进一步确认铁代谢是否异常”
        idx = (input_df['feMetabolism'].str.find('缺失')>-1)&(input_df['anemiaMcvClass'].str.find('小细胞')>-1)
        input_df.loc[idx, 'anemiaMcvClass'] = input_df.loc[idx, 'anemiaMcvClass'] + ", 请进一步确认铁代谢是否异常"
        # 如果患者贫血，则获取铁代谢或者形态学分类的缺失参数并将其结合在一起返回， 需要考虑前端是否需要对两种参数进行区分
        input_df.loc[~input_df['anemiaLevel'].isna(), 'need_params'] = input_df.loc[~input_df['anemiaLevel'].isna(
                    ), ['feMetabolism', 'anemiaMcvClass']].apply(lambda x: merge_split(x.to_dict()), axis=1)
        input_df['feMetabolism'] = input_df['feMetabolism'].apply(lambda x: TEXT if x.find('缺失')>-1 else x)
        
        result = input_df[['anemiaLevel', 'feMetabolism', 'anemiaMcvClass']].copy()
        result.loc[result['anemiaLevel']==ANEMIA_NORMAL_TEXT, ['feMetabolism', 'anemiaMcvClass']] = None # 如果不贫血则不需要做贫血形态学和铁代谢评估
        pred_anemia = pd.DataFrame(
            {
                'RESULT': df2json(result), # '结果详情，json结构'
                'EXT': [json.dumps({'need_params': v}, ensure_ascii=False) for v in input_df['need_params'].tolist()], # '扩展字段，解决差异性'
                'stat': input_df['anemiaLevel'],
                'FINISH_STATUS': 2, # '完成状态，1-未完成(缺乏预测参数)、2-已完成
                **pred_param_ids,
                'PARAM': df2json(input_df[feats]),
                'SUBJECT_KEY': 'anemia',  # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐'
                # WARNING_STATUS 正常和异常是用来判断患者的情况而不是用来判定数据的质量问题。例当贫血为空时是因为有缺失数据，这种情况应该是正常的，不应该把患者纳入异常的行列
                'WARNING_STATUS': ((result['anemiaLevel']==ANEMIA_NORMAL_TEXT)|(result['anemiaLevel'].isna()==True)).map({True: 1, False: 2}).tolist() # 异常状态，1-正常，2-异常
            }
        )
        pred_anemia.loc[pred_anemia['stat'].isna(), 'FINISH_STATUS'] = 1 # '完成状态，1-未完成(缺乏预测参数)、2-已完成
        pred_anemia.loc[pred_anemia['stat'].isna(), 'RESULT'] = [{}]
        pred_anemia.loc[pred_anemia['stat']==ANEMIA_NORMAL_TEXT, 'EXT'] = [{}]
        pred_anemia = pred_anemia.drop('stat', axis=1)
        # 贫血推荐
        pred_anemia_recommend = pred_anemia.copy()
        pred_anemia_recommend['SUBJECT_KEY'] = 'anemiaRecommend'  # 大类键 anemiaRecommend --贫血推荐

    else:
        pred_anemia, pred_anemia_recommend = pd.DataFrame(), pd.DataFrame()
    return pd.concat([pred_anemia, pred_anemia_recommend,], sort=True)
