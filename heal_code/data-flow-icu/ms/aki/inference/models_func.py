import re
import numpy as np
import math
import pandas as pd
import warnings
import functools
import os
# import dill as pickle
import lightgbm as lgb
import datetime
from ast import literal_eval
from loguru import logger

warnings.filterwarnings("ignore")
import matplotlib.pyplot as plt

from pandas.api.types import (
    is_string_dtype
)

pd.set_option('display.max_columns', None)

# from sklearn.externals import joblib

# @functools.lru_cache(maxsize=2^10)
# def load_data(model_dir):
#     return joblib.load(model_dir)


# def load_aki_model_pipe():
#     info_dict = load_data()
#     return info_dict

INFERENCE_DIR = os.path.dirname(__file__)
MODEL_PATH = f"{INFERENCE_DIR}/model/lgb_final.pkl"

DIAG_COLS = ['PATIENT_ID', 'SCHEDULED_TIME', 'IN_ICU_HOURS', 'CRRT_STARTTIME', 'CRRT_ENDTIME', 'LAB_CR', 'LAB_CR_MIN_OR_IN_FIRST', 'LAB_CR_FLAG', 'LAB_CR_BASE_48H', 'LAB_CR_BASE_7D', 'URINE_24H', 'WEIGHT_RECENT', 'DIU_24H']

PRED_COLS = ['PATIENT_ID', 'SCHEDULED_TIME', 'INHOS_DTIME', 'AGE', 'SEX_CODE', 'INHOS_DIAG_NAME', 'BI_INHOS_DAYS', 'IN_LIQUID_7D', 'PRESSURE_7D', 'TEMPERATURE_7D', 'URINE_7D', 'WEIGHT_7D', 'LAB_ALT_7D', 'LAB_APTT_7D', 'LAB_BUN_7D', 'LAB_CA_7D', 'LAB_CK_7D', 'LAB_CL_7D', 'LAB_CRP_7D', 'LAB_CR_7D', 'LAB_DBIL_7D', 'LAB_GLU_7D', 'LAB_HCO3_7D', 'LAB_HCT_7D', 'LAB_K_7D', 'LAB_LAC_7D', 'LAB_LYM_7D', 'LAB_MCV_7D', 'LAB_NEP_7D', 'LAB_PH_7D', 'LAB_RBC_7D', 'LAB_SO2_7D', 'LAB_TP_7D', 'LAB_TROP_7D', 'LAB_TT_7D', 'LAB_AG_7D']


#######################################
######  GLOBAL VARIABLES
#######################################


VALUE_COL = 'LAB_CR'
ST_STR = '48H'
LT_STR = "7D"
CRRT_STR = "CRRT"
SUSPECTED_STR = "SUSPECTED"
LT_COL = f"LAB_CR_BASE_{LT_STR}"
ST_COL = f"LAB_CR_BASE_{ST_STR}"
AKI_ST_COL = f'AKI_{ST_STR}'
AKI_LT_COL = f'AKI_{LT_STR}'
AKI_CRRT_COL = f'AKI_{CRRT_STR}'
AKI_SUSPECTED_COL = f'SUS_AKI_{SUSPECTED_STR}'
LAB_CR_MIN_OR_IN_FIRST = f'LAB_CR_MIN_OR_IN_FIRST'

#######################################
######  AKI LABELS
#######################################
AKI_ST_LABEL_POS = f'AKI_{ST_STR}'
AKI_ST_LABEL_NEG = f'NO_AKI_{ST_STR}'
AKI_ST_LABEL_UNK = f'AKI_{ST_STR}_UNK'
AKI_LT_LABEL_POS_ST = f'AKI_{LT_STR}_ST' # 7d short term
AKI_LT_LABEL_POS_LT = f'AKI_{LT_STR}_LT' # 7d long term
AKI_LT_LABEL_NEG = f'NO_AKI_{LT_STR}'
AKI_LT_LABEL_UNK = f'AKI_{LT_STR}_UNK'
AKI_CRRT_LABEL_POS = f'AKI_{CRRT_STR}'
AKI_CRRT_LABEL_NEG = f'NO_AKI_{CRRT_STR}'
AKI_SUSPECTED_LABEL_POS = f'AKI_{SUSPECTED_STR}'
AKI_SUSPECTED_LABEL_NEG = f'NO_AKI_{SUSPECTED_STR}'

def _safe_concat(df_left, df_right):
    if df_left.empty and ( not df_right.empty):
        res_df = df_right
    elif (not df_left.empty) and df_right.empty:
        res_df = df_left
    else:
        # both empty or full
        res_df = pd.concat([df_left, df_right])
    return res_df

def match_float(x):
    if x is None:
        return np.NaN
    elif isinstance(x, float):
        return x
    else:
        result = re.findall(r"-?\d+\.?\d*", x)
        if result:
            return float(result[0])
        else:
            return np.NaN

def _safe_divide(numerator, denominator):
    'safe divide while filling zeros'
    return np.divide(
            numerator, denominator,
            out=np.zeros_like(numerator),
            where=(0!=denominator)
    )
def st_proc(df):
    " 48h AKI处理，找到之前AKI测量的最小值，然后运行诊断逻辑"
    df =  (
        df.pipe(
            lambda x: x.assign(
                **{
                    AKI_ST_COL: (x[VALUE_COL] - x[ST_COL] > 26.5).map(
                        {
                            True: AKI_ST_LABEL_POS,
                            False: AKI_ST_LABEL_NEG
                        }
                    ),
                }
            )
        )
    )
    df.loc[df[ST_COL].isna(), AKI_ST_COL] = AKI_ST_LABEL_UNK
    return df

def lt_proc_rule1(df):
    " 7d AKI处理，找到之前AKI测量的最小值，然后运行诊断逻辑.rule 1"
    return (
        df.pipe(
            lambda x: x.assign(
                **{
                    AKI_LT_COL: (
                        _safe_divide(x[VALUE_COL], np.full((len(x)), x[LAB_CR_MIN_OR_IN_FIRST])) >= 1.5
                        )
                }
            )
        )
        .pipe(
            lambda x: x.assign(
                **{
                    AKI_LT_COL: x[AKI_LT_COL].map(
                        {
                            True: AKI_LT_LABEL_POS_ST, False: AKI_LT_LABEL_NEG
                        }
                    )
                }
            )
        )
    )

def lt_proc_rule2(df):
    " 7d AKI处理，找到之前AKI测量的最小值，然后运行诊断逻辑. rule2"
    return (
        df.pipe(
            lambda x: x.assign(
                **{
                    AKI_LT_COL: (
                        _safe_divide((x[VALUE_COL] - x[LT_COL]), x[LAB_CR_MIN_OR_IN_FIRST])) >= 0.5
                }
            )
        )
        .pipe(
            lambda x: x.assign(
                **{
                   AKI_LT_COL: x[AKI_LT_COL].map(
                        {
                            True: AKI_LT_LABEL_POS_LT, False: AKI_LT_LABEL_NEG
                        }
                    )
                }
            )
        )
    )

def urine_rule1(df):
    return (
        df.assign(urine_wt_24 = df.URINE_24H/df.WEIGHT_RECENT/24)
            .pipe(lambda x:x.assign(
                **{
                    'URINE_ONLY_AKI': (x.urine_wt_24 <0.5)
                    .map(
                            {
                            True:'URINE_AKI_POS',
                            False:'URINE_AKI_NEG'
                            }
                        )
                    }
                )
            )
    )


def urine_rule2(df):
    return (
        df.assign(amt24_wt = df.DIU_24H/df.WEIGHT_RECENT)
        .pipe(lambda x:x.assign(
            **{
                'DIU_AKI': (x.amt24_wt >1)
                .map(
                        {
                        True:'DIU_AKI_POS',
                        False:'DIU_AKI_NEG'
                        }
                    )
                }
            )
        )
    )

def aki_diag(df):
    """
    1. 非CRRT的肌酐
        a. 7 天肌酐规则
        b. 48小时肌酐规则
        c. 反向规则
    2. CRRT 规则

    Arguments:
        df_single {pd.DataFrame} -- [description]
        icu_adm_dt {pd.datetime} -- [description]

    Returns:
        [type] -- [description]
    """
    # ICU 后第一次肌酐测量的状态
     # 1. 非CRRT的肌酐
    # 对于标记任务来说，不需要预测此类数据
    # 正向规则
    # a. 7 天肌酐规则
    # b. 48小时肌酐规则

    res_cols = ['PATIENT_ID','SCHEDULED_TIME','DIAG_RESULT','IS_AKI','IS_CRRT_1D','CRRT_STARTTIME','CRRT_ENDTIME','AKI_TYPE','SUS_AKI_SUSPECTED','AKI_RULE_DETAIL']
    diag_cols_float = ['IN_ICU_HOURS','LAB_CR','LAB_CR_MIN_OR_IN_FIRST','LAB_CR_BASE_48H','LAB_CR_BASE_7D','URINE_24H','WEIGHT_RECENT','DIU_24H']
    df[diag_cols_float] = df[diag_cols_float].astype(float)
    df = st_proc(df)
    df.loc[(df['LAB_CR'].isna())|(df['LAB_CR_BASE_48H'].isna()),'AKI_48H']='UNK'
    df['AKI_7D'] = np.nan
    df.loc[df['IN_ICU_HOURS']<=168,'AKI_7D'] = lt_proc_rule1(df.loc[df['IN_ICU_HOURS']<=168])['AKI_7D']
    df.loc[df['IN_ICU_HOURS']>168,'AKI_7D'] = lt_proc_rule2(df.loc[df['IN_ICU_HOURS']>168])['AKI_7D']
    df.loc[(df['LAB_CR'].isna())|(df['LAB_CR_MIN_OR_IN_FIRST'].isna())|(df['LAB_CR_BASE_7D'].isna()),'AKI_7D']='UNK'
    # c. 应用反向规则
    # 只要入ICU的时候肌酐高，则整个过程全部为疑似
    # 后续需要单独的规则让疑似转为确认
    df = df.assign(**{AKI_SUSPECTED_COL: AKI_SUSPECTED_LABEL_NEG})
    df = df.assign(SUS_AKI_SUSPECTED = df.LAB_CR_FLAG.apply(lambda x: '疑似AKI' if x=='h' else '非疑似AKI' ))
    # 2. CRRT 规则
    df = df.assign(IS_CRRT_1D = 0)
    df.loc[((pd.to_datetime(df['SCHEDULED_TIME'])>pd.to_datetime(df['CRRT_STARTTIME']))&(pd.to_datetime(df['SCHEDULED_TIME'])<pd.to_datetime(df['CRRT_ENDTIME']))),'IS_CRRT_1D'] = 1
    df = (df.assign(
            CREAT_AKI=(
            (df.AKI_48H == "AKI_48H")
            | (df.AKI_7D == "AKI_7D_ST")
            | (df.AKI_7D == "AKI_7D_LT")
            # | (df.AKI_CRRT == "AKI_CRRT")
            )
            .map(
                    {
                    True:'POS',
                    False:'NEG'
                    }
                )
            )
        )
    df.loc[(df['AKI_48H']=='UNK')&(df['AKI_7D']=='UNK'),'CREAT_AKI']='UNK'
    df = urine_rule1(df)
    # 入icu第一天不满24小时，除以入icu的时间
    df.loc[df['IN_ICU_HOURS']<24,'URINE_ONLY_AKI'] = (df.loc[df['IN_ICU_HOURS']<24]
            .assign(urine_wt_24 = df.loc[df['IN_ICU_HOURS']<24].URINE_24H/df.loc[df['IN_ICU_HOURS']<24].WEIGHT_RECENT/df.loc[df['IN_ICU_HOURS']<24].IN_ICU_HOURS)
            .pipe(lambda x:x.assign(
                **{
                    'URINE_ONLY_AKI': (x.urine_wt_24 <0.5)
                    .map(
                            {
                            True:'URINE_AKI_POS',
                            False:'URINE_AKI_NEG'
                            }
                        )
                    }
                )
            )
    )
    df.loc[df['urine_wt_24'].isna(),'URINE_ONLY_AKI'] = 'URINE_AKI_UNK'
    df = urine_rule2(df)
    df.loc[df['amt24_wt'].isna(),'DIU_AKI']='DIU_AKI_UNK'
    df = (df.pipe(lambda x: x.assign(
                **{
                    'URINE_AKI':((x['URINE_ONLY_AKI']=='URINE_AKI_POS')|(x['DIU_AKI'] =='DIU_AKI_POS'))
                    .map(
                        {
                            True:'POS',
                            False:'NEG'
                        }
                    )
                }
            )
        )
    )
    df.loc[((df['URINE_ONLY_AKI']=='URINE_AKI_UNK')&(df['DIU_AKI']=='DIU_AKI_UNK'))|(df['WEIGHT_RECENT']==0),'URINE_AKI']='UNK'
    df = (df.pipe(lambda x: x.assign(
                **{
                    'DIAG_RESULT':((x['URINE_AKI']=='POS')|(x['CREAT_AKI'] =='POS')|(x['IS_CRRT_1D']==1))
                    .map(
                        {
                            True:'AKI',
                            False:'NO AKI'
                        }
                    )
                }
            )
        )
    )
    df.loc[(df['URINE_AKI']=='UNK')&(df['CREAT_AKI']=='UNK'),'DIAG_RESULT']='UNK'
    def aki_type(x,y):
        if (x == 'POS') & (y == 'POS'):
            return '高肌酐型 AKI & 少尿型 AKI'
        elif (x == 'POS') & ((y=='NEG')|(y=='UNK')):
            return '高肌酐型 AKI'
        elif ((x == 'NEG')|(x=='UNK')) & (y=='POS'):
            return '少尿型 AKI'
        elif ((x == 'NEG') & (y=='NEG'))|((x == 'UNK') & (y=='NEG'))|((x == 'NEG') & (y=='UNK')):
            return '非AKI'
        elif (x == 'UNK') & (y=='UNK'):
            return '未知'
    df['AKI_TYPE'] = df[['CREAT_AKI','URINE_AKI']].apply(lambda x: aki_type(x['CREAT_AKI'],x['URINE_AKI']),axis=1)

    def aki_rule1(rule,key1,key2,value1,value2):
        rule_dic = {}
        rule_dict = {'AKI_48H':'48小时规则','AKI_7D_ST':'小于7天规则','AKI_7D_LT':'超过7天规则','AKI_CRRT':'CRRT规则',
                        'URINE_AKI_POS':'尿量规则','DIU_AKI_POS':'利尿剂规则'}
        if rule in rule_dict.keys():
            rule_dic['rulename'] = rule_dict[rule]
            rule_dic['rules'] = [{'key':key1,'value':value1},{'key':key2,'value':value2}]
            return rule_dic
        else:
            return None

    def aki_rule2(rule,key1,key2,key3,value1,value2,value3):
        rule_dic = {}
        rule_dict = {'AKI_48H':'48小时规则','AKI_7D_ST':'小于7天规则','AKI_7D_LT':'超过7天规则','AKI_CRRT':'CRRT规则',
                        'URINE_AKI_POS':'尿量规则','DIU_AKI_POS':'利尿剂规则'}
        if rule in rule_dict.keys():
            rule_dic['rulename'] = rule_dict[rule]
            rule_dic['rules'] = [{'key':key1,'value':value1},{'key':key2,'value':value2},{'key':key3,'value':value3}]
            return rule_dic
        else:
            return None

    df  = df.assign(rule_48 = df.apply(lambda x: aki_rule1(x['AKI_48H'],'诊断时肌酐值','48小时内肌酐最小值',x['LAB_CR'],x['LAB_CR_BASE_48H']),axis=1),
                    rule_7d = df.apply(lambda x: aki_rule2(x['AKI_7D'],'诊断时肌酐值','7天内肌酐最小值','7天规则基准值',x['LAB_CR'],x['LAB_CR_BASE_7D'],x['LAB_CR_MIN_OR_IN_FIRST']),axis=1),
                    urine_rule1 = df.apply(lambda x: aki_rule1(x['URINE_ONLY_AKI'],'24小时尿量','体重',x['URINE_24H'],x['WEIGHT_RECENT']),axis=1),
                    urine_rule2 = df.apply(lambda x: aki_rule1(x['DIU_AKI'],'24利尿剂用量/Kg','体重',x['DIU_24H'],x['WEIGHT_RECENT']),axis=1)
                    )

    def rule_detail(x,y,z,d,):
        lis_all = [x,y,z,d]
        lis = []
        for i in lis_all:
            if i != None:
                lis.append(i)
        return lis if lis else None
    df['AKI_RULE_DETAIL'] = df[['rule_48','rule_7d','urine_rule1','urine_rule2']].apply(lambda x:rule_detail(x['rule_48'],x['rule_7d'],x['urine_rule1'],x['urine_rule2']),axis=1)

    df['IS_AKI'] = df['DIAG_RESULT'].apply(lambda x: 1 if x=='AKI' else 0 )
    return df [res_cols]


# aki predict
feat_dict = {
    'LAB_CR_7D_min' : ['肌酐','7d_min'],
    'LAB_CR_7D_last': ['肌酐','7d_last'],
    'LAB_CK_7D_mean': ['肌酸','7d_mean'],
    'LAB_CR_7D_std'	:['肌酐','7d_std'],
    'LAB_GLU_7D_min':['葡萄糖','7d_min'],
    'LAB_CL_7D_last':['氯','7d_last'],
    'LAB_MCV_7D_min':['红细胞平均容积','7d_min'],
    'URINE_7D_last'	:['尿量','7d_last'],
    'LAB_SO2_7D_min':['血氧饱和度','7d_min'],
    'LAB_DBIL_7D_mean':['直接胆红素','7d_mean'],
    'LAB_CA_7D_max'	:['钙','7d_max'],
    'LAB_HCT_7D_std':['红细胞比容','7d_std'],
    'LAB_TP_7D_last':['总蛋白','7d_last'],
    'LAB_APTT_7D_max':['活化凝血酶原时间','7d_max'],
    'LAB_AG_7D_last':['阴离子隙','7d_last'],
    'LAB_NEP_7D_last':['中性粒细胞百分比','7d_last'],
    'BI_INHOS_DAYS':['住院时长','hours'],
    'LAB_ALT_7D_max':['谷丙转氨酶','7d_max'],
    'LAB_CA_7D_last':['钙','7d_last'],
    'LAB_BUN_7D_min':['尿素氮','7d_min'],
    'IN_LIQUID_7D_min':['入量','7d_min'],
    'LAB_TT_7D_last':['凝血酶时间','7d_last'],
    'LAB_LAC_7D_mean':['乳酸','7d_mean'],
    'PRESSURE_7D_mean':['血压','7d_mean'],
    'LAB_RBC_7D_last':['红细胞计数','7d_last'],
    'LAB_PH_7D_last':['血液酸碱度','7d_last'],
    'LAB_LYM_7D_std':['淋巴细胞绝对值','7d_std'],
    'LAB_K_7D_mean':['钾离子','7d_mean'],
    'TEMPERATURE_7D_last':['体温','7d_last'],
    'LAB_TROP_7D_last':['肌钙蛋白','7d_last'],
    'LAB_CRP_7D_min':['C-反应蛋白','7d_min'],
    'LAB_K_7D_std':['钾离子','7d_std'],
    'TEMPERATURE_7D_mean':['体温','7d_mean'],
    'LAB_HCO3_7D_last':['标准碳酸氢根浓度','7d_last'],
    'TEMPERATURE_7D_std':['体温','7d_std'],
    }

def get_raw(raw):

    cols = raw.columns.to_list()
    lab_cols = [i for i in cols if '7D' in i ]
    basic_cols = [i for i in cols if i not in lab_cols ]
    basic_data = raw[basic_cols]
    melt_cols = lab_cols+['PATIENT_ID','SCHEDULED_TIME']
    df_7d_all = pd.melt(raw[melt_cols],id_vars = ['PATIENT_ID','SCHEDULED_TIME'],value_vars = lab_cols)
    # 过滤空字段
    df_7d = df_7d_all[~df_7d_all.value.isna()].reset_index()
    df_7d_na = df_7d_all[df_7d_all['value'].isna()]
    
    if not df_7d.empty:
        df_7d = pd.DataFrame({'PATIENT_ID':df_7d.PATIENT_ID.repeat(df_7d.value.str.len()),
                       'SCHEDULED_TIME':df_7d.SCHEDULED_TIME.repeat(df_7d.value.str.len()),
                                'variable':df_7d.variable.repeat(df_7d.value.str.len()),
                                'value':np.concatenate(df_7d.value.values)})
        df_7d = df_7d.assign(value = df_7d.value.apply(eval))
        df_7d = (df_7d.assign(charttime = df_7d.value.apply(lambda x:list(x.keys())[0]))
                    .assign(value = df_7d.value.apply(lambda x:list(x.values())[0]))
                    .reset_index(drop=True))
        df_7d = _safe_concat(df_7d,df_7d_na)
    else:
        df_7d = df_7d_na
    df_7d['value'] = df_7d['value'].apply(match_float)
    pivot_data = pd.pivot_table(df_7d,
                              index=['PATIENT_ID','SCHEDULED_TIME'],
                              columns='variable',
                              values='value',
                              aggfunc=['min','max','std','mean','last'],dropna=False)
    pivot_data.columns = pd.Index([e[1] + "_" + e[0]  for e in pivot_data.columns.tolist()])
    pivot_data = pivot_data.reset_index()
    df = basic_data.merge(pivot_data,how='left',on=['PATIENT_ID','SCHEDULED_TIME'])
    return df

def aki_pred(raw):
    """ aki predict model
    Parameters:
    -----------
    raw: the raw data get frong dp
    ---------
    """
    def miss_param(df,cols):
        mis = []
        for index,row in df.iterrows():
            lis = []
            for col in cols:
                temp = {}
                if pd.isna(row[col]):
                    temp['name'] = feat_dict[col][0]
                    temp['shortname'] = feat_dict[col][1]
                    lis.append(temp)
            mis.append(lis[:10])
        return mis
    raw_all = get_raw(raw)
    cols = raw.columns.to_list()
    res_cols = ['PATIENT_ID','SCHEDULED_TIME','PRED_RESULT','TOP5','PRED_PROB','PRED_PROB_TEXT','MISSING_PARAMS']
#     pred_cols = [i for i in cols if '7D' in i][:35]
    pred_cols = [key for key in feat_dict.keys()]
    miss_cols = [{'name':feat_dict[key][0],'shortname':feat_dict[key][1]} for key in feat_dict.keys()][:10]
    # 所有预测数据都缺失的情况
    raw_na = raw_all[raw_all[pred_cols].isnull().T.all()]
    raw_na['PRED_RESULT'] = None
    raw_na['TOP5'] = None
    raw_na['PRED_PROB'] = None
    raw_na['PRED_PROB_TEXT'] =None
    miss_cols_ = [miss_cols for i in range(len(raw_na))]
    raw_na['MISSING_PARAMS'] = miss_cols_
    # 对不全缺失的参数进行更改
    raw = raw_all[~raw_all[pred_cols].isnull().T.all()]
    if raw[pred_cols].empty:
        raw['PRED_RESULT'] = None
        raw['TOP5'] = None
        raw['PRED_PROB'] = None
        raw['PRED_PROB_TEXT'] =None
        miss_cols_ = [miss_cols for i in range(len(raw))]
        raw['MISSING_PARAMS'] = miss_cols_

    else:
        x_test = raw[pred_cols]
        mis_par = miss_param(raw[pred_cols],pred_cols)
        raw['MISSING_PARAMS'] = mis_par
        # model = pickle.load(open(str(MODEL_PATH),'rb'))
        model = pd.read_pickle(MODEL_PATH)

        y_pred = model.predict(x_test)
        contrib = model.predict(x_test,pred_contrib=True)
        y_pred_prob = model.predict_proba(x_test)[:,1]

        def pred_res(y_pred):
            # nw_time = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            # ed_time = (datetime.datetime.now()+datetime.timedelta(hours =12)).strftime("%Y-%m-%d %H:%M:%S")
            if y_pred == 1:
                return f'预测12小时内会发生AKI'
            elif y_pred == 0:
                return f'预测12小时内不会发生AKI'

        def pred_contrib(raw,y_pred,contrib,pred_cols):
            contrib = eval(contrib)
            if y_pred == 1:
                df_feat = pd.DataFrame({'feature':pred_cols,'shap_value':contrib[:(len(pred_cols))]}).sort_values(by='shap_value',ascending=False)
                top5 = df_feat.head(5)
                feat = top5.feature.values
                top5_old_dict = {key:raw[key] for key in feat}
                # top5_dict = {}
                # for key in top5_old_dict.keys():
                #     if key in feat_dict.keys():
                #         top5_dict[feat_dict[key]] = top5_old_dict[key]
                # top5_list =[{key:top5_dict[key]} if not pd.isna(top5_dict[key]) else {key:'--'} for key in top5_dict.keys() ]
                # top5_list =[{'name':top5_dict[key]} if not pd.isna(top5_dict[key]) else {key:'--'} for key in top5_old_dict.keys() ]
                # fllow 前端 [{'name': '肌酐', 'shortname': '7d_last', 'value':100}]
                top5_list = []
                for key in top5_old_dict.keys():
                    temp = {}
                    if key in feat_dict.keys():
                        temp['name'] = feat_dict[key][0]
                        temp['shortname'] = feat_dict[key][1]
                        if pd.isna(top5_old_dict[key]):
                            temp['value'] = '--'
                        else:
                            temp['value'] = top5_old_dict[key]
                    top5_list.append(temp)
                return top5_list
            elif y_pred == 0:
                df_feat = pd.DataFrame({'feature':pred_cols,'shap_value':contrib[:(len(pred_cols))]}).sort_values(by='shap_value',ascending=True)
                top5 = df_feat.head(5)
                feat = top5['feature'].values
                top5_old_dict = {key:raw[key] for key in feat}
                # top5_dict = {}
                # for key in top5_old_dict.keys():
                #     if key in feat_dict.keys():
                #         top5_dict[feat_dict[key]] = top5_old_dict[key]
                # # top5_list =[{key:round(top5_dict[key],2)} for key in top5_dict.keys()]
                # top5_list =[{key:top5_dict[key]} if not pd.isna(top5_dict[key]) else {key:'--'} for key in top5_dict.keys() ]
                # return top5_list
                top5_list = []
                for key in top5_old_dict.keys():
                    temp = {}
                    if key in feat_dict.keys():
                        temp['name'] = feat_dict[key][0]
                        temp['shortname'] = feat_dict[key][1]
                        if pd.isna(top5_old_dict[key]):
                            temp['value'] = '--'
                        else:
                            temp['value'] = top5_old_dict[key]
                    top5_list.append(temp)
                return top5_list

        raw['PRED_RESULT'] = y_pred
        def cont(contrib):
            lis = []
            for i in contrib:
                temp = []
                for j in i:
                    temp.append(float(j))
                lis.append(temp)
            return lis

        contrib = cont(contrib)
        contrib = [str(i) for i in contrib]
        raw['TOP5'] = contrib
        raw['TOP5'] = raw.apply(lambda x: pred_contrib(x,x['PRED_RESULT'],x['TOP5'],pred_cols),axis=1)
        # raw['PRED_RESULT'] = raw['PRED_RESULT'].apply(pred_res)
        raw['PRED_PROB'] = y_pred_prob
        raw['PRED_PROB_TEXT'] =  y_pred_prob
        raw['PRED_PROB_TEXT'] = raw['PRED_PROB_TEXT'].apply(lambda x:'高风险' if x >0.5 else '低风险')
    raw = _safe_concat(raw,raw_na)
    return raw[res_cols]

def diag_pred_aki(df):
    df_diag = df[DIAG_COLS]
    df_pred = df[PRED_COLS]
    logger.info(f'process diag_aki data len ={len(df)}')
    diag_result = aki_diag(df_diag)
    pred_id = diag_result[diag_result['IS_AKI']==0][['PATIENT_ID','SCHEDULED_TIME']]
    df_pred = pred_id.merge(df_pred,how='left',on=['PATIENT_ID','SCHEDULED_TIME'])
    if not df_pred.empty:
        logger.info(f'process pred_aki data len ={len(df_pred)}')
        pred_result = aki_pred(df_pred)
        result = pd.merge(diag_result,pred_result,
                        left_on=['PATIENT_ID','SCHEDULED_TIME'],right_on=['PATIENT_ID','SCHEDULED_TIME'],how='left')
    else:
        result = diag_result
        result['PRED_RESULT'] = None 
        result['TOP5'] = None
        result['PRED_PROB'] = None
        result['PRED_PROB_TEXT'] = None
        result['MISSING_PARAMS'] = None

    result['WARNING_STATUS'] = 0
    result.loc[((result['DIAG_RESULT']=='AKI')|(result['PRED_RESULT']==1)),'WARNING_STATUS'] = 1
    return result

# if __name__ == "__main__":
#     df = pd.read_pickle(r'D:\yy\aki-score_old\data\interim\dp_aki_func_20191224215420.pkl')
#     # raw = get_raw(df)
#     res = diag_pred_aki(df)
#     res.to_csv(r'D:\yy\aki-score_old\data\interim\rest.csv',encoding='GBK')
#     print(res)