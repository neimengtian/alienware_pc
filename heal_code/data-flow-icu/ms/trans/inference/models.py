import os
import time
import warnings
import json
from typing import List
import pandas as pd
import numpy as np
from xgboost import DMatrix
import requests
from requests.exceptions import ConnectTimeout
import math
from loguru import logger 
from collections import ChainMap
from trans.inference import (feas_contribs_trans_test, hb_empirical_cal, hb_ideal_cal, UNIT, REC_HB, SEX_AGE_DF, MUSTBE_VARS_MAPPING)
from vectorsplit import (data_analyze, data_cleaner, feature_filter, 
                         is_trans_model, mean_target_enc, op_info, 
                         train_sample_filter, trans_volume_model, vectorsplit, 
                         FEATURES_DF)
from utils.checker import check_input
from utils import (
    glorify_float, df2json,
    glorify_dict, pred_func as pred_func_base_fn
)
from _pydecimal import Decimal, Context, ROUND_HALF_UP
import datetime
from icd_encoder import get_icd9_code
from config import config_cls, __version__
from elasticsearch import Elasticsearch


config = config_cls[os.getenv('ENV', 'default')]()

def timestamp2string(timeStamp):
    '''时间戳转换为时间格式字符串    
    '''
    try:
        d = datetime.datetime.fromtimestamp(timeStamp/1e3)
        str1 = d.strftime("%Y-%m-%d %H:%M:%S")
        return str1
    except Exception as e:
        logger.debug(e)
        return ''

def es_search(es_host, es_index, es_doc_type, query):
    try:
        from elasticsearch.helpers import scan
        es=Elasticsearch(es_host)
        ret = scan(es, query=query, index=es_index, doc_type=es_doc_type)
        sim_data=pd.DataFrame()
        # import itertools
        # sim_data = pd.concat([sim_data, pd.DataFrame(
            # list(itertools.chain.from_iterable([res['_source'] for res in ret])))], axis=0)
        sim_data = pd.concat([sim_data, pd.DataFrame([res['_source'] for res in ret])], axis=0)
        return sim_data
    except Exception as e:
        logger.debug(e)
        return pd.DataFrame()  

def equal_surg_approach(ret, es_host, es_index, es_doc_type):
    op_name = ret['OP_NAME']
    op_doc = ret['OP_DOCT_NAME']
    # 可能会有bug
    logger.debug(ret['OP_DTIME'])
    op_date =datetime.datetime.strptime(str(ret['OP_DTIME']).split('+')[0], "%Y-%m-%d %H:%M:%S")
    logger.debug('input op:%s, doc:%s, date:%s'%(op_name, op_doc, op_date))
    #获取输入手术名称的ICD9编码
    target_icd9 = get_icd9_code(op_name, icd_search_type=0, max_candidate_num=1,
                  matchBody=1, score_thre=0, supportMethod=['jieba'])
    logger.debug('convert %s to icd9: %s'%(op_name, target_icd9))
    #在ES中寻找同术式的病例
    query={'query': {'match': {'icd9_code': target_icd9}}}
    sim_data = es_search(es_host, es_index, es_doc_type, query)
    #ES中的数据被转换成了时间戳，需要再变为datetime格式。
    if len(sim_data)==0:
        logger.debug('not find same operation')
        # raise Exception('not find same operation')  
        return {}, {}, {}
    sim_data['OP_DTIME']=sim_data['OP_DTIME'].apply(lambda x: timestamp2string(x))   
    sim_data = sim_data.sort_values('OP_DTIME')
    logger.debug('convert to dataframe Done. \n {}'.format(sim_data.head()))
    sim_data1 = sim_data[sim_data['OP_DOCT_NAME']==op_doc] #同医疗组
    logger.debug('{} similar cases, {} are same doc, they are: \n{}'.format(
            len(sim_data), len(sim_data1), sim_data['OP_NAME'].head(10)))
    if len(sim_data1)==0:
        logger.debug('not find same doct operation')
    def myfunc(data):
        '''提取手术年-月，并且按照年-月聚合
        Args:        
        '''    
        data = data[data.OP_DTIME.notnull()].assign(op_datetime = lambda x: pd.to_datetime(x['OP_DTIME'])) 
        data['op_year_month'] = data['op_datetime'].apply(lambda x: '%s-%s'%(x.year, x.month) if x.month>9 else '%s-0%s'%(x.year, x.month))    
        return data

    
    #提取每条手术的年-月
    stats = myfunc(sim_data1).groupby('op_year_month')['TRANS_RBC'] \
        .agg({'trans_max':np.max, 'trans_min':np.min,'trans_mean':np.mean, 'op_num':'count'}).reset_index().sort_values(by='op_year_month')

    start_date = op_date.date()
    if start_date.month==1:
        tmp=['%s-%s'%(start_date.year-1, m) if m>9 else '%s-0%s'%(start_date.year-1, m) for m in range(1,13)]
    else:
        tmp=['%s-%s'%(start_date.year-1, m) if m>9 else '%s-0%s'%(start_date.year-1, m) for m in range(start_date.month, 13)]
        for m in range(1, start_date.month):
            tmp.append('%s-%s'%(start_date.year, m) if m>9 else '%s-0%s'%(start_date.year, m))
    #本医疗组过去一年的用血量统计：df_one_year_to_show: ['op_year_month', 'OP_DOCT_NAME', 'trans_mean', 'op_num']
    df_one_year=pd.DataFrame(data={'op_year_month':tmp}).merge(stats, on='op_year_month', how='left')
    df_one_year_to_show=df_one_year[df_one_year['op_num'].notnull()].reset_index(drop=True)

    #与其他医疗组上个月的对比：df_last_month: ['op_year_month', 'OP_DOCT_NAME', 'trans_mean', 'op_num']
    stats = myfunc(sim_data).groupby(['op_year_month', 'OP_DOCT_NAME'])['TRANS_RBC'] \
            .agg({'trans_max':np.max, 'trans_min':np.min, 'trans_mean':np.mean, 'op_num':'count'}).reset_index().sort_values(by='op_year_month')
    df_last_month = stats[stats['op_year_month']==df_one_year.loc[len(df_one_year)-1, 'op_year_month']]
    mapper = {"op_year_month": "time", "trans_max":"transMax", "trans_min":"transMin", "OP_DOCT_NAME":"group", "op_num":"surgNum"}
    local_medical_one_year = df_one_year_to_show.rename(columns=mapper).T
    other_medical_last_month = df_last_month.rename(columns=mapper).T
    local_medical = {'0':list(local_medical_one_year.to_dict(orient='dict').values())}
    other_medical =  {'0':list(other_medical_last_month.to_dict(orient='dict').values())}
    # 解决local_medical other_medical没有值时出现 {'0':[]}的问题
    if not len(local_medical['0']):
        local_medical = {}
    if not len(other_medical['0']):
        other_medical = {}
    logger.debug(f'local_medical{local_medical}, other_medical{other_medical}')
    return {}, local_medical, other_medical

def model_load(dict, binary=False):
    models = dict['models']
    feas = dict['feas']
    if binary:
        p = dict['trans_recall_p']
        return models, feas, p
    else:
        return models, feas

def binary_predict(models, input_df, features):
    cv_num = len(models)
    result = np.zeros((input_df.shape[0], cv_num))
    for i in range(cv_num):
        model = models[i]
        result[:, i] = model.predict_proba(input_df[features].astype('float'))[:, 1]
    result = result.mean(axis = 1)
    return result

def model_predict(models, input_df, features): #ml_per_U = None):2018.10.10
    " seg stands for cutting intervals"
    cv_num = len(models)
    result = np.zeros((input_df.shape[0], cv_num))
    contribs = np.zeros((input_df.shape[0], len(features)+1))
    for i in range(cv_num):
        model = models[i]
        result[:, i] = model.predict(input_df[features].astype(float))
        ###计算特征贡献度  回归预测和booster预测结果不一样，后期需要解决
        contrib = model.get_booster().predict(DMatrix(input_df[features].astype(float)), 
                                                pred_contribs=True, approx_contribs=True)
        # contrib = np.delete(contrib, -1, axis=1)#删除最后一列偏移项
        contribs = contribs+contrib
    result = result.mean(axis = 1)
    
    result[result<0] = 0
    if True:
        #计算models的特征平均贡献度
        contrib_feas = features.copy()
        contrib_feas.append('base_value')
        contribs = contribs/cv_num
        contribs = pd.DataFrame(contribs, columns=contrib_feas)
        # if contribs.shape[0]==1:
        #     contribs = contribs.T
        #     contribs = round(contribs.sort_values(by=0, ascending = False), 2)
        #     contribs = contribs[0]
        #     logger.info(type(contribs))
    else:
        contribs = []
    return result, contribs

def pred(splitted, BINARY_MODEL, RBC_MODEL):
    models, feas, p = model_load(BINARY_MODEL, binary = True)
    binary_pred = binary_predict(models, splitted, feas)
    models, feas = model_load(RBC_MODEL)
    rbc_pred, _ = model_predict(models, splitted, feas)
    rbc_pred[binary_pred<p] = 0
    # if result < p:
    #     pred_ml = 0   
    # else:
    #     models, feas = model_load(RBC_MODEL)
    #     pred_ml = model_predict(models, splitted, feas)
    return rbc_pred


def get_val(splitted, BINARY_MODEL, RBC_MODEL):
    x, y = [], []    
    arr_hb_delta = np.array([x for x in range(-40, 45, 5)])
    split_df = splitted.sample(len(arr_hb_delta), replace=True)
    split_df['HB_DELTA'] = arr_hb_delta
    split_df = split_df.reset_index(drop=True)
    y = pred(split_df, BINARY_MODEL, RBC_MODEL)
    x = arr_hb_delta.copy()
    return x, y

def linear_fit(x, y):
    def fit(x, y, degree):
        z = np.polyfit(x, y, degree)  #一次多项式拟合，相当于线性拟合
        p = np.poly1d(z)
        return p
    x_need_points = x[y>0]
    y_need_points = y[y>0]
    if min(y)==0:   
        x_zeros_points = x[y==0]
        x_last_zero = x_zeros_points[len(x_zeros_points)-1]
        x_need_points = np.append(x_need_points, x_last_zero)
        y_need_points = np.append(y_need_points, 0) 
    fit_ = fit(x_need_points, y_need_points, 1)
    return fit_

def cal_rbc(input_df, fit_result, ml_per_U):
    hb_delta = input_df['AF_LAB_HB'] - input_df['BE_LAB_HB']
    result = fit_result(hb_delta)
    result = np.array(result)
    result = result - input_df['AUTO_BLD_ABNORMAL'] * \
        ml_per_U - input_df['BE_OP_TRANS_RBC'] * ml_per_U
    result = np.array(result)
    #实现四舍五入
    # todo
    # matrics
    res0 = np.clip(np.ceil(result / ml_per_U+ 0.5), 0, 1e8)
    res1 = np.clip(np.ceil(result + 0.5), 0, 1e8)
    return res0, res1

def plat_predict(input_df, trans):
    input_df = input_df.reset_index(drop=True) # reset_index 防止input_df与trans后期筛选顺序对不上
    result = np.array([0.0]*len(input_df)) # [0.0] 默认整个array为float, [0]默认整个array为int
    # 术前血小板正常[100, 300], 根据预测输红量进行返回, 红细胞预测量>=8U配一份血小板，>=16U配2份红细胞
    idx = (input_df.BE_LAB_PLT>=100)&(input_df.BE_LAB_PLT<=300)
    result[idx & (trans>=8) & (trans<16)] = 1
    result[idx & (trans>=16)] = 2
    # 术前血小板偏低，眼科或者神经科术后至少要达到100，其他至少要达到50
    result[(input_df.BE_LAB_PLT<100)] = (50 - input_df[input_df.BE_LAB_PLT<100].BE_LAB_PLT)/30
    idx = ((input_df.BE_LAB_PLT<100)
           &((input_df.DEPT_NAME.str.find('眼科')>-1)
           |(input_df.DEPT_NAME.str.find('神经')>-1)))
    result[idx] = (100 - input_df[idx].BE_LAB_PLT)/30
    result[result<0] = 0
    # 术前血小板缺失返回缺失
    result[input_df.BE_LAB_PLT==-999] = -999
    result = [x if x!=-999 else '关键参数缺失,暂时无法推荐' for x in result]
    result = ['' if x==0 else x for x in result] #如果评估为0则不推荐，结果返回为空
    return result

def plasma_predict(input_df, trans):
    input_df = input_df.reset_index(drop=True) # reset_index 防止input_df与trans后期筛选顺序对不上
    result = np.array([0.0]*len(input_df)) # [0.0] 默认整个array为float, [0]默认整个array为int
    # 凝血功能正常，推荐红细胞>4U则每增加1U红细胞需要配置100ml血浆，BE_LAB_PT 或者 BE_LAB_APTT 大于正常值则认为异常
    idx = ((input_df.BE_LAB_PT<18.2)|(input_df.BE_LAB_APTT<120)) 
    result[idx & (trans>4) & (trans<8)] = (trans[idx & (trans>4) & (trans<8)] - 4)*100
    result[idx & (trans>=8)] = trans[idx & (trans>8)]*100
    # 凝血指标异常情况下
    result[~idx] = trans[~idx]*100
    result[result<0] = 0
    # 术前血小板缺失返回缺失
    result[((input_df.BE_LAB_PT==-999)&(input_df.BE_LAB_APTT==-999))] = -999
    result = [x if x!=-999 else '关键参数缺失,暂时无法推荐' for x in result]
    result = ['' if x==0 else x for x in result] #如果评估为0则不推荐，结果返回为空
    return result

def delta_rbc(rbc_loss, hb_delta, pbv):
    p11 = -2.878e-07
    p10 = 0.002471
    if pbv <= 0:
        pbv = 4000
    delta_rbc = (p11*rbc_loss*hb_delta + p10*hb_delta)*pbv
    return delta_rbc
   
def poly_comb_model(splitted, BINARY_MODEL, RBC_MODEL):
    align_hb = REC_HB
    binary_models, binary_feas, p = model_load(BINARY_MODEL, binary=True)
    models, feas = model_load(RBC_MODEL)
    splitted['HB_DELTA'] = align_hb - splitted['BE_LAB_HB']
    binary_pred = binary_predict(binary_models, splitted, binary_feas)
    binary_pred[binary_pred<p] = 0
    binary_pred[binary_pred>=p] = 1
    if binary_pred[0]>0:
        align_trans, _ = model_predict(models, splitted, feas)
        splitted['align_trans'] = align_trans
        splitted['hb_delta'] = splitted['AF_LAB_HB'] - align_hb
        splitted['delta_trans'] = splitted.apply(lambda x: delta_rbc(x.RBC_LOSS, x.hb_delta, x.PBV), axis=1)
        splitted['rbc_by_fit'] = splitted['align_trans'] + splitted['delta_trans']
        splitted['rbc_by_fit'] = splitted['rbc_by_fit'].apply(lambda x: max(x, 0))
        result = splitted['rbc_by_fit'][0]
    else:
        if splitted['AF_LAB_HB'][0]>align_hb:
            deta = 1
            max_hb = int(splitted['AF_LAB_HB'][0]) + deta
            tmp = splitted.sample(max_hb-align_hb, replace=True)
            tmp['AF_LAB_HB'] = [x for x in range(align_hb, max_hb, deta)]
            tmp['HB_DELTA'] = tmp['AF_LAB_HB'] - tmp['BE_LAB_HB']
            binary_pred = binary_predict(binary_models, splitted, binary_feas)
            tmp['pred'] = binary_pred
            hb_0 = tmp[tmp['pred']==1]['AF_LAB_HB'].min() - deta
            if hb_0 == hb_0:
                splitted['align_trans'] = 0.5*UNIT
                splitted['hb_delta'] = splitted['AF_LAB_HB'] - hb_0
                splitted['delta_trans'] = splitted.apply(lambda x: delta_rbc(x.RBC_LOSS, x.hb_delta, x.PBV), axis=1)
                splitted['rbc_by_fit'] = splitted['align_trans'] + splitted['delta_trans']
                splitted['rbc_by_fit'] = splitted['rbc_by_fit'].apply(lambda x: max(x, 0))
                result = splitted['rbc_by_fit'][0]
            else:
                result = 0
        else:
            result = 0
    return result

def result_change(result, input_df, ml_per_U):
    result = result - input_df['AUTO_BLD_ABNORMAL'] * \
        ml_per_U - input_df['BE_OP_TRANS_RBC'] * ml_per_U
    result = np.array(result)
    #实现四舍五入
    # todo
    # matrics
    res0 = np.clip(np.round(result / ml_per_U+ 0.5), 0, 1e8)
    res1 = np.clip(np.round(result + 0.5), 0, 1e8)
    return res0, res1

def trans_predict(pipe, input_df):
    
    PREPROCESS = pipe['preprocess']
    BINARY_MODEL = pipe['binary']
    LOSS_MODEL = pipe['loss']
    RBC_MODEL = pipe['rbc']
    unit = UNIT
    af_lab_hb = 'AF_LAB_HB'
    rbc_loss = 'RBC_LOSS'
    loss_result = {'loss':[], 'loss_base':[], 'loss_topcontbs_name':[], 'loss_topcontbs_value':[], 'loss_topcontbs_dict':[],
                'xcg_lab_contribs':[], 'nx_lab_contribs':[]} # other 后期会是 失血量检验项
    recommend_result = {'recommend_hb':[], 'recommend_unit':[], 'recommend_amnt':[], 'trans_plat':[], 'trans_plasma':[]}
    empirical_result = {'empirical_hb':[], 'empirical_unit':[], 'empirical_amnt':[]}
    result = {'result_hb':[], 'result_unit':[], 'result_amnt':[]}

    def exclude_valid_val(df, var_name):
        return (
            (var_name not in df.columns) or  # not contain key
            (df[var_name].isna().any().sum() # NaN
            or (df[var_name]==-999).sum()) # 之前有将np.nan 填充为-999
        )
    def lab_contribs(df, contribs, table):
        
        df = df.replace(-999, np.nan)
        name_lis = FEATURES_DF.loc[FEATURES_DF['TABLE']==table, 'NAME'].tolist()
        val_lis = FEATURES_DF.loc[FEATURES_DF['TABLE']==table, 'REMARK'].tolist()
        na_val_dict = dict(zip(name_lis, val_lis)) 
        lab_contribs = {f"{na_val_dict[name]}{float('%.2f' % df[name])}":float('%.2f' % contribs[name]) for name in name_lis if name in contribs.keys()}
        lab_contribs = dict(sorted(lab_contribs.items(), key=lambda d:d[1], reverse = True))
        return lab_contribs 

    one_hot_dict, high_dim_dict, keshi_name, text_dict, data_insert_dict= (
        PREPROCESS['one_hot_dict'], PREPROCESS['high_dim_dict'], 
        '全部科室', PREPROCESS['text_dict'], 
        PREPROCESS['data_insert_dict']
    )
    splitted = vectorsplit.op_split_prdt(
        input_df, data_insert_dict, one_hot_dict, high_dim_dict, keshi_name, text_dict)

    # loss pred
    if exclude_valid_val(input_df, rbc_loss):
        # 如果失血量评估为空，则与offline流程一致
        models, feas = model_load(LOSS_MODEL)
        splitted[rbc_loss], contribs = model_predict(models, splitted, feas)
        loss_result['loss'] = [round(re) for re in splitted[rbc_loss].tolist()]
        loss_result['loss_base'] = [round(re) for re in contribs['base_value'].tolist()]
        for idx in range(splitted.shape[0]):
            fea_value = splitted.iloc[idx]
            contrib = contribs[feas].iloc[idx]
            # get top5 contribs
            contrib_top_dict, contrib_top_name = feas_contribs_trans_test(contrib, fea_value)
            per_xcg_lab_contribs = lab_contribs(fea_value, contrib, 'TRF_LAB_BLD_ROUTINE')
            per_nx_lab_contribs = lab_contribs(fea_value, contrib, 'TRF_LAB_BLD_COAGULATION')
            loss_result['loss_topcontbs_name'].append(list(contrib_top_dict.keys()))
            loss_result['loss_topcontbs_value'].append(list(contrib_top_dict.values()))
            loss_result['loss_topcontbs_dict'].append({k:float('%.2f' % v) for k,v in contrib_top_dict.items()})
            loss_result['xcg_lab_contribs'].append(per_xcg_lab_contribs)
            loss_result['nx_lab_contribs'].append(per_nx_lab_contribs)
            logger.debug(f"失血量特征贡献{loss_result}")
            # get 血常规
        logger.debug(f'预测失血量{splitted[rbc_loss]}')
    else:
        logger.debug(f'传入失血量{splitted[rbc_loss]}')
    #1. 精准输血区间预测
    # 给每一条数据一个自己的拟合函数
    for row in splitted.itertuples(index=False):
        test = pd.DataFrame(dict(zip(splitted.columns, row)), index=[0])
        # todo
        if exclude_valid_val(test, af_lab_hb):
            # 如果预期术后Hb为空，则流程与offline流程一致
            test[af_lab_hb] = REC_HB
            amnt = poly_comb_model(test, BINARY_MODEL, RBC_MODEL)
            rec_unit, rec_amnt = result_change(amnt, test, unit)
            recommend_result['recommend_unit'].extend(rec_unit)
            recommend_result['recommend_amnt'].extend(rec_amnt)
            recommend_result['recommend_hb'].extend(test[af_lab_hb].tolist())
            recommend_result['trans_plat'].extend(plat_predict(test, rec_unit))
            recommend_result['trans_plasma'].extend(plasma_predict(test, rec_unit))
            empirical_hb = test.apply(lambda x: hb_empirical_cal(x["SEX_CODE"],
                                            int(x["AGE"]), SEX_AGE_DF), axis=1)
            test[af_lab_hb] = empirical_hb
            amnt = poly_comb_model(test, BINARY_MODEL, RBC_MODEL)
            rec_unit, rec_amnt = result_change(amnt, test, unit)
            empirical_result['empirical_unit'].extend(rec_unit)
            empirical_result['empirical_amnt'].extend(rec_amnt)
            empirical_result['empirical_hb'].extend(test[af_lab_hb].tolist())
        else:
            result['result_hb'].extend(test[af_lab_hb].tolist())
            amnt = poly_comb_model(test, BINARY_MODEL, RBC_MODEL)
            rec_unit, rec_amnt = result_change(amnt, test, unit)
            result['result_unit'].extend(rec_unit)
            result['result_amnt'].extend(rec_amnt)
   
    logger.debug(f'{recommend_result}, {empirical_result}, {result}')
    return loss_result, recommend_result, empirical_result, result

def param_mapper(df):
    # mapper 后端接口
    param_map = {
        'loss': 'loss',
        'loss_base': 'lossBase',
        'loss_topcontbs_name': 'lossContbsTransform',
        'loss_topcontbs_dict': 'lossTopContribs',
        'loss_topcontbs_value': 'lossTopContbsValue',
        'xcg_lab_contribs': 'xcgLabContribs',
        'nx_lab_contribs': 'nxLabContribs',
        'recommend_hb': 'recommendHb',
        'recommend_unit': 'recommendResultUnit',
        'recommend_amnt': 'recommendResult',
        'empirical_hb': 'experienceHb',
        'empirical_unit': 'experienceResultUnit',
        'empirical_amnt': 'experienceResult'
    }
    df = df.rename(columns=param_map)
    return df


# todo
@check_input(
    mustbe_cols=[],
    dtype={}
)
def pred_func(pipe, df, id_vars, is_online:bool=False):
    """[summary]
    
    Arguments:
        pipe {[dict]} -- [Load storage from files, and contruct an uniform API for prediction]
        input_df {[type]} -- [description]
    
    Returns:
        [type] -- [description]
    """
    mustbe_vars = ['OP_NAME', 'BE_LAB_HB', 'AGE', 'SEX_CODE']
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, pred_trans,
        pipe=pipe, mustbe_vars_mapping=MUSTBE_VARS_MAPPING,
        version=__version__, sub_key='transfusion', sub_key2='bloodLoss',
        is_online=is_online
    )

def _is_es_available(es_uri: str):
    try:
        requests.get(es_uri, timeout=1)
        return True
    except ConnectTimeout:
        return False

def pred_trans(pipe, input_df: pd.DataFrame, pred_param_ids:List[List], is_online:bool=False):
    if not input_df.empty:
        
        # ignore vectorsplit warnings for, it is not optimal for long term usage
        with warnings.catch_warnings(record=True) as _:
            warnings.simplefilter('always')
            es_host = config.ES_HOST
            es_port = int(config.ES_PORT)
            es_index = config.ES_INDEX
            es_doc_type = config.ES_DOC_TYPE
            es_uri = f'http://{es_host}:{es_port}'
            input_df['AF_LAB_HB'] = np.nan if not is_online else input_df['AF_LAB_HB']
            if (not is_online) and _is_es_available(es_uri=es_uri):
                surg_dict = dict(recommProgram=[], local=[], group=[])
                for idx in range(input_df.shape[0]):
                    recomm, local, group = equal_surg_approach(input_df.iloc[idx], es_host, es_index, es_doc_type)
                    surg_dict['recommProgram'].append(recomm)
                    surg_dict['local'].append(local)
                    surg_dict['group'].append(group)
            else:
                surg_dict = {}
            loss_dict, recomm_dict, empirical_dict, result = trans_predict(pipe, input_df)

        
        result_dict = ChainMap(loss_dict, recomm_dict, empirical_dict, result, surg_dict)
        result_df = pd.DataFrame({k:list(v) if len(v) else [{} for x in range(len(input_df))] for k, v in result_dict.items()})
        result_res = param_mapper(result_df)
        result_loss =  param_mapper(result_df[list(loss_dict.keys())])
        feats = input_df.columns.tolist()
        pred_res = pd.DataFrame(
            {
                'RESULT': df2json(result_res), # '结果详情，json结构'
                'EXT': json.dumps({}), # '扩展字段，解决差异性'
                'FINISH_STATUS': 2, # '完成状态，1-未完成(缺乏预测参数)、2-已完成
                **pred_param_ids,
                'PARAM': df2json(input_df[feats]),
                'SUBJECT_KEY': 'transfusion',  # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐'
                'WARNING_STATUS': 2  # 1-不提醒，2-需要管理
            }
        )
        pred_loss = pd.DataFrame(
            {
                'RESULT': df2json(result_loss), # '结果详情，json结构'
                'EXT': json.dumps({}), # '扩展字段，解决差异性'
                'FINISH_STATUS': 2, # '完成状态，1-未完成(缺乏预测参数)、2-已完成
                **pred_param_ids,
                'PARAM': df2json(input_df[feats]),
                'SUBJECT_KEY': 'bloodLoss', # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐'
                'WARNING_STATUS': (result_loss['loss']>0).map({True: 2, False: 1}).tolist() # 1-不提醒，2-需要管理
            }
        )
    else:
        pred_res, pred_loss = pd.DataFrame(), pd.DataFrame()
    return (
        pd.concat([pred_res, pred_loss,], sort=True) # offline return all
        if not is_online
        else pred_res
    )
