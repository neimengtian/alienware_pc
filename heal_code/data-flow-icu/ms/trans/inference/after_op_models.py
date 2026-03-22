import pandas as pd
from typing import List
import json
from config import config_cls, __version__
from utils import (
    glorify_float, df2json,
    glorify_dict, pred_func as pred_func_base_fn
)
def pred_after_func(df, id_vars, **kwargs):
    """[summary]
    
    Arguments:
        pipe {[dict]} -- [Load storage from files, and contruct an uniform API for prediction]
        input_df {[type]} -- [description]
    
    Returns:
        [type] -- [description]
    """
    mustbe_vars = []
    return pred_func_base_fn(
        df, id_vars, mustbe_vars, after_op,
        version=__version__, sub_key='opTransSummary', 
    )

def after_op(input_df: pd.DataFrame, pred_param_ids:List[List]):
    """获取术后患者信息
    """
    # 返回术前、术后血红蛋白、输血红细胞量、术前自体血采集输注量、术中自体血回输量
    mapp = {'AF_LAB_HB': 'afLabHb', 
            'BE_LAB_HB': 'beLabHb', 
            'atuoBlood': 'atuoBlood', 
            'TRANS_RBC': 'transRbc', 
            'OP_BLD_SELF': 'opBldSelf',
            'RBC_LOSS': 'rbcLoss'}
    #计算PBV
    input_df['SEX_CODE'] = input_df['SEX_CODE'].astype('str')
    idx_male = (input_df['SEX_CODE']=='男') | (input_df['SEX_CODE']=='1')
    idx_female = (input_df['SEX_CODE']=='女') | (input_df['SEX_CODE']=='2')
    input_df.loc[idx_male, 'PBV'] = ((input_df.loc[idx_male, 'HEIGHT'] / 100)**3*0.3669 + 
                                input_df.loc[idx_male, 'WEIGHT']*0.03219 + 0.6041) * 1000
    input_df.loc[idx_female, 'PBV'] = ((input_df.loc[idx_female, 'HEIGHT'] / 100)**3*0.3561 + 
                                input_df.loc[idx_female, 'WEIGHT']*0.03308 + 0.1833) * 1000
    # 计算失血量
    #失红细胞量
    hong_loss = input_df["PBV"] * (input_df["BE_LAB_HCT"] - input_df["AF_LAB_HCT"]) + input_df["TRANS_RBC"]
    #失全血量
    input_df['RBC_LOSS'] = hong_loss / input_df['BE_LAB_HCT']
    input_df.loc[input_df.RBC_LOSS<0, 'RBC_LOSS'] = 0 # 当计算出来的失血量小于0时，设为0
    result_res = input_df[['AF_LAB_HB', 'BE_LAB_HB', 'AUTO_BLD_NORMAL', 'AUTO_BLD_ABNORMAL', 'TRANS_RBC', 'OP_BLD_SELF', 'RBC_LOSS']]
    result_res['OP_BLD_SELF'] = result_res['OP_BLD_SELF'].fillna(0)
    result_res['atuoBlood'] = result_res['AUTO_BLD_NORMAL'] + result_res['AUTO_BLD_ABNORMAL']
    
    result_res = result_res.rename(columns=mapp)
    result_res = result_res[list(mapp.values())]

    pred_res = pd.DataFrame(
            {
                'RESULT': df2json(result_res), # '结果详情，json结构'
                'EXT': json.dumps({}), # '扩展字段，解决差异性'
                'FINISH_STATUS': 2, # '完成状态，1-未完成(缺乏预测参数)、2-已完成
                **pred_param_ids,
                'PARAM': df2json(input_df),
                'SUBJECT_KEY': 'opTransSummary',  # '大类键，anemia-贫血、bloodLoss-失血量，transReact-输血不良反应、coagulation-凝血、transfusion-输血推荐'
                'WARNING_STATUS': 2  # 1-不提醒，2-需要管理
            }
        )
    return pred_res
