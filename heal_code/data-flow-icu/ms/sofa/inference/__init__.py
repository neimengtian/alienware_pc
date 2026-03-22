import os
import re
from sklearn.externals.joblib import load
import pandas as pd
from loguru import logger 
import numpy as np
INFERENCE_DIR = os.path.dirname(__file__)

MUSTBE_VARS_MAPPING = {}
# 计算凝血系统评分
def matchPltScore(x):
    if pd.notna(x):
        if x < 20 and x > 0:
            return 4
        elif x < 50 and x > 0:
            return 3
        elif x < 100 and x > 0:
            return 2
        elif x < 150 and x > 0:
            return 1
        elif x>=0:
            return 0
    return -1
# 计算肝脏评分
def matchTBilScore(x):
    if pd.notna(x):
        if x > 204:
            return 4
        elif x >= 102:
            return 3
        elif x >= 33:
            return 2
        elif x >= 20:
            return 1
        elif x >= 0:
            return 0
    return -1
# 计算肾脏评分
def matchCrScore(x):
    if pd.notna(x):
        if x > 440:
            return 4
        elif x >= 300:
            return 3
        elif x >= 171:
            return 2
        elif x >= 110:
            return 1
        elif x>=0:
            return 0
    return -1
# 计算中枢神经系统评分
def matchGcsScore(x):
    if pd.notna(x):
        if x >= 13 and x <= 14:
            return 1
        if x >= 10 and x <= 12:
            return 2
        if x >= 6 and x <= 9:
            return 3
        if x < 6 and x > 0:
            return 4
        if x > 14 or x == 0:
            return 0
    return -1
# 计算呼吸系统评分
def matchPio2Fio2Score(x):
    if pd.notna(x):
        if x < 100 and x > 0:
            return 4
        elif x < 200 and x > 0:
            return 3
        elif x < 300 and x > 0:
            return 2
        elif x < 400 and x > 0:
            return 1
        elif x >= 400 or x == 0:
            return 0
    return -1

def matchMapMediceRate(x, mode):
    score = -1
    if pd.notna(x[f'MAP_MIN_{mode}']):
        if x[f'MAP_MIN_{mode}'] < 70 and x[f'MAP_MIN_{mode}']>0:
            score = 1
        elif x[f'MAP_MIN_{mode}']>=70 or x[f'MAP_MIN_{mode}'] == 0:
            score =  0
    if pd.notna(x[f'DOPAMINE_RATE_{mode}']):
        if x[f'DOPAMINE_RATE_{mode}'] <= 5 and 0<x[f'DOPAMINE_RATE_{mode}']:
            score = 2
        elif x[f'DOPAMINE_RATE_{mode}'] > 5 and x[f'DOPAMINE_RATE_{mode}'] <= 15 :
            score = 3
        elif x[f'DOPAMINE_RATE_{mode}'] > 15:
            score = 4
    if x[f'DOBUTAMINE_RATE_{mode}'] > 0:
        if score < 2:
            score = 2
    if pd.notna(x[f'NOREPINEPHRINE_RATE_{mode}']):
        if x[f'NOREPINEPHRINE_RATE_{mode}'] <= 0.1 and 0<x[f'NOREPINEPHRINE_RATE_{mode}']:
            if score < 3:
                score = 3
        elif x[f'NOREPINEPHRINE_RATE_{mode}'] > 0.1:
            score = 4
    return score

def cal_urine(x):
    if pd.notna(x):
        if x<200 and x>0:
            return 4
        if x<500 and x>=200:
            return 3
        if x>=500 or x == 0:
            return 0
    return -1

def get_sofa_score(x, suffix):
    sofa_flag = False
    for col in [f'COAGULATION_SCORE_{suffix}',f'LIVER_SCORE_{suffix}',f'RENAL_SCORE_{suffix}',f'CNS_SCORE_{suffix}',f'RESPIRATION_SCORE_{suffix}',f'CARDIOVASCULAR_SCORE_{suffix}']:
        if x[col] == -1:
            sofa_flag = True
            break
    if sofa_flag:
        return -1
    else:
        return x[f'COAGULATION_SCORE_{suffix}'] + x[f'LIVER_SCORE_{suffix}'] + x[f'RENAL_SCORE_{suffix}'] + x[f'CNS_SCORE_{suffix}'] + x[f'RESPIRATION_SCORE_{suffix}'] + x[f'CARDIOVASCULAR_SCORE_{suffix}']


from sofa.inference.models import nearby_func, worst_func
