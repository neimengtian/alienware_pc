import os
from joblib import load
import pandas as pd


INFERENCE_DIR = os.path.dirname(__file__)
# 'AGE', 'SEX_CODE', 'INHOS_DIAG_NAME' 'BE_LAB_MCV', 'BE_LAB_MCH', 'BE_LAB_MCHC' 'BE_LAB_SF', 'BE_LAB_TSAT', 'BE_LAB_CRP'
MUSTBE_VARS_MAPPING = {'BE_LAB_HB':{'table':'实验室检验血常规', 'disig':'血红蛋白', 'item':'anemiaLevel'},
                       'AGE':{'table':'基本信息表', 'disig':'年龄', 'item':'anemiaLevel'},
                       'SEX_CODE':{'table':'基本信息', 'disig':'性别', 'item':'anemiaLevel'},
                       'INHOS_DIAG_NAME':{'table':'入院记录', 'disig':'入院诊断', 'item':'anemiaMcvClass'},
                       'BE_LAB_MCV':{'table':'实验室检验血常规', 'disig':'红细胞平均体积', 'item':'anemiaMcvClass'},
                       'BE_LAB_MCH':{'table':'实验室检验血常规', 'disig':'红细胞平均血红蛋白量', 'item':'anemiaMcvClass'},
                       'BE_LAB_MCHC':{'table':'实验室检验血常规', 'disig':'红细胞平均血红蛋白浓度', 'item':'anemiaMcvClass'},
                       'BE_LAB_SF':{'table':'实验室检验肿瘤标志物', 'disig':'血清铁蛋白', 'item':'feMetabolism'},
                       'BE_LAB_TSAT':{'table':'实验室检验生化', 'disig':'转铁蛋白饱和度', 'item':'feMetabolism'},
                       'BE_LAB_CRP':{'table':'实验室检验生化', 'disig':'C-反应蛋白', 'item':'feMetabolism'},
                       }
from anemia.inference.models import anemia_func
# def load_model(modle_dir):
#     'load predictive model'
#     return load(modle_dir)
