import os
import re
from sklearn.externals.joblib import load
import pandas as pd
from loguru import logger
INFERENCE_DIR = os.path.dirname(__file__)

MUSTBE_VARS_MAPPING = {'INHOS_DIAG_NAME':{'table':'入院记录', 'disig':'诊断'},
                       'BE_LAB_WBC':{'table':'实验室检查血常规', 'disig':'白细胞'},
                       'DEPT_NAME':{'table':'入院记录','disig':'科室'},
                       'OP_NAME':{'table':'手术信息表','disig':'手术名称'}
}
def load_model(model_dir):
    'load predictive model'
    return load(model_dir)

from recyb.inference.models import recycle_blood_func