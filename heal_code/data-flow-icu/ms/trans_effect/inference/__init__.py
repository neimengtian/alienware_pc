import os
from joblib import load
import pandas as pd

MUSTBE_VARS_MAPPING = {
                       'BE_LAB_HB':{'table':'实验室检查血常规', 'disig':'输血前血红蛋白', 'item':'hxbEffect'},
                       'BE_LAB_PLT':{'table':'实验室检查血常规', 'disig':'输血前血小板', 'item':'xxbEffect'},
                       'AF_LAB_HB':{'table':'实验室检查血常规', 'disig':'输血后血红蛋白', 'item':'hxbEffect'},
                       'AF_LAB_PLT':{'table':'实验室检查血常规', 'disig':'输血后血小板', 'item':'xxbEffect'},
                       'BSA':{'table':'基本信息表', 'disig':'体表面积', 'item':'xxbEffect'},
                       'WEIGHT':{'table':'基本信息表', 'disig':'体重', 'item':'hxbEffect'},
                       }

from trans_effect.inference.models import effect_func