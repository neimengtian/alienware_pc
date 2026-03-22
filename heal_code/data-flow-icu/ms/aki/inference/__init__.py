import os
import re
from sklearn.externals.joblib import load
import pandas as pd
from loguru import logger 
# from trans.inference import load_pipe
# from trans.inference.models import trans_predict
INFERENCE_DIR = os.path.dirname(__file__)

MUSTBE_VARS_MAPPING = {}

from aki.inference.models import aki_pred_func
