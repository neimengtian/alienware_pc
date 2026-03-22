"""
    utility unit tests
"""
import unittest
from unittest.mock import patch, MagicMock
import pandas as pd
import numpy as np
import os
import json
from sqlalchemy import create_engine
import datetime
from sklearn.externals import joblib

from config import Config
from auto_blood.inference.models import auto_blood_func
from trans.inference import load_pipe
from loguru import logger


class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_predict(self):
        "test_predict"
        root_dir = os.path.dirname(__file__)

        df=joblib.load(f"{root_dir}/data/merge_data.pkl")
        pipe = load_pipe()
        #df=pd.concat([df,df])
        # ids=df[['PATIENT_ID','INHOS_TIMES']]
        ids = pd.DataFrame({
            'PATIENT_ID': ['000661934634'],
            'INHOS_TIMES': [1]
        })
        # df = pd.read_csv(f'{root_dir}/data/dp_out_auto_xiangya2.csv', dtype={'PATIENT_ID': 'str'})
        res = auto_blood_func(pipe=pipe, df=df, id_vars=ids.columns.tolist())
        logger.info(res)
