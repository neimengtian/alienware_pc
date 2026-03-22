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
from pandas.testing import assert_frame_equal

from sepsis.inference.models import sepsis_model_func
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
        ids = pd.DataFrame({
            'PATIENT_ID': ['10052895'],
            'INHOS_TIMES': [1],
        })
        df = pd.read_pickle(f'{root_dir}/data/sepsis_pred_param.pkl')
        # 测试case 
        #res = sepsis_model_func(input_df=df, pred_param_ids=ids.to_dict(orient='list'))
        res = sepsis_model_func(df=df, id_vars=ids.columns.tolist())
        logger.info(res.to_dict(orient='records'))
        self.assertEqual(
            json.loads(res.loc[res.PATIENT_ID == '10052895', 'RESULT'][0])['SOFA_24H'], 1.1
        )
        self.assertEqual(
            json.loads(res.loc[res.PATIENT_ID == '10052895', 'RESULT'][0])['SEPSIS_PR'], 1.0
        )




      

