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

from aki.inference.models import aki_pred_func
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
            'INHOS_TIMES': [1]
        })
        df = pd.read_pickle(f'{root_dir}/data/aki_pred_param.pkl')
        # 测试case 
        res = aki_pred_func(df=df, id_vars=ids.columns.tolist())
        logger.info(res.to_dict(orient='records'))

        result = [
            '{"HXB_EFFECT": "有效", "HXB_SCORE": 8.57, "XXB_EFFECT": "有效", "XXB_SCORE": 67.35}',
            '{"HXB_EFFECT": "无法判断", "HXB_SCORE": 0.0, "XXB_EFFECT": "无效", "XXB_SCORE": -22.55}',
            '{"HXB_EFFECT": "无效", "HXB_SCORE": -3.29, "XXB_EFFECT": "无法判断", "XXB_SCORE": 0.0}'
        ]
        self.assertEqual(
            len(res), 3
        )
        self.assertEqual(res['RESULT'].tolist(), result)

