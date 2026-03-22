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

from apache.inference.models import apache_score,apache_func
from loguru import logger


class TestUtility(unittest.TestCase):
    "Test inference functions"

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
        #df = pd.read_pickle(f'{root_dir}/data/apache_dp_param.pkl')
        df = pd.read_pickle('apache_dp_param.pkl')
        # 测试case 
        #res = apache_func(df=df, id_vars=ids.columns.tolist())

        res = apache_func(df, ids.columns.tolist())
        res.to_pickle('apache_result.pkl')
        print(res)


