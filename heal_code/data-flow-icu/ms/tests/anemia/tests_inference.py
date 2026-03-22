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

from anemia.inference.models import anemia_func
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
            'PATIENT_ID': ['000006646719'],
            'INHOS_TIMES': [1]
        })
        df = pd.read_csv(f'{root_dir}/data/dp_out_anemia_xiangya2.csv', dtype={'PATIENT_ID': 'str'})
        df['BE_LAB_HB'] = np.nan
        df['BE_LAB_MCV'] = 60 
        df['BE_LAB_MCH'] = 26
        df['BE_LAB_MCHC'] = 310
        # 测试case 
        res = anemia_func(df=df, id_vars=ids.columns.tolist())
        logger.info(res.to_dict(orient='records'))
        self.assertEqual(
            res.loc[res.PATIENT_ID == '000006646719', 'FINISH_STATUS'].item(), 2.0
        )

