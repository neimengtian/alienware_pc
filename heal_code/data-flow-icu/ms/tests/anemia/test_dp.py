"""
    utility unit tests
"""
import json
import os
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
from sqlalchemy import create_engine

from anemia.dp.dp import dp_func
from loguru import logger

DUMP_OUTPUT = False
class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_dp(self):
        "test_dp"
        ids = pd.DataFrame({
            'PATIENT_ID': ['0006598529122', '0000493743133'],
            'INHOS_TIMES': [1, 4]
        })
        from model_run import config as sys_conf
        engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        conn = engine.connect()
        df = dp_func(ids, conn)
        
        if DUMP_OUTPUT:
            root_dir = os.path.dirname(__file__)
            df.to_csv(f'{root_dir}/data/dp_out_anemia_xiangya2.csv', index=False)
        self.assertEqual(df.loc[0]['PATIENT_ID'], '0006598529122')
