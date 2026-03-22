"""
    utility unit tests
"""
import unittest
import os
from unittest.mock import patch, MagicMock
import pandas as pd
import numpy as np
import json
from sqlalchemy import create_engine

from config import config_cls
from trans.dp.dp import dp_func, dp_after_func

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
            # 'PATIENT_ID': ['Y1699754', 'A285730'],
            'PATIENT_ID': ['000006646719'],
            'INHOS_TIMES': [1]
        })
        # ids = pd.DataFrame({
        #     # 'PATIENT_ID': ['Y1699754', 'A285730'],
        #     'PATIENT_ID': ['0006549338141', '0006574805121', '0006574805122', '0006549338140', '0006619071141'],
        #     'INHOS_TIMES': [1, 1, 1, 1, 1]
        # })

        from model_run import config as sys_conf
        
        engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        conn = engine.connect()
        df = dp_func(ids, conn)
        df_af_op = dp_after_func(ids, conn)
        if DUMP_OUTPUT:
            root_dir = os.path.dirname(__file__)
            df.to_csv(f'{root_dir}/data/dp_out_xiangya2.csv')
            
        self.assertEqual(len(df), 0)
        self.assertEqual(df_af_op.loc[0]['TRANS_RBC'], 2)