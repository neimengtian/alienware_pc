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

from trans.inference import load_pipe
from trans.inference.models import pred_func
from trans.inference.after_op_models import pred_after_func 

class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_predict(self):
        "test_predict"
        root_dir = os.path.dirname(__file__)
        test_ds = 'xiangya2'
        if test_ds == '301':
            ids = pd.DataFrame({
                'PATIENT_ID': ['Y1699754', 'A285730'],
                'INHOS_TIMES': [1, 1]
            })
            df = pd.read_csv(f'{root_dir}/data/dp_out.csv')
        elif test_ds == 'xiangya2':
            ids = pd.DataFrame({
                'PATIENT_ID': ['000006646719'],
                'INHOS_TIMES': [1]
            })
        #     ids = pd.DataFrame({
        #     # 'PATIENT_ID': ['Y1699754', 'A285730'],
        #     'PATIENT_ID': ['0006549338141', '0006574805121', '0006574805122', '0006549338140', '0006619071141'],
        #     'INHOS_TIMES': [1, 1, 1, 1, 1]
        # })
            df = pd.read_csv(f'{root_dir}/data/dp_out_xiangya2.csv', dtype={'PATIENT_ID': 'str',})
        df['AGE'] = 70
        # df['BE_LAB_HB'] = 90
        # df['BE_LAB_PLT'] = 200
        pipe = load_pipe()
        res = pred_func(pipe=pipe, df=df, id_vars=ids.columns.tolist(), is_online=True)
        res_af_op = pred_after_func(df=df, id_vars=ids.columns.tolist())
        self.assertTrue(
            res_af_op.query('PATIENT_ID == "000006646719"')['FINISH_STATUS'].tolist()[0] == 2)
        self.assertTrue(
            res.query('PATIENT_ID == "000006646719"')['FINISH_STATUS'].tolist()[0] == 2)