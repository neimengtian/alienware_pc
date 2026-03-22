"""
    utility unit tests
"""
import unittest
import pandas as pd
import numpy as np
import json
from sqlalchemy import create_engine
import os
from recyb.dp.dp import dp_func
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
            'PATIENT_ID': ["000006646710","00000664679","00065493381", '000654933810', '000659852910', '000658762833', '000641730242', '000641730241', '000049374313'],
            'INHOS_TIMES':[1, 1, 1, 1, 1, 1, 3, 3, 4]
        })
        from model_run import config as sys_conf
        engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        conn = engine.connect()
        df = dp_func(ids, conn)
        if DUMP_OUTPUT:
            from sklearn.externals import joblib
            root_dir = os.path.dirname(__file__)
            joblib.dump(df, f"{root_dir}/data/merge_data.pkl")
        logger.info(f"聚合结果{df}")