"""
    utility unit tests
"""
import unittest
import pandas as pd
import numpy as np
import json
from sqlalchemy import create_engine
import os
from auto_blood.dp.dp import dp_func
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
            'PATIENT_ID': ['00069612951', '00068728191', '00068249292'],
            'INHOS_TIMES':[1, 1, 1]   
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