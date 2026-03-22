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
from recyb.inference.models import recycle_blood_func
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
        #df=pd.concat([df,df])
        ids=df[['PATIENT_ID','INHOS_TIMES']]
        res = recycle_blood_func(df=df, id_vars=ids.columns.tolist())
        logger.info(res)
