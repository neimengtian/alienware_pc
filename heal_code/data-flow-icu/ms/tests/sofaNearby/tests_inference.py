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

from sofa.inference.models import nearby_func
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
        params_df = pd.DataFrame([{"PATIENT_ID": "10052895", "INP_ID": "-111396290377725047", "INHOS_TIMES": "1", "DEPT_CODE_FROM": "7103802", 
            "DEPT_NAME_FROM": "滨江心脏大血管外科病区", "DEPT_CODE_TO": "7104101", "DEPT_NAME_TO": "滨江综合ICU病区", "BED_NO": "A006", "IN_ICU_DATETIME": "2017-01-12 13:47:00", 
            "AGE": "56", "SEX_CODE": "2", "BIRTH_DATE": "1960-06-08", "HEIGHT": 0.0, "WEIGHT": 0.0, "INHOS_DTIME": "2016-12-26 14:41:50", 
            "TBIL_MAX_24H": 32.7, "TBIL_MAX_24H_TIME": "2019-12-13 12:53:30", "PAO2": 163.6, "PAO2_REPORT_DTIME": "2019-12-13 13:47:00", 
            "CR_MAX_24H": 152.0, "CR_MAX_24H_TIME": "2019-12-13 12:53:30", "PLT_MIN_24H": 38.0, "PLT_MIN_24H_TIME": "2019-12-13 00:42:10", 
            "GCS_MIN_24H": 15.0, "GCS_MIN_24H_TIME": "2019-12-13 08:00:00", "FIO2": 0.6, "FIO2_NURSING_ENDTIME": "2019-12-13 08:00:00", 
            "PAO2FIO2_MIN_24H": 272.6666666666667, "MAP_MIN_24H": 85.0, "MAP_MIN_24H_TIME": "2019-12-13 02:00:00", "NOREPINEPHRINE_RATE_24H": 0.0, 
            "NOREPINEPHRINE_RATE_24H_TIME": pd.NaT, "DOPAMINE_RATE_24H": 0.0, "DOPAMINE_RATE_24H_TIME": pd.NaT, "DOBUTAMINE_RATE_24H": 0.0, 
            "DOBUTAMINE_RATE_24H_TIME": pd.NaT, "CRRT": 0.0, "CRRT_MONITOR_TIME": pd.NaT, "PAO2FIO2_MIN_24H_TIME": "2019-12-13 13:47:00", "SCHEDULED_TIME": "2019-12-13 16:27:41"}])
        
        ids = pd.DataFrame([{
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1"
        }])

        # 测试case 
        res = nearby_func(df=params_df, id_vars=ids.columns.tolist())
        logger.info(res.to_dict(orient='records'))
        self.assertEqual(
            json.loads(res.loc[res.PATIENT_ID == '10052895', 'RESULT'][0])['SOFA_SCORE_NEAREST'], 7
        )

