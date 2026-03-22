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

from sofa.inference.models import worst_func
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
        params_df = pd.DataFrame([{'PATIENT_ID': '10052895', 'INP_ID': '-111396290377725047', 'INHOS_TIMES': '1', 'DEPT_CODE_FROM': '7103802', 'DEPT_NAME_FROM': '滨江心脏大血管外科病区', 
            'DEPT_CODE_TO': '7104101', 'DEPT_NAME_TO': '滨江综合ICU病区', 'BED_NO': 'A006', 'IN_ICU_DATETIME': '2017-01-12 13:47:00', 'AGE': '56', 'SEX_CODE': '2', 
            'BIRTH_DATE': '1960-06-08', 'HEIGHT': 0.0, 'WEIGHT': 0.0, 'INHOS_DTIME': '2016-12-26 14:41:50', 'TBIL_MAX_WORST': 32.7, 'TBIL_MAX_WORST_TIME': '2019-12-15 23:58:30', 
            'PAO2': 163.6, 'PAO2_REPORT_DTIME': '2019-12-15 13:47:00', 'CR_MAX_WORST': 53.0, 'CR_MAX_WORST_TIME': '2019-12-15 22:48:15', 'PLT_MIN_WORST': 36.0, 
            'PLT_MIN_WORST_TIME': '2019-12-15 22:00:51', 'GCS_MIN_WORST': 0, 'FIO2': 0, 'GCS_MIN_WORST_TIME': pd.NaT, 'FIO2_NURSING_ENDTIME': pd.NaT, 'PAO2FIO2_MIN_WORST': 0, 
            'MAP_MIN_WORST': 79.0, 'MAP_MIN_WORST_TIME': '2019-12-15 21:20:00', 'NOREPINEPHRINE_RATE_WORST': 0, 'DOPAMINE_RATE_WORST': 0, 'DOBUTAMINE_RATE_WORST': 0, 'CRRT': 0, 
            'NOREPINEPHRINE_RATE_NURSING_ENDTIME': pd.NaT, 'DOPAMINE_RATE_NURSING_ENDTIME': pd.NaT, 'DOBUTAMINE_RATE_NURSING_ENDTIME': pd.NaT, 'CRRT_NURSING_ENDTIME': pd.NaT, 
            'PAO2FIO2_MIN_WORST_TIME': '2019-12-15 13:47:00', 'SCHEDULED_TIME': '2019-12-16 09:33:58'}])
        # params_df =  pd.DataFrame(columns=['PATIENT_ID','INP_ID','INHOS_TIMES','DEPT_CODE_FROM','DEPT_NAME_FROM','BIRTH_DATE','HEIGHT','WEIGHT','INHOS_DTIME','TBIL_MAX_WORST','CR_MAX_WORST_TIME','CR_MAX_WORST','PLT_MIN_WORST'])
        ids = pd.DataFrame([{
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1"
        }])

        # 测试case 
        res = worst_func(df=params_df, id_vars=ids.columns.tolist())
        logger.info(res.to_dict(orient='records'))
        self.assertEqual(
            json.loads(res.loc[res.PATIENT_ID == '10052895', 'RESULT'][0])['SOFA_SCORE_WORST'], 4
        )

