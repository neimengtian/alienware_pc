"""
    utility unit tests
"""
import json
import os
import unittest
from unittest.mock import MagicMock, patch
import datetime
import numpy as np
import pandas as pd
from sqlalchemy import create_engine
from pandas.testing import assert_frame_equal

from sofa.dp.dp import dp_nearby_func
from loguru import logger

DUMP_OUTPUT = False
class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        # UPDATE icu_monitor_record SET MONITOR_TIME = DATE_ADD(MONITOR_TIME,INTERVAL 1 DAY) WHERE ID IN (381727190, 381727191,381727192)
        # UPDATE glb_lab_result SET REPORT_DTIME = DATE_ADD(REPORT_DTIME,INTERVAL 1 DAY) WHERE ID IN (699,682,721,715,697,696,690,691,689)
        # UPDATE icu_nursing_record SET NURSING_ENDTIME = DATE_ADD(NURSING_ENDTIME,INTERVAL 1 DAY) WHERE ID IN (4346,4347)
        pass

    def tearDown(self):
        pass

    def test_dp(self):
        "test_dp"
        params = pd.DataFrame([{
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1",
            'IN_ICU_TIME':'2017-01-12 13:47:00',
            'SCHEDULED_TIME': '2019-01-01 00:21:21'
        },
        {
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1",
            'IN_ICU_TIME':'2017-01-12 13:47:00',
            'SCHEDULED_TIME': '2019-02-13 05:21:21'
        },
        {
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1",
            'IN_ICU_TIME':'2017-01-12 13:47:00',
            'SCHEDULED_TIME': '2019-02-16 13:21:21'
        },
        {
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1",
            'IN_ICU_TIME':'2017-01-12 13:47:00',
            'SCHEDULED_TIME': '2019-03-01 19:21:42'
        },
        {
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1",
            'IN_ICU_TIME':'2017-01-12 13:47:00',
            'SCHEDULED_TIME': '2019-01-21 15:21:21'
        }])
        from model_run import config as sys_conf
        engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        conn = engine.connect()
        df = dp_nearby_func(params[['PATIENT_ID','INHOS_TIMES']], params, conn)
        
        result_dict = {
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': '1',
            'IN_ICU_DATETIME': '2017-01-12 13:47:00',
            'TBIL_MAX_24H': 32.7,
            'PLT_MIN_24H': 38.0,
            'CR_MAX_24H': 152.0,
            'MAP_MIN_24H': 85.00,
            'GCS_MIN_24H': 15.0,
        }
        result_dict = pd.DataFrame([result_dict])
        #result_dict['IN_ICU_DATETIME'] = pd.to_datetime(result_dict['IN_ICU_DATETIME'].tolist()).tz_localize('Asia/Shanghai')
        logger.debug(df.shape)
        logger.debug(df)
        self.assertEqual(df.shape[1], 41)
        assert_frame_equal(df[list(result_dict.keys())], result_dict)
