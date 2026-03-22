import unittest
import os
from unittest.mock import patch, MagicMock
import datetime
import pandas as pd
import numpy as np
import math
from sqlalchemy import create_engine
from pandas.testing import assert_frame_equal

from apache.dp.dp import dp_func

class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_dp(self):
        "test_dp"

        df_kafka_message = pd.DataFrame([{
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': "1",
            # 'IN_ICU_TIME':'2017-01-12 13:47:00',
            'SCHEDULED_TIME':'2017-01-25 00:00:00'
            # 'SCHEDULED_TIME': datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            
        }])

        ids = df_kafka_message[['PATIENT_ID','INHOS_TIMES']]

        # from model_run import config as sys_conf
        # engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        url = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence_icu_tian?charset=utf8'
        engine = create_engine(url)
        conn = engine.connect()
        df = dp_func(ids, conn)
        df.to_pickle('apache_dp_param.pkl')
        print(df)
        
        
        # expected_result = pd.DataFrame([
        #     {
        #         'PATIENT_ID':'10052895',
        #         'DIASTOLIC_PRESSURE_7D':[{"2017-01-24 10:00:00": "58"}, {"2017-01-24 02:00:00": "58"}]
        #     }
        # ])

        # for col in result.columns:
        #     if 'LAB' in col:
        #         result[col] = result[col].astype('float')

        # assert_frame_equal(df[expected_result.columns.tolist()],expected_result)