import unittest
import os
from unittest.mock import patch, MagicMock
import datetime
import pandas as pd
import numpy as np
import math
from sqlalchemy import create_engine
from pandas.testing import assert_frame_equal

from sepsis.dp.dp import sepsis_dp_func

class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_dp(self):
        "test_dp"

        kafka_message = pd.DataFrame([{
            'PATIENT_ID': '10052895',
            'INHOS_TIMES': '1',
            'IN_ICU_TIME': '2017-01-12 13:47:00',
            'SCHEDULED_TIME':'2017-01-25 00:00:00'
        }])

        ids = kafka_message[['PATIENT_ID']]
        # from model_run import config as sys_conf
        # engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        url = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence_icu?charset=utf8'
        engine = create_engine(url)
        conn = engine.connect()
        df = sepsis_dp_func(ids, kafka_message, conn)
        #print(df.columns.tolist())
        # df.to_pickle('aki_pred_param.pkl')
        # print(df)
        
        self.assertEqual(len(df),1)
        self.assertEqual(len(df.columns.tolist()), 110)
        
        ##1.入院信息    
        expected_INHOS_DIAG_NAME = '二尖瓣脱垂'
        self.assertEqual(df.at[0,'INHOS_DIAG_NAME'], expected_INHOS_DIAG_NAME)
               
        ##2.ICU入出信息    
        expected_DEPT_NAME_FROM = '滨江心脏大血管外科病区'
        self.assertEqual(df.at[0,'DEPT_NAME_FROM'], expected_DEPT_NAME_FROM)
        
        ##3.生命体征信息    
        expected_IN_LIQUID = ['{"2017-01-24 08:03:04": "1680"}']
        self.assertEqual(df.at[0,'IN_LIQUID'],expected_IN_LIQUID)
        
        #4.ICU监控信息
        expected_WEIGHT = ['{"2017-01-24 08:03:04": "86.5"}']
        self.assertEqual(df.at[0,'WEIGHT'], expected_WEIGHT)
        
        #5.1 检验血
        expected_LAB_RBC = ['{"2017-01-24 22:48:22": "2.31"}', '{"2017-01-24 20:04:41": "1.98"}', '{"2017-01-24 06:23:13": "2.56"}']
        self.assertEqual(df.at[0,'LAB_RBC'],expected_LAB_RBC)
        
        #5.2 检验尿
        # expected_LAB_UMA = np.NaN
        self.assertTrue(math.isnan(df.at[0,'LAB_UMA']))
        
        #6.用药信息
        self.assertTrue(math.isnan(df.at[0,'DRUG_DTIME_NAME']))
   
        #7.ICU护理信息
        expected_GCS = ['{"2017-01-24 20:00:00": 15.0}', '{"2017-01-24 08:00:00": 15.0}']
        self.assertEqual(df.at[0,'GCS'],expected_GCS)
   
        #8.微生物信息信息
        self.assertTrue(math.isnan(df.at[0,'LARDRU_DTIME_NAME']))
        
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
