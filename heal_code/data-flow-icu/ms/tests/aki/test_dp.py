import unittest
import os
from unittest.mock import patch, MagicMock
import datetime
import pandas as pd
import numpy as np
import math
from sqlalchemy import create_engine
from pandas.testing import assert_frame_equal

from aki.dp.dp import dp_aki_func,dp_aki_diag_func,dp_aki_pred_func

class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_dp(self):
        "test_dp"


        #1. test aki pred dp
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
        url = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence_icu?charset=utf8'
        engine = create_engine(url)
        conn = engine.connect()
        # df = dp_aki_diag_func(ids,df_kafka_message, conn)
        
        df = dp_aki_pred_func(ids,df_kafka_message, conn)

        # df.to_pickle('dp_aki_param.pkl')
        print(df)
        print(df.columns.tolist())
        
        self.assertEqual(len(df),1)
        self.assertEqual(len(df.columns.tolist()), 64)
        
        ##1.入院信息    
        expected_INHOS_DIAG_NAME = '二尖瓣脱垂'
        expected_BI_INHOS_DAYS = 29
        self.assertEqual(df.at[0,'INHOS_DIAG_NAME'],expected_INHOS_DIAG_NAME)
        self.assertEqual(df.at[0,'BI_INHOS_DAYS'],expected_BI_INHOS_DAYS)
               
        ##2.ICU入出信息    
        # expected_DEPT_NAME_TO = '滨江心脏大血管外科病区'
        # self.assertEqual(df.at[0,'DEPT_NAME_TO'],expected_DEPT_NAME_TO)
        
        ##3.生命体征信息    
        # expected_RESPIRATORY_RATE_7D = ['{"2017-01-24 17:28:06": "16"}', '{"2017-01-24 16:04:28": "18"}'] 
        # self.assertEqual(df.at[0,'RESPIRATORY_RATE_7D'],expected_RESPIRATORY_RATE_7D)
        
        # #4.ICU监控信息
        # expected_DIASTOLIC_PRESSURE_7D = ['{"2017-01-24 10:00:00": "58"}', '{"2017-01-24 02:00:00": "58"}'] 
        # self.assertEqual(df.at[0,'DIASTOLIC_PRESSURE_7D'],expected_DIASTOLIC_PRESSURE_7D)
        
        #5.1 检验血
        expected_LAB_HB_7D = ['{"2017-01-19 15:32:25": "75"}']
        self.assertEqual(df.at[0,'LAB_HB_7D'],expected_LAB_HB_7D)
        
        #5.2 检验尿
        # expected_LAB_UMA_7D = np.NaN
        # self.assertTrue(math.isnan(df.at[0,'LAB_UMA_7D']))
        
        # #6.用药信息
        # expected_DRUG_IOD_7D = ['{"2017-01-24 11:16:45": 1.0}']
        # self.assertEqual(df.at[0,'DRUG_IOD_7D'],expected_DRUG_IOD_7D)
   
        # #7.ICU护理信息
        # expected_CVP_7D = ['{"2017-01-24 12:00:00": "2"}', '{"2017-01-18 13:00:00": "4"}'] 
        # self.assertEqual(df.at[0,'CVP_7D'],expected_CVP_7D)
   
        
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