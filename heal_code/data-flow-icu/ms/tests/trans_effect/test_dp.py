import unittest
import os
from unittest.mock import patch, MagicMock
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
from pandas.testing import assert_frame_equal

from trans_effect.dp import dp

class TestUtility(unittest.TestCase):
    "Test dp functions"

    def setUp(self):
        pass

    def tearDown(self):
        pass

    def test_dp(self):
        "test_dp"
        # ids = pd.DataFrame({
        #     'PATIENT_ID': ['Y1167225'],
        #     'INHOS_TIMES': [2]
        # })
        
        ids = pd.DataFrame({
            'PATIENT_ID': ['Y1167225', 'Y1666659'],
            'INHOS_TIMES': [2,15]
        })


        # from model_run import config as sys_conf
        # engine = create_engine(sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
        url = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence?charset=utf8'
        engine = create_engine(url)
        conn = engine.connect()
        df = dp.dp_func(ids, conn)
        self.assertEqual(len(df.columns.tolist()), 22)

        # result = pd.DataFrame([{
        #     'PATIENT_ID':'Y1167225',
        #     'INHOS_TIMES':'2',
            # 'HXB_UNIT':1.5,
            # 'XXB_UNIT':0,
        #     'AF_LAB_HB':122,
        #     'BE_LAB_HB':92
        # }])

        result = pd.DataFrame([
            {
                'PATIENT_ID':'Y1167225',
                'INHOS_TIMES':'2',
                'HXB_UNIT':1.5,
                'XXB_UNIT':np.NAN,
                'AF_LAB_HB':122,
                'BE_LAB_HB':92
            },
            {
                'PATIENT_ID':'Y1666659',
                'INHOS_TIMES':'15',
                'HXB_UNIT':2,
                'XXB_UNIT':np.NAN,
                'AF_LAB_HB':96,
                'BE_LAB_HB':np.NAN
            }
        ])

        for col in result.columns:
            if 'LAB' in col:
                result[col] = result[col].astype('float')

        assert_frame_equal(df[result.columns.tolist()],result)