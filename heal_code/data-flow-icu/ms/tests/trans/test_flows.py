"""
    utility unit tests
"""
import unittest
from unittest.mock import patch, MagicMock
import pandas as pd
import numpy as np
import json
from trans.flows import proc_func
from utils import ErrorType
from utils import DummpyMsg



class TestUtility(unittest.TestCase):
    "Test stats functions"

    def setUp(self):
        pass
        # np.random.seed(10)
        # nrows, ncols = 20, 5
        # ds = pd.DataFrame(np.random.randn(nrows, ncols), columns=[f'col_{i}' for i in range(ncols)])
        # ds['cate_var'] = np.random.randint(1, 10, (nrows))
        # ds['cate_var'] = ds['cate_var'].astype('category')
        # self.ds = ds

    def tearDown(self):
        pass

    @patch('trans.dp.dp.dp_func')
    @patch('trans.inference.pred_func')
    def test_proc_func(self, mocked_pred_func, mocked_dp_func):
        "test_proc_func"
        mocked_pred_func.return_value = pd.DataFrame(
            {
                'pred': [np.NaN],
                'pred_level': [np.NaN],
                'pred_prop': [np.NaN],
                'able_to_pred': [np.NaN],
                'icustay_id': [np.NaN],
                'input_param': [np.NaN],
                'TYPE': [1],
                'X_CORRELATION_ID': ['sdf3'],
                'FINISH_STATUS': [1]
            }
        )
        mocked_dp_func.return_value = pd.DataFrame(
            {
                'icustay_id': [4],
                'feat0': [2],
                'feat1': [3],
                # 'X_CORRELATION_ID': ['sdf4']
            }
        )
        mocked_pred_func.__name__ = 'mocked_pred_func'
        mocked_dp_func.__name__ = 'mocked_dp_func'
        datas = [
            {
                'icustay_id': 1,
                'feat0': 5,
                'feat1': 3,
                'X_CORRELATION_ID': 'sdf1'
            },
            {
                'icustay_id': 2,
                'feat0': 2,
                'feat1': 1,
                'X_CORRELATION_ID': 'sdf2'
            },
            {
                'icustay_id': 3,
                'feat0': 0,
                'X_CORRELATION_ID': 'sdf3'
            },
            {
                'icustay_id': 4,
                'X_CORRELATION_ID': 'sdf4'
            },
            'data',
            dict(other_id=1)
        ]
        msgs = [
            DummpyMsg(
                json.dumps(data))
            for data in datas
        ]
        _, status_df, errors = proc_func(
            msgs, input_con=None, 
            pipe=None, id_vars=['icustay_id'],
            process_id="test_proc"
        )
        self.assertEqual(
            mocked_pred_func.call_args[1]['df'].icustay_id.tolist(),
            ['1', '2', '3', '4']
        )
        self.assertEqual(
            status_df.loc[status_df.X_CORRELATION_ID == 'sdf3', 'IS_SUCC'].item(), 1.0
        )
        self.assertEqual(
            [ErrorType.PARAM_CHK_ERR, ErrorType.PARAM_CHK_ERR],
            [error['error_type'] for error in errors]
        )