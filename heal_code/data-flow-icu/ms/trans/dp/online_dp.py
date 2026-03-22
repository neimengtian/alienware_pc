#%% 
from contextlib import contextmanager
import time
import numpy as np
import pandas as pd
from sqlalchemy import create_engine
from loguru import logger
import sys
sys.path.append('/Users/kevindu/Documents/workspace/data-flow/ms_trans_be_oper/dp')
import dp_lib


@contextmanager
def timer(title):
    t0 = time.time()
    logger.info(f'Start to process {title}')
    yield
    logger.info("{} - done in {:.0f}s".format(title, time.time() - t0))

#%% 
url_mysql = "mysql+mysqldb://root:bigdata@192.168.255.50:3308/persistence?charset=utf8"
is_debug = True
engine = create_engine(url_mysql)
conn = engine.connect()


ids = pd.DataFrame({
    'PATIENT_ID': ['Y1699754', 'A285730'],
    'INHOS_TIMES': [1, 1]
})

#%%
hist_df_dict = {}
for table in dp_lib.all_tables:
    with timer(f'Reading {table}'):
        cl_func = eval(f'dp_lib.cl_{table}')
        load_func = eval(f'dp_lib.load_patient_{table}')
        df = load_func(ids, conn, table)
        hist_df_dict[table] = cl_func(df)
with timer(f'Merging ...'):
    df_final = dp_lib.merge_data(hist_df_dict)
