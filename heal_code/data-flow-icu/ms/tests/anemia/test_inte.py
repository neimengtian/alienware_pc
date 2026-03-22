import time
import random
import json
import pathlib
import numpy as np
import pandas as pd
from numpy.random import choice
import sys
sys.path.append('../..')
from model_run import config as sys_conf
from utils.queue_api import produce_msgs

import pandas as pd
from sqlalchemy import create_engine
import MySQLdb
from loguru import logger
url = 'mysql+mysqldb://root:bigdata@192.168.1.180:3308/persistence_crf?charset=utf8'


# need add some dump data

engine = create_engine(url,echo=False)
conn = engine.connect()
sql = 'select * from A_IN_HOS_PATIENT where INHOS_STATUS=2 OR INHOS_STATUS=3 order by CREATED_TIME desc limit 1';
df = pd.read_sql(sql,conn)
conn.close()
some_data_source = []
for idx in range(len(df)):
    dt = {}
    dt['PATIENT_ID'] = df.loc[idx,'PATIENT_ID']
    dt['INHOS_TIMES'] = df.loc[idx,'INHOS_TIMES']
    dt['X_CORRELATION_ID'] = 'sdfe23we-sfwfsdf-2'
    a = json.dumps(dt)
    some_data_source.append(a)

msgs = some_data_source*100
logger.info(msgs)
produce_msgs(msgs, [None]*len(some_data_source),sys_conf.KAFKA_SVR, sys_conf.KAFKA_LISTEN_TOPIC, use_delta=False)
