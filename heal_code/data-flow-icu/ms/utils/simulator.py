from typing import List
import random
import time
import pandas as pd
import uuid
import json
from sqlalchemy import create_engine
from pandas.io.json import json_normalize


class Simulator:
    def __init__(self, datas: List, nb=5, intervals=(1, 5)):
        self._datas = datas
        self._nb_togo = nb
        self._intervals = intervals

    def __iter__(self):
        return self
    
    def __next__(self):
        if len(self._datas) == 0 or self._nb_togo == 0:
            raise StopIteration
        
        time.sleep(random.randint(*self._intervals))
        self._nb_togo = self._nb_togo - 1
        BZ = 16
        bz = min(random.randint(1, len(self._datas) //2), BZ)
        return random.choices(self._datas, k=bz)

def get_events(sys_conf, limit=1000):
    return sql2event(
        sys_conf,
        sql_equery=f"select PATIENT_ID, INHOS_TIMES from ICU_INOUT_INFO WHERE DEPT_CODE_TO IS NOT NULL limit {limit}",
        need_parmas=False)
    

def sql2event(sys_conf, sql_equery:str, need_parmas:bool=False):
    if not sql_equery:
        return []
    intput_engine = create_engine(
        sys_conf.INPUT_SQLALCHEMY_DATABASE_URI,
        pool_recycle=sys_conf.SQLALCHEMY_POOL_RECYCLE,
        pool_size=5, max_overflow=5)
    input_con = intput_engine.connect()
    if not need_parmas:
        df = (
            pd.read_sql(
                sql_equery,
                input_con
            )
            .rename(
                {
                    "patient_id": "PATIENT_ID",
                    "inhost_times": "INHOS_TIMES",
                },
                axis=1
            )
        )
    else:
        df = pd.read_sql(sql_equery, input_con)
        df = json_normalize(
            [
                json.loads(record['PARAM']) 
                for record in df.to_dict('record')
            ]
        )
    # overwrite correlation ID
    df = (
        df
        .pipe(
            lambda x: x.assign(**{'X_CORRELATION_ID': [str(uuid.uuid4()) for _ in range(len(x))]})
        )
    )
    return df.to_dict('record')