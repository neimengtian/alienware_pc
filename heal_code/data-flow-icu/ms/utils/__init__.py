import json, math, time, pathlib
from typing import List
from functools import partial
import pandas as pd
import numpy as np
import requests
from utils.queue_api import produce_msgs 
from utils.checker import check_output
from contextlib import contextmanager
from sqlalchemy.pool import NullPool
from sqlalchemy import create_engine
from pandas.api.types import is_datetime64tz_dtype
import re

# from trans.flows import proc_func
import os
from loguru import logger

from pandas.api.types import (
    is_string_dtype
)
from asyncjob import (
    flows_func, pred_func, ErrorType,
    async_ms
)

def get_conn(sys_conf, is_pooling=False):
    if is_pooling:
        create_engine_fn = partial(
            create_engine,
            pool_recycle=sys_conf.SQLALCHEMY_POOL_RECYCLE,
            pool_size=5, max_overflow=5,
            pool_pre_ping=True)
    else:
        create_engine_fn = partial(
            create_engine,
            pool_recycle=sys_conf.SQLALCHEMY_POOL_RECYCLE,
            poolclass=NullPool
        )

    intput_engine = create_engine_fn(
        sys_conf.INPUT_SQLALCHEMY_DATABASE_URI)
    input_con = intput_engine.connect()

    # output db
    output_engine = create_engine_fn(
        sys_conf.OUTPUT_SQLALCHEMY_DATABASE_URI)
    output_con = output_engine.connect()

    # monitor db
    if sys_conf.MNT_SQLALCHEMY_DATABASE_URI:
        mnt_engine = create_engine_fn(
            sys_conf.MNT_SQLALCHEMY_DATABASE_URI,)
        mnt_con = mnt_engine.connect()
    else:
        mnt_con = None
    return input_con, output_con, mnt_con

def df2json(df):
    df = df.assign(**{col: df[col].fillna('') for col in df.columns if is_string_dtype(df[col])})
    return [json.dumps(glorify_dict(item), ensure_ascii=False) for item in df.to_dict(orient='records',)]

def glorify_float(data):
    pres = 10e3
    if math.isnan(data): 
        return None
    else:
        return round(data, 3)

def glorify_dict(data):
    res = None
    isna = pd.isna(data) if isinstance(pd.isna(data), bool) else pd.isna(data).all()
    if isna:
        res = ''
    elif isinstance(data, float):
        res = glorify_float(data)
    elif isinstance(data, np.int64):
        res = np.asscalar(data)
    elif isinstance(data, pd.Timestamp):
        data = pd.Timestamp(str(data),tz='Asia/Shanghai')
        res = int(data.value // 1e6)
    elif isinstance(data, dict):
        res = {key: glorify_dict(data[key]) for key in data}
    elif isinstance(data, list):
        res = [glorify_dict(item) for item in data]
    else:
        res = data
    return res


def load_patient_base(ids, conn, table_name):
    sql = f"select * from {TBL_NAME_MAP[table_name]} WHERE {ids2query(ids)}"
    # sql = f"select * from {TBL_NAME_MAP[table_name]} limit 2"
    df = pd.read_sql(sql, conn)
    return df
def load_all(ids, conn, table_name):
    sql = f"select * from {TBL_NAME_MAP[table_name]}"
    df = pd.read_sql(sql, conn)
    return df

def ids2query(ids):
    # id 2 query
    querys = []
    for _, row in ids.iterrows():
        pairs = []
        for var, val in zip(row.index.tolist(), row.tolist()):
            if var != 'INHOS_TIMES':
                pairs.append(f'{var} = "{val}"')
            else:
                if val.isnumeric() and int(val)>0:
                    pairs.append(f'{var} = {val}')
        querys.append(' AND '.join(pairs))
    return querys[0] if len(querys) < 2 else '( (' + ') OR ('.join(querys) + '))'

def get_df_first(df_filter, ms_var, grp_key, sort_asc):
    return  (
        df_filter
        .sort_values([grp_key,ms_var],ascending=sort_asc)
        .set_index(grp_key)
        .groupby(grp_key)
        .first()
        .reset_index()
    )

def get_df_first_rf1(df_filter, ms_var, grp_key, sort_asc):
    # all empty head
    empty_cols = {
        key: str(df_filter[key].dtype) for key in df_filter.columns if df_filter[key].isnull().values.any()
    }
    tzs = {
        col: df_filter[col].dt.tz
#         for col in df_filter.select_dtypes(include=[np.datetime64]).columns
        for col in df_filter.columns
        if is_datetime64tz_dtype(df_filter[col])
    }
    df_fill = (
        df_filter
        .sort_values([grp_key,ms_var],ascending=sort_asc)
        .set_index(grp_key)
        .groupby(grp_key)
        .bfill()
        
    )
    df_first = df_fill.groupby(grp_key).first().reset_index()
    # recover timezone information and NaN dtypes
    for col in tzs:
        df_first[col] = df_first[col].dt.tz_localize('UTC')
        df_first[col] = df_first[col].dt.tz_convert('Asia/Shanghai')
    return df_first.astype(empty_cols)

def get_df_first_org(df_filter, ms_var, grp_key, sort_asc):
    df_fill = df_filter.sort_values([grp_key,ms_var],ascending=sort_asc).set_index(grp_key).groupby(grp_key).transform(lambda x: x.fillna(method='bfill', axis=0))
    df_first = df_fill.groupby(grp_key).first().reset_index()
    return df_first

@contextmanager
def timer(title):
    t0 = time.time()
    yield
    logger.info("{} - done in {:.3f}s".format(title, time.time() - t0))


class DummpyMsg():
    def __init__(self, msg_value):
        self._value = msg_value
    def value(self):
        return self._value.encode('utf-8')
    def __repr__(self):
        return self._value

TBL_NAME_MAP = {
    'ICU_INOUT_INFO':'ICU_INOUT_INFO'.lower(),
    'ICU_NURSING_RECORD':'ICU_NURSING_RECORD'.lower(),
    'ICU_MONITOR_RECORD':'ICU_MONITOR_RECORD'.lower(),
    'GLB_LAB_DETAIL_RESULT':'GLB_LAB_DETAIL_RESULT'.lower(),
    'GLB_LAB_RESULT':'GLB_LAB_RESULT'.lower(),
    'GLB_IN_HOS_INFO':'GLB_IN_HOS_INFO'.lower(),
    'GLB_OUT_HOS_INFO':'GLB_OUT_HOS_INFO'.lower(),
    'GLB_OP_INFO':'GLB_OP_INFO'.lower(),
    'TRF_BLD_APP_REC':'TRF_BLD_APP_REC'.lower(),
    'TRF_BLD_SEND_REC':'TRF_BLD_SEND_REC'.lower(),
    'TRF_BLD_TRANS_REC':'TRF_BLD_TRANS_REC'.lower(),
    'GLB_VITAL_SIGNS': 'GLB_VITAL_SIGNS'.lower(),
    'GLB_DRUG_REC': 'GLB_DRUG_REC'.lower(),
    'GLB_DIAG_INFO': 'GLB_DIAG_INFO'.lower(),
    'GLB_ORDER_REC': 'GLB_ORDER_REC'.lower(),
    'GLB_EMR_SET':'GLB_EMR_SET'.lower(),
    'GLB_LAB_LARDRU':'GLB_LAB_LARDRU'.lower()
}


def upsert(con,tablename,df_data):
    
    df_data = df_data.replace({np.NaN:None})
    df_data = df_data.replace({np.datetime64('NaT'):None})
    df_data = df_data.astype(object)
    
    # init sql
    cols = df_data.columns.tolist()
    cols_name = ','.join(cols)
    wld = '%s'
    #wld = '?'
    wld_card = ','.join([wld] * len(cols))
    upsert_sql = f"insert into {tablename} ({cols_name}) \
                    values ({wld_card}) on duplicate key update "
    for col in cols[:-1]:
        upsert_sql += f'{col} = values({col}),'
    upsert_sql += f'{cols[-1]} = values({cols[-1]});'
        
    # init data
    data_list = [None] * len(cols)
    blocks = df_data._data.blocks
    for i in range(len(blocks)):
        b = blocks[i]
        if b.is_datetime:
            # convert to microsecond resolution so this yields
            # datetime.datetime
            d = b.values.astype('M8[us]').astype(object)
        else:
            d = np.array(b.get_values(), dtype=object)
        for col_loc, col in zip(b.mgr_locs, d):
            data_list[col_loc] = col
    chunk_iter = zip(*[arr for arr in data_list])
    list_data = list(chunk_iter)

    # save data
    con.execute(upsert_sql,list_data)


def match_float(x):
    '''
    通过正则表达式匹配,将无法转为浮点数的数据转换为浮点数
    use regex to make the value to float type
    '''
    if x is None or x == '':
        return np.NaN
    elif isinstance(x, float):
        return x
    elif isinstance(x, int):
        return float(x)
    else:
        if re.findall(r"-?\d+\.?\d*", x): #提取字符串中的正负浮点数
            result = re.findall(r"-?\d+\.?\d*", x)[0]
        elif re.findall(r"-?\d+-?\d*", x): #提取字符串中的类似正负'x-x'的数据,将其中的'-'转为小数点,将数据转为浮点数
            result = re.findall(r"-?\d+-?\d*", x)
            list_result = list(result[0])
            x = list_result.index('-',1)
            list_result[x] = '.'
            result = ''.join(list_result)
            result = result[0]
            result = re.findall(r"-?\d+\.?\d*",result)
        elif re.findall(r'^\d+',x): #提取字符串中的整数,并转为浮点数
            result = re.findall(r'^\d+',x)[0]
        else:
            result = None
        return float(result) if result else np.NaN
    

def match_int(x):
    '''
    通过正则表达式匹配,将无法转为整型数的数据转换为整型数
    use regex to make the value to int type
    '''
    if x is None or x == '':
        return np.NaN
    elif isinstance(x, int):
        return x
    else: 
        result = re.findall(r"-?\d+", x) #提取字符串中的整数
        return int(result[0]) if result else np.NaN
