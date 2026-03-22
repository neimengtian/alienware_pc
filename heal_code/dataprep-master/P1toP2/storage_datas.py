# -*- coding: utf-8 -*-
"""
Created on Wed Jun 12 10:59:34 2019

@author: songyb

存储数据
use to storage datas
"""
import gc

import pandas as pd
import numpy as np

import pymysql
from connect_databases import create_conn_mysql
from sqlalchemy.types import NVARCHAR,Integer,Float,DateTime


def mapping_df_types(df):
    """
    pandas.to_sql时标记df数据各列类型
    Mark the type of each column of df when use pandas.to_sql()
    params:
        df : 需要标记的df数据 
    """
    dtypedict = {}
    for i,j in zip(df.columns, df.dtypes):
        if "object" in str(j):
            dtypedict.update({i:NVARCHAR(length=255)})
        elif "float" in str(j):
            dtypedict.update({i:Float(precision=2, asdecimal=True)})
        elif "int" in str(j):
            dtypedict.update({i:Integer()})
        elif "datetime" in str(j):
            dtypedict.update({i:DateTime()})
    return dtypedict


def save_to_sql(url, df, tablename):
    '''
    将数据存入数据库中
    Store the data in the database
    params:
        url : sqlalchemy对应的persistence_dtype/persistence库连接url字符串
        df : 需要存入数据库中的df数据
        tablename : 出入数据对应的数据库中的表
    '''
    df = df.replace({np.NaN:None})
    new_df = df.copy()
    total_count = new_df.shape[0]
    if (int(total_count) % 500) == 0:
        n = (int(total_count) // 500)
    else:
        n = (int(total_count) // 500) + 1
    m = 1
    while m <= n:
        sub_df = new_df.iloc[((m - 1) * 500):(m * 500)]
        cols = new_df.columns.tolist()
        cols_name = ','.join(cols)
        wld = '%s'
        wld_card = ','.join([wld] * len(cols))
        print([wld] * len(cols))
        update_list = []
        for col in cols:
            update_list.append(f'{col} = values({col})')
        update_str = ','.join(update_list)
        upsert_sql = f"insert into {tablename} ({cols_name}) \
                        values ({wld_card}) on duplicate key update {update_str};"
        data_list = [None] * len(cols)
        blocks = sub_df._data.blocks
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
        conn = create_conn_mysql(url)
        num = 0
        while num <= 50:
            try:
                print(upsert_sql)
                print(f"----save the {m} part datas to {tablename}----")
                conn.execute(upsert_sql,list_data)
                print(f"the {m} part datas storage successfully")
                break
            except Exception as e:
                print('Error,',e)
                num += 1
        conn.dispose()
        gc.collect()
        m += 1

        
