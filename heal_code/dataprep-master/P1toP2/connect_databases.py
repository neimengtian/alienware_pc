# -*- coding: utf-8 -*-
"""
Created on Wed Jun 12 10:14:35 2019

@author: songyb

连接数据库
use to connect to database
"""

from sqlalchemy import create_engine
import pymysql
pymysql.install_as_MySQLdb()


def create_conn_mysql(url):
    '''
    创建mysql数据库连接
    use to create connect to mysql databases
    params:
        url: sqlalchemy url字符串
    '''
    try:
        conn_mysql = create_engine(url)
        print(f'mysql- {url} connected')
        return conn_mysql
    except Exception as e:
        print("Error:",e)
        
