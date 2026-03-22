# -*- coding: utf-8 -*-
"""
Created on Tue Jun 11 20:21:06 2019

@author: songyb

主程序,主逻辑文件
main file
"""
import time
import sys
import gc
from multiprocessing import Pool

import pandas as pd
import pymysql
pymysql.install_as_MySQLdb()

from processing_values import (change_itemcode_unit_to_format, 
                               convert_lab_detail_table,
                               split_time, clean_df)
from connect_databases import create_conn_mysql
from get_datas import (get_locale_config, get_lab_item_dict,
                       get_cols_dtype_dict, read_datas_from_P1)
from storage_datas import save_to_sql
                               
#persistence_raw数据库连接url
#url_p1 = "mysql+pymysqldb://root:bigdata@mysql_master:3306/persistence_raw?charset=utf8"
url_p1 = "mysql+mysqldb://root:bigdata@192.168.1.183:3310/persistence_raw?charset=utf8"
#persistence数据库连接url
#url_p2 = "mysql+mysqldb://root:bigdata@mysql_master:3306/persistence?charset=utf8"
url_p2 = "mysql+mysqldb://root:bigdata@192.168.1.183:3310/persistence?charset=utf8"

begin = sys.argv[1]
end = sys.argv[2]
# begin = '2019-08-06'
# end = '2019-08-07'

#读取配置表中的内容
locl_conf = get_locale_config(url_p2,'LOCALE_CONFIG')
#读取字典配置表中的内容
lab_dict_config = get_lab_item_dict(url=url_p1,lab_tb=locl_conf['lab_table_name'])
#读取强类型配置表内容
dtype_dict_df = get_cols_dtype_dict(url_p1,locl_conf['dtype_dict_tbname'])


#处理检验详表数据
def processing_lab_detail_datas(tablename, time_cols, time_tuple_list):
    '''
    处理实验室检验明细表的逻辑函数
    Handle the logical function of lab detail result
    params:
        tablename : 要处理的实验室检验明细表表名
        time_cols : 读取数据时使用的时间字段
        time_tuple_list : 由多个(开始时间,结束时间)元组组成的列表
    '''
    print(tablename)
    for time_tuple in time_tuple_list:
        print(time_tuple)
        tb_cols = "','".join(lab_dict_config[tablename])
        if len(tb_cols) > 0:
            read_start = time.time()
            df = read_datas_from_P1(url=url_p1, tablename=tablename,
                                time_cols=time_cols, 
                                lab_tbname=locl_conf['lab_table_name'],
                                merge_key=locl_conf['merge_key'],
                                lab_val=locl_conf['lab_value'],
                                lab_res=locl_conf['lab_result'],
                                item_code=locl_conf['item_code'],
                                detail_cols=tb_cols,
                                main_tb_name=locl_conf['lab_main_tb'],
                                detail_tb_name=locl_conf['lab_detail_tb'],
                                start_day=time_tuple[0], end_day=time_tuple[1])
            #print(df)
            read_end = time.time()
            print(f'数据读取用时:{read_end - read_start}')
            df.info(memory_usage='deep')
            if not df.empty:
                format_start = time.time()
                #对单位与301不同的值进行转换
                print(df.shape)
                format_df = change_itemcode_unit_to_format(df=df,
                    dict_of_item_code=lab_dict_config['item_code_dict'],
                    item_code=locl_conf['item_code'],
                    lab_val=locl_conf['lab_value'],
                    val_unit=locl_conf['lab_unit'], is_ai=True)
                #列转行
                convert_df = convert_lab_detail_table(df=format_df,
                                            idx_key_list=locl_conf['index_list'],
                                            upkey=locl_conf['merge_key'],
                                            item_code=locl_conf['item_code'],
                                            lab_val=locl_conf['lab_value'])
                format_end = time.time()
                print(f'数据列名转换用时:{format_end - format_start}')
                convert_df.info(memory_usage='deep')
                dtype_start = time.time()
                #强类型转换
                dtype_df = clean_df(df=convert_df, dtype_df=dtype_dict_df,
                                tablename=tablename, isutc=locl_conf['isutc'])
                dtype_end = time.time()
                print(f'数据类型标准化用时:{dtype_end - dtype_start}')
                if len(locl_conf['merge_key']) == 1:
                    dtype_df['BID'] = dtype_df[locl_conf['merge_key'][0]]
                else:
                    dtype_df['BID'] = dtype_df[locl_conf['merge_key'][0]].astype(str)
                for idx in range(1,len(locl_conf['merge_key'])):
                    dtype_df['BID'] += '_' + dtype_df[locl_conf['merge_key'][idx]].astype(str)
                dtype_df['BID'] = dtype_df['BID'].str.strip()
                save_start = time.time()
                #存入数据库
                dtype_df.to_pickle(f'{tablename}_1.pkl')
                #save_to_sql(url=url_p2, df=dtype_df, tablename=tablename)
                save_end = time.time()
                print(f'存入数据库用时:{save_end - save_start}')

#处理其他表
def processing_other_table_datas(tablename, time_cols, time_tuple_list):
    '''
    处理非实验室检验明细表的逻辑函数
    Handle the logical function of non-lab detail result
    params:
        tablename : 要处理的非实验室检验明细表表名
        time_cols : 读取数据时使用的时间字段
        time_tuple_list : 由多个(开始时间,结束时间)元组组成的列表
    '''
    print(tablename)
    for time_tuple in time_tuple_list:
        print(time_tuple)
        read_start = time.time()
        #读取数据
        df = read_datas_from_P1(url=url_p1, tablename=tablename,
                                time_cols=time_cols,
                                lab_tbname=locl_conf['lab_table_name'],
                                start_day=time_tuple[0], end_day=time_tuple[1])
        read_end = time.time()
        print(f'数据读取用时：{read_end - read_start}')
        if not df.empty:
            if tablename.startswith('DICT_') == False:
                df = df.drop_duplicates(subset=locl_conf[tablename],keep='last')
                if len(locl_conf[tablename]) == 1:
                    df['BID'] = df[locl_conf[tablename][0]]
                else:
                    df['BID'] = df[locl_conf[tablename][0]]
                    for idx in range(1,len(locl_conf[tablename])):
                        df['BID'] += '_' + df[locl_conf[tablename][idx]].astype(str)
                df['BID'] = df['BID'].str.strip()
            dtype_start = time.time()
            #强类型转换
            dtype_df = clean_df(df=df, dtype_df=dtype_dict_df,
                                tablename=tablename, isutc=locl_conf['isutc'])
            dtype_end = time.time()
            print(f'数据类型标准化用时:{dtype_end - dtype_start}')
            save_start = time.time()
            #存入数据库
            save_to_sql(url=url_p2, df=dtype_df, tablename=tablename)
            save_end = time.time()
            print(f'存入数据库用时:{save_end - save_start}')
def data_clean(url, begin, end):
    '''
    执行函数
    Executive function
    params
        url : sqlalchemy对应的persistence_raw库连接url字符串
        begin : 命令行传入的第一个时间
        end : 命令行传入的第二个时间
    '''    
    time_cols = locl_conf['time_cols2']
    table = locl_conf['tablename']
    if table == 'alltb':
        table_list = locl_conf['P1_tables']
    elif table == 'detail':
        table_list = locl_conf['lab_table_name']
    elif table == 'other':
        table_list = list(set(locl_conf['P1_tables']) - set(locl_conf['lab_table_name']))
    elif isinstance(table,list):
        table_list =  table
    for tablename in table_list: 
        if locl_conf['date_mode'] == 'hour':
            if tablename in locl_conf['lab_table_name']:
                tb_name = 'GLB_LAB_DETAIL_RESULT'
            else:
                tb_name = tablename
            p1_count_sql = f"select count(*) from {tb_name} \
                where {time_cols} >= '{begin}' and {time_cols} < '{end}'"
            conn = create_conn_mysql(url)
            p1_count_df = pd.read_sql(p1_count_sql,conn)
            conn.dispose()
            if int(p1_count_df['count(*)']) >= 200000:
                time_sql = f"select DATE_ADD(max(DATA_DTIME),INTERVAL 1 day) as MAX_TIME\
                            , min(DATA_DTIME) as MIN_TIME \
                            from {tb_name} where UPDATE_TIME >= '{begin}' and UPDATE_TIME < '{end}'"
                conn = create_conn_mysql(url)
                maxmin_time_df = pd.read_sql(time_sql,conn)
                conn.dispose()
                maxmin_time_df = maxmin_time_df.astype(str)
                maxmin_time_df = maxmin_time_df.applymap(lambda x: x[:10])
                begin = maxmin_time_df.at[0,'MIN_TIME']
                end = maxmin_time_df.at[0,'MAX_TIME']
                time_cols = locl_conf['time_cols1']
                locl_conf['date_mode'] = 'day'
        #拆分传入时间
        time_tuple_list = split_time(start_day=begin, end_day=end,
                                    time_forward=locl_conf['time_forward'],
                                    time_backward=locl_conf['time_backward'],
                                    date_mode = locl_conf['date_mode'])
        #time_tuple_list = [('2019-05-01','2019-05-02')]
        if locl_conf['multiprocess']:
            #创建进程池(由于公司自己的服务器是16个CPU因此设置9个进程池)
            p = Pool(int(locl_conf['pool_count']))
            if tablename in locl_conf['lab_table_name']:
                p.apply_async(processing_lab_detail_datas,(tablename,))
            else:
                p.apply_async(processing_other_table_datas,(tablename,))
            p.close()
            p.join() 
        else:
            if tablename in locl_conf['lab_table_name']:
                processing_lab_detail_datas(tablename,time_cols,time_tuple_list)
            else:
                processing_other_table_datas(tablename,time_cols,time_tuple_list)
            
    
    
if __name__ == '__main__':
    s = time.time()
    data_clean(url_p1, begin, end)
    e = time.time()
    print(f'process:{e-s}')
    print('Task is successfully and no failed')
    
#python P1_to_P2.py 2019-06-01 2019-07-01
