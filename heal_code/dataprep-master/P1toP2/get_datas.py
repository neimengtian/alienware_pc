# -*- coding: utf-8 -*-
"""
Created on Wed Jun 12 10:45:14 2019

@author: songyb

获取数据
use to get dict or tables datas
"""
from datetime import datetime
from datetime import timedelta

import pandas as pd

from connect_databases import create_conn_mysql
from processing_values import match_float


def get_locale_config(url,locl_conf_tb):
    '''
    读取医院参数配置表中的数据并生成键值对字典
    Read the data in the hospital parameter configuration table and generate the key-value pair dictionary
    params:
        url : sqlalchemy对应的persistence_dtype/persistence库连接url字符串
        locl_conf_tb : persistence_dtype/persistence库中LOCALE_CONFIG表
    '''
    sql = f"select * from {locl_conf_tb}"
    print(sql)
    conn = create_conn_mysql(url)
    locl_conf_df = pd.read_sql(sql,conn)
    conn.dispose()
    cols = ['KEY','VALUE']
    locl_conf_df = locl_conf_df.loc[:,cols]
    def change_type(x):
        try:
            result = eval(x)
        except:
            result = x
        return result
    locl_conf_df['VALUE'] = locl_conf_df['VALUE'].map(change_type)
    dict_conf = locl_conf_df.set_index('KEY').T.to_dict(orient='records')[0]
    return dict_conf


def get_lab_test_code(x):
    L_code = list(x)
    L_testcode = L_code[8:]
    testcode = ''.join(L_testcode).strip()
    return testcode


def get_lab_item_dict(url, lab_tb):
    '''
    获取医院及公司配置字典表内容并生成字典
    Get the hospital and company configuration dictionary table contents and generate the dictionary
    params:
        url : sqlalchemy对应的persistence_raw库连接url字符串
        lab_tb : 输血:P2库中九张APP表表名列表,PBM:实验室检验配置的表名列表
    '''
    dict_conf = {}
    hos_conf_sql = 'select * from DICT_HOSPITAL_LAB_ITEM'
    lab_conf_sql = 'select * from DICT_LAB_ITEM'
    sub_conf_sql = 'select * from DICT_LAB_SUBJECT'
    conn = create_conn_mysql(url)
    hos_conf_df = pd.read_sql(hos_conf_sql,conn)
    lab_conf_df = pd.read_sql(lab_conf_sql,conn)
    sub_conf_df = pd.read_sql(sub_conf_sql,conn)
    conn.dispose()
    hos_conf_df['CODE'] = hos_conf_df['CODE'].map(lambda x: x.strip())
    item_df = pd.merge(lab_conf_df, hos_conf_df, left_on='CODE',
                       right_on='DICT_LAB_ITEM_CODE', how='outer', suffixes=('_lab','_hos'))
    dict_conf['item_code_dict'] = {}
    item_df = item_df[
                        (item_df['CODE_lab'].notnull())
                        &(item_df['CODE_hos'].notnull())
                        ]
    item_df['CODE_lab'] = item_df['CODE_lab'].map(lambda x : x.strip().split('-')[1])
    coef_1_cols = ['CODE_hos','CODE_lab']
    coef_1_df = item_df[item_df['CONV_COEF'] == '1'].loc[:,coef_1_cols]
    coef_1 = coef_1_df.set_index('CODE_hos').T.to_dict(orient='list')
    dict_conf['item_code_dict'].update(coef_1)
    coef_other_cols = ['CODE_hos','CODE_lab','UNIT_hos','CONV_COEF']
    coef_other_df = item_df[item_df['CONV_COEF'] != '1'].loc[:,coef_other_cols]
    coef_other = coef_other_df.set_index(f'CODE_hos').T.to_dict(orient='list')
    dict_conf['item_code_dict'].update(coef_other)
    item_df['CODE_hos'] = item_df['CODE_hos'].astype(str)
    item_df['CODE_hos'] = item_df['CODE_hos'].map(
                    lambda x : x.strip().replace('%','%%') if '%' in x else x.strip()
                    )
    for tb_name in lab_tb:
        dict_conf[tb_name] = tuple(item_df.loc[item_df['SUBJECT_CODE']==tb_name,'CODE_hos'].tolist())
    dict_conf['subject_code_dict'] = {}
    subject_cols = ['CODE','NAME','SUB_CODE']
    sub_conf_df = sub_conf_df.loc[:,subject_cols]
    dict_conf['subject_code_dict'] = sub_conf_df.set_index('CODE').T.to_dict(orient='list')
    return dict_conf
    

def get_cols_dtype_dict(url,dtype_dict_name):
    '''
    获取表字段标准类型配置数据
    Gets table field standard type configuration data
    params:
        url : sqlalchemy对应的persistence_raw库连接url字符串
        dtype_dict_name : persistence_raw库中DICT_TABLE_COLUMNS_TYPE表
    '''
    sql = f"select * from {dtype_dict_name}"
    conn = create_conn_mysql(url)
    dtype_df = pd.read_sql(sql,conn)
    conn.dispose()
    return dtype_df


def read_datas_from_P1(url, tablename, time_cols, lab_tbname, merge_key=None, lab_val=None,
                       lab_res=None, item_code=None, detail_cols=None, main_tb_name=None,
                       detail_tb_name=None, start_day=None, end_day=None):
    '''
    读取P1库中数据
    use to read datas from persistence_raw
    params:
        url : sqlalchemy对应的persistence_raw库连接url字符串
        tablename : 需要进行数据清洗的表
        time_cols : 读取表数据时使用的时间字段
        lab_tbname : 实验室检验(APP开头)表名组成的列表
        merge_key : 实验室检验明细表与实验室检验主表进行关联的字段名列表
        lab_val : 实验室检验明细表检验结果(LAB_VALUE)存放的列(如果定性结果与定量结果不在一列,则为定量结果列(LAB_VALUE))
        lab_val : 当实验室检验明细表定性结果与定量结果不在一列时,此处为定性结果列(LAB_RESULT),否则为空
        item_code : 实验室检验明细表ITEM_CODE(医院检验项目编码)列
        detail_cols : 医院ITEM_CODE中分别属于各实验室检验子表的ITEM_CODE组成的字符串
                      例:医院ITEM_CODE中1,2,3对应APP_LAB_BCM表中的检验项则值为:1','2','3
        main_tb_name : 实验室检验主表表名
        detail_tb_name : 实验室检验明细表表名
        start_day : 分段读取数据时每段的开始时间
        end_day : 分段读取数据时每段的结束时间
    '''
    if tablename.startswith('DICT_'):
        sql = f"select * from {tablename}"
        print(sql)
        conn = create_conn_mysql(url)
        df = pd.read_sql(sql,conn)
        conn.dispose()
    elif tablename in lab_tbname:
        mergekey_sql = f"select {merge_key[0]} from {detail_tb_name} \
                        where {time_cols} >= '{start_day}' \
                        and {time_cols} < '{end_day}'"
        conn = create_conn_mysql(url)
        mergekey_df = pd.read_sql(mergekey_sql,conn)
        conn.dispose()
        if mergekey_df.empty:
            print(f'No datas in {detail_tb_name} when {time_cols} between {start_day} and {end_day}')
            df = pd.DataFrame()
            return df
        else:
            mergekey_str = "','".join(mergekey_df[merge_key[0]].drop_duplicates().tolist())
            detail_sql = f"select * from {detail_tb_name} \
                            where {merge_key[0]} in ('{mergekey_str}') \
                            and {item_code} in ('{detail_cols}')"
            main_sql = f"select * from {main_tb_name} \
                            where {merge_key[0]} in ('{mergekey_str}')"
            #print(detail_sql)
            #print(main_sql)
            conn = create_conn_mysql(url)
            detail_df = pd.read_sql(detail_sql,conn)
            main_df = pd.read_sql(main_sql,conn)
            conn.dispose()
            if detail_df.empty:
                print("Table DICT_HOSPITAL_LAB_ITEM's CODE con't match Table GLB_LAB_DETAIL_RESULT's ITEM_CODE")
                df = pd.DataFrame()
                return df
            else:
                main_cols = ['ID', 'BID', 'PATIENT_ID', 'OUTP_ID', 'INP_ID', 
                            'INHOS_TIMES', 'APPLY_NO', 'APPLY_DEP', 'APPLY_DEP_NAME',
                            'APPLY_DTIME', 'GET_DTIME', 'SEND_DTIME', 'TEST_DTIME',
                            'REPORT_DTIME', 'REPORT_NO']
                detail_cols = ['REPORT_NO', 'REPORT_SEQ', 'ITEM_CODE', 'LAB_VALUE',
                                'VALUE_UNIT', 'LAB_RESULT', 'DATA_DTIME', 'HOS_CODE',
                                'CREATE_TIME', 'UPDATE_TIME', 'CREATE_USER', 'UPDATE_USER']
                main_cols.extend(merge_key)
                main_cols = list(set(main_cols))
                detail_cols.extend(merge_key)
                detail_cols = list(set(detail_cols))
                main_df = main_df.loc[:,main_cols]
                new_detail_df = detail_df.loc[:,detail_cols]
                # first_detail_df = new_detail_df.sort_values(
                #                                             ['REPORT_NO','DATA_DTIME']
                #                                             ).groupby('REPORT_NO').head(1)
                # first_detail_df['judge_time'] = first_detail_df['DATA_DTIME'].map(
                #                 lambda x : (datetime.strptime(x,"%Y-%m-%d %H:%M:%S") 
                #                             + timedelta(hours=48)).strftime("%Y-%m-%d %H:%M:%S")
                #                                                                     )
                # judge_cols = ['REPORT_NO','judge_time']
                # judge_detail_df = first_detail_df.loc[:,judge_cols]
                # detail_df_new = pd.merge(
                #                             new_detail_df,
                #                             judge_detail_df,
                #                             on='REPORT_NO',
                #                             how='left'
                #                             )
                # final_detail_df = detail_df_new[
                #                                     detail_df_new['DATA_DTIME'] 
                #                                     < detail_df_new['judge_time']
                #                                 ]
                final_detail_df = new_detail_df.copy()
                if lab_res:
                    print(lab_res)
                    final_detail_df.loc[
                                        final_detail_df[lab_val].isnull(),
                                        lab_val
                                        ] = final_detail_df.loc[
                                                                final_detail_df[lab_val].isnull(),
                                                                lab_res
                                                                ]
                try:
                    df = pd.merge(final_detail_df, main_df, on=merge_key, how='left',
                                validate='m:1')
                except:
                    print(f'Because {merge_key} in lab main tb not unique')
                    print(f'So we drop lab main tb duplicates record with {merge_key} and keep the last info')
                    main_df = main_df.drop_duplicates(subset=merge_key,keep='last')
                    df = pd.merge(final_detail_df, main_df, on=merge_key, how='left')
                df['ITEM_CODE'] = df['ITEM_CODE'].map(lambda x: x.strip())
                #df['DATA_DTIME'] = df['REPORT_DTIME']
            if 'ID' in df.columns:
                df = df.drop('ID',axis=1)
    else:
        sql = f"select * from {tablename} \
                where {time_cols} >= '{start_day}' and {time_cols} < '{end_day}'"
        print(sql)
        conn = create_conn_mysql(url)
        df = pd.read_sql(sql,conn)
        conn.dispose()
        if 'VITAL' in tablename:
            df.loc[df.VITAL_TYPE.isin(
                    ['体温', '血糖', '血氧', '脉搏','血压high','血压Low', '呼吸']
                    ),'VITAL_VALUE'] = df.loc[df.VITAL_TYPE.isin(
                            ['体温', '血糖', '血氧', '脉搏','血压high','血压Low', '呼吸']
                            ),'VITAL_VALUE'].map(match_float)
            df['DATA_DTIME'] = df['MEASURING_TIME']
        elif 'OP' in tablename:
            df['DATA_DTIME'] = df['OP_DTIME']
        elif 'IN' in tablename:
            df['DATA_DTIME'] = df['INHOS_DTIME']
        elif 'OUT' in tablename:
            df['DATA_DTIME'] = df['OUTHOS_DTIME']
        elif 'APP_REC' in tablename:
            df['DATA_DTIME'] = df['APPLY_DTIME']
        elif 'SEND' in tablename:
            df['DATA_DTIME'] = df['BLD_SEND_DTIME']
        elif 'TRANS_REC' in tablename:
            df['DATA_DTIME'] = df['TRAS_BEGIN_DTIME']
        elif 'LAB_RESULT' in tablename:
            df['DATA_DTIME'] = df['REPORT_DTIME']
        elif 'ORDER' in tablename:
            df['DATA_DTIME'] = df['ORDER_DTIME']
        if 'ID' in df.columns:
            df = df.drop('ID',axis=1)
    common_cols = ['UPDATE_TIME','CREATE_TIME']
    final_cols = list(set(df.columns.tolist()) - set(common_cols))
    df = df.loc[:,final_cols]
    return df
