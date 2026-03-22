# -*- coding: utf-8 -*-
"""
Created on Wed Jun 12 09:32:37 2019

@author: songyb

用于数据处理
use to processing datas to format style
"""
import re
import math
from datetime import datetime
from datetime import timedelta

import numpy as np
import pandas as pd

from connect_databases import create_conn_mysql

def match_float(x):
    '''
    通过正则表达式匹配,将无法转为浮点数的数据转换为浮点数
    Use regex to make the value to float type
    '''
    if x is None or x == '':
        return np.NaN
    elif isinstance(x, float):
        return x
    elif isinstance(x, int):
        return float(x)
    else:
        if re.findall(r"-?\d+\.?\d*\/-?\d+\.?\d*", x): #提取分数,后进行计算
            numerator = float(re.findall(r"(-?\d+\.?\d*)\/", x)[0])
            denominator = float(re.findall(r"\/(-?\d+\.?\d*)", x)[0])
            result = float(numerator / denominator)
        elif re.findall(r"-?\d+\.?\d*", x): #提取字符串中的正负浮点数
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
    Use regex to make the value to int type
    '''
    if x is None or x == '':
        return np.NaN
    elif isinstance(x, int):
        return x
    else: 
        result = re.findall(r"-?\d+", x) #提取字符串中的整数
        return int(result[0]) if result else np.NaN


def change_itemcode_unit_to_format(df, dict_of_item_code, item_code, lab_val,
                                   val_unit, is_ai=False):
    '''
    将医院原始ITEM_CODE转为公司定义后的ITEM_CODE,同时将数据单位按照301单位进行换算
    Use to convert hospital's original item_code to company's item_code and unify the units
    params:
        df : 处理实验室检验明细表时读到的df数据
        dict_of_item_code : 实验室检验明细表中ITEM_CODE与公司定义的检验字段名映射字典表
        item_code : 传入的df中ITEM_CODE字段
        lab_val : 传入的df中实验室检验结果存放字段
        val_unit : 传入的df中VALUE_UNIT字段
        is_ai : 值是否按照北京301医院单位进行转换
    '''
    if is_ai:
        print('ai')
        for itemcode in dict_of_item_code:
            if len(dict_of_item_code[itemcode]) > 1:
                df.loc[
                        (df[item_code] == itemcode) 
                        & (df[val_unit] == dict_of_item_code[itemcode][1])
                        ,lab_val] = df.loc[
                                            (df[item_code] == itemcode) 
                                            & (df[val_unit] == dict_of_item_code[itemcode][1])
                                            , lab_val
                                            ].map(match_float) * float(
                                                                        dict_of_item_code[itemcode][2]
                                                                        ) #将医院数据根据北京301医院的单位进行换算
                df.loc[df[item_code] == itemcode,item_code] = dict_of_item_code[itemcode][0] #将ITEM_CODE转为公司定义的ITEM_CODE
            else:
                df.loc[df[item_code] == itemcode,item_code] = dict_of_item_code[itemcode] #将ITEM_CODE转为公司定义的ITEM_CODE
    else:
        print('not_ai')
        for itemcode in dict_of_item_code:
            df.loc[df[item_code] == itemcode,item_code] = dict_of_item_code[itemcode][0] #将ITEM_CODE转为公司定义的ITEM_CODE
    return df


def convert_lab_detail_table(df, idx_key_list, upkey, item_code, lab_val):
    '''
    将检验详表由流水表转换为透视表
    use to pivot lab_detail_result
    params:
        df : 实验室检验明细表处理完ITEM_CODE及实验室检验结果后的df数据
        idx_key_list : 进行透视表转换时作为index的列名组成的列表
        upkey : 用于保证实验室检验表(APP开头九张表)各表每条记录唯一的字段
        item_code : 传入的df中ITEM_CODE字段
        lab_val : 传入的df中实验室检验结果存放字段
    '''
    df[lab_val] = df[lab_val].astype(str) #将值转为str类型
    grp_key = upkey.copy()
    grp_key.append(item_code)
    count_be = df.drop_duplicates(subset=grp_key,keep='last')[lab_val].count()
    df = df.fillna('此处本身为空值')
    conv_key_list = idx_key_list.copy()
    conv_key_list.remove('DATA_DTIME')
    dt_key = upkey.copy()
    dt_key.append('DATA_DTIME')
    last_datadtime_df = df.sort_values('DATA_DTIME').drop_duplicates(subset=upkey,keep='last').loc[:,dt_key]
    tmp = df.pivot_table(values=lab_val,
                         index=conv_key_list,
                         columns=item_code,
                         aggfunc='last'
                        ).reset_index()
    tmp = tmp.replace({'此处本身为空值':None})
    try:
        tmp = pd.merge(tmp,last_datadtime_df,on=upkey,how='left',validate='1:1')
    except:
        print(f'in lab detail table The values of {conv_key_list} columns corresponding to each {upkey} must be unique')
        print(f"Temporary plan : drop af_conv_datas's duplicates record with {upkey} and keep last")
        tmp = tmp.drop_duplicates(subset=upkey,keep='last')
        tmp = pd.merge(tmp,last_datadtime_df,on=upkey,how='left',validate='1:1')
    count_af = 0
    for col in tmp.columns.tolist():
        if col not in idx_key_list:
            count_af += tmp[col].count()
    print(count_be)
    print(count_af)
    assert count_be == count_af,f'after convert loss datas,please check: Is there have null value in lab detail table {lab_val} column'
    return tmp


def convert_lab_result_table(url, df, test_name, test_code, item_code, pid,
                             apply_no, detail_tb_name, lab_tb, dict_conf,
                             threshold_value):
    '''
    用处对未标记检验项目的检验主表的test_name及test_code进行标记
    if lab_main_table's test_name and test_code is null then fill in the lab_sub_table's inspection item to test_name and test_code 
    params:
        url : sqlalchemy对应的persistence_raw库连接url字符串
        df : 读取到的实验室检验主表df数据
        test_name : 传入的df中TEST_NAME字段(实验室检验大项名称字段)
        test_code : 传入的df中TEST_CODE字段(实验室检验大项编码字段)
        item_code : 实验室检验明细表中ITEM_CODE字段
        pid : 实验室检验明细表中PATIENT_ID字段
        apply_no : 传入的df中区分每条记录的字段(目前多为REPORT_NO)
        detail_tb_name : 实验室检验明细表表名
        lab_tb : 需要在实验室检验主表TEST_NAME&TEST_CODE中标记的表名列表
        dict_conf : psersistence_raw库中3个LAB字典表读取到的映射字典
        threshold_value : 检验项目阈值(标记过程中,每个检验单,检验小项数量大于
                          (该阈值 * 对应检验明细表在DICT_HOSPITAL_LAB_ITEM标记的CODE数量)
                          才进行标记)
    '''
    df[test_code] = None
    df[test_name] = None
    applyno_list = df[apply_no].drop_duplicates().tolist()
    applyno_str = "','".join(applyno_list) #获取对应的APPLY_NO
    total_code = []
    for tb_name in lab_tb:
        total_code += dict_conf[tb_name]
    itemcode_str = "','".join(total_code)
    sql = f"select {pid},{item_code},{apply_no} from {detail_tb_name} \
            where {apply_no} in ('{applyno_str}') and {item_code} in ('{itemcode_str}')"
    print(sql) #从检验详表中读取对应APPLY_NO的数据
    conn = create_conn_mysql(url)
    detail_df = pd.read_sql(sql,conn)
    conn.dispose()
    threshold_dict = {}
    for tablename in lab_tb:
        total_count = int(len(dict_conf[tablename]))
        thres_val = math.floor(total_count * float(threshold_value))
        threshold_dict[tablename] = thres_val
    def tag_name_code(x, y):
        test_code_final = []
        test_name_final = []
        sub_detail_df = detail_df[detail_df[apply_no] == x]
        for tb_name in lab_tb:
            diff_code = set(dict_conf[tb_name]) - set(sub_detail_df[item_code].tolist())
            cnt = int(len(dict_conf[tb_name])) - int(len(diff_code))
            if int(cnt) > int(threshold_dict[tb_name]):
                test_name_final.append(dict_conf['subject_code_dict'][tb_name][0])
                test_code_final.append(dict_conf['subject_code_dict'][tb_name][1])
        testname = ','.join(test_name_final)
        testcode = ','.join(test_code_final)
        if y == 1:
            return testname
        elif y == 2:
            return testcode
    tag_applyno = detail_df[apply_no].drop_duplicates().tolist()
    tag_df = df[df[apply_no].isin(tag_applyno)]
    other_df = df[~df[apply_no].isin(tag_applyno)]
    tag_df[test_name] = tag_df[apply_no].apply(tag_name_code,args=(1,))
    tag_df[test_code] = tag_df[apply_no].apply(tag_name_code,args=(2,))
    df = pd.concat([tag_df,other_df])
    df.loc[:,[test_name,test_code]] = df.loc[:,[test_name,test_code]].replace({'':None})
    return df

def get_columns_dict(url,dict_name):
#    stime = time.time()
    print('Create columns dict...')
    data_dict = {}
    dict_of_columns = {}
    list_of_columns = []
    sql = f"select * from {dict_name}"
    conn = create_conn_mysql(url)
    data = pd.read_sql(sql,conn)
    conn.dispose()
    if data.empty:
        print("Noting in hospital's config file")
    data = data[data['CODE'].notnull()] #取原始CODE不为空的数据
    if data['CODE'].dtype == 'float64' or data['CODE'].dtype == 'int32':
        data['CODE'] = data['CODE'].astype(int)
    else:
        data['CODE'] = data['CODE'].astype(str)
    df_code_list = data['DICT_LAB_ITEM_CODE'].tolist()
    df_code_list = list(set(df_code_list))
    p1_code_list = []
    for change_code in df_code_list:
        df = data.loc[data['DICT_LAB_ITEM_CODE']==change_code,'CODE']
        if len(df.tolist())>1:
            p1_code_list.append(tuple(df.tolist()))
        else:
            p1_code_list.append(df.tolist()[0])
    df_code_tuple = tuple(p1_code_list)
    data_dict['df_code_tuple'] = df_code_tuple
    data_dict['df_change_code_list'] = df_code_list
    L_data = np.array(data).tolist() #将数据转为列表
    print(L_data)
    for i in L_data:
        if isinstance(i[1],int):
            dict_of_columns.update({str(int(i[1])):i[2]}) #用原始CODE:转换CODE格式的字典更新空字典
            list_of_columns.append((str(i[1]),i[2]))
        else:
            dict_of_columns.update({str(i[1]):i[2]}) #用原始CODE:转换CODE格式的字典更新空字典
            list_of_columns.append((str(i[1]),i[2]))
    data_dict['dict_of_columns'] = dict_of_columns
    data_dict['list_of_columns'] = list_of_columns
#    print('列名字典提取完成')
#    etime = time.time()
#    print('提取列名转换需要的字典用时{}秒'.format(etime-stime))
    return data_dict

def clean_df(df, dtype_df, tablename, isutc):
    '''
    将各表各字段转为定义的类型
    use to converts each table field to a defined type
    params:
        df : 需要处理的df数据
        dtype_df : persistence_raw库中DICT_TABLE_COLUMNS_TYPE表的df数据
        tablename : 需要进行清洗的表
        isutc : 时间字段对应的时间是否为utc时间
    '''
    sub_dtype_df = dtype_df[dtype_df['TABLE'] == tablename]
    cols = df.columns.tolist()
    sub_dtype_df = sub_dtype_df[sub_dtype_df['COLUMN'].map(lambda x: x in cols)]
    int_cols = sub_dtype_df[sub_dtype_df['DTYPE'] == 'int32']['COLUMN'].tolist()
    float_cols = sub_dtype_df[sub_dtype_df['DTYPE'] == 'float32']['COLUMN'].tolist()
    tstamp_cols = sub_dtype_df[sub_dtype_df['DTYPE'] == 'tstamp']['COLUMN'].tolist()
    tstr_cols = sub_dtype_df[sub_dtype_df['DTYPE'] == 'tstr']['COLUMN'].tolist()
    df[int_cols] = df[int_cols].applymap(match_int)
    df[float_cols] = df[float_cols].applymap(match_float)
    for tstamp_col in tstamp_cols:
        utc_times = pd.to_datetime(df[tstamp_col].tolist(),
                                unit="ms", utc=True)
        df[tstamp_col] = utc_times.tz_convert(
                                                'Asia/Shanghai'
                                                ).tz_localize(None)
    # datetime format varchar
    for tstr_col in tstr_cols:
        if isutc:
            utc_times = pd.to_datetime(df[tstr_col].tolist(),errors='coerce', utc=isutc)  
            df[tstr_col] = utc_times.tz_convert('Asia/Shanghai').tz_localize(None)
        else:
            df[tstr_col] = pd.to_datetime(df[tstr_col].tolist(),errors='coerce', utc=isutc)
    time_cols = tstamp_cols + tstr_cols
    df[time_cols] = df[time_cols].astype(str).replace({'NaT':None})
#    etime = time.time()
#    print('类型转换用时{}秒'.format(etime-stime))
    return df


def split_time(start_day, end_day, time_forward, time_backward, date_mode):
    '''
    处理传参时间,按增量时间进行分段
    Process parameter transfer time, segmented by incremental time
    params:
        start_day : 开始时间
        end_day : 结束时间
        time_forward : 时间向前调整的数量
        time_backward : 时间向后调整的数量
        date_mode : year/month/day/hour/minute/second时间按天/小时/分处理
    '''
    if len(start_day) == 10:
        start_day += ' 00:00:00'
    if len(end_day) == 10:
        end_day += ' 00:00:00'
    li = []
    if date_mode == 'day':
        delta_diff1 = timedelta(days=int(time_forward))
        delta_diff2 = timedelta(days=int(time_backward))
    elif date_mode == 'hour':
        delta_diff1 = timedelta(hours=int(time_forward))
        delta_diff2 = timedelta(hours=int(time_backward))
    elif date_mode == 'minute':
        delta_diff1 = timedelta(minutes=int(time_forward))
        delta_diff2 = timedelta(minutes=int(time_backward))
    elif date_mode == 'second':
        delta_diff1 = timedelta(seconds=int(time_forward))
        delta_diff2 = timedelta(seconds=int(time_backward))
    while start_day <= end_day:
        start_time = datetime.strptime(start_day, "%Y-%m-%d %H:%M:%S") - delta_diff1
        end_time = datetime.strptime(start_day, "%Y-%m-%d %H:%M:%S") + delta_diff2
        li.append((start_time.strftime("%Y-%m-%d %H:%M:%S"),
                    end_time.strftime("%Y-%m-%d %H:%M:%S")))
        start_day = end_time.strftime("%Y-%m-%d %H:%M:%S")
    return li

