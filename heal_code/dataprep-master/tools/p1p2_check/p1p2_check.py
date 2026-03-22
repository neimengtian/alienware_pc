import re
import gc
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import scipy as sp
from scipy import stats
import datetime
import sys

#通用配置
database1 = 'persistence_raw'
database2 = 'persistence_test'
#检验表对应关系配置文件
config_filename = 'dict-columns.txt'
#P1库中的检验明细表
table_name = 'GLB_LAB_DETAIL_RESULT'
#P2库中的检验表
L_P2_tables = ['APP_LAB_BCM','APP_LAB_FLESH','APP_LAB_BLD_COAGULATION','APP_LAB_BLD_ROUTINE','APP_LAB_TUM_MARK','APP_LAB_ANT_SCR',
               'APP_LAB_URI_ROUTINE','APP_LAB_DIR_ANT','APP_LAB_BLD_TYPE']
#其他表(只进行强类型转换的表)
table_lst = ['TRF_BLD_SEND_REC','TRF_BLD_APP_CAP','GLB_BASE_INFO','GLB_IN_HOS_INFO','GLB_OP_INFO','GLB_OUT_HOS_INFO','TRF_BLD_APP_REC']

def fetch_data(database,sql):
    mysql_url = f'mysql+pymysql://root:bigdata@192.168.9.114:3308/{database}?charset=utf8'
    conn = create_engine(mysql_url,echo=False).connect()
    df = pd.DataFrame()
    try:
        df = pd.read_sql(sql,conn)
#         print(sql)
    finally:
        conn.close()
    return df.reset_index(drop=True)

def get_columns_dict(hos_txt):
#    stime = time.time()
    print('Create columns dict...')
    dict_of_columns = {}
    data = pd.read_table(hos_txt)
    if data.empty:
        print("Noting in hospital's config file")
    data = data[data.原始CODE.notnull()] #取原始CODE不为空的数据
    df_code_list = data['原始CODE'].tolist()
    df_code_tuple = tuple(df_code_list)
    L_data = np.array(data).tolist() #将数据转为列表
    for i in L_data:
        if i[1] in dict_of_columns.keys():
            if (not i[3] in dict_of_columns[i[1]]):
                dict_of_columns[i[1]].append(i[3])
        else:
            dict_of_columns[i[1]] = [i[3]]
    return dict_of_columns

def cannot_trans(lst):
    result = {}
    for x in lst:
        if re.findall(r"-?\d+\.?\d*", x):
            pass
        elif re.findall(r"-?\d+-?\d*", x):
            pass
        elif re.findall(r'^\d*',x):
            if x in list(result.keys()):
                result[x] = int(result[x])+1
            else:
                result[x] = 1
        else:
            pass
    return result

def compare_data(df1,df2,table,cols,p1_cols_lst=None,lab_flag=False):
    '''
    lab_flag:是否检验表,True为检验表
    '''
    if cols == None:
        cols = df2.columns.tolist()
    df_table = pd.DataFrame()
    for col_1 in cols:
        df_col = pd.DataFrame()
        if lab_flag:
            df_col['COLUMN'] = [col_1]
            if len((df1[(df1['ITEM_CODE']==col_1)&(df1['LAB_VALUE'].notna())])) != len((df2[df2[col_1].notna()])):
                result = '字段中不为空的数据：P1含有{}条,P2含有{}条'.format(str(len(df1[(df1['ITEM_CODE']==col_1)&(df1['LAB_VALUE'].notna())])),str(len(df2[df2[col_1].notna()])))
                
                if len((df1[(df1['ITEM_CODE']==col_1)&(df1['LAB_VALUE'].notna())])) != 0:
                    df_col['CLEAN_VILLEGAS'] = [(len(df1[(df1['ITEM_CODE']==col_1)&(df1['LAB_VALUE'].notna())])-len(df2[df2[col_1].notna()]))/len(df1[(df1['ITEM_CODE']==col_1)&(df1['LAB_VALUE'].notna())])]
                else:
                    df_col['CLEAN_VILLEGAS'] = None
                cannot_trans_dict = cannot_trans(df1[(df1['ITEM_CODE']==col_1)]['LAB_VALUE'].tolist())
                if cannot_trans_dict:
                    df_col['RESULT'] = [result + '; 其中不能转换的数据：' + str(cannot_trans_dict)]
                else:
                    df_col['RESULT'] = [result]
            else:
                df_col['RESULT'] = None
        else:
            if col_1 in p1_cols_lst:
                df_col['COLUMN'] = [col_1]
                if len((df1[df1[col_1].notna()])) != len((df2[df2[col_1].notna()])):
                    result = '字段中不为空的数据：P1含有{}条,P2含有{}条'.format(str(len(df1[df1[col_1].notna()])),str(len(df2[df2[col_1].notna()])))
                    df_col['RESULT'] = [result]
                    if len(df1[df1[col_1].notna()]) != 0:
                        df_col['CLEAN_VILLEGAS'] = [(len(df1[df1[col_1].notna()])-len(df2[df2[col_1].notna()]))/len(df1[df1[col_1].notna()])]
                    else:
                        df_col['CLEAN_VILLEGAS'] = None
                else:
                    df_col['RESULT'] = None
        df_table = pd.concat([df_col,df_table])
    df_table['TABLE'] = [table]*len(df_table)
    return df_table
    
def check_lab_data(database1,database2,table_list,chars_map,start_time=None,end_time=None,p1_table='GLB_LAB_DETAIL_RESULT',it_code='ITEM_CODE',lab_val='LAB_VALUE'):
    df_result = pd.DataFrame()
    for table in table_list:
        if start_time and end_time:
            sql = f'select * from {table} where DATA_DTIME>="{start_time}" AND DATA_DTIME<"{end_time}"'
        else:
            sql = f'select * from {table}'
        print(f'{table} is running')
        df2 = fetch_data(database2,sql)
        cols = list(set(df2.columns.tolist())&(set(chars_map.keys())))
        p1_cols = []
        for col in cols:
            if col in set(chars_map.keys()):
                p1_cols.append(chars_map[col])
        p1_cols = sum(p1_cols,[])
        if start_time and end_time:
            p1_sql = f"select * from {p1_table} where ITEM_CODE in ({str(set(p1_cols))[1:-1]}) and DATA_DTIME>='{start_time}' AND DATA_DTIME<'{end_time}'"
        else:
            p1_sql = f"select * from {p1_table} where ITEM_CODE in ({str(set(p1_cols))[1:-1]})"
        df1 = fetch_data(database1,p1_sql)
        #检查检验表中除了检验值以外的其他字段
        d2_other_cols = set(df2.columns.tolist()).difference(set(chars_map.keys()))
        d1_other_cols = list(d2_other_cols&set(df1.columns.tolist()))
        df_lab_other = compare_data(df1.groupby(['REPORT_NO']).first().reset_index(),df2,table,
                                d1_other_cols,df1.columns.tolist())
        df_result= pd.concat([df_result,df_lab_other]).reset_index(drop=True)
        #检查检验表中的检验字段
        df2 = df2[cols]
        for col in cols:
            if col in set(chars_map.keys()):
                for c in chars_map[col]:
                    df1.loc[df1['ITEM_CODE'] == c,'ITEM_CODE'] = col
        error_dict = {'LAB_BLDROU_HB':'LAB_HB',
                      'LAB_BLDROU_RBC':'LAB_RBC',
                      'LAB_BLDROU_WBC':'LAB_WBC',
                      'LAB_BCM_TCO2':'LAB_TCO2',
                      'LAB_BCM_CO2CP':'LAB_CO2CP',
                      'LAB_FLESH_TCO2':'LAB_TCO2',
                      'LAB_FLESH_CO2CP':'LAB_CO2CP',
                      'LAB_URIROU_HB':'LAB_HB',
                      'LAB_URIROU_RBC':'LAB_RBC',
                      'LAB_URIROU_WBC':'LAB_WBC'}
        for k,v in error_dict.items():
            df1['ITEM_CODE'] = df1['ITEM_CODE'].apply(lambda x:v if x==k else x)
        df2.rename(error_dict,inplace=True)
        df_table = compare_data(df1,df2,table,
                                cols,
                                lab_flag=True)
        df_result= pd.concat([df_result,df_table]).reset_index(drop=True)
        gc.collect()
    return df_result

#其他表
def check(p1,p2,table_list,start_time=None,end_time=None,cols_dict=None,step = 10000):
    df_result = pd.DataFrame()
    for table in table_list:
        start = 0
        df_table = pd.DataFrame()
        while True:
            if start_time and end_time:
                sql = f'select * from {table} where DATA_DTIME>="{start_time}" AND DATA_DTIME<"{end_time}" order by ID limit {start},{step}'
            else:
                sql = f'select * from {table} order by DATA_DTIME limit {start},{step}'
            df1 = fetch_data(p1,sql)
            df2 = fetch_data(p2,sql)
            print(table,'数据区间:',start,start+step)
            start += step
            print('P1数据量:'+str(len(df1)),';P2数据量:'+str(len(df2)))
            if len(df1) != len(df2):
                df_table['COLUMN'] = None
                result = 'P1数据总量={},P2数据总量={}'.format(str(len(df1)),str(len(df2)))
                df_table['RESULT'] = [result]
                df_table['TABLE'] = [table]
                break
            else:
                df_table = pd.DataFrame()
                type_cols = df2.dtypes
                p1_cols_lst = df1.columns.tolist()
                df_table = compare_data(df1,df2,table,df2.columns.tolist(),p1_cols_lst)
            if len(df1)!=step:
                break
        df_result = pd.concat([df_table,df_result])
        print('----------------------------------')
        gc.collect()
    return df_result
    
def flow_toExcel(start_time,end_time,config_filename):
    col_dict = get_columns_dict(hos_txt=config_filename)
    print('get data from lab table')
    df_lab = check_lab_data(database1=database1,database2=database2,table_list=L_P2_tables,chars_map=col_dict,start_time=start_time,end_time=end_time)
    print('get data from other table')
    df_other = check(database1,database2,table_lst,start_time,end_time)
    df_result = pd.concat([df_other,df_lab])
    df_result = df_result[df_result['RESULT'].notna()].reset_index(drop=True).sort_values(['CLEAN_VILLEGAS'],ascending=False)
    df_result.to_excel('check_P1P2.xlsx')

    
if __name__ == '__main__':
    t1 = datetime.datetime.now()
    start_time =sys.argv[1]
    end_time = sys.argv[2]

    flow_toExcel(start_time,end_time,config_filename)
    t2 = datetime.datetime.now()
    print(t2-t1)