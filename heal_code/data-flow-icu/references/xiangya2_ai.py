# coding: utf-8
import datetime
import gc
import os
import pickle
import sys
import time

import arrow
import luigi
import numpy as np
import pandas as pd
from dateutil import tz
from hs_etl.extract import clean_df_meta, clean_df_range
from luigi import six
from luigi.contrib.esindex import CopyToIndex
from sqlalchemy import create_engine
import boto.s3.connection
from luigi.contrib.s3 import S3Client, S3Target


#获取数据所在的库的定义与访问
url_mysql = "mysql+mysqldb://root:bigdata@172.17.200.198:3308/persistence?charset=utf8"
#插入ES的ip与端口
es_host = '172.17.200.198'
es_port = 9200
#是否按月跑数据（False为按天）
is_month_mode = False
#日期的格式定义
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'

#send to S3
bucket_name = 'dp-danqiao-op'        
#配置s3
s3_aws_access_key_id = 'AKIAIOSFODNN7EXAMPLE'
s3_aws_secret_access_key = 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
s3_host = '172.17.200.198'
s3_port = 9001
s3_client = S3Client(
   aws_access_key_id=s3_aws_access_key_id,
   aws_secret_access_key=s3_aws_secret_access_key,
   host=s3_host,
   port=s3_port,
   is_secure=False,
   calling_format=boto.s3.connection.OrdinaryCallingFormat()
)

class BaseFetcher(luigi.Task):
    def fetch_data(self, table, flag, start=None, before=None, after=None, is_debug=False):
        shift_dict = {"months": 1} if is_month_mode else {"days": 1}
        if flag == 0:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            sql = "select * from {}".format(table)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        elif flag == 1:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            end = arrow.get(start).shift(**shift_dict).format('YYYY-MM-DD HH:mm:ss')
            sql = "select * from {} where DATA_DTIME >= '{}' and DATA_DTIME < '{}'".format(table, start, end)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        elif flag == 2:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            end = arrow.get(start).shift(**shift_dict).shift(hours=after).format('YYYY-MM-DD HH:mm:ss')
            start = arrow.get(start).shift(hours=(0-before)).format('YYYY-MM-DD HH:mm:ss')
            sql = "select * from {} where DATA_DTIME >= '{}' and DATA_DTIME < '{}'".format(table, start, end)
            print(sql)
            df = pd.read_sql(sql, conn)
            sql_get_one = "SELECT * FROM {} ORDER BY DATA_DTIME limit 1".format(table)
            df_one = pd.read_sql(sql_get_one, conn)
            df = pd.concat([df, df_one])
            return df
        else:
            print("Error! input a wrong param.")
            sys.exit(1)

#手术表
class DataFetcherOpinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_OP_INFO_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_OP_INFO", flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','INP_ID','INHOS_TIMES','OP_DTIME','OP_DEPT_CODE','OP_DEPT_NAME','OP_DOCT_NAME','OP_NAME','OP_LEVEL',
                'INCI_LEVEL_CODE','OP_BEGIN_DTIME', 'OP_END_DTIME','PRE_DIAG_NAME','AFTER_DIAG_NAME','OP_APPLY_NO','OP_RECORD_NO',
                'PART_NAME','ISOLATION_FLAG','ANES_WAY_CODE','ICU_DAYS','INFECT_FLAG','OP_BLD_LOSE','OP_BLD_SELF','HOS_CODE']#增加了OP_DEPT_NAME
        df_loc = df.loc[:, cols]
        #### 手术时间为空的用手术开始时间补，最后选择手术时间不为空的记录，
        idx = df_loc['OP_DTIME'].isna()
        df_loc.loc[idx, 'OP_DTIME']=df_loc.loc[idx, 'OP_BEGIN_DTIME']
        df_loc = df_loc[df_loc['OP_DTIME'].notna()].reset_index(drop=True)        
        ####
        
        df_result = clean_df_meta(df_loc, 'TRF_OP_INFO', cols)
        df_result.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
        ####
        df_result=df_result.loc[df_result['PATIENT_ID'].notna()]
        ####
        df_result.to_pickle(self.output().path)
        #print(df_result.head(5))
        #print(df_result.shape)
        #len(pd.read_pickle('TRF_OP_INFO_20160919.pkl')['OP_DTIME'].notna())
#luigi.build([DataFetcherOpinfo(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

#基本信息表
class DataFetcherBaseinfo(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("TRF_BASE_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="TRF_BASE_INFO", flag=0)
        ####
        df['BIRTH_DATE']=pd.to_datetime(df['BIRTH_DATE'].tolist())
        ####
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'BLD_GROUP_CODE', 'BLD_RH_TYPE', 'DATA_DTIME']

        cols_range= ['AGE', 'HEIGHT', 'WEIGHT', 'BSA']
        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_BASE_INFO', cols)
        ####
        df_clean['BIRTH_DATE']=df['BIRTH_DATE']
        ####
        df_base = clean_df_range(df_clean, cols_range)
        df_base.to_pickle(self.output().path)
        #print(df_base.head(5))
#luigi.build([DataFetcherBaseinfo()], workers=1, local_scheduler=True)

#入院信息表
class DataFetcherRuyuan(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("TRF_IN_HOS_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="TRF_IN_HOS_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'INHOS_DEPT_NAME','INHOS_DEPT_CODE','INHOS_WARD_CODE', 'INHOS_DTIME','INHOS_WARD_NAME','INHOS_SOURCE','NURSING_LEVEL','INHOS_DIAG_NAME']#增加了入院科室的code及病区code。
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_IN_HOS_INFO', cols)
        df_clean.to_pickle(self.output().path)
        #print(df_clean.head(5))
#luigi.build([DataFetcherRuyuan()], workers=1, local_scheduler=True)

#血液类型字典表
class DataFetcherBldType(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_BLD_TYPE.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="TRF_BLD_TYPE", flag=0)#改名
        cols = ['BLD_TYPE_NAME', 'BLD_TYPES_CODE', 'BLD_TYPES_NAME']
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'DICT_BLD_TYPE', cols)
        df_clean.to_pickle(self.output().path)

#血常规信息表
class DataFetcherXuecg(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_LAB_BLD_ROUTINE_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_LAB_BLD_ROUTINE", flag=2, start=date_str, before=360, after=92)
        ####
        cols = ['PATIENT_ID', 'REPORT_DTIME','LAB_MCV','LAB_MCHC','LAB_MCH','LAB_PDW','LAB_N','LAB_M',
                'LAB_MPV','LAB_RET','LAB_EO','LAB_BA','LAB_EOS','LAB_RWD']# 'INHOS_TIMES',没有取
        ####
        cols_range= ['LAB_WBC', 'LAB_PLT', 'LAB_L', 'LAB_RBC', 'LAB_HB', 'LAB_HCT']
        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_LAB_BLD_ROUTINE', cols)
        df_result = clean_df_range(df_clean, cols_range)
        df_result.rename(columns={'REPORT_DTIME': 'XCG_REPORT_DTIME'}, inplace=True)
        ####
        df_result=df_result.loc[df_result['PATIENT_ID'].notna()]
        ####
        df_result.to_pickle(self.output().path)
        #print(df_result.head(5))
#luigi.build([DataFetcherXuecg(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

#血气信息表
class DataFetcherXueqi(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_LAB_FLESH_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_LAB_FLESH", flag=2, start=date_str, before=360, after=92)
        ####
        cols = ['PATIENT_ID',  'REPORT_DTIME', 'LAB_BE','LAB_PVO2','LAB_CAO2','LAB_PAO2_DIFF',
                'LAB_TCO2','LAB_CO2CP','LAB_CTHB','LAB_HBO2','LAB_COHB','LAB_HHB','LAB_P50','LAB_MHB','LAB_BEECF','LAB_FO2HB']#'INHOS_TIMES',没有取
        ####
        cols_range= ['LAB_PH', 'LAB_PACO2', 'LAB_PAO2', 'LAB_HCO3', 'LAB_SAO2']

        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_LAB_FLESH', cols)
        df_result = clean_df_range(df_clean, cols_range)
        df_result.rename(columns={
            'REPORT_DTIME': 'XQ_REPORT_DTIME',
            'LAB_TCO2':'XQ_LAB_TCO2', 
            'LAB_CO2CP':'XQ_LAB_CO2CP'}, inplace=True
        )
        ####
        df_result=df_result.loc[df_result['PATIENT_ID'].notna()]
        ####
        df_result.to_pickle(self.output().path)
        #print(df_result.head(5))
#luigi.build([DataFetcherXueqi(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

#凝血信息表
class DataFetcherNingx(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_LAB_BLD_COAGULATION_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_LAB_BLD_COAGULATION", flag=2, start=date_str, before=360, after=92)
        ####
        #将ug/ml的单位 转为ng/ml的
        df['unit_D']=df['LAB_D_DIMER']
        df.loc[df['unit_D'].isna(),'unit_D']='1'
        df.loc[df['unit_D'].str.find('ug')<0,'unit_D']='1'
        df.loc[df['unit_D'].str.find('ug')>=0,'unit_D']='1000'
        df['unit_D']=df['unit_D'].astype('int')

        cols = ['PATIENT_ID', 'REPORT_DTIME','LAB_PC','LAB_PS','LAB_ATIII','LAB_TM','LAB_TPA','LAB_PAI1','LAB_TT','LAB_BPC']#INHOS_TIMES没提取
        ####
        cols_range = ['LAB_PT', 'LAB_APTT', 'LAB_PTA', 'LAB_INR', 'LAB_FBG', 'LAB_D_DIMER']
        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_LAB_BLD_COAGULATION', cols)
        df_nx = clean_df_range(df_clean, cols_range)
        ####
        df_nx['LAB_D_DIMER']=df_nx['LAB_D_DIMER']*df['unit_D']
        df_nx=df_nx.loc[df_nx['PATIENT_ID'].notna()]
        ####
        df_nx.rename(columns={'REPORT_DTIME': 'NX_REPORT_DTIME'}, inplace=True)
        df_nx.to_pickle(self.output().path)
        #print(df_nx.head(5))
#luigi.build([DataFetcherNingx(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

#生化信息表
class DataFetcherShenghua(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_LAB_BCM_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_LAB_BCM", flag=2, start=date_str, before=360, after=92)
        ####
        cols = ['PATIENT_ID','REPORT_DTIME','LAB_IP', 'LAB_UA', 'LAB_GGT', 'LAB_GSP', 'LAB_TIBC',
                'LAB_APOA1', 'LAB_TCH', 'LAB_CO2CP', 'LAB_HCY', 'LAB_LP_A', 'LAB_MG', 'LAB_HBDH', 'LAB_NA', 'LAB_TG',
                'LAB_HDL_C', 'LAB_APOA2', 'LAB_FE', 'LAB_IGA', 'LAB_APOB', 'LAB_FCA2', 'LAB_UIBC', 'LAB_LDL_C', 'LAB_TBA',
                'LAB_AST','LAB_APOC2', 'LAB_TP', 'LAB_C4', 'LAB_TSA', 'LAB_SOD', 'LAB_IGG', 'LAB_C3', 'LAB_GLO', 'LAB_TCO2',
                'LAB_DBIL', 'LAB_CYC', 'LAB_ALP', 'LAB_APOC3', 'LAB_CK', 'LAB_APOE', 'LAB_BUN', 'LAB_P']# 'INHOS_TIMES', 
        ####
        cols_range = ['LAB_ALB', 'LAB_GLU', 'LAB_CK_MB', 'LAB_K', 'LAB_TBIL', 'LAB_CR', 'LAB_ALT', 'LAB_LDH', 'LAB_CL',
                      'LAB_CA', 'LAB_UREA', 'LAB_CRP']
        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_LAB_BCM', cols)
        df_result = clean_df_range(df_clean, cols_range)
        df_result.rename(columns={'REPORT_DTIME': 'SH_REPORT_DTIME'}, inplace=True)
        ####
        df_result=df_result.loc[df_result['PATIENT_ID'].notna()]
        ####
        df_result.to_pickle(self.output().path)
        #print(df_result.head(5))
#luigi.build([DataFetcherShenghua(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

#生命体征信息表
class DataFetcherShengmtz(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_VITAL_SIGNS_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_VITAL_SIGNS", flag=2, start=date_str, before=360, after=92)
        df_xueya_low=df.loc[df['VITAL_TYPE']=='血压']
        df_xueya_low['VITAL_VALUE']=df_xueya_low['VITAL_VALUE'].apply(lambda x : str(x).split('/')[-1])#低
        df_xueya_low['VITAL_TYPE']='血压Low' 

        df.loc[df['VITAL_TYPE']=='血压','VITAL_VALUE']=df.loc[df['VITAL_TYPE']=='血压']['VITAL_VALUE'].apply(lambda x : str(x).split('/')[0])#高
        df.loc[df['VITAL_TYPE']=='血压','VITAL_TYPE']='血压high'  

        cols_range =['TEMPERATURE','GLU','SPO2','SPHYGMUS','SYSTOLIC_PRESSURE','DIASTOLIC_PRESSURE','RESPIRATORY_RATE']
        if df.empty:
            df_smtz = df[['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME']]
            for col in cols_range:
                df_smtz[col] =  np.NaN
        else:
            if len(df_xueya_low) > 0 :
                df = pd.concat([df, df_xueya_low])
            cols = ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME', 'VITAL_TYPE', 'VITAL_VALUE']
            df_loc = df.loc[:, cols]
            df_clean = clean_df_meta(df_loc, 'TRF_VITAL_SIGNS', cols)
            df_reset = df_clean.pivot_table('VITAL_VALUE', ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME'], 'VITAL_TYPE').reset_index()
            t_col = ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME', '体温', '血糖', '血氧', '脉搏', '血压high', '血压Low', '呼吸']
            s_col = df_reset.columns.tolist()
            for key in t_col:
                if key not in s_col:
                    df_reset[key] = np.NaN
            df_filter = df_reset[t_col]
            df_rename = df_filter.rename(columns={
                '体温': 'TEMPERATURE',
                '血糖': 'GLU',
                '血氧': 'SPO2',
                '脉搏': 'SPHYGMUS',
                '血压high': 'SYSTOLIC_PRESSURE',
                '血压Low': 'DIASTOLIC_PRESSURE',
                '呼吸': 'RESPIRATORY_RATE'
            })
            df_smtz = clean_df_range(df_rename, cols_range)
        df_smtz.to_pickle(self.output().path)
        #print(df_smtz.head(5))
#luigi.build([DataFetcherShengmtz(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

# todo DataFetcherDept, DataFetcherShenxueRec, DataFetcherShenxueCap delete
#出院信息表
class DataFetcherChuyuan(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("TRF_OUT_HOS_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="TRF_OUT_HOS_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES','OUTH_DIAG_NAME']
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_OUT_HOS_INFO', cols)
        df_clean.to_pickle(self.output().path)

#发血表
class DataFetcherFaxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_SEND_REC_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", flag=2, start=date_str, before=360, after=192)
        df_filter = df[(df['BLD_SEND_NO'].notna()) & (df['BLD_SEND_NO'] !='')]
        ####
        df_filter = df_filter[df_filter['BLD_OUT_STATUS'] == '2']#2代表出库（发出去血）
        ####
        cols = ['PATIENT_ID','BLD_NO','BLD_INUSE','APPLY_NO','BLD_SEND_NO','BLD_SEND_DTIME','BLD_COLLECT_TIME']
        df_loc = df_filter.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_BLD_SEND_REC', cols)
        df_clean = df_clean.reset_index().drop(['index'], axis=1)
        ####
        df_clean=df_clean.loc[df_clean['PATIENT_ID'].notna()]
        ####
        df_clean.to_pickle(self.output().path)
        #print(df_clean.head(5))
#luigi.build([DataFetcherFaxue(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

#输血表       
class DataFetcherShuxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_TRANS_REC_{}.pkl'.format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC", flag=2, start=date_str, before=360, after=192)
        ####
        df.rename(columns={'REAL_INPUT_UNIT': 'REAL_INPUT_COUNT'}, inplace=True)#REAL_INPUT_UNIT 其实是以前的REAL_INPUT_COUNT
        cols = ['BLD_NO', 'REAL_INPUT_COUNT', 'TRAS_BEGIN_DTIME', 'BLD_TYPES_CODE']##BLD_TYPES_CODE以前是BLD_TYPES,
        ####
        df_loc = df.loc[:, cols]

        df_clean = clean_df_meta(df_loc, 'TRF_BLD_TRANS_REC', cols)
        df_clean.to_pickle(self.output().path)
        #print(df_clean.head(5))
#luigi.build([DataFetcherShuxue(date=datetime.date(year=2016, month=9, day=19))], workers=1, local_scheduler=True)

'''
#科室字典表
class DataFetcherDept(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_DEPT.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DEPT", flag=0)
        cols = ['DEPT_CODE', 'DEPT_NAME']
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'DICT_DEPT', cols)
        df_clean.to_pickle(self.output().path)


#申请总表
class DataFetcherShenxueRec(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC_NEW", flag=2, start=date_str, before=360, after=96)
        df_rec = df[(df['APPLY_GATHER_DTIME'].notna()) & (df['APPLY_GATHER_DTIME'] !='')]
        cols = ['PATIENT_ID','APPLY_DEP','APPLY_NO','APPLY_DTIME','BLD_INUSE','PURPOSE']
        df_rec = df_rec.loc[:, cols]
        df_clean = clean_df_meta(df_rec, 'TRF_BLD_APP_REC', cols)
        df_clean.to_pickle(self.output().path)

#申请详表
class DataFetcherShenxueCap(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_CAP_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_CAP", flag=2, start=date_str, before=360, after=96)
        cols = ['APPLY_NO','APPLY_SUB_NO','BLD_TYPES','BLD_CAPACITY']
        df_cap = df.loc[:,cols]
        df_clean = clean_df_meta(df_cap, 'TRF_BLD_APP_REC', cols)
        df_clean['BLD_CAPACITY'] = df_clean['BLD_CAPACITY'].astype('float64')
        df_clean.to_pickle(self.output().path)
'''


#dp过程 根据业务逻辑提取相关数据
class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherOpinfo(self.date),
            #DataFetcherShenxueRec(self.date),
            #DataFetcherShenxueCap(self.date),
            DataFetcherFaxue(self.date),
            DataFetcherShuxue(self.date),
            DataFetcherXuecg(self.date),
            DataFetcherNingx(self.date),
            DataFetcherShenghua(self.date),
            DataFetcherXueqi(self.date),
            DataFetcherShengmtz(self.date),
            DataFetcherBaseinfo(),
            DataFetcherRuyuan(),
            #DataFetcherDept(),
            DataFetcherBldType(),
            DataFetcherChuyuan()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
  
        # 筛选出实验室检验中 靠近手术最近的一次检查， 
        def merge_filter_group(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
            def get_first(df, start_var, end_var, ms_var, grp_key, sort_asc):
                df_filter = df.loc[(df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])]
                if df_filter.empty:
                    df_filter = df.head(1).copy()
                    df_filter[grp_key] = np.NaN
                    return df_filter
                df_fill = df_filter.sort_values([grp_key,ms_var],ascending=sort_asc).set_index(grp_key).groupby(grp_key).transform(lambda x: x.fillna(method='bfill', axis=0))
                df_first = df_fill.groupby(grp_key).first().reset_index()
                return df_first
            if left_cols:
                t_left = t_left[left_cols]
            if right_cols:
                t_right = t_right[right_cols]
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
            df_one = get_first(df, start_var, end_var, ms_var, grp_key, sort_asc)
            not_in_left = list( set(df_one.columns) - set(t_left.columns))
            not_in_left.append(grp_key)
            return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)

        # 筛选出实验室检验中 术前/术后 检查次数
        def merge_filter_times(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None):
            def get_times(df, start_var, end_var, ms_var, grp_key):
                df_filter = df.loc[(df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])]
                df_times = df_filter.groupby(grp_key).agg({grp_key:'count'}).rename(columns={grp_key:'COUNT'}).reset_index()
                return df_times
            if left_cols:
                t_left = t_left[left_cols]
            if right_cols:
                t_right = t_right[right_cols]
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
            df_one = get_times(df, start_var, end_var, ms_var, grp_key)
            if len(df_one) > 0:
                df_count = pd.merge(t_left, df_one, on=grp_key, how=how)
                df_count.fillna(value={'COUNT' : 0}, inplace=True)
                df_count['COUNT'] = df_count['COUNT'].astype(int)
            else:
                df_count = t_left.copy()
                df_count['COUNT'] = 0
            return df_count

         # 筛选出实验室检验中 术前/术后 某一项检查的最大/小值 
        def merge_filter_max_min(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, is_max=True):
            def get_max(df, start_var, end_var, ms_var, grp_key):
                df_filter = df.loc[(df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])]
                if df_filter.empty:
                    return pd.DataFrame(columns=df_filter.columns)
                if is_max:
                    df_max_min = df_filter.groupby(grp_key).max().reset_index()
                else:
                    df_max_min = df_filter.groupby(grp_key).min().reset_index()
                return df_max_min
            if left_cols:
                t_left = t_left[left_cols]
            if right_cols:
                t_right = t_right[right_cols]
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
            df_one = get_max(df, start_var, end_var, ms_var, grp_key)
            not_in_left = list( set(df_one.columns) - set(t_left.columns))
            not_in_left.append(grp_key)
            return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)
        
        # mean   or std
        def merge_filter_mean_or_var(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, is_mean=True):
            def get_mean_or_var(df, start_var, end_var, ms_var, grp_key):
                df_filter = df.loc[(df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])]
                if df_filter.empty:
                    return pd.DataFrame(columns=df_filter.columns)
                if is_mean:
                    df_fill = df_filter.set_index(grp_key).groupby(grp_key).mean().reset_index().round(1)
                else:
                    df_fill = df_filter.set_index(grp_key).groupby(grp_key).std().reset_index().round(1)
                return df_fill
            if left_cols:
                t_left = t_left[left_cols]
            if right_cols:
                t_right = t_right[right_cols]
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
            df_one = get_mean_or_var(df, start_var, end_var, ms_var, grp_key)
            not_in_left = list( set(df_one.columns) - set(t_left.columns))
            not_in_left.append(grp_key)
            return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)
        
        
        '''
        # 最后一次申请信息
        def get_apply(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
            def get_first(df, start_var, end_var, ms_var, grp_key, sort_asc):
                df_filter = df.loc[(df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])]
                if df_filter.empty:
                    return pd.DataFrame(columns=df_filter.columns)
                df_first = df_filter.sort_values([grp_key,ms_var],ascending=sort_asc).groupby(grp_key).first().reset_index()
                return df_first
            if left_cols:
                t_left = t_left[left_cols] 
            if right_cols:
                t_right = t_right[right_cols]
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
            df_one = get_first(df, start_var, end_var, ms_var, grp_key, sort_asc)
            not_in_left = list( set(df_one.columns) - set(t_left.columns))
            not_in_left.append(grp_key)
            return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)        
        '''


        #手术表信息处理    
        print('PROCESS TRF_OP_INFO length=', len(hist_df_dict['TRF_OP_INFO']))
        df_op_info = hist_df_dict['TRF_OP_INFO']
        if len(df_op_info) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return

        #发血/输血处理,
        print('PROCESS BLD SEND/TRANS ')
        df_merge_trans = pd.merge(hist_df_dict['TRF_BLD_SEND_REC'], hist_df_dict['TRF_BLD_TRANS_REC'], on=['BLD_NO'], how='left')
        ####
        df_merge_bld = pd.merge(df_merge_trans, hist_df_dict['DICT_BLD_TYPE'], left_on=['BLD_TYPES_CODE'], right_on=['BLD_TYPES_CODE'], how='left')
        ####
        df_bld_red = df_merge_bld.loc[(df_merge_bld.BLD_TYPE_NAME == "红细胞") | (df_merge_bld.BLD_TYPE_NAME == "全血")]
        
        '''
        #申血处理
        df_apply_merge = pd.merge(
            hist_df_dict['TRF_BLD_APP_REC'],
            hist_df_dict['TRF_BLD_APP_CAP'],
            on=['APPLY_NO'],
            how='left'
        )
        df_apply_bld = pd.merge(
            df_apply_merge,
            hist_df_dict['DICT_BLD_TYPE'],
            left_on = ['BLD_TYPES'],
            right_on = ['BLD_TYPES_CODE'],
            how='left'
        )
        df_apply_group = df_apply_bld.groupby(['PATIENT_ID','APPLY_NO','BLD_TYPE_NAME']).agg({'BLD_CAPACITY':'sum'}).reset_index()
        df_apply_pivot = df_apply_group.pivot_table('BLD_CAPACITY',['PATIENT_ID','APPLY_NO'],'BLD_TYPE_NAME',aggfunc='sum').reset_index()
        df_apply_pivot.columns.name=None
        cols = ['红细胞','血浆','血小板','全血','冷沉淀']
        for col in cols:
            if col not in df_apply_pivot.columns.tolist():
                df_apply_pivot[col] = 0.0
        df_apply_pivot.rename(
            columns = {
                '红细胞':'APPLY_HXB',
                '血浆':'APPLY_XJ',
                '血小板':'APPLY_XXB',
                '全血':'APPLY_QX',
                '冷沉淀':'APPLY_LCD'
            },inplace = True)
        df_apply_match = pd.merge(
            df_apply_bld[['PATIENT_ID','APPLY_DEP','APPLY_NO','APPLY_DTIME','BLD_INUSE','PURPOSE']],
            df_apply_pivot[['PATIENT_ID','APPLY_NO','APPLY_HXB','APPLY_XXB','APPLY_XJ','APPLY_QX','APPLY_LCD']],
            on = ['PATIENT_ID','APPLY_NO'],
            how = 'left'
        )
        '''
        
        #添加术前术中术后起止时间
        df_op_info['be_op_end'  ] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=4)
        df_op_info['be_op_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=360)
        df_op_info['af_op_start'] = df_op_info['OP_END_DTIME']
        df_op_info['af_op_end'  ] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=92)
        df_op_info['trans_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=4)
        df_op_info['trans_end'  ] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=20)
        ####
        #df_op_info['apply_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=360)
        #df_op_info['apply_end'  ] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=24)
        ####
        df_op_info['af_trans_start'] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=20)
        df_op_info['af_trans_end'] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=188)

        
        print('PROCESS TRF_OP_INFO af_op_start')
        # 术后开始时间： 输血者为围手术期最后一次输血，不输血者为手术结束时间
        df_op_af_start = merge_filter_group(
            df_op_info,
            df_bld_red[['PATIENT_ID','TRAS_BEGIN_DTIME']],
            left_on=['PATIENT_ID'],#因发血表中住院次数INHOS_TIMES字段不全，故不采用NHOS_TIMES作为关联字段
            right_on=['PATIENT_ID'],
            start_var='trans_start',
            end_var='trans_end', 
            ms_var='TRAS_BEGIN_DTIME',
            grp_key='UPDATE_KEY'
        )
        df_op_af_start.loc[df_op_af_start['TRAS_BEGIN_DTIME'] > df_op_af_start['af_op_start'] ,'af_op_start'] = df_op_af_start.loc[df_op_af_start['TRAS_BEGIN_DTIME'] > df_op_af_start['af_op_start'] ,'TRAS_BEGIN_DTIME'] 
        df_op_info = df_op_af_start[df_op_info.columns.tolist()]

        # 术后结束时间：围手术期后有输血着为术后第一次输血时间，若无92h
        print('PROCESS TRF_OP_INFO af_op_end')
        df_op_af_end = merge_filter_group(
            df_op_info,
            df_bld_red[['PATIENT_ID','TRAS_BEGIN_DTIME']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='TRAS_BEGIN_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        
        df_op_af_end.loc[df_op_af_end['TRAS_BEGIN_DTIME'] < df_op_af_end['af_op_end'] ,'af_op_end'] = df_op_af_end.loc[df_op_af_end['TRAS_BEGIN_DTIME'] < df_op_af_end['af_op_end'] ,'TRAS_BEGIN_DTIME'] 
        df_op_info = df_op_af_end[df_op_info.columns.tolist()] 

        #聚合基本信息表
        print('PROCESS TRF_BASE_INFO length=', len(hist_df_dict['TRF_BASE_INFO']))
        df_merge_base = pd.merge(df_op_info, hist_df_dict['TRF_BASE_INFO'], on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
        df_base_info = df_merge_base.sort_values(['UPDATE_KEY','DATA_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index().drop(['DATA_DTIME'], axis=1)

        #聚合血常规信息表 术前指标，术前HB最大最小值，术前检查次数，术后指标
        print('PROCESS TRF_LAB_BLD_ROUTINE before op length=', len(hist_df_dict['TRF_LAB_BLD_ROUTINE']))
        df_xuecg_be_data = merge_filter_group(
            df_base_info,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_xuecg_be_data.columns.tolist()) - set(df_base_info.columns.tolist()))
        for col in add_cols:
            df_xuecg_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        print('PROCESS TRF_LAB_BLD_ROUTINE before op max LAB_HB')
        df_xuecg_be_max_data = merge_filter_max_min(
            df_xuecg_be_data,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_max=True
        )
        df_xuecg_be_max_data.rename(columns={'LAB_HB': 'BE_LAB_HB_MAX'.format(col)}, inplace=True)
        df_xuecg_be_max_data = df_xuecg_be_max_data.drop(['XCG_REPORT_DTIME'],axis=1)

        print('PROCESS TRF_LAB_BLD_ROUTINE before op min LAB_HB')
        df_xuecg_be_min_data = merge_filter_max_min(
            df_xuecg_be_max_data,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID','XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_max=False
        )
        df_xuecg_be_min_data.rename(columns={'LAB_HB': 'BE_LAB_HB_MIN'.format(col)}, inplace=True)
        df_xuecg_be_min_data = df_xuecg_be_min_data.drop(['XCG_REPORT_DTIME'], axis=1)

        print('PROCESS TRF_LAB_BLD_ROUTINE before op times') 
        df_xuecg_be_times = merge_filter_times(
            df_xuecg_be_min_data,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        df_xuecg_be_times.rename(columns={'COUNT': 'BE_XCG_COUNT'.format(col)}, inplace=True)    

        print('PROCESS TRF_LAB_BLD_ROUTINE after op') 
        df_xuecg_af_data = merge_filter_group(
            df_xuecg_be_times,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xuecg_af_data.columns.tolist()) - set(df_xuecg_be_times.columns.tolist()))
        for col in add_cols:
            df_xuecg_af_data.rename(columns={col: 'AF_{}'.format(col)}, inplace=True)
            
            
        #聚合凝血信息表 术前指标，术前检查次数，术后指标
        print('PROCESS TRF_LAB_BLD_COAGULATION before op length=', len(hist_df_dict['TRF_LAB_BLD_COAGULATION']))
        df_ningxue_be_data = merge_filter_group(
            df_xuecg_af_data,
            hist_df_dict['TRF_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_ningxue_be_data.columns.tolist()) - set(df_xuecg_af_data.columns.tolist()))
        for col in add_cols:
            df_ningxue_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        print('PROCESS TRF_LAB_BLD_COAGULATION before op times') 
        df_ningxue_be_times = merge_filter_times(
            df_ningxue_be_data,
            hist_df_dict['TRF_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        df_ningxue_be_times.rename(columns={'COUNT': 'BE_NX_COUNT'}, inplace=True)        

        print('PROCESS TRF_LAB_BLD_COAGULATION after  op')
        df_ningxue_af_data = merge_filter_group(
            df_ningxue_be_times,
            hist_df_dict['TRF_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_ningxue_af_data.columns.tolist()) - set(df_ningxue_be_times.columns.tolist()))
        for col in add_cols:
            df_ningxue_af_data.rename(columns={col: 'AF_{}'.format(col)}, inplace=True)

        #聚合生化信息表 术前指标，术前检查次数，术后指标
        print('PROCESS TRF_LAB_BCM before op length=', len(hist_df_dict['TRF_LAB_BCM']))
        df_sh_be_data = merge_filter_group(
            df_ningxue_af_data,
            hist_df_dict['TRF_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_sh_be_data.columns.tolist()) - set(df_ningxue_af_data.columns.tolist()))
        for col in add_cols:
            df_sh_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        print('PROCESS TRF_LAB_BCM before op times') 
        df_sh_be_times = merge_filter_times(
            df_sh_be_data,
            hist_df_dict['TRF_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        df_sh_be_times.rename(columns={'COUNT': 'BE_SH_COUNT'}, inplace=True)      

        print('PROCESS TRF_LAB_BCM after  op')
        df_sh_af_data = merge_filter_group(
            df_sh_be_times,
            hist_df_dict['TRF_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_sh_af_data.columns.tolist()) - set(df_sh_be_times.columns.tolist()))
        for col in add_cols:
            df_sh_af_data.rename(columns={col: 'AF_{}'.format(col)}, inplace=True)

        #聚合血气信息表 术前指标，术前检查次数，术后指标
        print('PROCESS TRF_LAB_FLESH before op length=', len(hist_df_dict['TRF_LAB_FLESH']))
        df_xueqi_be_data = merge_filter_group(
            df_sh_af_data,
            hist_df_dict['TRF_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_xueqi_be_data.columns.tolist()) - set(df_sh_af_data.columns.tolist()))
        for col in add_cols:
            df_xueqi_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        print('PROCESS TRF_LAB_FLESH before op times') 
        df_xueqi_be_times = merge_filter_times(
            df_xueqi_be_data,
            hist_df_dict['TRF_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        df_xueqi_be_times.rename(columns={'COUNT': 'BE_XQ_COUNT'}, inplace=True)      

        print('PROCESS TRF_LAB_FLESH after  op')
        df_xueqi_af_data = merge_filter_group(
            df_xueqi_be_times,
            hist_df_dict['TRF_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end',
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xueqi_af_data.columns.tolist()) - set(df_xueqi_be_times.columns.tolist()))
        for col in add_cols:
            df_xueqi_af_data.rename(columns={col: 'AF_{}'.format(col)}, inplace=True)

        #聚合生命体征信息表 术前指标，术前血压检查次数，术前血压最大值，术后指标
        print('PROCESS TRF_VITAL_SIGNS before op length=', len(hist_df_dict['TRF_VITAL_SIGNS']))
        df_smtz_be_data = merge_filter_group(
            df_xueqi_af_data,
            hist_df_dict['TRF_VITAL_SIGNS'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_smtz_be_data.columns.tolist()) - set(df_xueqi_af_data.columns.tolist()))
        for col in add_cols:
            df_smtz_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        print('PROCESS TRF_VITAL_SIGNS before op max PRESSURE')
        df_smtz_be_max_data = merge_filter_max_min(
            df_smtz_be_data,
            hist_df_dict['TRF_VITAL_SIGNS'],
            right_cols = ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME', 'SYSTOLIC_PRESSURE', 'DIASTOLIC_PRESSURE'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            is_max=True
        )
        add_cols = list(set(df_smtz_be_max_data.columns.tolist()) - set(df_smtz_be_data.columns.tolist()))
        for col in add_cols:
            df_smtz_be_max_data.rename(columns={col: 'BE_{}_MAX'.format(col)}, inplace=True)
        df_smtz_be_max_data = df_smtz_be_max_data.drop(['BE_MEASURING_TIME_MAX'], axis=1)

        print('PROCESS TRF_VITAL_SIGNS after  op')    
        df_smtz_af_data = merge_filter_group(
            df_smtz_be_max_data,
            hist_df_dict['TRF_VITAL_SIGNS'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='af_op_start',
            end_var='af_op_end',
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_smtz_af_data.columns.tolist()) - set(df_smtz_be_max_data.columns.tolist()))
        for col in add_cols:
            df_smtz_af_data.rename(columns={col: 'AF_{}'.format(col)}, inplace=True)

        #血压的检查次数
        T_SMTZ = hist_df_dict['TRF_VITAL_SIGNS']
        T_TRF_VITAL_SIGNS_PRESSURE = T_SMTZ[T_SMTZ.DIASTOLIC_PRESSURE.notna() | T_SMTZ.SYSTOLIC_PRESSURE.notna()]   
        print('PROCESS TRF_VITAL_SIGNS before op times') 
        df_smtz_be_times = merge_filter_times(
            df_smtz_af_data,
            T_TRF_VITAL_SIGNS_PRESSURE,
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY'
        )
        df_smtz_be_times.rename(columns={'COUNT': 'BE_SMTZ_COUNT'}, inplace=True)
     


        #聚合入院信息表
        print('PROCESS TRF_IN_HOS_INFO length=', len(hist_df_dict['TRF_IN_HOS_INFO']))
        df_merge_inhosp = pd.merge(
            df_smtz_be_times, 
            hist_df_dict['TRF_IN_HOS_INFO'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            how='left'
        )
        df_inhosp_info = df_merge_inhosp.sort_values(['UPDATE_KEY','INHOS_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index()

        #术前输血信息   血常规检查之前\血常规检查之后\术后3天内输血  次数以及总量
        print('PROCESS BE_OP_TRANS_RBC RBC|QX')
        if len(df_bld_red) > 0:
            df_bld_red_send = df_bld_red.groupby(['PATIENT_ID','BLD_SEND_NO']).agg({'REAL_INPUT_COUNT':'sum','TRAS_BEGIN_DTIME':'max'}).reset_index()
            df_op_be_trans_data = pd.merge(
                df_inhosp_info,
                df_bld_red_send,
                on=['PATIENT_ID'],
                how='left'
            )
            #血常规检查之前
            def get_before_op_trans_before_xcg(df):
                be_op_trans_info = df.loc[(df['be_op_start'] < df['TRAS_BEGIN_DTIME']) & (df['TRAS_BEGIN_DTIME'] < df['BE_XCG_REPORT_DTIME'])]
                df_sum_count = be_op_trans_info.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':['sum','count']}).reset_index()
                df_sum_count.columns = ['_'.join(col) for col in df_sum_count.columns]
                df_sum_count.rename(columns={
                    'UPDATE_KEY_':'UPDATE_KEY',
                    'REAL_INPUT_COUNT_sum':'BE_OP_TRANS_RBC_BE',
                    'REAL_INPUT_COUNT_count':'BE_OP_TRANS_RBC_BE_TIMES'
                }, inplace=True)
                return df_sum_count
            df_op_be_trans_be_filter = get_before_op_trans_before_xcg(df_op_be_trans_data)
            df_op_be_trans_be = pd.merge(
                df_inhosp_info,
                df_op_be_trans_be_filter,
                on=['UPDATE_KEY'],
                how='left'
            )
            #血常规检查之后
            def get_before_op_trans_after_xcg(df):
                ####
                df.loc[df['BE_XCG_REPORT_DTIME'].isna(),'BE_XCG_REPORT_DTIME']=df.loc[df['BE_XCG_REPORT_DTIME'].isna()]['be_op_start']
                ####
                be_op_trans_info = df.loc[(df['BE_XCG_REPORT_DTIME'] < df['TRAS_BEGIN_DTIME']) & (df['TRAS_BEGIN_DTIME'] < df['be_op_end'])]
                df_sum_count = be_op_trans_info.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':['sum','count']}).reset_index()
                df_sum_count.columns = ['_'.join(col) for col in df_sum_count.columns]
                df_sum_count.rename(columns={
                    'UPDATE_KEY_':'UPDATE_KEY',
                    'REAL_INPUT_COUNT_sum':'BE_OP_TRANS_RBC',
                    'REAL_INPUT_COUNT_count':'BE_OP_TRANS_RBC_TIMES'
                }, inplace=True)
                return df_sum_count
            df_op_be_trans_af_filter = get_before_op_trans_after_xcg(df_op_be_trans_data)
            df_op_be_trans_af = pd.merge(
                df_op_be_trans_be,
                df_op_be_trans_af_filter,
                on=['UPDATE_KEY'],
                how='left'
            )
            
            #围手术结束后的3天内输血次数以及总量
            def get_after_op_trans(df):
                be_op_trans_info = df.loc[(df['af_trans_start'] < df['TRAS_BEGIN_DTIME']) & (df['TRAS_BEGIN_DTIME'] < df['af_trans_end'])]
                df_sum_count = be_op_trans_info.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':['sum','count']}).reset_index()
                df_sum_count.columns = ['_'.join(col) for col in df_sum_count.columns]
                df_sum_count.rename(columns={
                    'UPDATE_KEY_':'UPDATE_KEY',
                    'REAL_INPUT_COUNT_sum':'AF_OP_TRANS_RBC',
                    'REAL_INPUT_COUNT_count':'AF_OP_TRANS_RBC_TIMES'
                }, inplace=True)
                return df_sum_count
            df_op_af_trans_filter = get_after_op_trans(df_op_be_trans_data)
            df_op_af_trans = pd.merge(
                df_op_be_trans_af,
                df_op_af_trans_filter,
                on=['UPDATE_KEY'],
                how='left'
            )
            df_op_af_trans.fillna(value={'BE_OP_TRANS_RBC_BE_TIMES' : 0, 'BE_OP_TRANS_RBC_TIMES' : 0, 'AF_OP_TRANS_RBC_TIMES' : 0}, inplace=True)
            df_op_af_trans['BE_OP_TRANS_RBC_BE_TIMES'] = df_op_af_trans['BE_OP_TRANS_RBC_BE_TIMES'].astype('int')
            df_op_af_trans['BE_OP_TRANS_RBC_TIMES'] = df_op_af_trans['BE_OP_TRANS_RBC_TIMES'].astype('int')
            df_op_af_trans['AF_OP_TRANS_RBC_TIMES'] = df_op_af_trans['AF_OP_TRANS_RBC_TIMES'].astype('int')   
        else:
            df_inhosp_info['BE_OP_TRANS_RBC_BE'] = np.NaN
            df_inhosp_info['BE_OP_TRANS_RBC_BE_TIMES'] = 0
            df_inhosp_info['BE_OP_TRANS_RBC'] = np.NaN
            df_inhosp_info['BE_OP_TRANS_RBC_TIMES'] = 0
            df_inhosp_info['AF_OP_TRANS_RBC'] = np.NaN
            df_inhosp_info['AF_OP_TRANS_RBC_TIMES'] = 0
            df_op_af_trans = df_inhosp_info


        # 围手术期内输异体血 
        print('PROCESS TRANS YITI BLOOD')
        df_bld_yiti = df_merge_bld.loc[(df_merge_bld.BLD_INUSE != "自体")]
        if len(df_bld_yiti) > 0:
            df_op_trans_yiti_data = pd.merge(
                df_op_af_trans,
                df_bld_yiti,
                on=['PATIENT_ID'],
                how='left'
            )
            def get_trans_yiti_data(df):
                df_trans = df[['UPDATE_KEY', 'BLD_TYPE_NAME', 'REAL_INPUT_COUNT', 'OP_DTIME', 'TRAS_BEGIN_DTIME', 'trans_start', 'trans_end']]
                df_filter = df_trans.loc[(df_trans['trans_start'] < df_trans['TRAS_BEGIN_DTIME']) & (df_trans['TRAS_BEGIN_DTIME'] < df_trans['trans_end'])]
                if df_filter.empty:
                    df_data = df_filter[['UPDATE_KEY']]
                    df_data['TRANS_HXB'] = np.NaN
                    df_data['TRANS_XXB'] = np.NaN
                    df_data['TRANS_XJ'] = np.NaN
                    df_data['TRANS_QX'] = np.NaN
                    df_data['TRANS_LCD'] = np.NaN
                else:
                    df_sum = df_filter.groupby(['UPDATE_KEY', 'BLD_TYPE_NAME']).sum()
                    df_sum = df_sum.reset_index()
                    df_pivot = df_sum.pivot_table('REAL_INPUT_COUNT', ['UPDATE_KEY'], 'BLD_TYPE_NAME').reset_index()
                    t_col = ['UPDATE_KEY', '全血', '红细胞', '血小板', '血浆', '冷沉淀']
                    s_col = df_pivot.columns.tolist()
                    for key in t_col:
                        if key not in s_col:
                            df_pivot[key] = np.NaN
                    df_data = df_pivot[t_col]
                    df_data.rename(columns={'红细胞':'TRANS_HXB','血小板':'TRANS_XXB','血浆':'TRANS_XJ','全血':'TRANS_QX','冷沉淀':'TRANS_LCD'}, inplace=True)
                return df_data
            df_op_trans_yiti_filter = get_trans_yiti_data(df_op_trans_yiti_data)
            df_op_trans_yiti = pd.merge(
                df_op_af_trans,
                df_op_trans_yiti_filter,
                on=['UPDATE_KEY'],
                how='left'
            )
        else:
            df_op_af_trans['TRANS_HXB'] = np.NaN
            df_op_af_trans['TRANS_XXB'] = np.NaN
            df_op_af_trans['TRANS_XJ'] = np.NaN
            df_op_af_trans['TRANS_QX'] = np.NaN
            df_op_af_trans['TRANS_LCD'] = np.NaN
            df_op_trans_yiti = df_op_af_trans 
            
        # 围手术期内输自体血 
        print('PROCESS TRANS ZITI BLOOD')
        df_bld_ziti = df_merge_bld.loc[(df_merge_bld.BLD_INUSE == "自体")]
        if len(df_bld_ziti) > 0:
            df_op_trans_ziti_data = pd.merge(df_op_trans_yiti, df_bld_ziti, on=['PATIENT_ID'], how='left')
            def get_trans_ziti_data(df):
                df_trans = df[['UPDATE_KEY', 'BLD_TYPE_NAME', 'REAL_INPUT_COUNT', 'OP_DTIME', 'TRAS_BEGIN_DTIME', 'trans_start', 'trans_end']]
                df_filter = df_trans.loc[(df_trans['trans_start'] < df_trans['TRAS_BEGIN_DTIME']) & (df_trans['TRAS_BEGIN_DTIME'] < df_trans['trans_end'])]
                if df_filter.empty:
                    df_data = df_filter[['UPDATE_KEY']]
                    df_data['TRANS_HXB_AUTO'], df_data['TRANS_QX_AUTO'], df_data['TRANS_XXB_AUTO']= np.NaN, np.NaN, np.NaN
                else:
                    df_sum = df_filter.groupby(['UPDATE_KEY', 'BLD_TYPE_NAME']).sum()
                    df_sum = df_sum.reset_index()
                    df_pivot = df_sum.pivot_table('REAL_INPUT_COUNT', ['UPDATE_KEY'], 'BLD_TYPE_NAME').reset_index()
                    t_col = ['UPDATE_KEY', '全血', '红细胞','血小板']
                    s_col = df_pivot.columns.tolist()
                    for key in t_col:
                        if key not in s_col:
                            df_pivot[key] = 0
                    df_reset = df_pivot[t_col]
                    df_data = df_reset.rename(columns={
                        '红细胞':'TRANS_HXB_AUTO',
                        '全血':'TRANS_QX_AUTO',
                        '血小板':'TRANS_XXB_AUTO'
                    })
                return df_data
            df_op_trans_ziti_filter = get_trans_ziti_data(df_op_trans_ziti_data)
            df_op_trans = pd.merge(df_op_trans_yiti, df_op_trans_ziti_filter, on=['UPDATE_KEY'], how='left')
        else:
            df_op_trans_yiti['TRANS_HXB_AUTO'] = np.NaN
            df_op_trans_yiti['TRANS_QX_AUTO'] = np.NaN
            df_op_trans_yiti['TRANS_XXB_AUTO'] = np.NaN
            df_op_trans = df_op_trans_yiti 
            
        # 自体血提取
        print('PROCESS AUTO_TRANS_BLD')
        df_auto_bld = df_merge_bld.loc[(df_merge_bld.BLD_INUSE == "自体") & ((df_merge_bld.BLD_TYPE_NAME =='红细胞') | (df_merge_bld.BLD_TYPE_NAME =='全血')) ]
        if len(df_auto_bld) > 0:
            #修改采集自体血的起止时间
            df_op_trans['be_op_start'] = df_op_trans['OP_DTIME'] - datetime.timedelta(hours=360)#
            df_op_trans.loc[df_op_trans['BE_XCG_REPORT_DTIME'].notna() ,'be_op_start'] = df_op_trans.loc[df_op_trans['BE_XCG_REPORT_DTIME'].notna() ,'BE_XCG_REPORT_DTIME'] 
            df_op_auto_bld_normal_data = pd.merge(df_op_trans, df_auto_bld, on=['PATIENT_ID'], how='left' )
            def get_normal_auto_trans(df):
                be_op_trans_info = df.loc[(df['be_op_start'] < df['BLD_COLLECT_TIME']) & (df['BLD_COLLECT_TIME'] < df['be_op_end'])]
                df_sum = be_op_trans_info.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':'sum'}).reset_index()
                df_sum.rename(columns={'REAL_INPUT_COUNT':'AUTO_BLD_NORMAL'}, inplace=True)
                return df_sum
            df_op_auto_bld_normal_filter = get_normal_auto_trans(df_op_auto_bld_normal_data)
            df_op_auto_bld_normal = pd.merge(df_op_trans, df_op_auto_bld_normal_filter, on=['UPDATE_KEY'], how='left')
            
            # get auto blood abnormal
            df_op_auto_bld_normal['be_op_start'] = df_op_auto_bld_normal['OP_DTIME'] - datetime.timedelta(hours=360)#
            df_op_auto_bld_abnormal_data = pd.merge(df_op_auto_bld_normal, df_auto_bld, on=['PATIENT_ID'], how='left')
            def get_normal_auto_trans(df):
                be_op_trans_info = df.loc[(df['be_op_start'] < df['BLD_COLLECT_TIME']) & (df['BLD_COLLECT_TIME'] < df['BE_XCG_REPORT_DTIME'])]
                df_sum = be_op_trans_info.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':'sum'}).reset_index()
                df_sum.rename(columns={'REAL_INPUT_COUNT':'AUTO_BLD_ABNORMAL'}, inplace=True)
                return df_sum
            df_op_auto_bld_abnormal_filter = get_normal_auto_trans(df_op_auto_bld_abnormal_data)
            df_op_auto_bld = pd.merge(df_op_auto_bld_normal, df_op_auto_bld_abnormal_filter, on=['UPDATE_KEY'], how='left')
            
            
            # AUTO_BE_OP_DAYS
            df_op_auto_bld['be_op_start'] = df_op_auto_bld['OP_DTIME'] - datetime.timedelta(hours=360)#
            df_op_auto_bld_data = pd.merge(df_op_auto_bld, df_auto_bld, on=['PATIENT_ID'], how='left')
            def get_auto_be_op_days(df):
                auto_be_op_days = df.loc[(df['be_op_start'] < df['BLD_COLLECT_TIME']) & (df['BLD_COLLECT_TIME'] < df['be_op_end'])]
                auto_be_op_days_max = auto_be_op_days.groupby(['UPDATE_KEY']).agg({'BLD_COLLECT_TIME':'max'}).reset_index()
                return auto_be_op_days_max
            auto_be_op_days_max_filter = get_auto_be_op_days(df_op_auto_bld_data)
            if len(auto_be_op_days_max_filter) > 0:
                auto_be_op_days = pd.merge(df_op_auto_bld, auto_be_op_days_max_filter, on=['UPDATE_KEY'], how='left')
                auto_be_op_days['AUTO_BE_OP_DAYS']=(auto_be_op_days['OP_DTIME']-auto_be_op_days['BLD_COLLECT_TIME']).dt.days
                auto_be_op_days=auto_be_op_days.drop(['BLD_COLLECT_TIME'],axis=1)
            else:
                df_op_auto_bld['AUTO_BE_OP_DAYS']=np.NaN
                auto_be_op_days=df_op_auto_bld
            
            
        else:
            df_op_trans['AUTO_BLD_NORMAL'] = 0
            df_op_trans['AUTO_BLD_ABNORMAL'] = 0
            df_op_trans['AUTO_BE_OP_DAYS'] = np.NaN
            auto_be_op_days = df_op_trans
        '''
        #聚合申血信息
        print('PROCESS APPLY BLOOD')
        df_apply_inuse = df_apply_match[df_apply_match['BLD_INUSE'] != '自体']
        purpose_cond = " or ".join([ 'PURPOSE == "{}"'.format(item) for item in ["择期手术","手术","手术备血","手术用血","手术输血","手术治疗","手术备用","手术备行","术前备血"]])
        df_apply_filter = df_apply_inuse.query(purpose_cond)
        if len(df_apply_filter) > 0:
            df_apply_info = get_apply(
                df_op_auto_bld,
                df_apply_filter,
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                start_var='apply_start',
                end_var='apply_end', 
                ms_var='APPLY_DTIME',
                grp_key='UPDATE_KEY'
            )
        else:
            df_op_auto_bld['APPLY_HXB'] = np.NaN
            df_op_auto_bld['APPLY_QX'] = np.NaN
            df_op_auto_bld['APPLY_XJ'] = np.NaN
            df_op_auto_bld['APPLY_XXB'] = np.NaN
            df_op_auto_bld['APPLY_LCD'] = np.NaN
            df_apply_info = df_op_auto_bld 

        # DICT_DEPT 
        print('PROCESS DEPT length=', len(hist_df_dict['DICT_DEPT']))
        df_final = pd.merge(
            df_apply_info,
            hist_df_dict['DICT_DEPT'],
            left_on=['INHOS_DEPT_NAME'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        df_final = df_final.drop(['DEPT_CODE'], axis=1)
                
        '''


        
        auto_be_op_days['be_op_start']=auto_be_op_days['OP_DTIME']- datetime.timedelta(hours=360)
        auto_be_op_days['be_op_end']=auto_be_op_days['OP_DTIME']- datetime.timedelta(hours=4)
        #只取异体部分
        df_bld_red=df_bld_red.loc[df_bld_red['BLD_INUSE'] == '异体']
        
        df_find_sendmaxt = merge_filter_group(
            auto_be_op_days,
            df_bld_red[['PATIENT_ID','TRAS_BEGIN_DTIME']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='TRAS_BEGIN_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )


        print('be mean')
        df_find_be_sendbe= merge_filter_mean_or_var(
            df_find_sendmaxt,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='TRAS_BEGIN_DTIME', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_mean=True
        )
        df_find_be_sendbe.rename(columns={'LAB_HB': 'BE_LAB_HB_MEANBE'}, inplace=True)
        if 'XCG_REPORT_DTIME' in df_find_be_sendbe.columns:
            df_find_be_sendbe=df_find_be_sendbe.drop(['XCG_REPORT_DTIME'],axis=1)


        df_find_be_sendaf= merge_filter_mean_or_var(
            df_find_be_sendbe,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='TRAS_BEGIN_DTIME',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_mean=True
        )
        df_find_be_sendaf.rename(columns={'LAB_HB': 'BE_LAB_HB_MEANAF'}, inplace=True)
        if 'XCG_REPORT_DTIME' in df_find_be_sendaf.columns:
            df_find_be_sendaf=df_find_be_sendaf.drop(['XCG_REPORT_DTIME'],axis=1)


        df_find_be_sendall= merge_filter_mean_or_var(
            df_find_be_sendaf,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_mean=True
        )
        df_find_be_sendall.rename(columns={'LAB_HB': 'BE_LAB_HB_MEANALL'}, inplace=True)
        if 'XCG_REPORT_DTIME' in df_find_be_sendall.columns:
            df_find_be_sendall=df_find_be_sendall.drop(['XCG_REPORT_DTIME'],axis=1)


        #调整求MEAN的值
        df_find_be_sendall['BE_LAB_HB_MEAN']=df_find_be_sendall['BE_LAB_HB_MEANALL']
        df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANBE'].notna(),'BE_LAB_HB_MEAN']=df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANBE'].notna()]['BE_LAB_HB_MEANBE']
        df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANAF'].notna(),'BE_LAB_HB_MEAN']=df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANAF'].notna()]['BE_LAB_HB_MEANAF']

        #调整求var的起止时间
        df_find_be_sendall['be_op_start_var']=df_find_be_sendall['be_op_start']
        df_find_be_sendall['be_op_end_var']=df_find_be_sendall['be_op_end']
        #对于发血之前有检查的
        df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANBE'].notna(),'be_op_end_var']=df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANBE'].notna()]['TRAS_BEGIN_DTIME']
        #对于发血之后有检查的
        df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANAF'].notna(),'be_op_start_var']=df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANAF'].notna()]['TRAS_BEGIN_DTIME']
        df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANAF'].notna(),'be_op_end_var']=df_find_be_sendall.loc[df_find_be_sendall['BE_LAB_HB_MEANAF'].notna()]['be_op_end']

        print('be std')
        df_find_bemeanvar= merge_filter_mean_or_var(
            df_find_be_sendall,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start_var',
            end_var='be_op_end_var', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_mean=False
        )

        df_find_bemeanvar.rename(columns={'LAB_HB': 'BE_LAB_HB_STD'}, inplace=True)
        if 'XCG_REPORT_DTIME' in df_find_bemeanvar.columns:
            df_find_bemeanvar=df_find_bemeanvar.drop(['XCG_REPORT_DTIME'],axis=1)
        #经验证，如果只做了1次血常规检查的，std得到的方差值为NaN，而这种情况方差应该为0.0。
        df_find_bemeanvar.loc[(df_find_bemeanvar['BE_LAB_HB_MEAN'].notna()) &  (df_find_bemeanvar['BE_LAB_HB_STD'].isna()),'BE_LAB_HB_STD']=0.0
        #删除中间字段
        df_find_bemeanvar=df_find_bemeanvar.drop(['TRAS_BEGIN_DTIME','BE_LAB_HB_MEANBE','BE_LAB_HB_MEANAF','BE_LAB_HB_MEANALL','be_op_start_var','be_op_end_var'],axis=1)

        print('af mean')
        df_find_bemeanvar_af_mean = merge_filter_mean_or_var(
            df_find_bemeanvar,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_mean=True
        )
        df_find_bemeanvar_af_mean.rename(columns={'LAB_HB': 'AF_LAB_HB_MEAN'}, inplace=True)
        if 'XCG_REPORT_DTIME' in df_find_bemeanvar_af_mean.columns:
            df_find_bemeanvar_af_mean=df_find_bemeanvar_af_mean.drop(['XCG_REPORT_DTIME'],axis=1)

        print('af std')
        df_final = merge_filter_mean_or_var(
            df_find_bemeanvar_af_mean,
            hist_df_dict['TRF_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            is_mean=False
        )
        df_final.rename(columns={'LAB_HB': 'AF_LAB_HB_STD'}, inplace=True)
        if 'XCG_REPORT_DTIME' in df_final.columns:
            df_final=df_final.drop(['XCG_REPORT_DTIME'],axis=1)
        #经验证，如果只做了1次血常规检查的，std得到的方差值为NaN，而这种情况方差应该为0.0。
        df_final.loc[(df_final['AF_LAB_HB_MEAN'].notna()) &  (df_final['AF_LAB_HB_STD'].isna()),'AF_LAB_HB_STD']=0.0        

        #设置默认值
        default_values = {
            'BE_OP_TRANS_RBC_BE':0.0,
            'BE_OP_TRANS_RBC' : 0.0,
            'AF_OP_TRANS_RBC' : 0.0,
            'TRANS_HXB' : 0.0,
            'TRANS_QX' : 0.0,
            'TRANS_XXB' : 0.0,
            'TRANS_XJ' : 0.0,
            'TRANS_LCD' : 0.0,
            'TRANS_HXB_AUTO' : 0.0,
            'TRANS_QX_AUTO' : 0.0,
            ####
            'TRANS_XXB_AUTO' : 0.0,
            ####
            'AUTO_BLD_NORMAL' : 0.0,
            'AUTO_BLD_ABNORMAL' : 0.0,
            ####
            #'APPLY_HXB' : 0.0,
            #'APPLY_QX' : 0.0,
            #'APPLY_XXB' : 0.0,
            #'APPLY_XJ' : 0.0,
            #'APPLY_LCD' : 0.0,
            ####
            'INCI_LEVEL_CODE':4,
            'SEX_CODE': 0,
            'BLD_GROUP_CODE':5,
            'OP_LEVEL' : '未知' 
        }
        df_final.fillna(value=default_values, inplace=True)
        #重命名
        df_final.rename(columns={
            #'INHOS_DEPT_NAME': 'DEPT_CODE',
            'TRANS_HXB' : 'TRANS_RBC',
            'TRANS_QX' : 'TRANS_WHOLEBLD',
            'TRANS_XXB' : 'TRANS_PLT',
            'TRANS_XJ' : 'TRANS_PLASMA',
            'TRANS_LCD' : 'TRANS_CRYOPRECIPITATE',
            'UPDATE_KEY': '_id'
        }, inplace=True)
        
        ####
        #术前诊断和术后诊断  分别作为 入院诊断和出院诊断
        #df_final['INHOS_DIAG_NAME']=df_final['PRE_DIAG_NAME']
        #df_final['OUTH_DIAG_NAME']=df_final['AFTER_DIAG_NAME']
        df_final['DEPT_CODE'] = df_final['INHOS_DEPT_CODE']
        df_final['DEPT_NAME'] = df_final['INHOS_DEPT_NAME']
        ####

        df_final['INCI_LEVEL_CODE'] = df_final['INCI_LEVEL_CODE'].astype('int')
        df_final['SEX_CODE'] = df_final['SEX_CODE'].astype('int')
        df_final['BLD_GROUP_CODE'] = df_final['BLD_GROUP_CODE'].astype('int')
        #compute RBC_LOSS
        df_final['TRANS_RBC_LOSS'] = np.nan
        df_final = df_final.drop(['af_op_end','af_op_start','be_op_end','be_op_start','trans_start','trans_end','af_trans_start','af_trans_end'], axis=1)#,'apply_start','apply_end'删掉

        #添加出院诊断
        df_final=pd.merge(df_final,hist_df_dict['TRF_OUT_HOS_INFO'],on=['PATIENT_ID','INHOS_TIMES'],how='left')        
        
        
        df_final['SEX_NAME'] = df_final['SEX_CODE'].replace([1, 2, 0], ['男', '女', '未知'])
        df_final['BLD_GROUP_NAME'] = df_final['BLD_GROUP_CODE'].replace([1, 2, 3, 4, 5], ['A', 'B', 'O', 'AB', '未知'])
        df_final['INCI_LEVEL_NAME'] = df_final['INCI_LEVEL_CODE'].replace([1, 2, 3, 4], ['切口等级Ⅰ', '切口等级Ⅱ', '切口等级Ⅲ', '其他'])
        df_final['INFECT_FLAG_NAME'] = df_final['INFECT_FLAG'].replace([1, 2], ['是', '否'])
        df_final['OUTP_ID'] = df_final['PATIENT_ID']
        #输异体自体红细胞总和
        df_final['TRANS_RBC_SUM'] = df_final['TRANS_RBC'] + df_final['TRANS_HXB_AUTO']
        #输异体自体全血总和
        df_final['TRANS_QX_SUM'] = df_final['TRANS_WHOLEBLD'] + df_final['TRANS_QX_AUTO']
        ####
        #输异体自体血小板总和
        df_final['TRANS_XXB_SUM'] = df_final['TRANS_PLT'] + df_final['TRANS_XXB_AUTO']
        ####
        df_final = df_final.reindex(sorted(df_final.columns), axis=1)
        #时间转换
        df_final['dt_data_str'] = df_final['OP_DTIME'].apply(lambda x : x.strftime('%Y%m%d'))   
        df_final['dt_data'] = df_final['OP_DTIME'].apply(lambda x : x.date())
        utc_times = pd.to_datetime(df_final['dt_data'].tolist(), errors='coerce', utc=False)
        utc_times = utc_times.tz_localize('Asia/Shanghai')
        df_final['dt_data'] = utc_times
        df_final.to_pickle(self.output().path)
        
        

        #如果文件已经存在，则覆盖
        s3_file_name = "s3://{}/{}".format(bucket_name, self.output().path)
        is_file_exists = s3_client.exists(s3_file_name)
        if is_file_exists:
            print("The file of {} already in s3 file system! delete first!".format(self.date))
            s3_client.remove(s3_file_name)
        s3_client.put(self.output().path, s3_file_name)
        print('The file of {} uploaded to s3 file system succeed!'.format(self.date))        

        gc.collect() #释放内存

class DataConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ai_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        start = arrow.get(self.start).date()
        stop = arrow.get(self.stop).date()
        dates = []
        if is_month_mode:
            while start <= stop:
                start =  datetime.date(start.year,start.month, 1)
                dates.append(start)
                start = datetime.date(start.year + start.month // 12, 1 + start.month % 12, 1)
        else:
            while start <= stop:
                dates.append(start)
                start = start + datetime.timedelta(days=1)
        return [Dataprep(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) > 0:
                df_all = pd.concat([df_all, data_df])
        dt_now = arrow.now().date()
        dt_now_str = dt_now.strftime('%Y%m%d')
        df_all['dt_now'] = dt_now
        df_all['dt_now_str'] = dt_now_str
        df_all.to_pickle(self.output().path)

class DataToJson(luigi.Task):
    """ data convert to json """
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ai_{}_to_{}.json".format(arrow.get(self.start).format(file_format), arrow.get(self.stop).format(file_format)))
    def requires(self):
        return DataConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertToEs(CopyToIndex):
    start = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=3)))
    stop = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    index = 'trf_op'
    doc_type = 'op_info'
    port = es_port
    host = es_host
    def requires(self):
        return DataToJson(self.start, self.stop)

class CleanHistoryData(luigi.Task):
    def run(self):
        os.system('ls | grep -v ".py$" | xargs rm -rf')

#if __name__ == "__main__":
 #   luigi.run()
    #按天跑
    # PYTHONPATH='.' luigi --module dp_ai DataToJson --local-scheduler --start 2017-01-11 --stop 2017-02-03
    # PYTHONPATH='.' luigi --module dp_ai InsertToEs --local-scheduler --start 2017-03-01 --stop 2017-03-01
    # luigi.build([CleanHistoryData()], workers=1, local_scheduler=True)
    # luigi.build([Dataprep(date=datetime.date(year=2017, month=2, day=2))], workers=1, local_scheduler=True)
    # luigi.build([DataToJson(start=datetime.date(year=2017, month=1, day=1),stop=datetime.date(year=2017, month=1, day=10))], workers=1, local_scheduler=True)
