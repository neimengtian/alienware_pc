import datetime
import gc
import os
import sys

import arrow
import luigi
import numpy as np
import pandas as pd
from dateutil import tz
from luigi.contrib.esindex import CopyToIndex
from sqlalchemy import create_engine

# url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3308/persistence_301_p2?charset=utf8"
url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3308/persistence_301_p2?charset=utf8"
es_host = '192.168.1.180'
es_port = 9200
is_month_mode = True
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'

#只按月统计患者自然月内用血情况-

#查询表所用的sql语句
class BaseFetcher(luigi.Task):
    def fetch_data(self, table, flag, start=None, before=31*24, after=10*24, is_debug=False,data_field=None):
        #设定时间：如果按天则为1天，按月则为1月
        shift_dict = {"months": 1} if is_month_mode else {"days": 1}
        #flag=0即为全表查询
        if flag == 0:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            sql = "select * from {}".format(table)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        #flag=1即为查询某段时间某表的数据
        elif flag == 1:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            #start向后推一天/一个月作为end
            end = arrow.get(start).shift(**shift_dict).format('YYYY-MM-DD HH:mm:ss')
            sql = "select * from {} where {} >= '{}' and {} < '{}'".format(table,data_field ,start,data_field ,end)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        #flag=2即为查询某段时间在向前几天和向后几天某表的数据，这里要根据实际业务具体指定
        elif flag == 2:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            end = arrow.get(start).shift(**shift_dict).shift(hours=after).format('YYYY-MM-DD HH:mm:ss')
            start = arrow.get(start).shift(hours=(0-before)).format('YYYY-MM-DD HH:mm:ss')
            sql = "select * from {} where {} >= '{}' and {} < '{}'".format(table,data_field ,start,data_field ,end)
            print(sql)
            df = pd.read_sql(sql, conn)
            if len(df) <1: 
                #这里再取一条数据，防止根据以上sql筛选无数据而输出空的df
                sql_get_one = "SELECT * FROM {} ORDER BY {} limit 1".format(table,'DATA_DTIME')
                df_one = pd.read_sql(sql_get_one, conn)
                df = pd.concat([df_one,df])
            return df
        else:
            print("Error! input a wrong param.")
            sys.exit(1)

class DataFetcherTrans(BaseFetcher):
    start = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_TRANS_REC_%s.pkl" % arrow.get(self.start).format(file_format))
    def run(self):
        date_str = arrow.get(self.start).format('YYYY-MM-DD HH:mm:ss')
        df_trans = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC", flag=1, start=date_str,data_field='TRAS_BEGIN_DTIME')
        cols = ['PATIENT_ID','TRAS_BEGIN_DTIME','BLD_TYPE_NAME','REAL_INPUT_UNIT','BLD_NO']
        df_trans = df_trans[cols]
        df_trans.to_pickle(self.output().path)
        
class DataFetcherBaseinfo(BaseFetcher):
    start = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_BASE_INFO.pkl")
    def run(self):
        # 从当前月初往前推1年~月末
        date_str = arrow.get(self.start).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", flag=2, start=date_str, before=365*24, after=0*24,data_field='DATA_DTIME')
        cols = ['PATIENT_ID','INHOS_TIMES', 'OUTP_ID','AGE', 'SEX_CODE', 'SEX_NAME', 'BLD_GROUP_CODE','BLD_GROUP_NAME']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)        

class DataFetcherInHosInfo(BaseFetcher):
    #提取入院表的全部数据
    start = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_IN_HOS_INFO.pkl")
    def run(self):
        # 从当前月初往前推1年~月末
        date_str = arrow.get(self.start).format('YYYY-MM-DD HH:mm:ss')
        df_in = BaseFetcher().fetch_data(table="GLB_IN_HOS_INFO", flag=2, start=date_str, before=365*24, after=0*24,data_field='INHOS_DTIME')
        cols = ['PATIENT_ID','INHOS_TIMES','INHOS_DEPT_CODE','INHOS_DEPT_NAME','INHOS_DIAG_NAME','INHOS_DTIME']
        df_in = df_in[cols]
        df_in.rename(columns={"INHOS_DEPT_CODE":"DEPT_CODE","INHOS_DEPT_NAME":"DEPT_NAME"},inplace=True)
        df_in.to_pickle(self.output().path)           

class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_%s.pkl" % arrow.get(self.date).format(file_format))
    def requires(self):
        return [
            DataFetcherTrans(self.date),
            DataFetcherBaseinfo(self.date),
            DataFetcherInHosInfo(self.date)
        ]
    def run(self):
        #拿到以上四个数据集放入 hist_df_dict 中
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
        
        df_trans = hist_df_dict['TRF_BLD_TRANS_REC']
        if len(df_trans) < 1:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        
        # 按照患者统计红细胞用量
        bld_type_name_condition = ['红细胞']
        df_trans_qx_hxb = df_trans.loc[(df_trans['PATIENT_ID'].notnull()) & (df_trans['BLD_TYPE_NAME'].isin(bld_type_name_condition))]
        df_patient_qx_hxb_sum = df_trans_qx_hxb.groupby(['PATIENT_ID']).agg({'REAL_INPUT_UNIT':'sum'}).rename(columns={"REAL_INPUT_UNIT":"TRF_QB_CF_HXB"}).reset_index()

        # 聚合基本信息、入院信息
        df_base_inhos_info = pd.merge(hist_df_dict['GLB_IN_HOS_INFO'],hist_df_dict['GLB_BASE_INFO'],left_on=['PATIENT_ID','INHOS_TIMES'],right_on=['PATIENT_ID','INHOS_TIMES'],how='left')
        df_base_inhos_info = df_base_inhos_info.sort_values(by='INHOS_DTIME', ascending=False).drop_duplicates(subset='PATIENT_ID',keep='first')
        
        df_final = pd.merge(df_patient_qx_hxb_sum,df_base_inhos_info,left_on='PATIENT_ID',right_on='PATIENT_ID',how='left')
        df_final.drop(['INHOS_TIMES'],axis=1,inplace=True)
        
        # 处理缺失值
        df_final.loc[df_final['SEX_CODE'].isnull(),['SEX_NAME','SEX_CODE']] = '其他',0
        df_final.loc[df_final['BLD_GROUP_CODE'].isnull(),['BLD_GROUP_NAME','BLD_GROUP_CODE']] = '未知',5        
        
        # 业务时间
        dt_data = arrow.get(self.date, tz.gettz('Asia/Shanghai')).date()
        dt_data_str = dt_data.strftime('%Y%m') if is_month_mode else dt_data.strftime('%Y%m%d')
        dt_now = arrow.now().date()
        dt_now_str = dt_now.strftime('%Y%m%d')
        
        df_final['dt_data'] = dt_data
        df_final['dt_now'] = dt_now
        
        for key in ['dt_data','dt_now']:
            utc_times = pd.to_datetime(df_final[key].tolist(), errors='ignore')
#             utc_times = utc_times.tz_localize('utc')
            df_final[key]= utc_times.tz_localize('Asia/Shanghai') 
        
        df_final['dt_data_str'] = dt_data_str
        df_final['dt_now_str'] = dt_now_str
         
        # 业务主键  
        df_final['_id'] = df_final['dt_data_str'].str.cat(df_final['PATIENT_ID'],sep='_')
        df_final.to_pickle(self.output().path)

class DataConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_pat_trans_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class DataToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_pat_trans_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return DataConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_ass'
#     index = 'trf_ass_test_0404'
    doc_type = 'pat_trans_month' if is_month_mode else 'pat_trans_day'
    host = es_host
    port = es_port
    def requires(self):
        return DataToJson(self.start, self.stop)

if __name__ == "__main__":
    luigi.run()
    
# PYTHONPATH='.' luigi --module ass_pat_trans_month InsertToEs --local-scheduler --start 2017-01-01 --stop 2017-08-31
luigi.build([InsertToEs(start=datetime.date(year=2019, month=1, day=1),stop=datetime.date(year=2019, month=1, day=31))], workers=1, local_scheduler=True)
# luigi.build([Dataprep(date=datetime.date(year=2019, month=2, day=1))], workers=1, local_scheduler=True)
