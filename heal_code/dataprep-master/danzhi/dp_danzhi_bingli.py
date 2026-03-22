import datetime
import gc
import os
import sys
import time
import arrow
import luigi
import numpy as np
import pandas as pd
from dateutil import tz
from luigi.contrib.esindex import CopyToIndex
from sqlalchemy import create_engine

url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3308/persistence_301_p2?charset=utf8"
es_host = '192.168.1.180'
es_port = 9200
is_month_mode = False
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'
'''
url_mysql=os.environ['PERSIST_URL']
es_host=os.environ['ES_HOST']
es_port=os.environ['ES_PORT']
is_month_mode=os.environ['IS_MONTH_MODE'] == 'YES'
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'
'''
class Utililty():
    def fitlter_recently(self,t_left, t_right, start_var, end_var, sort_var, grp_key, how='left', left_on=None, right_on=None, sort_asc=False):
        def get_first(df, start_var, end_var, sort_var, grp_key, sort_asc):
            print(df[[start_var,end_var]].dtypes)
            df_filter = df.loc[(df[start_var] < df[end_var])]
            if df_filter.empty:
                return pd.DataFrame(columns=df_filter.columns)
            df_first = df_filter.sort_values([end_var,sort_var],ascending=sort_asc).groupby([grp_key]).first().reset_index()
            return df_first
        df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
        df_one = get_first(df, start_var, end_var, sort_var, grp_key, sort_asc)
        not_in_left = list( set(df_one.columns) - set(t_left.columns))
        not_in_left.append(grp_key)
        return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)

    def time_convert_utc(self,df):
        for dtime in df:
            if dtime.find('DTIME')>=0: 
                #df_loc[dtime] = Utililty.time_convert_utc(df_loc[dtime])
                utc_times = pd.to_datetime(df[dtime].tolist(), errors='coerce', utc=False)
                utc_times = utc_times.tz_localize('Asia/Shanghai')
                df[dtime] = utc_times
        return df

class BaseFetcher(luigi.Task):
    def fetch_data(self, table, flag, columns=None, start=None, before=10, after=20, is_debug=False):
        engine = create_engine(url_mysql, echo=is_debug)
        conn = engine.connect()
        shift_dict = {"months": 1} if is_month_mode else {"days": 1}
        if flag == 0:
            sql = "SELECT * FROM {}".format(table)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        elif flag == 1:
            end = arrow.get(start).shift(
                **shift_dict).format('YYYY-MM-DD HH:mm:ss')
            sql = "SELECT * FROM {} WHERE {} >= '{}' AND {} < '{}'".format(
                table, columns, start, columns, end)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        elif flag == 2:
            end = arrow.get(start).shift(
                **shift_dict).shift(days=after).format('YYYY-MM-DD HH:mm:ss')
            start = arrow.get(start).shift(
                days=(0 - before)).format('YYYY-MM-DD HH:mm:ss')
            sql = "SELECT * FROM {} WHERE {} >= '{}' AND {} < '{}'".format(
                table, columns, start, columns, end)
            print(sql)
            df = pd.read_sql(sql, conn)
            sql_get_one = "SELECT * FROM {} ORDER BY {} limit 1".format(
                table, columns)
            df_one = pd.read_sql(sql_get_one, conn)
            df = pd.concat([df, df_one])
            return df
        else:
            print("Error! input a wrong param.")
            sys.exit(1)
            
class DataFetcherShenxueRec(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_APP_REC_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df_mysql = BaseFetcher().fetch_data(table='TRF_BLD_APP_REC',flag=1,columns='APPLY_DTIME' , start=date_str)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','APPLY_NO','APPLY_DEP','APPLY_DEP_NAME','APPLY_DTIME','APPLY_DOCT_ID','APPLY_DOCT_NAME','BLD_INUSE',\
                'PURPOSE','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_rec = df_mysql[cols]
        df_clean = df_rec.rename({'ID':'APP_REC_ID','APPLY_DEP_NAME':'APPLY_DEPT_NAME'},axis=1)
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)

class DataFetcherShenxueCap(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_APP_CAP_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_CAP", columns='DATA_DTIME' ,flag=1, start=date_str)
        cols = ['APPLY_NO','ID','BLD_TYPE_CODE','BLD_TYPE_NAME','BLD_CAPACITY','BLD_TYPES_CODE','BLD_TYPES_NAME']
        df_clean = df[cols]
        df_clean['BLD_CAPACITY'] = df_clean['BLD_CAPACITY'].astype('float64')
        df_clean.to_pickle(self.output().path)
     
class DataFetcherFaxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_SEND_REC_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC",columns='BLD_SEND_DTIME' , flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','BLD_NO','BLD_INUSE','BLD_TYPE_CODE','BLD_TYPES_CODE','APPLY_NO','BLD_UNIT','BLD_GROUP_CODE','BLD_EXPIRATION_TIME',\
                'BLD_SEND_NO', 'BLD_SEND_DTIME','BLD_COLLECT_TIME','BLD_SAVED_DAYS','BLD_SEND_PER_ID','BLD_PER_SEND_NAME','BLD_TAKE_PER_ID',\
               'BLD_TAKE_PER_NAME','OUTP_ID','INP_ID','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_clean = df[cols]
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)
        
class DataFetcherShuxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_TRANS_REC_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC",columns='TRAS_BEGIN_DTIME' , flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','BLD_NO','BLD_TYPE_CODE','BLD_TYPES_CODE','TRAS_END_DTIME','REAL_INPUT_UNIT', 'TRAS_BEGIN_DTIME',\
                'OUTP_ID','INP_ID','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_clean = df.loc[:,cols]
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean = df_clean.rename(columns={'REAL_INPUT_UNIT':'REAL_INPUT_COUNT'})
        df_clean.to_pickle(self.output().path)
        
class DataFetcherRuyuan(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('GLB_IN_HOS_INFO_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_IN_HOS_INFO", columns='INHOS_DTIME' ,flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES','INHOS_DTIME','INHOS_DEPT_CODE','INHOS_DEPT_NAME','INHOS_WARD_NAME','INHOS_DEPT_ROOM','INHOS_BED_NO',\
                'PRE_DIAG_CODE','PRE_DIAG_NAME','INHOS_DIAG_CODE','INHOS_DIAG_NAME','REV_DIAG_CODE','REV_DIAG_NAME','INHOS_SOURCE',\
                'INHOS_CIRCS_CODE','NURSING_LEVEL','DIRECTOR_ID', 'DIRECTOR_NAME','CHIEF_DOCT_ID','CHIEF_DOCT_NAME','CHARGE_DOCT_ID',\
                'CHARGE_DOCT_NAME','RESIDENT_DOCT_ID','RESIDENT_DOCT_NAME','RESP_NURSE_ID','RESP_NURSE_NAME','HEIGHT','WEIGHT','DIASTOLIC',\
                'SYSTOLIC','PRE_HD','PAS_HD','BLD_HD','ALG_HD','PREGNANCY_HD','FAM_HD','CHIEF_COMPLAINTS','BRE_RATE','TEMPERATURE','PULSE',\
                'HEART_RATE','PHYSICAL_EXAM','AUXILIARY_EXAM','VITALSIGNS','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER',\
                'UPDATE_USER']
        df_clean = df[cols]
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)

class DataFetcherChuyuan(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('GLB_OUT_HOS_INFO_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OUT_HOS_INFO", columns='OUTHOS_DTIME' , flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES','INHOS_DTIME','OUTHOS_DTIME','ICU_DAYS','INHOS_DAYS','OUTHOS_DEPT_CODE','OUTHOS_DEPT_NAME',\
                'OUTHOS_WARD_NAME','OUTHOS_BED_NO','DIRECTOR_ID','DIRECTOR_NAME','CHIEF_DOCT_ID', 'CHIEF_DOCT_NAME','CHARGE_DOCT_ID',\
                'CHARGE_DOCT_NAME','RESIDENT_DOCT_ID','RESIDENT_DOCT_NAME','RESP_NURSE_ID','RESP_NURSE_NAME','INHOS_DIAG_CODE',\
                'INHOS_DIAG_NAME','OUTH_DIAG_CODE','OUTH_DIAG_NAME','TREATMENT_SCHEDULE','TREATMENT_RECORD','OUTHOS_CONDITION','OUTH_ORDER',\
                'OUTH_RESULT_CODE','OUTH_WAY','FEE_TOTAL', 'FEE_OP','FEE_BLOOD','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME',\
                'CREATE_USER','UPDATE_USER']
        df_clean = df[cols]
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)
        
class DataFetcherBaseinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('GLB_BASE_INFO_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", columns='DATA_DTIME' ,flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','AGE', 'HEIGHT', 'WEIGHT', 'BSA','BIRTH_DATE','NATIONALITY_CODE','MARRIAGE_CODE','INHOS_TIMES', 'SEX_CODE',\
                'BLD_GROUP_CODE', 'DATA_DTIME','OCCUP_CODE','BLD_RH_TYPE','POSTCODE','HOS_CODE','CREATE_TIME',\
                'UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_clean = df[cols]
        df_clean['BIRTH_DATE'] = df_clean['BIRTH_DATE'].apply(lambda x: arrow.get(x).format('YYYY-MM-DD HH:mm:ss'))
        utc_times = pd.to_datetime(df_clean['BIRTH_DATE'].tolist(), errors='coerce', utc=False)
        utc_times = utc_times.tz_localize('Asia/Shanghai')
        df_clean['BIRTH_DATE'] = utc_times
        df_clean.to_pickle(self.output().path)
        
class DataFetcherBldType(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_BLD_TYPE.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_BLD_TYPE", flag=0)
        cols = ['BLD_TYPE_NAME', 'BLD_TYPES_CODE', 'BLD_TYPES_NAME']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)
        
class DataFetcherDept(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_DEPT.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DEPT", flag=0)
        cols = ['DEPT_CODE', 'DEPT_NAME']
        df_clean = df.loc[:, cols]
        df_clean = df_clean.rename({'DEPT_NAME':'DEPT_NAME_L2'},axis=1)
        df_clean['DEPT_NAME'] = df_clean['DEPT_NAME_L2']
        df_clean.to_pickle(self.output().path)

class DataFetcherShenxueRecSublist(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_APP_REC_SUB_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df_mysql = BaseFetcher().fetch_data(table='TRF_BLD_APP_REC', columns='APPLY_DTIME' ,flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','APPLY_NO','APPLY_DEP','APPLY_DEP_NAME','APPLY_DTIME','APPLY_DOCT_ID','APPLY_DOCT_NAME','BLD_INUSE',\
                'PURPOSE','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_rec = df_mysql[cols]
        df_clean = df_rec.rename({'ID':'APP_REC_ID','APPLY_DEP_NAME':'APPLY_DEPT_NAME'},axis=1)
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)

class DataFetcherShenxueCapSublist(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_APP_CAP_SUB_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_CAP", columns='DATA_DTIME' ,flag=1, start=date_str)
        cols = ['APPLY_NO','ID','BLD_TYPE_CODE','BLD_TYPE_NAME','BLD_CAPACITY','BLD_TYPES_CODE','BLD_TYPES_NAME']
        df_clean = df[cols]
        df_clean['BLD_CAPACITY'] = df_clean['BLD_CAPACITY'].astype('float64')
        df_clean.to_pickle(self.output().path)

class DataFetcherFaxueSublist(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_SEND_REC_SUB_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", columns='BLD_SEND_DTIME' ,flag=1, start=date_str, before=360, after=72)
        cols = ['ID','PATIENT_ID','BLD_NO','BLD_INUSE','BLD_TYPE_CODE','BLD_TYPES_CODE','APPLY_NO','BLD_UNIT','BLD_GROUP_CODE','BLD_EXPIRATION_TIME',\
                'BLD_SEND_NO', 'BLD_SEND_DTIME','BLD_COLLECT_TIME','BLD_SAVED_DAYS','BLD_SEND_PER_ID','BLD_PER_SEND_NAME','BLD_TAKE_PER_ID',\
               'BLD_TAKE_PER_NAME','OUTP_ID','INP_ID','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_clean = df[cols]
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)

class DataFetcherRuyuanSublist(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('GLB_IN_HOS_INFO_SUB.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_IN_HOS_INFO", flag=0)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES','INHOS_DTIME','INHOS_DEPT_CODE','INHOS_DEPT_NAME','INHOS_WARD_NAME','INHOS_DEPT_ROOM','INHOS_BED_NO',\
                'PRE_DIAG_CODE','PRE_DIAG_NAME','INHOS_DIAG_CODE','INHOS_DIAG_NAME','REV_DIAG_CODE','REV_DIAG_NAME','INHOS_SOURCE',\
                'INHOS_CIRCS_CODE','NURSING_LEVEL','DIRECTOR_ID', 'DIRECTOR_NAME','CHIEF_DOCT_ID','CHIEF_DOCT_NAME','CHARGE_DOCT_ID',\
                'CHARGE_DOCT_NAME','RESIDENT_DOCT_ID','RESIDENT_DOCT_NAME','RESP_NURSE_ID','RESP_NURSE_NAME','HEIGHT','WEIGHT','DIASTOLIC',\
                'SYSTOLIC','PRE_HD','PAS_HD','BLD_HD','ALG_HD','PREGNANCY_HD','FAM_HD','CHIEF_COMPLAINTS','BRE_RATE','TEMPERATURE','PULSE',\
                'HEART_RATE','PHYSICAL_EXAM','AUXILIARY_EXAM','VITALSIGNS','DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER',\
                'UPDATE_USER']
        df_clean = df[cols]
        df_clean = Utililty().time_convert_utc(df_clean)
        df_clean.to_pickle(self.output().path)
        
class DataFetcherOpinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('GLB_OP_INFO_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OP_INFO",columns='OP_DTIME' , flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES','OP_APPLY_NO','OP_RECORD_NO','OP_DTIME','OP_DOCT_ID','OP_DOCT_NAME','OP_DEPT_CODE','OP_DEPT_NAME',\
                'OP_ANES_DOCT_ID','OP_ANES_DOCT_NAME','OP_ASS_DOCT_ID_1','OP_ASS_DOCT_NAME_1','OP_ASS_DOCT_ID_2','OP_ASS_DOCT_NAME_2',\
                'OP_ASS_DOCT_ID_3','OP_ASS_DOCT_NAME_3','OP_ASS_DOCT_ID_4','OP_ASS_DOCT_NAME_4','OP_NAME','OP_CODE','OP_LEVEL','PART_CODE',\
                'PART_NAME','OP_POSE','OP_DETAIL','OP_ASEP_FLAG','OP_COMO_FLAG','OP_COMP_FLAG','ISOLATION_FLAG','ANES_WAY_CODE',
                'HEAL_LEVEL_CODE','HEAL_DETAIL','PRE_DIAG_CODE','PRE_DIAG_NAME','AFTER_DIAG_CODE','AFTER_DIAG_NAME','ICU_DAYS','INFECT_FLAG',\
                'OP_BLD_LOSE','OP_BLD_SELF','OP_FLOW24','RBC_INPUT','PLT_INPUT','PLASMA_INPUT','CRYOPRECIPITATE_INPUT','CRYSTAL_INPUT',\
                'COLLOID_INPUT','TOTAL_INPUT','TOTAL_OUTPUT','URINE_OUTPUT','BLD_CYCLE_TIME','INCI_LEVEL_CODE','OP_BEGIN_DTIME','OP_END_DTIME',\
                'DATA_DTIME','HOS_CODE','CREATE_TIME','UPDATE_TIME','CREATE_USER','UPDATE_USER']
        df_result = df[cols]
        df_result = Utililty().time_convert_utc(df_result)
        df_result['_id'] = df_result['ID']
        df_result['_parent'] = df_result['PATIENT_ID'] + '_' + df_result['INHOS_TIMES'].apply(lambda x:str(x))
        df_result = df_result[df_result['_parent'].notna()]
        df_result.to_pickle(self.output().path)
        
class DataFetcherLabFlesh(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_FLESH_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_FLESH",columns='REPORT_DTIME' , flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
        
class DataFetcherLabCoagulation(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_BLD_COAGULATION_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_COAGULATION", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
        
class DataFetcherLabMark(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_TUM_MARK_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_TUM_MARK", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
        
class DataFetcherLabUriRoutine(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_URI_ROUTINE_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_URI_ROUTINE", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
               
class DataFetcherLabBldType(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_BLD_TYPE_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_TYPE", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
             
class DataFetcherLabAntScr(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_ANT_SCR_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_ANT_SCR", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
        
class DataFetcherLabDirAnt(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_DIR_ANT_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_DIR_ANT", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
        
class DataFetcherLabBcm(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_BCM_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BCM", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)
        
class DataFetcherLabBldRoutine(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('APP_LAB_BLD_ROUTINE_%s.pkl' % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_ROUTINE", columns='REPORT_DTIME' ,flag=1, start=date_str)
        df['_id'] = df['ID']
        df['_parent'] = df['PATIENT_ID'] + '_' + df['INHOS_TIMES'].apply(lambda x:str(x))
        df = df[df['_parent'].notna()]
        df = Utililty().time_convert_utc(df)
        df.to_pickle(self.output().path)

class DataprepApply(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_apply_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherShenxueRec(self.date),
            DataFetcherShenxueCap(self.date),
            DataFetcherRuyuanSublist(),
            DataFetcherDept(),
            DataFetcherBldType()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str,'')
            df_name = df_name.replace('.pkl','')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
        
        if len(hist_df_dict['TRF_BLD_APP_REC']) == 0:
            df_apply_result = pd.DataFrame()
            df_apply_result.to_pickle(self.output().path)
            return
        else:
            df_apply = pd.merge(
                hist_df_dict['TRF_BLD_APP_CAP'],
                hist_df_dict['TRF_BLD_APP_REC'],
                how='left',
                on='APPLY_NO'
            )
            df_apply_bld = pd.merge(
                df_apply,
                hist_df_dict['DICT_BLD_TYPE'],
                left_on=['BLD_TYPES_CODE'],
                right_on=['BLD_TYPES_CODE'],
                how='left'
                
            )

        df_apply_dept = pd.merge(
            df_apply_bld,
            hist_df_dict['DICT_DEPT'],
            how='left',
            left_on=['APPLY_DEP'],
            right_on=['DEPT_CODE']
        )
        df_inhos = hist_df_dict['GLB_IN_HOS_INFO_SUB']
        df_inhos['inhos_time'] = df_inhos['INHOS_DTIME'] - datetime.timedelta(days=1)
        df_apply_result = Utililty().fitlter_recently(
            df_apply_dept,
            df_inhos[['PATIENT_ID','INHOS_TIMES','inhos_time']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='inhos_time',
            end_var='APPLY_DTIME',
            sort_var='INHOS_TIMES',
            grp_key='ID'
        )
        df_apply_result['_id'] = df_apply_result['ID']
        df_apply_result['_parent'] = df_apply_result['PATIENT_ID'] + '_' + df_apply_result['INHOS_TIMES'].apply(lambda x:str(x))
        df_apply_result = df_apply_result[df_apply_result['_parent'].notna()]
        df_apply_result.to_pickle(self.output().path)
        
class DataprepSend(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_send_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherShenxueRecSublist(self.date),
            DataFetcherShenxueCapSublist(self.date),
            DataFetcherFaxue(self.date),
            DataFetcherBldType(),
            DataFetcherRuyuanSublist(),
            DataFetcherDept()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str,'')
            df_name = df_name.replace('.pkl','')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
            
        if len(hist_df_dict['TRF_BLD_SEND_REC']) == 0:
            df_send_result = pd.DataFrame()
            df_send_result.to_pickle(self.output().path)
            return
        else:
            df_apply = pd.merge(
                hist_df_dict['TRF_BLD_APP_CAP_SUB'],
                hist_df_dict['TRF_BLD_APP_REC_SUB'],
                how='left',
                on='APPLY_NO'
            )
            df_apply_dept = pd.merge(
                df_apply,
                hist_df_dict['DICT_DEPT'],
                how='left',
                left_on=['APPLY_DEP'],
                right_on=['DEPT_CODE']
            )
        df_inhos = hist_df_dict['GLB_IN_HOS_INFO_SUB']
        df_inhos['inhos_time'] = df_inhos['INHOS_DTIME'] - datetime.timedelta(days=1)
        df_apply_result = Utililty().fitlter_recently(
            df_apply_dept,
            df_inhos[['PATIENT_ID','INHOS_TIMES','inhos_time']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='inhos_time',
            end_var='APPLY_DTIME',
            sort_var='INHOS_TIMES',
            grp_key='ID'
        )
        #发血
        df_send = pd.merge(
            hist_df_dict['TRF_BLD_SEND_REC'],
            df_apply_result[['APPLY_NO','INHOS_TIMES','DEPT_NAME_L2','PURPOSE']],
            on=['APPLY_NO'],
            how='left'
        )
        df_send_result = pd.merge(
            df_send,
            hist_df_dict['DICT_BLD_TYPE'],
            left_on=['BLD_TYPES_CODE'],
            right_on=['BLD_TYPES_CODE'],
            how='left'
        )
        df_send_result['_id'] = df_send_result['ID']
        df_send_result['_parent'] = df_send_result['PATIENT_ID'] + '_' + df_send_result['INHOS_TIMES'].apply(lambda x:str(x))
        df_send_result = df_send_result[df_send_result['_parent'].notna()]
        df_send_result.to_pickle(self.output().path)
        
class DataprepTrans(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_trans_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherShenxueRecSublist(self.date),
            DataFetcherShenxueCapSublist(self.date),
            DataFetcherRuyuanSublist(),
            DataFetcherDept(),
            DataFetcherFaxueSublist(self.date),
            DataFetcherShuxue(self.date),
            DataFetcherBldType()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str,'')
            df_name = df_name.replace('.pkl','')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
           
        if len(hist_df_dict['TRF_BLD_TRANS_REC']) == 0:
            df_trans_result = pd.DataFrame()
            df_trans_result.to_pickle(self.output().path)
            return
        else:   
            df_apply = pd.merge(
                hist_df_dict['TRF_BLD_APP_CAP_SUB'],
                hist_df_dict['TRF_BLD_APP_REC_SUB'],
                how='left',
                on='APPLY_NO'
            )
            df_apply_dept = pd.merge(
                df_apply,
                hist_df_dict['DICT_DEPT'],
                how='left',
                left_on=['APPLY_DEP'],
                right_on=['DEPT_CODE']
            )
        df_inhos = hist_df_dict['GLB_IN_HOS_INFO_SUB']
        df_inhos['inhos_time'] = df_inhos['INHOS_DTIME'] - datetime.timedelta(days=1)
        df_apply_result = Utililty().fitlter_recently(
            df_apply_dept,
            df_inhos[['PATIENT_ID','INHOS_TIMES','inhos_time']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='inhos_time',
            end_var='APPLY_DTIME',
            sort_var='INHOS_TIMES',
            grp_key='ID'
        )
        df_send_result = pd.merge(
            hist_df_dict['TRF_BLD_SEND_REC_SUB'],
            df_apply_result[['APPLY_NO','INHOS_TIMES','DEPT_NAME_L2','PURPOSE']],
            on=['APPLY_NO'],
            how='left'
        )
             
        #输血
        df_trans = pd.merge(
            hist_df_dict['TRF_BLD_TRANS_REC'],
            df_send_result[['BLD_NO','INHOS_TIMES','DEPT_NAME_L2','PURPOSE']],
            on=['BLD_NO'],
            how='left'
        )
        df_trans_result = pd.merge(
            df_trans,
            hist_df_dict['DICT_BLD_TYPE'],
            left_on=['BLD_TYPES_CODE'],
            right_on=['BLD_TYPES_CODE'],
            how='left'
        )
        df_trans_result['_id'] = df_trans_result['ID']
        df_trans_result['_parent'] = df_trans_result['PATIENT_ID'] + '_' + df_trans_result['INHOS_TIMES'].apply(lambda x:str(x))
        df_trans_result = df_trans_result[df_trans_result['_parent'].notna()]
        df_trans_result.to_pickle(self.output().path)
        
class DataprepInhos(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_inhos_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherRuyuan(self.date),
            DataFetcherDept()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str,'')
            df_name = df_name.replace('.pkl','')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
            
        #入院
        df_inhos = pd.merge(
            hist_df_dict['GLB_IN_HOS_INFO'],
            hist_df_dict['DICT_DEPT'],
            left_on=['INHOS_DEPT_CODE'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        df_inhos_result = df_inhos.copy()
        df_inhos_result['_id'] = df_inhos_result['ID']
        df_inhos_result['_parent'] = df_inhos_result['PATIENT_ID'] + '_' + df_inhos_result['INHOS_TIMES'].apply(lambda x:str(x))
        df_inhos_result = df_inhos_result[df_inhos_result['_parent'].notna()]
        df_inhos_result.to_pickle(self.output().path)
        
class DataprepOuthos(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_outhos_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherChuyuan(self.date),
            DataFetcherDept()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str,'')
            df_name = df_name.replace('.pkl','')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
            
        #出院
        df_outhos = pd.merge(
            hist_df_dict['GLB_OUT_HOS_INFO'],
            hist_df_dict['DICT_DEPT'],
            left_on=['OUTHOS_DEPT_CODE'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        df_outhos['_id'] = df_outhos['ID']
        df_outhos['_parent'] = df_outhos['PATIENT_ID'] + '_' + df_outhos['INHOS_TIMES'].apply(lambda x:str(x))
        df_outhos = df_outhos[df_outhos['_parent'].notna()]
        df_outhos.to_pickle(self.output().path)
        
class DataprepBaseinfo(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_baseinfo_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherBaseinfo(self.date),
            DataFetcherRuyuanSublist(),
            DataFetcherDept()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str,'')
            df_name = df_name.replace('.pkl','')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
        df_inhos = pd.merge(
            hist_df_dict['GLB_IN_HOS_INFO_SUB'],
            hist_df_dict['DICT_DEPT'],
            left_on=['INHOS_DEPT_CODE'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        
        #基本信息hist_df_dict
        df_base_info = pd.merge(
            hist_df_dict['GLB_BASE_INFO'],
            df_inhos[['PATIENT_ID','INHOS_TIMES','INHOS_DEPT_CODE','INHOS_DEPT_NAME','DEPT_NAME_L2','DEPT_NAME']],
            on=['PATIENT_ID','INHOS_TIMES'],
            how='left'
        )
        df_base_info['_id'] = df_base_info['PATIENT_ID'] + '_' + df_base_info['INHOS_TIMES'].apply(lambda x:str(x))
        df_base_info = df_base_info.loc[(df_base_info._id != '') & (df_base_info['_id'].notna())]
        df_base_info.to_pickle(self.output().path)
        
class ApplyConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("apply_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataprepApply(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class SendConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("send_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataprepSend(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class TransConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("trans_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataprepTrans(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
        
class InhosConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("inhos_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataprepInhos(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class OuthosConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("outhos_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataprepOuthos(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class BaseinfoConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("baseinfoy_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataprepBaseinfo(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class OpinfoConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("opinfo_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherOpinfo(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class FleshConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("flesh_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabFlesh(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class CoagulationConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bld_coagulation_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabCoagulation(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class MarkConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("tum_mark_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabMark(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class UriRoutineConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("uri_routine_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabUriRoutine(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class BldTypeConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bld_type_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabBldType(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class AntScrConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ant_scr_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabAntScr(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class DirAntConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dir_ant_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabDirAnt(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class BcmConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bcm_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabBcm(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
        
class BldRoutineConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bld_routine_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [DataFetcherLabBldRoutine(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)

class ApplyToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("apply_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return ApplyConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records',lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class SendToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("send_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return SendConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class TransToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("trans_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return TransConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class InhosToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("inhos_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return InhosConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class OuthosToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("outhos_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return OuthosConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class BaseinfoToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("baseinfo_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return BaseinfoConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        print(df.columns)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class OpinfoToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("opinfo_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return OpinfoConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class FleshToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("flesh_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return FleshConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class CoagulationToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("coagulation_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return CoagulationConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class MarkToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("tum_mark_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return MarkConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class UriRoutineToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("uri_routine_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return UriRoutineConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class BldTypeToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bld_type_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return BldTypeConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class AntScrToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ant_scr_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return AntScrConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class DirAntToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dir_ant_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return DirAntConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class BcmToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bcm_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return BcmConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
            
class BldRoutineToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("bld_routine_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return BldRoutineConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class BaseinfoToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_base_info'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return BaseinfoToJson(self.start, self.stop)
    
class ApplyToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_bld_app_rec'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return ApplyToJson(self.start, self.stop)
    
class SendToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_bld_send_rec'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return SendToJson(self.start, self.stop)
    
class TransToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_bld_trans_rec'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return TransToJson(self.start, self.stop)
    
class InhosToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_in_hos_info'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return InhosToJson(self.start, self.stop)
    
class OuthosToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_out_hos_info'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return OuthosToJson(self.start, self.stop)
    
class OpinfoToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_op_info'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return OpinfoToJson(self.start, self.stop)
    
class FleshToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_flesh'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return FleshToJson(self.start, self.stop)
    
class CoagulationToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_bld_coagulation'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return CoagulationToJson(self.start, self.stop)
    
class MarkToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_tum_mark'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return MarkToJson(self.start, self.stop)
    
class UriRoutineToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_uri_routine'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return UriRoutineToJson(self.start, self.stop)
    
class BldTypeToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_bld_type'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return BldTypeToJson(self.start, self.stop)
    
class AntScrToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_ant_scr'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return AntScrToJson(self.start, self.stop)
    
class DirAntToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_dir_ant'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return DirAntToJson(self.start, self.stop)
    
class BcmToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_bcm'
    host = es_host
    port = es_port
    timeout=1500
    def requires(self):
        return BcmToJson(self.start, self.stop)
    
class BldRoutineToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_search'
    doc_type = 'trf_lab_bld_routine'
    host = es_host
    port = es_port
    timeout=2000
    def requires(self):
        return BldRoutineToJson(self.start, self.stop)

if __name__ == "__main__":
    luigi.run()
    
    
#PYTHONPATH='.' luigi --module danzhi_bingliku ApplyToEs --local-scheduler --start 2017-06-01 --stop 2017-11-30
