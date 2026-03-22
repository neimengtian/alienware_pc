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
from luigi import six
from luigi.contrib.esindex import CopyToIndex
from sqlalchemy import create_engine
from dateutil import parser

url_mysql = "mysql+mysqldb://root:bigdata@mysql_master:3306/persistence?charset=utf8"
es_host = 'es-node1'
es_port = 9200
is_month_mode = True
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'


'''
url_mysql = os.environ['PERSIST_URL']
es_host = os.environ['ES_HOST']
es_port = os.environ['ES_PORT']
is_month_mode = os.environ['IS_MONTH_MODE'] == 'YES'
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'
'''
class BaseFetcher(luigi.Task):
    def fetch_data(self, table, flag, column=None, start=None, before=10, after=20, is_debug=False):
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
                table, column, start, column, end)
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        elif flag == 2:
            end = arrow.get(start).shift(
                **shift_dict).shift(days=after).format('YYYY-MM-DD HH:mm:ss')
            start = arrow.get(start).shift(
                days=(0 - before)).format('YYYY-MM-DD HH:mm:ss')
            sql = "SELECT * FROM {} WHERE {} >= '{}' AND {} < '{}'".format(
                table, column, start, column, end)
            print(sql)
            df = pd.read_sql(sql, conn)
            sql_get_one = "SELECT * FROM {} ORDER BY {} limit 1".format(
                table, column)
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
        return luigi.LocalTarget("GLB_OP_INFO_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OP_INFO", column='OP_DTIME',flag=1, start=date_str)
        cols = ['ID','PATIENT_ID','INP_ID','INHOS_TIMES','OP_DTIME','OP_DEPT_CODE','OP_DOCT_NAME','OP_NAME','OP_LEVEL',
                'INCI_LEVEL_CODE','OP_BEGIN_DTIME', 'OP_END_DTIME','PRE_DIAG_NAME','AFTER_DIAG_NAME','OP_APPLY_NO','OP_RECORD_NO',
                'PART_NAME','ISOLATION_FLAG','ANES_WAY_CODE','ICU_DAYS','INFECT_FLAG','OP_BLD_LOSE','OP_BLD_SELF','HOS_CODE']
        df_result = df.loc[:, cols]
        df_result.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
        df_result.to_pickle(self.output().path)

#基本信息表
class DataFetcherBaseinfo(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_BASE_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'BLD_GROUP_CODE', 'BIRTH_DATE','BLD_RH_TYPE', 'DATA_DTIME']
        cols_range= ['AGE', 'HEIGHT', 'WEIGHT', 'BSA']
        cols.extend(cols_range)
        df_result = df.loc[:, cols]
        df_result.to_pickle(self.output().path)
        
#入院信息表
class DataFetcherRuyuan(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_IN_HOS_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_IN_HOS_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'INHOS_DEPT_CODE','INHOS_DEPT_NAME', 'INHOS_DIAG_NAME', 'INHOS_DTIME','INHOS_WARD_NAME','INHOS_SOURCE','NURSING_LEVEL']
        df_clean = df.loc[:, cols]
        df_clean.to_pickle(self.output().path)

#出院信息表
class DataFetcherChuyuan(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_OUT_HOS_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_OUT_HOS_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'OUTHOS_DTIME','INHOS_DAYS','OUTH_DIAG_NAME']
        df_clean = df.loc[:, cols]
        df_clean.to_pickle(self.output().path)

#血液类型字典表
class DataFetcherBldType(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_BLD_TYPE.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_BLD_TYPE", flag=0)
        cols = ['BLD_TYPE_NAME', 'BLD_TYPES_CODE', 'BLD_TYPES_NAME']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)

#科室字典表
class DataFetcherDept(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_DEPT.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DEPT", flag=0)
        cols = ['DEPT_CODE', 'DEPT_NAME']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)

#血常规信息表
class DataFetcherXuecg(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("APP_LAB_BLD_ROUTINE_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_ROUTINE", column='REPORT_DTIME' ,flag=2, start=date_str)
        cols = ['PATIENT_ID', 'REPORT_DTIME','LAB_MCV','LAB_MCHC','LAB_MCH','LAB_PDW','LAB_N','LAB_M',
                'LAB_MPV','LAB_RET','LAB_EO','LAB_BA','LAB_EOS','LAB_RWD']
        cols_range= ['LAB_WBC', 'LAB_PLT', 'LAB_L', 'LAB_RBC', 'LAB_HB', 'LAB_HCT']
        cols.extend(cols_range)
        df_result = df.loc[:, cols]
        df_result.rename(columns={'REPORT_DTIME': 'XCG_REPORT_DTIME'}, inplace=True)
        df_result.to_pickle(self.output().path)

#血气信息表
class DataFetcherXueqi(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("APP_LAB_FLESH_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_FLESH",column='REPORT_DTIME', flag=2, start=date_str)
        cols = ['PATIENT_ID', 'REPORT_DTIME', 'LAB_BE','LAB_PVO2','LAB_CAO2','LAB_PAO2_DIFF',
                'LAB_TCO2','LAB_CO2CP','LAB_CTHB','LAB_HBO2','LAB_COHB','LAB_HHB','LAB_P50','LAB_MHB','LAB_BEECF','LAB_FO2HB']
        cols_range= ['LAB_PH', 'LAB_PACO2', 'LAB_PAO2', 'LAB_HCO3', 'LAB_SAO2']
        cols.extend(cols_range)
        df_result = df.loc[:, cols]
        df_result.rename(columns={
            'REPORT_DTIME': 'XQ_REPORT_DTIME',
            'LAB_TCO2':'XQ_LAB_TCO2', 
            'LAB_CO2CP':'XQ_LAB_CO2CP'}, inplace=True
        )
        df_result.to_pickle(self.output().path)

#凝血信息表
class DataFetcherNingx(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("APP_LAB_BLD_COAGULATION_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_COAGULATION",column='REPORT_DTIME', flag=2, start=date_str)
        cols = ['PATIENT_ID', 'REPORT_DTIME','LAB_PC','LAB_PS','LAB_ATIII','LAB_TM','LAB_TPA','LAB_PAI1','LAB_TT','LAB_BPC']
        cols_range = ['LAB_PT', 'LAB_APTT', 'LAB_PTA', 'LAB_INR', 'LAB_FBG', 'LAB_D_DIMER']
        cols.extend(cols_range)
        df_result = df.loc[:, cols]
        df_result.rename(columns={'REPORT_DTIME': 'NX_REPORT_DTIME'}, inplace=True)
        df_result.to_pickle(self.output().path)

#生化信息表
class DataFetcherShenghua(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("APP_LAB_BCM_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BCM", column='REPORT_DTIME' , flag=2, start=date_str)
        cols = ['PATIENT_ID', 'REPORT_DTIME','LAB_IP', 'LAB_UA', 'LAB_GGT', 'LAB_GSP', 'LAB_TIBC',
                'LAB_APOA1', 'LAB_TCH', 'LAB_CO2CP', 'LAB_HCY', 'LAB_LP_A', 'LAB_MG', 'LAB_HBDH', 'LAB_NA', 'LAB_TG',
                'LAB_HDL_C', 'LAB_APOA2', 'LAB_FE', 'LAB_IGA', 'LAB_APOB', 'LAB_FCA2', 'LAB_UIBC', 'LAB_LDL_C', 'LAB_TBA',
                'LAB_AST','LAB_APOC2', 'LAB_TP', 'LAB_C4', 'LAB_TSA', 'LAB_SOD', 'LAB_IGG', 'LAB_C3', 'LAB_GLO', 'LAB_TCO2',
                'LAB_DBIL', 'LAB_CYC', 'LAB_ALP', 'LAB_APOC3', 'LAB_CK', 'LAB_APOE', 'LAB_BUN', 'LAB_P']
        cols_range = ['LAB_ALB', 'LAB_GLU', 'LAB_CK_MB', 'LAB_K', 'LAB_TBIL', 'LAB_CR', 'LAB_ALT', 'LAB_LDH', 'LAB_CL',
                      'LAB_CA', 'LAB_UREA', 'LAB_CRP']
        cols.extend(cols_range)
        df_result = df.loc[:, cols]
        df_result.rename(columns={'REPORT_DTIME': 'SH_REPORT_DTIME'}, inplace=True)
        df_result.to_pickle(self.output().path)

#生命体征信息表
class DataFetcherShengmtz(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_VITAL_SIGNS_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_VITAL_SIGNS", column='MEASURING_TIME' ,flag=2, start=date_str)
        cols_range =['TEMPERATURE','GLU','SPO2','SPHYGMUS','SYSTOLIC_PRESSURE','DIASTOLIC_PRESSURE','RESPIRATORY_RATE'] 
        if df.empty:
            df_result = df[['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME']]
            for col in cols_range:
                df_result[col] =  np.NaN
        else:
            cols = ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME', 'VITAL_TYPE', 'VITAL_VALUE']
            df_clean = df.loc[:, cols]
            df_reset = df_clean.pivot_table('VITAL_VALUE', ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME'], 'VITAL_TYPE').reset_index()
            t_col = ['PATIENT_ID', 'INHOS_TIMES', 'MEASURING_TIME', '体温', '血糖', '血氧', '脉搏', '血压high', '血压Low', '呼吸']
            s_col = df_reset.columns.tolist()
            for key in t_col:
                if key not in s_col:
                    df_reset[key] = np.NaN
            df_filter = df_reset[t_col]
            df_result = df_filter.rename(columns={
                '体温': 'TEMPERATURE',
                '血糖': 'GLU',
                '血氧': 'SPO2',
                '脉搏': 'SPHYGMUS',
                '血压high': 'SYSTOLIC_PRESSURE',
                '血压Low': 'DIASTOLIC_PRESSURE',
                '呼吸': 'RESPIRATORY_RATE'
            })
        df_result.to_pickle(self.output().path)

#申请总表
class DataFetcherShenxueRec(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC", column='APPLY_DTIME', flag=2, start=date_str)
        df_rec = df[(df['APPLY_GATHER_DTIME'].notna()) & (df['APPLY_GATHER_DTIME'] !='')]
        cols = ['PATIENT_ID','APPLY_DEP','APPLY_NO','APPLY_DTIME','BLD_INUSE','PURPOSE']
        df_clean = df_rec.loc[:, cols]
        df_clean.to_pickle(self.output().path)
#申请详表
class DataFetcherShenxueCap(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_CAP_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_CAP", column='DATA_DTIME',flag=2, start=date_str, before=168, after=96)
        cols = ['APPLY_NO','APPLY_SUB_NO','BLD_TYPES_CODE','BLD_CAPACITY']
        df_clean = df.loc[:,cols]
        df_clean['BLD_CAPACITY'] = df_clean['BLD_CAPACITY'].astype('float64')
        df_clean.rename(columns={'BLD_TYPES_CODE':'BLD_TYPES'},inplace=True)
        df_clean.to_pickle(self.output().path)

#发血表
class DataFetcherFaxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_SEND_REC_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC",column='BLD_SEND_DTIME', flag=2, start=date_str)
        df_filter = df[(df['BLD_SEND_NO'].notna()) & (df['BLD_SEND_NO'] !='')]
        cols = ['PATIENT_ID','BLD_NO','BLD_INUSE','APPLY_NO','BLD_SEND_NO','BLD_SEND_DTIME','BLD_COLLECT_TIME']
        df_clean = df_filter.loc[:, cols]
        df_clean = df_clean.reset_index().drop(['index'], axis=1)
        df_clean.to_pickle(self.output().path)

#输血表       
class DataFetcherShuxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget('TRF_BLD_TRANS_REC_{}.pkl'.format(arrow.get(self.date).format(file_format)))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC",column='TRAS_BEGIN_DTIME', flag=2, start=date_str)
        cols = ['BLD_NO', 'REAL_INPUT_UNIT', 'TRAS_BEGIN_DTIME', 'BLD_TYPES_CODE']
        df_clean = df.loc[:, cols]
        df_clean.rename(columns={'BLD_TYPES_CODE':'BLD_TYPES','REAL_INPUT_UNIT':'REAL_INPUT_COUNT'},inplace=True)
        df_clean.to_pickle(self.output().path)


#dp过程 根据业务逻辑提取相关数据
class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherOpinfo(self.date),
            DataFetcherShenxueRec(self.date),
            DataFetcherShenxueCap(self.date),
            DataFetcherFaxue(self.date),
            DataFetcherShuxue(self.date),
            DataFetcherXuecg(self.date),
            DataFetcherNingx(self.date),
            DataFetcherShenghua(self.date),
            DataFetcherXueqi(self.date),
            DataFetcherShengmtz(self.date),
            DataFetcherBaseinfo(),
            DataFetcherRuyuan(),
            DataFetcherDept(),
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
  
        # 筛选出实验室检验中 靠近手术最近的一次检查，向上填充 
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
        
        # 获取申请信息，默认最后一次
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

        #手术表信息处理
        print('PROCESS TRF_OP_INFO length=', len(hist_df_dict['GLB_OP_INFO']))
        df_op_info = hist_df_dict['GLB_OP_INFO']
        if len(df_op_info) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            #return
            exit(1)

        #发血/输血处理,
        print('PROCESS BLD SEND/TRANS | APPLY')
        df_merge_trans = pd.merge(hist_df_dict['TRF_BLD_SEND_REC'], hist_df_dict['TRF_BLD_TRANS_REC'], on=['BLD_NO'], how='left')
        df_merge_bld = pd.merge(df_merge_trans, hist_df_dict['DICT_BLD_TYPE'], left_on=['BLD_TYPES'], right_on=['BLD_TYPES_CODE'], how='left')
        df_bld_red = df_merge_bld.loc[(df_merge_bld.BLD_TYPE_NAME == "红细胞") | (df_merge_bld.BLD_TYPE_NAME == "全血")]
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
            hist_df_dict['TRF_BLD_APP_REC'][['PATIENT_ID','APPLY_DEP','APPLY_NO','APPLY_DTIME','BLD_INUSE','PURPOSE']],
            df_apply_pivot[['PATIENT_ID','APPLY_NO','APPLY_HXB','APPLY_XXB','APPLY_XJ','APPLY_QX','APPLY_LCD']],
            on = ['PATIENT_ID','APPLY_NO'],
            how = 'left'
        )

        #添加术前术中术后起止时间
        df_op_info['be_op_end'  ] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=4)
        df_op_info['be_op_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=240)
        df_op_info['trans_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=4)
        df_op_info['trans_end'  ] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=20)
        df_op_info['apply_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=360)
        df_op_info['apply_end'  ] = df_op_info['OP_DTIME']# + datetime.timedelta(hours=24)
        df_op_info['af_trans_start'] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=20)
        df_op_info['af_trans_end'] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=188)
        df_op_info['op_date'] = df_op_info['OP_DTIME'].apply(lambda x: x.strftime('%Y-%m-%d'))
        df_op_info['op_date'] = pd.to_datetime(df_op_info['op_date'].tolist(), errors='coerce', utc=False).tz_localize('Asia/Shanghai')
        df_op_info['af_op_day1_begin'] = df_op_info['op_date'] + datetime.timedelta(hours=24)
        df_op_info['af_op_day1_end'] = df_op_info['op_date'] + datetime.timedelta(hours=48)
        df_op_info['af_op_day3_begin'] = df_op_info['op_date'] + datetime.timedelta(hours=72)
        df_op_info['af_op_day3_end'] = df_op_info['op_date'] + datetime.timedelta(hours=96)
        df_op_info['af_op_day5_begin'] = df_op_info['op_date'] + datetime.timedelta(hours=120)
        df_op_info['af_op_day5_end'] = df_op_info['op_date'] + datetime.timedelta(hours=144)
        print('PROCESS TRF_OP_INFO af_op_start')

        #聚合基本信息表
        print('PROCESS TRF_BASE_INFO length=', len(hist_df_dict['GLB_BASE_INFO']))
        df_merge_base = pd.merge(df_op_info, hist_df_dict['GLB_BASE_INFO'], on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
        df_base_info = df_merge_base.sort_values(['UPDATE_KEY','DATA_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index().drop(['DATA_DTIME'], axis=1)

        #聚合血常规信息表 术前指标，术前HB最大最小值，术前检查次数，术后1，3，5天指标
        print('PROCESS APP_LAB_BLD_ROUTINE before op length=', len(hist_df_dict['APP_LAB_BLD_ROUTINE']))
        df_xuecg_be_data = merge_filter_group(
            df_base_info,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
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

        print('PROCESS APP_LAB_BLD_ROUTINE before op max LAB_HB')
        df_xuecg_be_max_data = merge_filter_max_min(
            df_xuecg_be_data,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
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

        print('PROCESS APP_LAB_BLD_ROUTINE before op min LAB_HB')
        df_xuecg_be_min_data = merge_filter_max_min(
            df_xuecg_be_max_data,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            right_cols = ['PATIENT_ID', 'XCG_REPORT_DTIME', 'LAB_HB'],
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
        
        print('PROCESS APP_LAB_BLD_ROUTINE after op day1') 
        df_xuecg_af_data_day1 = merge_filter_group(
            df_xuecg_be_min_data,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day1_begin',
            end_var='af_op_day1_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xuecg_af_data_day1.columns.tolist()) - set(df_xuecg_be_min_data.columns.tolist()))
        for col in add_cols:
            df_xuecg_af_data_day1.rename(columns={col: 'AF_DAY1_{}'.format(col)}, inplace=True)
        print('PROCESS APP_LAB_BLD_ROUTINE after op day3') 
        df_xuecg_af_data_day3 = merge_filter_group(
            df_xuecg_af_data_day1,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day3_begin',
            end_var='af_op_day3_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xuecg_af_data_day3.columns.tolist()) - set(df_xuecg_af_data_day1.columns.tolist()))
        for col in add_cols:
            df_xuecg_af_data_day3.rename(columns={col: 'AF_DAY3_{}'.format(col)}, inplace=True)
        print('PROCESS APP_LAB_BLD_ROUTINE after op day5') 
        df_xuecg_af_data_day5 = merge_filter_group(
            df_xuecg_af_data_day3,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day5_begin',
            end_var='af_op_day5_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xuecg_af_data_day5.columns.tolist()) - set(df_xuecg_af_data_day3.columns.tolist()))
        for col in add_cols:
            df_xuecg_af_data_day5.rename(columns={col: 'AF_DAY5_{}'.format(col)}, inplace=True)
        #聚合凝血信息表 术前指标，术前检查次数，术后1，3，5天指标
        print('PROCESS APP_LAB_BLD_COAGULATION before op length=', len(hist_df_dict['APP_LAB_BLD_COAGULATION']))
        df_ningxue_be_data = merge_filter_group(
            df_xuecg_af_data_day5,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_ningxue_be_data.columns.tolist()) - set(df_xuecg_af_data_day5.columns.tolist()))
        for col in add_cols:
            df_ningxue_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_BLD_COAGULATION after  op day1')
        df_ningxue_af_data_day1 = merge_filter_group(
            df_ningxue_be_data,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day1_begin',
            end_var='af_op_day1_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_ningxue_af_data_day1.columns.tolist()) - set(df_ningxue_be_data.columns.tolist()))
        for col in add_cols:
            df_ningxue_af_data_day1.rename(columns={col: 'AF_DAY1_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_BLD_COAGULATION after  op day3')
        df_ningxue_af_data_day3 = merge_filter_group(
            df_ningxue_af_data_day1,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day3_begin',
            end_var='af_op_day3_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_ningxue_af_data_day3.columns.tolist()) - set(df_ningxue_af_data_day1.columns.tolist()))
        for col in add_cols:
            df_ningxue_af_data_day3.rename(columns={col: 'AF_DAY3_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_BLD_COAGULATION after  op day5')
        df_ningxue_af_data_day5 = merge_filter_group(
            df_ningxue_af_data_day3,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day5_begin',
            end_var='af_op_day5_end', 
            ms_var='NX_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_ningxue_af_data_day5.columns.tolist()) - set(df_ningxue_af_data_day3.columns.tolist()))
        for col in add_cols:
            df_ningxue_af_data_day5.rename(columns={col: 'AF_DAY5_{}'.format(col)}, inplace=True)
        
        #聚合生化信息表 术前指标，术前检查次数，术后1，3，5天指标
        print('PROCESS APP_LAB_BCM before op length=', len(hist_df_dict['APP_LAB_BCM']))
        df_sh_be_data = merge_filter_group(
            df_ningxue_af_data_day5,
            hist_df_dict['APP_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_sh_be_data.columns.tolist()) - set(df_ningxue_af_data_day5.columns.tolist()))
        for col in add_cols:
            df_sh_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_BCM after  op day1')
        df_sh_af_data_day1 = merge_filter_group(
            df_sh_be_data,
            hist_df_dict['APP_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day1_begin',
            end_var='af_op_day1_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_sh_af_data_day1.columns.tolist()) - set(df_sh_be_data.columns.tolist()))
        for col in add_cols:
            df_sh_af_data_day1.rename(columns={col: 'AF_DAY1_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_BCM after  op day3')
        df_sh_af_data_day3 = merge_filter_group(
            df_sh_af_data_day1,
            hist_df_dict['APP_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day3_begin',
            end_var='af_op_day3_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_sh_af_data_day3.columns.tolist()) - set(df_sh_af_data_day1.columns.tolist()))
        for col in add_cols:
            df_sh_af_data_day3.rename(columns={col: 'AF_DAY3_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_BCM after  op day5')
        df_sh_af_data_day5 = merge_filter_group(
            df_sh_af_data_day3,
            hist_df_dict['APP_LAB_BCM'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day5_begin',
            end_var='af_op_day5_end', 
            ms_var='SH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_sh_af_data_day5.columns.tolist()) - set(df_sh_af_data_day3.columns.tolist()))
        for col in add_cols:
            df_sh_af_data_day5.rename(columns={col: 'AF_DAY5_{}'.format(col)}, inplace=True)
        
        #聚合血气信息表 术前指标，术前检查次数，术后1，3，5天指标
        print('PROCESS APP_LAB_FLESH before op length=', len(hist_df_dict['APP_LAB_FLESH']))
        df_xueqi_be_data = merge_filter_group(
            df_sh_af_data_day5,
            hist_df_dict['APP_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_xueqi_be_data.columns.tolist()) - set(df_sh_af_data_day5.columns.tolist()))
        for col in add_cols:
            df_xueqi_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_FLESH after  op day1')
        df_xueqi_af_data_day1 = merge_filter_group(
            df_xueqi_be_data,
            hist_df_dict['APP_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day1_begin',
            end_var='af_op_day1_end',
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xueqi_af_data_day1.columns.tolist()) - set(df_xueqi_be_data.columns.tolist()))
        for col in add_cols:
            df_xueqi_af_data_day1.rename(columns={col: 'AF_DAY1_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_FLESH after  op day3')
        df_xueqi_af_data_day3 = merge_filter_group(
            df_xueqi_af_data_day1,
            hist_df_dict['APP_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day3_begin',
            end_var='af_op_day3_end',
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xueqi_af_data_day3.columns.tolist()) - set(df_xueqi_af_data_day1.columns.tolist()))
        for col in add_cols:
            df_xueqi_af_data_day3.rename(columns={col: 'AF_DAY3_{}'.format(col)}, inplace=True)
        
        print('PROCESS APP_LAB_FLESH after  op day5')
        df_xueqi_af_data_day5 = merge_filter_group(
            df_xueqi_af_data_day3,
            hist_df_dict['APP_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_day5_begin',
            end_var='af_op_day5_end',
            ms_var='XQ_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xueqi_af_data_day5.columns.tolist()) - set(df_xueqi_af_data_day3.columns.tolist()))
        for col in add_cols:
            df_xueqi_af_data_day5.rename(columns={col: 'AF_DAY5_{}'.format(col)}, inplace=True)
        
        #聚合生命体征信息表 术前指标，术前血压检查次数，术前血压最大值，术后1，3，5天指标
        print('PROCESS GLB_VITAL_SIGNS before op length=', len(hist_df_dict['GLB_VITAL_SIGNS']))
        df_smtz_be_data = merge_filter_group(
            df_xueqi_af_data_day5,
            hist_df_dict['GLB_VITAL_SIGNS'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            sort_asc=False
        )
        add_cols = list(set(df_smtz_be_data.columns.tolist()) - set(df_xueqi_af_data_day5.columns.tolist()))
        for col in add_cols:
            df_smtz_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        print('PROCESS GLB_VITAL_SIGNS before op max PRESSURE')
        df_smtz_be_max_data = merge_filter_max_min(
            df_smtz_be_data,
            hist_df_dict['GLB_VITAL_SIGNS'],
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

        print('PROCESS GLB_VITAL_SIGNS after  op day1')    
        df_smtz_af_data_day1 = merge_filter_group(
            df_smtz_be_max_data,
            hist_df_dict['GLB_VITAL_SIGNS'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='af_op_day1_begin',
            end_var='af_op_day1_end',
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_smtz_af_data_day1.columns.tolist()) - set(df_smtz_be_max_data.columns.tolist()))
        for col in add_cols:
            df_smtz_af_data_day1.rename(columns={col: 'AF_DAY1_{}'.format(col)}, inplace=True)

        print('PROCESS GLB_VITAL_SIGNS after  op day3')    
        df_smtz_af_data_day3 = merge_filter_group(
            df_smtz_af_data_day1,
            hist_df_dict['GLB_VITAL_SIGNS'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='af_op_day3_begin',
            end_var='af_op_day3_end',
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_smtz_af_data_day3.columns.tolist()) - set(df_smtz_af_data_day1.columns.tolist()))
        for col in add_cols:
            df_smtz_af_data_day3.rename(columns={col: 'AF_DAY3_{}'.format(col)}, inplace=True)
        
        print('PROCESS GLB_VITAL_SIGNS after  op day5')    
        df_smtz_af_data_day5 = merge_filter_group(
            df_smtz_af_data_day3,
            hist_df_dict['GLB_VITAL_SIGNS'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            start_var='af_op_day5_begin',
            end_var='af_op_day5_end',
            ms_var='MEASURING_TIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_smtz_af_data_day5.columns.tolist()) - set(df_smtz_af_data_day3.columns.tolist()))
        for col in add_cols:
            df_smtz_af_data_day5.rename(columns={col: 'AF_DAY5_{}'.format(col)}, inplace=True)
        
        #聚合入院信息表
        print('PROCESS GLB_IN_HOS_INFO length=', len(hist_df_dict['GLB_IN_HOS_INFO']))
        df_merge_inhosp = pd.merge(
            df_smtz_af_data_day5, 
            hist_df_dict['GLB_IN_HOS_INFO'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            how = 'left'
        )
        df_inhosp_info = df_merge_inhosp.sort_values(['UPDATE_KEY','INHOS_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index()
        
        # 围手术期内输异体血 
        print('PROCESS TRANS YITI BLOOD')
        df_bld_yiti = df_merge_bld.loc[(df_merge_bld.BLD_INUSE != "自体")]
        if len(df_bld_yiti) > 0:
            df_op_trans_yiti_data = pd.merge(
                df_inhosp_info,
                df_bld_yiti,
                on=['PATIENT_ID'],
                how='left'
            )
            if len(df_op_trans_yiti_data[df_op_trans_yiti_data['BLD_TYPE_NAME'].notna()]) > 0:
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
                    df_inhosp_info,
                    df_op_trans_yiti_filter,
                    on=['UPDATE_KEY'],
                    how='left'
                )
            else:
                df_inhosp_info['TRANS_HXB'] = np.NaN
                df_inhosp_info['TRANS_XXB'] = np.NaN
                df_inhosp_info['TRANS_XJ'] = np.NaN
                df_inhosp_info['TRANS_QX'] = np.NaN
                df_inhosp_info['TRANS_LCD'] = np.NaN
                df_op_trans_yiti = df_inhosp_info
        else:
            df_inhosp_info['TRANS_HXB'] = np.NaN
            df_inhosp_info['TRANS_XXB'] = np.NaN
            df_inhosp_info['TRANS_XJ'] = np.NaN
            df_inhosp_info['TRANS_QX'] = np.NaN
            df_inhosp_info['TRANS_LCD'] = np.NaN
            df_op_trans_yiti = df_inhosp_info 
            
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
                    df_data['TRANS_HXB_AUTO'], df_data['TRANS_QX_AUTO'] = np.NaN, np.NaN
                else:
                    df_sum = df_filter.groupby(['UPDATE_KEY', 'BLD_TYPE_NAME']).sum()
                    df_sum = df_sum.reset_index()
                    df_pivot = df_sum.pivot_table('REAL_INPUT_COUNT', ['UPDATE_KEY'], 'BLD_TYPE_NAME').reset_index()
                    t_col = ['UPDATE_KEY', '全血', '红细胞']
                    s_col = df_pivot.columns.tolist()
                    for key in t_col:
                        if key not in s_col:
                            df_pivot[key] = 0
                    df_reset = df_pivot[t_col]
                    df_data = df_reset.rename(columns={
                        '红细胞':'TRANS_HXB_AUTO',
                        '全血':'TRANS_QX_AUTO'
                    })
            
                return df_data
            df_op_trans_ziti_filter = get_trans_ziti_data(df_op_trans_ziti_data)
            df_op_trans = pd.merge(df_op_trans_yiti, df_op_trans_ziti_filter, on=['UPDATE_KEY'], how='left')
        else:
            df_op_trans_yiti['TRANS_HXB_AUTO'] = np.NaN
            df_op_trans_yiti['TRANS_QX_AUTO'] = np.NaN
            df_op_trans = df_op_trans_yiti 

        #聚合申血信息
        print('PROCESS APPLY BLOOD')
        df_apply_inuse = df_apply_match[df_apply_match['BLD_INUSE'] != '自体']
        purpose_cond = " or ".join([ 'PURPOSE == "{}"'.format(item) for item in ["择期手术","手术","手术备血","手术用血","手术输血","手术治疗","手术备用","手术备行","术前备血"]])
        df_apply_filter = df_apply_inuse.query(purpose_cond)
        if len(df_apply_filter) > 0:
            df_apply_info = get_apply(
                df_op_trans,
                df_apply_filter,
                left_on=['PATIENT_ID'],
                right_on=['PATIENT_ID'],
                start_var='apply_start',
                end_var='apply_end', 
                ms_var='APPLY_DTIME',
                grp_key='UPDATE_KEY'
            )
        else:
            df_op_trans['APPLY_HXB'] = np.NaN
            df_op_trans['APPLY_QX'] = np.NaN
            df_op_trans['APPLY_XJ'] = np.NaN
            df_op_trans['APPLY_XXB'] = np.NaN
            df_op_trans['APPLY_LCD'] = np.NaN
            df_apply_info = df_op_trans 


        ####
        #添加出院时间,住院天数,出院诊断
        df_op_out=pd.merge(df_apply_info,hist_df_dict['GLB_OUT_HOS_INFO'],on=['PATIENT_ID'],how='left')
        df_op_out = df_op_out.sort_values(['UPDATE_KEY','OUTHOS_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index()

        #有出院时间的用出院时间，没有的用 术后结束时间
        df_op_out['af_OUTHOS_DTIME']=df_op_out['OUTHOS_DTIME']
        df_op_out.loc[df_op_out['af_OUTHOS_DTIME'].isna(),'af_OUTHOS_DTIME']=df_op_out.loc[df_op_out['af_OUTHOS_DTIME'].isna()]['af_trans_end']
        #有入院时间的用入院时间，没有的用 术前开始时间
        df_op_out['be_INHOS_DTIME']=df_op_out['INHOS_DTIME']
        df_op_out.loc[df_op_out['be_INHOS_DTIME'].isna(),'be_INHOS_DTIME']=df_op_out.loc[df_op_out['be_INHOS_DTIME'].isna()]['be_op_start']

        op_bld=pd.merge(df_op_out,df_merge_bld,on=['PATIENT_ID'],how='left')
        #术前用血量
        be_op_trasbld=op_bld.loc[(op_bld['be_INHOS_DTIME']<=op_bld['TRAS_BEGIN_DTIME']) &(op_bld['TRAS_BEGIN_DTIME']<op_bld['be_op_end'])]
        if len(be_op_trasbld) > 0:
            be_op_trasbld=be_op_trasbld.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':'sum'}).reset_index()
            be_op_trasbld.rename(columns={'REAL_INPUT_COUNT':'OP_BE_TRAS_SUM'},inplace=True)
            df_op_info_bebld=pd.merge(df_op_info,be_op_trasbld,on='UPDATE_KEY',how='left')
        else :
            df_op_info['OP_BE_TRAS_SUM']=np.NaN
            df_op_info_bebld=df_op_info
        df_result = pd.merge(
            df_apply_info,
            df_op_info_bebld[['UPDATE_KEY','PATIENT_ID','OP_BE_TRAS_SUM']],
            how='left',
            on=['UPDATE_KEY','PATIENT_ID']
        )

        af_op_trasbld=op_bld.loc[(op_bld['TRAS_BEGIN_DTIME']>=op_bld['af_trans_start'])&(op_bld['TRAS_BEGIN_DTIME']<op_bld['af_OUTHOS_DTIME'])]
        if len(af_op_trasbld) > 0:
            af_op_trasbld=af_op_trasbld.groupby(['UPDATE_KEY','BLD_SEND_NO']).agg({'REAL_INPUT_COUNT':'sum','TRAS_BEGIN_DTIME':'max'}).reset_index()
            #术后第一次输血量
            af_op_trasbld_first_sum=af_op_trasbld.sort_values(['UPDATE_KEY','TRAS_BEGIN_DTIME'],ascending=True).set_index('UPDATE_KEY').groupby('UPDATE_KEY').first().reset_index()
            af_op_trasbld_first_sum=af_op_trasbld_first_sum[['UPDATE_KEY','REAL_INPUT_COUNT']]
            af_op_trasbld_first_sum.rename(columns={'REAL_INPUT_COUNT':'OP_AF_FIRST_TRAS_SUM'},inplace=True)
            #术后总输血量及次数
            af_op_trasbld_sum_count=af_op_trasbld.groupby(['UPDATE_KEY']).agg({'REAL_INPUT_COUNT':'sum','BLD_SEND_NO':'count'}).reset_index()
            af_op_trasbld_sum_count.rename(columns={'REAL_INPUT_COUNT':'OP_AF_TRAS_SUM','BLD_SEND_NO':'OP_AF_TRAS_COUNT'},inplace=True)
            df_op_info_bebld_first_sum=pd.merge(df_op_info_bebld,af_op_trasbld_first_sum,on='UPDATE_KEY',how='left')
            df_op_info_bebld_be_af_all=pd.merge(df_op_info_bebld_first_sum,af_op_trasbld_sum_count,on='UPDATE_KEY',how='left')
        else:
            df_op_info_bebld['OP_AF_FIRST_TRAS_SUM'],df_op_info_bebld['OP_AF_TRAS_SUM'],df_op_info_bebld['OP_AF_TRAS_COUNT']=np.NaN,np.NaN,np.NaN
            df_op_info_bebld_be_af_all=df_op_info_bebld
        df_final=pd.merge(
            df_result,
            df_op_info_bebld_be_af_all[['UPDATE_KEY','PATIENT_ID','OP_AF_FIRST_TRAS_SUM','OP_AF_TRAS_SUM','OP_AF_TRAS_COUNT']],
            how='left',
            on=['UPDATE_KEY','PATIENT_ID']
        )
        ####
        
        # DICT_DEPT 
        print('PROCESS DEPT length=', len(hist_df_dict['DICT_DEPT']))
        df_final = pd.merge(
            df_final,
            hist_df_dict['DICT_DEPT'],
            left_on=['INHOS_DEPT_NAME'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        df_final = df_final.drop(['DEPT_CODE','DEPT_NAME'], axis=1)
        df_final = pd.merge(
            df_final,
            hist_df_dict['DICT_DEPT'],
            left_on=['OP_DEPT_CODE'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        df_final['OP_DEPT_NAME'] = df_final['DEPT_NAME']
        df_final = df_final.drop(['DEPT_CODE'], axis=1)
        df_final = df_final.drop(['DEPT_NAME'], axis=1)
        df_final = pd.merge(
            df_final,
            hist_df_dict['DICT_DEPT'],
            left_on=['APPLY_DEP'],
            right_on=['DEPT_CODE'],
            how='left'
        )
        df_final.rename(columns={
            'APPLY_DEP': 'APPLY_DEP_CODE',
            'DEPT_NAME': 'APPLY_DEP_NAME',
        }, inplace=True)
        df_final = df_final.drop(['DEPT_CODE'], axis=1)
        df_final['APPLY_DEP'] = df_final['APPLY_DEP_NAME']
        #设置默认值
        default_values = {
            'TRANS_HXB' : 0.0,
            'TRANS_QX' : 0.0,
            'TRANS_XXB' : 0.0,
            'TRANS_XJ' : 0.0,
            'TRANS_LCD' : 0.0,
            'TRANS_HXB_AUTO' : 0.0,
            'TRANS_QX_AUTO' : 0.0,
            'APPLY_HXB' : 0.0,
            'APPLY_QX' : 0.0,
            'APPLY_XXB' : 0.0,
            'APPLY_XJ' : 0.0,
            'APPLY_LCD' : 0.0,
            'INCI_LEVEL_CODE':4,
            'SEX_CODE': 0,
            'BLD_GROUP_CODE':5,
            'OP_LEVEL' : '未知' 
        }
        df_final.fillna(value=default_values, inplace=True)
        #重命名
        df_final['DEPT_CODE'] = df_final['INHOS_DEPT_CODE']
        df_final['DEPT_NAME'] = df_final['INHOS_DEPT_NAME']
        df_final['DIAG_NAME'] = df_final['INHOS_DIAG_NAME']
        df_final.rename(columns={
            'TRANS_HXB' : 'TRANS_RBC',
            'TRANS_QX' : 'TRANS_WHOLEBLD',
            'TRANS_XXB' : 'TRANS_PLT',
            'TRANS_XJ' : 'TRANS_PLASMA',
            'TRANS_LCD' : 'TRANS_CRYOPRECIPITATE',
            'UPDATE_KEY': '_id'
        }, inplace=True)
        df_final = df_final.drop(['be_op_end','be_op_start','trans_start','trans_end','apply_start','apply_end','af_trans_start','af_trans_end',
                                 'op_date','af_op_day1_begin','af_op_day1_end','af_op_day3_begin','af_op_day3_end','af_op_day5_begin','af_op_day5_end'
                                 ], axis=1)
        
        df_final['SEX_NAME'] = df_final['SEX_CODE'].replace([1, 2, 0], ['男', '女', '未知'])
        df_final['BLD_GROUP_NAME'] = df_final['BLD_GROUP_CODE'].replace([1, 2, 3, 4, 5], ['A', 'B', 'O', 'AB', '未知'])
        df_final['INCI_LEVEL_NAME'] = df_final['INCI_LEVEL_CODE'].replace([1, 2, 3, 4], ['切口等级Ⅰ', '切口等级Ⅱ', '切口等级Ⅲ', '其他'])
        df_final['INFECT_FLAG_NAME'] = df_final['INFECT_FLAG'].replace([1, 2], ['是', '否'])
        df_final['OUTP_ID'] = df_final['PATIENT_ID']
        #输异体自体红细胞总和
        df_final['TRANS_RBC_SUM'] = df_final['TRANS_RBC'] + df_final['TRANS_HXB_AUTO']
        #输异体自体全血总和
        df_final['TRANS_QX_SUM'] = df_final['TRANS_WHOLEBLD'] + df_final['TRANS_QX_AUTO']
        df_final = df_final.reindex(sorted(df_final.columns), axis=1)
        #时间转换
        df_final['dt_data_str'] = df_final['OP_DTIME'].apply(lambda x : x.strftime('%Y%m%d'))   
        df_final['dt_data'] = df_final['OP_DTIME'].apply(lambda x : x.date())
        utc_times = pd.to_datetime(df_final['dt_data'].tolist(), errors='coerce', utc=False)
        utc_times = utc_times.tz_localize('Asia/Shanghai')
        df_final['dt_data'] = utc_times
        for col in df_result.columns.tolist():
            if col.endswith('TIME'):
                utc_times = pd.to_datetime(df_final[col].tolist(), errors='coerce', utc=False)
                utc_times = utc_times.tz_localize('Asia/Shanghai')
                df_final[col] = utc_times
            elif (('BE_' in col) | ('AF_' in col)) & ('_LAB_' in col):
                df_final.loc[df_final[col].isna(),col]=np.NaN
                df_final[col]=df_final[col].astype('float')
        df_final.to_pickle(self.output().path)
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
    #start = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=3)))
    #stop = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'dp_danzhi_op'
    doc_type = 'trf_op'
    port = es_port
    host = es_host
    timeout = 1000
    def requires(self):
        return DataToJson(self.start, self.stop)

class CleanHistoryData(luigi.Task):
    def run(self):
        os.system('ls | grep -v ".py$" | xargs rm -rf')


if __name__ == "__main__":
    luigi.run()

# PYTHONPATH='.' luigi --module dp_ai InsertToEs --local-scheduler --start 2017-03-01 --stop 2017-03-01