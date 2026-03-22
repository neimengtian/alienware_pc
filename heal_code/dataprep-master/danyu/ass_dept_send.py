# coding: utf-8

import datetime
import gc
import os
import sys

import arrow
import luigi
import numpy as np
import pandas as pd
from dateutil import tz
from hs_etl.extract import clean_df_meta
from luigi.contrib.esindex import CopyToIndex
from sqlalchemy import create_engine

url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3308/persistence?charset=utf8"
es_host = '192.168.1.180'
es_port = 9200
is_month_mode = True
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'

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
                sql_get_one = "SELECT * FROM {} ORDER BY {} limit 1".format(table,data_field)
                df_one = pd.read_sql(sql_get_one, conn)
                df = pd.concat([df_one,df])
            return df
        else:
            print("Error! input a wrong param.")
            sys.exit(1)

class DataFetcherFaxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_SEND_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", flag=1, start=date_str,data_field='BLD_SEND_DTIME')
        df_filter = df[(df['BLD_SEND_NO'] != '') & (df['BLD_SEND_NO'].notna())]
        cols = ['BLD_NO', 'PATIENT_ID', 'INP_ID', 'BLD_INUSE', 'BLD_TYPES_CODE', 'APPLY_NO', 'BLD_SEND_NO', 'BLD_UNIT', 'BLD_SEND_DTIME']
        df_loc = df_filter.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'TRF_BLD_SEND_REC', cols)
        df_clean = df_clean.reset_index(drop=True)
        df_clean.to_pickle(self.output().path)

class DataFetcherShenxueApp(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC",flag=2, start=date_str,data_field='APPLY_DTIME')
        cols = ['APPLY_NO', 'APPLY_DEP', 'APPLY_DTIME', 'PURPOSE']
        df_op = df.loc[:, cols]
        df_clean = clean_df_meta(df_op, 'TRF_BLD_APP_REC', cols)
        df_clean.to_pickle(self.output().path)

class DataFetcherDept(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_DEPT.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DEPT", flag=0)
        df = df.query('IS_COUNT != 0')
        n_dept_levs = int(df.LEVEL.max())
        df_org = df[['ID','DEPT_CODE','DEPT_NAME','PID','IS_COUNT', 'LEVEL']]
        df_org['L_0_ID'] = df_org['ID']
        for lev in range(n_dept_levs):
            df_org = pd.merge(df_org, 
                            df[['ID', 'PID', 'DEPT_CODE', 'DEPT_NAME']].rename({
                                'ID': f'L_{lev}_ID', 
                                'PID': f'L_{lev+1}_ID',
                                'DEPT_CODE': f'DEPT_CODE_L{n_dept_levs - lev}',
                                'DEPT_NAME': f'DEPT_NAME_L{n_dept_levs - lev}',
                            }, axis=1), 
            left_on=f'L_{lev}_ID', right_on= f'L_{lev}_ID', how='left')
        df_org = df_org[[col for col in df_org.columns if not col.startswith('L_')]]

        def shift_mat(mat, lel_fl, nfills):
            for i in range(mat.shape[0]):
                offset = lel_fl.iloc[i]
                nfill = nfills.iloc[i]
                for j in range(mat.shape[1]-1, mat.shape[1]-nfill-1, -1):
                    mat[i][j] = mat[i][ j - offset] 
                mat[i][:offset] = np.NaN
            return mat
        lel_fl = df_org.DEPT_CODE_L1.isna().astype('int16')
        for lel in range(2, n_dept_levs+1):
            lel_fl = lel_fl + df_org[f"DEPT_CODE_L{lel}"].isna().astype('int16')
        nfills = n_dept_levs - lel_fl
        mat = df_org[[col for col in df_org.columns if col.startswith('DEPT_CODE_')]].values
        df_org[[col for col in df_org.columns if col.startswith('DEPT_CODE_')]] = shift_mat(mat, lel_fl, nfills)
        mat = df_org[[col for col in df_org.columns if col.startswith('DEPT_NAME_')]].values
        df_org[[col for col in df_org.columns if col.startswith('DEPT_NAME_')]] = shift_mat(mat, lel_fl, nfills)
        df_loc = df_org.drop(['IS_COUNT', 'PID', 'LEVEL', 'ID'], axis=1)
        df_loc.to_pickle(self.output().path)

class DataFetcherBldType(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_BLD_TYPE.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_BLD_TYPE", flag=0)
        cols = ['BLD_TYPE_NAME', 'BLD_TYPES_CODE', 'BLD_TYPES_NAME']
        df_loc = df.loc[:, cols]
        df_clean = clean_df_meta(df_loc, 'DICT_BLD_TYPE', cols)
        df_clean.to_pickle(self.output().path)

class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_dept_send_%s.pkl" % arrow.get(self.date).format(file_format))
    def requires(self):
        return [
            DataFetcherFaxue(self.date),
            DataFetcherShenxueApp(self.date),
            DataFetcherDept(),
            DataFetcherBldType()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
        if len(hist_df_dict['TRF_BLD_SEND_REC']) < 1:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        
        #发血表和血液字典表左关联
        df_merge_send = pd.merge(hist_df_dict['TRF_BLD_SEND_REC'], hist_df_dict['DICT_BLD_TYPE'], left_on=['BLD_TYPES_CODE'], right_on=['BLD_TYPES_CODE'], how='left')
        #和申血表左关联 - 一个发血单只能对应一个申请单，一个申请单可能对应多个发血单
        df_merge_bld = pd.merge(df_merge_send, hist_df_dict['TRF_BLD_APP_REC'], on=['APPLY_NO'], how='left')
        #和科室字典表左关联 
        df = pd.merge(df_merge_bld,hist_df_dict['DICT_DEPT'],left_on='APPLY_DEP',right_on ='DEPT_CODE',how='left')
        df['DEPT_CODE_L0'] = '0'
        df['DEPT_NAME_L0'] = '全院'
        #根据申血目的判断为手术|治疗用血
        df['PURPOSE_TYPE'] = np.NaN
        df.loc[((df.PURPOSE == '择期手术')|(df.PURPOSE == '备血')|
                (df.PURPOSE == '急诊手术')| (df.PURPOSE == '手术')| 
                (df.PURPOSE == '术中超量')),'PURPOSE_TYPE'] = '手术'
        df.loc[((df.PURPOSE == '内科治疗')|(df.PURPOSE == '治疗')|
                (df.PURPOSE == '外科治疗')| (df.PURPOSE == '急诊治疗')|
                (df.PURPOSE == '术后治疗')),'PURPOSE_TYPE'] = '治疗'
        df.loc[(df.PURPOSE_TYPE != '治疗') & (df.PURPOSE_TYPE != '手术'),'PURPOSE_TYPE'] = '其他'
        #提取异体 自体输血
        df_YT = df[df.BLD_INUSE !='自体']
        df_ZT = df[df.BLD_INUSE =='自体']

        df_dept_concat=[]
        n_dept_levs = len([col for col in df.columns if col.startswith('DEPT_CODE_L')])
        for lev in range(0,n_dept_levs):
            #----------------------用血目的为全部，包括手术用血，治疗用血，其他用血等---------------------------------- 
            #血液来源分类为： 全部、异体、自体 统计总量和人次
            df_dept_QB_sum = df.groupby(f'DEPT_CODE_L{lev}').agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_SUM'}).reset_index()
            df_dept_QB_num = df[[f'DEPT_CODE_L{lev}','BLD_SEND_NO']].drop_duplicates().groupby(f'DEPT_CODE_L{lev}').agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'QB_SUM_NUM'}).reset_index()
            df_dept_QB = pd.merge(df_dept_QB_sum, df_dept_QB_num, on= f'DEPT_CODE_L{lev}', how='left')
            df_dept_YT_sum = df_YT.groupby([f'DEPT_CODE_L{lev}']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'YT_SUM'}).reset_index()
            df_dept_YT_num = df_YT[[f'DEPT_CODE_L{lev}','BLD_SEND_NO']].drop_duplicates().groupby(f'DEPT_CODE_L{lev}').agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'YT_SUM_NUM'}).reset_index()
            df_dept_YT = pd.merge(df_dept_YT_sum, df_dept_YT_num, on=f'DEPT_CODE_L{lev}', how='left')
            df_dept_ZT_sum = df_ZT.groupby([f'DEPT_CODE_L{lev}']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'ZT_SUM'}).reset_index()
            df_dept_ZT_num = df_ZT[[f'DEPT_CODE_L{lev}','BLD_SEND_NO']].drop_duplicates().groupby(f'DEPT_CODE_L{lev}').agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'ZT_SUM_NUM'}).reset_index()
            df_dept_ZT = pd.merge(df_dept_ZT_sum, df_dept_ZT_num, on=f'DEPT_CODE_L{lev}', how='left')

            #统计科室关于血液的全部|异体|自体的成分|制品以及人次
            #全部成分
            df_dept_QB_CF_sum_group = df.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_CF_SUM'}).reset_index()
            df_dept_QB_CF_num_group = df[['BLD_SEND_NO',f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'QB_CF_NUM'}).reset_index()
            df_dept_QB_CF_sum = df_dept_QB_CF_sum_group.pivot_table('QB_CF_SUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_dept_QB_CF_num = df_dept_QB_CF_num_group.pivot_table('QB_CF_NUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_dept_QB_CF_sum.rename(columns={'红细胞':'QB_CF_HXB','血浆':'QB_CF_XJ', '血小板':'QB_CF_XXB','全血':'QB_CF_QX','冷沉淀':'QB_CF_LCD'}, inplace=True)
            df_dept_QB_CF_num.rename(columns={'红细胞':'QB_CF_HXB_NUM','血浆':'QB_CF_XJ_NUM','血小板':'QB_CF_XXB_NUM','全血':'QB_CF_QX_NUM','冷沉淀':'QB_CF_LCD_NUM'}, inplace=True)
            df_dept_QB_CF =  pd.merge(df_dept_QB_CF_sum, df_dept_QB_CF_num, on=f'DEPT_CODE_L{lev}', how='left')
            # 全部制品
            df_dept_QB_ZP_sum_group = df.groupby([f'DEPT_CODE_L{lev}','BLD_TYPES_CODE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_ZP_SUM'}).reset_index()
            df_dept_QB_ZP = df_dept_QB_ZP_sum_group.pivot_table('QB_ZP_SUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPES_CODE').reset_index()
            if len(df_dept_QB_ZP) > 0:
                cols =  df_dept_QB_ZP.columns.tolist()
                #cols.remove('PURPOSE_TYPE')
                cols.remove(f'DEPT_CODE_L{lev}')
                for col in cols:
                    df_dept_QB_ZP.rename(columns={col: 'QB_ZP_{}'.format(col)}, inplace=True)

            #异体成分
            df_dept_YT_CF_sum_group = df_YT.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'YT_CF_SUM'}).reset_index()
            df_dept_YT_CF_num_group = df_YT[['BLD_SEND_NO',f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'YT_CF_NUM'}).reset_index()
            df_dept_YT_CF_sum = df_dept_YT_CF_sum_group.pivot_table('YT_CF_SUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_dept_YT_CF_num = df_dept_YT_CF_num_group.pivot_table('YT_CF_NUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_dept_YT_CF_sum.rename(columns={'红细胞':'YT_CF_HXB','血浆':'YT_CF_XJ','血小板':'YT_CF_XXB','全血':'YT_CF_QX','冷沉淀':'YT_CF_LCD'}, inplace=True)
            df_dept_YT_CF_num.rename(columns={'红细胞':'YT_CF_HXB_NUM','血浆':'YT_CF_XJ_NUM','血小板':'YT_CF_XXB_NUM','全血':'YT_CF_QX_NUM','冷沉淀':'YT_CF_LCD_NUM'}, inplace=True)
            df_dept_YT_CF =  pd.merge(df_dept_YT_CF_sum, df_dept_YT_CF_num, on=f'DEPT_CODE_L{lev}', how='left')    
            # 异体制品
            df_dept_YT_ZP_sum_group = df_YT.groupby([f'DEPT_CODE_L{lev}','BLD_TYPES_CODE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_ZP_SUM'}).reset_index()
            df_dept_YT_ZP = df_dept_YT_ZP_sum_group.pivot_table('QB_ZP_SUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPES_CODE').reset_index()
            if len(df_dept_YT_ZP) > 0:
                cols =  df_dept_YT_ZP.columns.tolist()
                #cols.remove('PURPOSE_TYPE')BLD_TYPES_CODE'], how='left'
                cols.remove(f'DEPT_CODE_L{lev}')
                for col in cols:
                    df_dept_YT_ZP.rename(columns={col: 'YT_ZP_{}'.format(col)}, inplace=True)

            #自体成分    
            df_dept_ZT_CF_sum_group = df_ZT.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'ZT_CF_SUM'}).reset_index()
            df_dept_ZT_CF_num_group = df_ZT[['BLD_SEND_NO',f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'ZT_CF_NUM'}).reset_index()
            df_dept_ZT_CF_sum = df_dept_ZT_CF_sum_group.pivot_table('ZT_CF_SUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_dept_ZT_CF_num = df_dept_ZT_CF_num_group.pivot_table('ZT_CF_NUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_dept_ZT_CF_sum.rename(columns={'红细胞':'ZT_CF_HXB','血浆':'ZT_CF_XJ','血小板':'ZT_CF_XXB','全血':'ZT_CF_QX','冷沉淀':'ZT_CF_LCD'}, inplace=True)
            df_dept_ZT_CF_num.rename(columns={'红细胞':'ZT_CF_HXB_NUM','血浆':'ZT_CF_XJ_NUM','血小板':'ZT_CF_XXB_NUM','全血':'ZT_CF_QX_NUM','冷沉淀':'ZT_CF_LCD_NUM'}, inplace=True)
            df_dept_ZT_CF =  pd.merge(df_dept_ZT_CF_sum, df_dept_ZT_CF_num, on=f'DEPT_CODE_L{lev}', how='left')    
            # 自体制品
            df_dept_ZT_ZP_sum_group = df_ZT.groupby([f'DEPT_CODE_L{lev}','BLD_TYPES_CODE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_ZP_SUM'}).reset_index()
            df_dept_ZT_ZP = df_dept_ZT_ZP_sum_group.pivot_table('QB_ZP_SUM', [f'DEPT_CODE_L{lev}'], 'BLD_TYPES_CODE').reset_index()
            if len(df_dept_ZT_ZP) > 0:
                cols =  df_dept_ZT_ZP.columns.tolist()
                #cols.remove('PURPOSE_TYPE')
                cols.remove(f'DEPT_CODE_L{lev}')
                for col in cols:
                    df_dept_ZT_ZP.rename(columns={col: 'ZT_ZP_{}'.format(col)}, inplace=True) 

            #合并用血目的为全部的数据
            if len(df_dept_QB) < 1:
                df_dept_merge = pd.DataFrame()
            else:
                df_dept_merge = df_dept_QB.copy()
                for key in [df_dept_YT, df_dept_ZT, df_dept_QB_CF, df_dept_YT_CF, df_dept_ZT_CF, df_dept_QB_ZP, df_dept_YT_ZP, df_dept_ZT_ZP]:
                    if len(key) > 0:
                        df_dept_merge = pd.merge(df_dept_merge, key, on=f'DEPT_CODE_L{lev}', how='left')
                df_dept_merge.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'}, inplace=True)
                df_dept_merge['PURPOSE_TYPE'] = '全部'

            # -----------------------------用血目的为手术用血，治疗用血，其他用血等-------------------------- 
            # 全部、异体、自体 统计总量和人次
            df_dept_pur_QB_sum = df.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_SUM'}).reset_index()
            df_dept_pur_QB_num = df[[f'DEPT_CODE_L{lev}','BLD_SEND_NO','PURPOSE_TYPE']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'QB_SUM_NUM'}).reset_index()
            df_dept_pur_QB = pd.merge(df_dept_pur_QB_sum, df_dept_pur_QB_num, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')
            df_dept_pur_YT_sum = df_YT.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'YT_SUM'}).reset_index()
            df_dept_pur_YT_num = df_YT[[f'DEPT_CODE_L{lev}','BLD_SEND_NO','PURPOSE_TYPE']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'YT_SUM_NUM'}).reset_index()
            df_dept_pur_YT = pd.merge(df_dept_pur_YT_sum, df_dept_pur_YT_num, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')
            df_dept_pur_ZT_sum = df_ZT.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'ZT_SUM'}).reset_index()
            df_dept_pur_ZT_num = df_ZT[[f'DEPT_CODE_L{lev}','BLD_SEND_NO','PURPOSE_TYPE']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'ZT_SUM_NUM'}).reset_index()
            df_dept_pur_ZT = pd.merge(df_dept_pur_ZT_sum, df_dept_pur_ZT_num, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')
            #统计科室关于血液的全部|异体|自体的成分|制品以及人次
            #全部成分
            df_dept_pur_QB_CF_sum_group = df.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_CF_SUM'}).reset_index()
            df_dept_pur_QB_CF_num_group = df[['BLD_SEND_NO',f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'QB_CF_NUM'}).reset_index()
            df_dept_pur_QB_CF_sum = df_dept_pur_QB_CF_sum_group.pivot_table('QB_CF_SUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPE_NAME').reset_index()
            df_dept_pur_QB_CF_num = df_dept_pur_QB_CF_num_group.pivot_table('QB_CF_NUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPE_NAME').reset_index()
            df_dept_pur_QB_CF_sum.rename(columns={'红细胞':'QB_CF_HXB','血浆':'QB_CF_XJ', '血小板':'QB_CF_XXB','全血':'QB_CF_QX','冷沉淀':'QB_CF_LCD'}, inplace=True)
            df_dept_pur_QB_CF_num.rename(columns={'红细胞':'QB_CF_HXB_NUM','血浆':'QB_CF_XJ_NUM','血小板':'QB_CF_XXB_NUM','全血':'QB_CF_QX_NUM','冷沉淀':'QB_CF_LCD_NUM'}, inplace=True)
            df_dept_pur_QB_CF =  pd.merge(df_dept_pur_QB_CF_sum, df_dept_pur_QB_CF_num, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')
            # 全部制品
            df_dept_pur_QB_ZP_sum_group = df.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPES_CODE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_ZP_SUM'}).reset_index()
            df_dept_pur_QB_ZP = df_dept_pur_QB_ZP_sum_group.pivot_table('QB_ZP_SUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPES_CODE').reset_index()
            if len(df_dept_pur_QB_ZP) > 0:
                cols =  df_dept_pur_QB_ZP.columns.tolist()
                cols.remove('PURPOSE_TYPE')
                cols.remove(f'DEPT_CODE_L{lev}')
                for col in cols:
                    df_dept_pur_QB_ZP.rename(columns={col: 'QB_ZP_{}'.format(col)}, inplace=True)
            #异体成分
            df_dept_pur_YT_CF_sum_group = df_YT.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'YT_CF_SUM'}).reset_index()
            df_dept_pur_YT_CF_num_group = df_YT[['BLD_SEND_NO',f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'YT_CF_NUM'}).reset_index()
            df_dept_pur_YT_CF_sum = df_dept_pur_YT_CF_sum_group.pivot_table('YT_CF_SUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPE_NAME').reset_index()
            df_dept_pur_YT_CF_num = df_dept_pur_YT_CF_num_group.pivot_table('YT_CF_NUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPE_NAME').reset_index()
            df_dept_pur_YT_CF_sum.rename(columns={'红细胞':'YT_CF_HXB','血浆':'YT_CF_XJ','血小板':'YT_CF_XXB','全血':'YT_CF_QX','冷沉淀':'YT_CF_LCD'}, inplace=True)
            df_dept_pur_YT_CF_num.rename(columns={'红细胞':'YT_CF_HXB_NUM','血浆':'YT_CF_XJ_NUM','血小板':'YT_CF_XXB_NUM','全血':'YT_CF_QX_NUM','冷沉淀':'YT_CF_LCD_NUM'}, inplace=True)
            df_dept_pur_YT_CF =  pd.merge(df_dept_pur_YT_CF_sum, df_dept_pur_YT_CF_num, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')    
            # 异体制品
            df_dept_pur_YT_ZP_sum_group = df_YT.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPES_CODE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_ZP_SUM'}).reset_index()
            df_dept_pur_YT_ZP = df_dept_pur_YT_ZP_sum_group.pivot_table('QB_ZP_SUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPES_CODE').reset_index()
            if len(df_dept_pur_YT_ZP) > 0:
                cols =  df_dept_pur_YT_ZP.columns.tolist()
                cols.remove('PURPOSE_TYPE')
                cols.remove(f'DEPT_CODE_L{lev}')
                for col in cols:
                    df_dept_pur_YT_ZP.rename(columns={col: 'YT_ZP_{}'.format(col)}, inplace=True)    
            #自体成分    
            df_dept_pur_ZT_CF_sum_group = df_ZT.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'ZT_CF_SUM'}).reset_index()
            df_dept_pur_ZT_CF_num_group = df_ZT[['BLD_SEND_NO',f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPE_NAME']).agg({'BLD_SEND_NO':'count'}).rename(columns={'BLD_SEND_NO':'ZT_CF_NUM'}).reset_index()
            df_dept_pur_ZT_CF_sum = df_dept_pur_ZT_CF_sum_group.pivot_table('ZT_CF_SUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPE_NAME').reset_index()
            df_dept_pur_ZT_CF_num = df_dept_pur_ZT_CF_num_group.pivot_table('ZT_CF_NUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPE_NAME').reset_index()
            df_dept_pur_ZT_CF_sum.rename(columns={'红细胞':'ZT_CF_HXB','血浆':'ZT_CF_XJ','血小板':'ZT_CF_XXB','全血':'ZT_CF_QX','冷沉淀':'ZT_CF_LCD'}, inplace=True)
            df_dept_pur_ZT_CF_num.rename(columns={'红细胞':'ZT_CF_HXB_NUM','血浆':'ZT_CF_XJ_NUM','血小板':'ZT_CF_XXB_NUM','全血':'ZT_CF_QX_NUM','冷沉淀':'ZT_CF_LCD_NUM'}, inplace=True)
            df_dept_pur_ZT_CF =  pd.merge(df_dept_pur_ZT_CF_sum, df_dept_pur_ZT_CF_num, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')    
            # 自体制品
            df_dept_pur_ZT_ZP_sum_group = df_ZT.groupby([f'DEPT_CODE_L{lev}','PURPOSE_TYPE','BLD_TYPES_CODE']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'QB_ZP_SUM'}).reset_index()
            df_dept_pur_ZT_ZP = df_dept_pur_ZT_ZP_sum_group.pivot_table('QB_ZP_SUM', [f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], 'BLD_TYPES_CODE').reset_index()
            if len(df_dept_pur_ZT_ZP) > 0:
                cols =  df_dept_pur_ZT_ZP.columns.tolist()
                cols.remove('PURPOSE_TYPE')
                cols.remove(f'DEPT_CODE_L{lev}')
                for col in cols:
                    df_dept_pur_ZT_ZP.rename(columns={col: 'ZT_ZP_{}'.format(col)}, inplace=True) 

            if len(df_dept_pur_QB) < 1:
                df_dept_pur_merge = pd.DataFrame()
            else:
                df_dept_pur_merge = df_dept_pur_QB.copy()
                for key in [df_dept_pur_YT, df_dept_pur_ZT, df_dept_pur_QB_CF, df_dept_pur_YT_CF, df_dept_pur_ZT_CF, df_dept_pur_QB_ZP, df_dept_pur_YT_ZP, df_dept_pur_ZT_ZP]:
                    if len(key) > 0:
                        df_dept_pur_merge = pd.merge(df_dept_pur_merge, key, on=[f'DEPT_CODE_L{lev}','PURPOSE_TYPE'], how='left')
                df_dept_pur_merge.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'}, inplace=True)
            #------ concat用血目的为全部、手术、治疗等用血-----    
            df_dept_concat.append(df_dept_merge)
            df_dept_concat.append(df_dept_pur_merge)
        df_dept_concat = pd.concat(df_dept_concat)
        df_dept_concat = df_dept_concat.reset_index(drop=True).fillna(0)
        df_dept = pd.merge(df_dept_concat,hist_df_dict['DICT_DEPT'][['DEPT_CODE','DEPT_NAME']],on ='DEPT_CODE',how='left')
        df_dept.loc[(df_dept['DEPT_CODE']=='0') ,'DEPT_NAME'] = '全院'


        #补齐所有缺失的字段
        for key in ['SUM']:
            if 'QB_{}'.format(key) not in df_dept.columns:
                df_dept['QB_{}'.format(key)] = 0
                df_dept['QB_{}_NUM'.format(key)] = 0
            if 'YT_{}'.format(key) not in df_dept.columns:
                df_dept['YT_{}'.format(key)] = 0
                df_dept['YT_{}_NUM'.format(key)] = 0
            if 'ZT_{}'.format(key) not in df_dept.columns:
                df_dept['ZT_{}'.format(key)] = 0
                df_dept['ZT_{}_NUM'.format(key)] = 0
                
        for key in ['HXB','XJ','XXB','QX','LCD']:
            if 'QB_CF_{}'.format(key) not in df_dept.columns:
                df_dept['QB_CF_{}'.format(key)] = 0
                df_dept['QB_CF_{}_NUM'.format(key)] = 0
            if 'YT_CF_{}'.format(key) not in df_dept.columns:
                df_dept['YT_CF_{}'.format(key)] = 0
                df_dept['YT_CF_{}_NUM'.format(key)] = 0
            if 'ZT_CF_{}'.format(key) not in df_dept.columns:
                df_dept['ZT_CF_{}'.format(key)] = 0
                df_dept['ZT_CF_{}_NUM'.format(key)] = 0

        for key in hist_df_dict['DICT_BLD_TYPE'].BLD_TYPES_CODE.tolist():
            if 'QB_ZP_{}'.format(key) not in df_dept.columns:
                df_dept['QB_ZP_{}'.format(key)] = 0
            if 'YT_ZP_{}'.format(key) not in df_dept.columns:
                df_dept['YT_ZP_{}'.format(key)] = 0
            if 'ZT_ZP_{}'.format(key) not in df_dept.columns:
                df_dept['ZT_ZP_{}'.format(key)] = 0

        #----------------------------------------------------科室发血统计结束----------------------------------------------------
        num_list = [col for col in df_dept.columns if '_NUM' in col ]
        for key in num_list:
            df_dept[key] = df_dept[key].astype('int')
        # 发血业务添加TRF标记
        for key in df_dept.columns:
            if key not in ['DEPT_CODE','DEPT_NAME','PURPOSE_TYPE']:
                df_dept.rename(columns={key: 'SED_{}'.format(key)}, inplace=True) 

        #df_dept['TRANS_SUM_avg'] = df_dept['TRANS_SUM'] / df_dept['PATIENT_NUM']
        #df_dept['TRANS_RBC_avg'] = df_dept['TRANS_RBC'] / df_dept['PATIENT_NUM']
        df_final = df_dept.round(2)
        #add columns datetime as type is timestamp
        dt_data = arrow.get(self.date, tz.gettz('Asia/Shanghai')).date()
        dt_data_str = dt_data.strftime('%Y%m') if is_month_mode else dt_data.strftime('%Y%m%d')
        df_final['dt_data'] = dt_data
        df_final['dt_data_str'] = dt_data_str
        dt_now = arrow.now().date()
        dt_now_str = dt_now.strftime('%Y%m%d')
        df_final['dt_now'] = dt_now
        df_final['dt_now_str'] = dt_now_str
        def time_convert_utc(ser):
            utc_times = pd.to_datetime(ser.tolist(), errors='coerce', utc=False)
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            return utc_times
        for dtime in df_final:
            if dtime.find('DTIME')>=0: 
                df_final[dtime] = time_convert_utc(df_final[dtime])
        df_final['dt_data'] = time_convert_utc(df_final['dt_data'])
        df_final['dt_now'] = time_convert_utc(df_final['dt_now'])
        df_final['DEPT_CODE'] = df_final['DEPT_CODE'].astype('str')
        df_final['_id'] = df_final['dt_data_str'] + '_' + df_final['DEPT_CODE'] +  '_' + df_final['PURPOSE_TYPE'].map({'全部':0, '手术':1,'治疗':2,'其他':3}).astype('str')
        df_final.to_pickle(self.output().path)
        gc.collect() #释放内存

class DataConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_dept_send_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return luigi.LocalTarget("ass_dept_send_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return DataConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop  = luigi.DateParameter()
    index = 'trf_ass'
    doc_type = 'dept_send_month' if is_month_mode else 'dept_send_day'
    host = es_host
    port = es_port
    def requires(self):
        return DataToJson(self.start, self.stop)

if __name__ == "__main__":
    luigi.run()

# PYTHONPATH='.' luigi --module dp_ass_dept_send InsertToEs --local-scheduler --start 2017-05-01 --stop 2017-05-31
# luigi.build([DataToJson(start=datetime.date(year=2017, month=1, day=1),stop=datetime.date(year=2017, month=1, day=5))], workers=1, local_scheduler=True)
