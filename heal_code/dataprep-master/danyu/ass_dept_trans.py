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
from luigi.contrib.esindex import CopyToIndex
from sqlalchemy import create_engine

#获取数据所在的库的定义与访问
url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3306/persistence?charset=utf8"
#插入ES的ip与端口
es_host = '192.168.1.180'
es_port = 9200
#是否按月跑数据（False为按天）
is_month_mode = False
#日期的格式定义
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


class DataFetcherShuxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_TRANS_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC", flag=1, start=date_str,data_field='TRAS_BEGIN_DTIME')
        cols = ['ID','PATIENT_ID','BLD_TYPE_NAME' ,'TRAS_BEGIN_DTIME','REAL_INPUT_UNIT','BLD_NO']
        df_loc = df.loc[:, cols]
        df_loc['TRAS_BEGIN_DTIME']=pd.to_datetime(df_loc['TRAS_BEGIN_DTIME'].tolist())
        df_loc.to_pickle(self.output().path)
    


class DataFetcherFaxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_SEND_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", flag=2, start=date_str,data_field='BLD_SEND_DTIME')
        cols = ['BLD_NO', 'APPLY_NO']
        df_loc = df.loc[:, cols]
        df_clean = df_loc.reset_index().drop(['index'], axis=1)
        df_clean.to_pickle(self.output().path)


class DataFetcherShenxueRec(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC", flag=2, start=date_str,data_field='APPLY_DTIME')
        cols = ['APPLY_DEP','APPLY_NO']
        df_rec = df.loc[:, cols]
        df_rec.to_pickle(self.output().path)

class DataFetcherOpinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_OP_INFO_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OP_INFO", flag=1, start=date_str,data_field='OP_DTIME')
        cols = ['ID', 'PATIENT_ID','OP_DTIME','OP_DEPT_CODE','OP_END_DTIME']
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
        df_loc['UPDATE_KEY']=df_loc['UPDATE_KEY'].astype('str')
        df_loc.to_pickle(self.output().path)


class DataFetcherDept(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_DEPT.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DEPT", flag=0)
        df = df.query('IS_COUNT != 0')
        n_dept_levs = int(df.LEVEL.max())
        df_org = df[['ID','DEPT_CODE','DEPT_NAME','PID','IS_COUNT', 'LEVEL']]
        df_org['L_0_ID'] = df_org['ID']
        # df_org = df_org.rename({'ID': 'L_0_ID'}, axis=1)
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
        
class getDPCONFIG(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("DP_CONFIG.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="DP_CONFIG", flag=0)
        cols = ['TYPE_NAME', 'TAG']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)
		
class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_%s.pkl" % arrow.get(self.date).format(file_format))
    def requires(self):
        return [
            DataFetcherOpinfo(self.date),
            DataFetcherShenxueRec(self.date),
            DataFetcherShuxue(self.date),
            DataFetcherFaxue(self.date),
            DataFetcherDept(),
            getDPCONFIG()

        ]

    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
        
        if len(hist_df_dict['TRF_BLD_TRANS_REC']) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        
        #获取配置信息，存为字典形式
        dic={}
        for row in range(len(hist_df_dict['DP_CONFIG'])):
            dic[hist_df_dict['DP_CONFIG'].loc[row]['TYPE_NAME']]=hist_df_dict['DP_CONFIG'].loc[row]['TAG']        
            
            
        #输血关联发血/申血，补充申请科室
        trans_send=pd.merge(hist_df_dict['TRF_BLD_TRANS_REC'],hist_df_dict['TRF_BLD_SEND_REC'],on=['BLD_NO'],how='left')
        df_trans=pd.merge(trans_send,hist_df_dict['TRF_BLD_APP_REC'],on=['APPLY_NO'],how='left')
        #手术表添加并设置手术期间起止时间
        df_op_info=hist_df_dict['GLB_OP_INFO']
        df_op_info['trans_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=dic['DURING_OP_START'])
        if dic['DURING_OP_END_CHOOSE']==1:
            df_op_info['trans_end'] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=dic['DURING_OP_END_1'])
        else:
            df_op_info['trans_end'] = df_op_info['OP_END_DTIME'] + datetime.timedelta(hours=dic['DURING_OP_END_2'])

        #输血表与手术表关联，取输血时间在手术期间的输血记录
        trans_merge_op=pd.merge(df_trans[['ID','PATIENT_ID','TRAS_BEGIN_DTIME','APPLY_DEP']],df_op_info,on=['PATIENT_ID'],how='left')
        trans_filter = trans_merge_op.loc[(trans_merge_op['trans_start'] < trans_merge_op['TRAS_BEGIN_DTIME']) &\
                                       (trans_merge_op['TRAS_BEGIN_DTIME'] < trans_merge_op['trans_end'])].reset_index(drop=True)
        #因为手术期间可能是向两边扩的概念，所以可能会有一次输血对应到了2次手术，这里设定该次输血算为哪次手术
        if dic['TRANS_AS_OP'] !=0:
            trans_filter=trans_filter.sort_values(['ID','trans_start'],ascending=bool(dic['TRANS_AS_OP']==1)).groupby('ID').first().reset_index()
            
        #经过以上步骤产生的输血记录是用血目的为手术的
        trans_filter['PURPOSE']='手术'
        #其中手术科室与申请科室对应不上的算为其它
        trans_filter.loc[trans_filter['APPLY_DEP']!=trans_filter['OP_DEPT_CODE'],'PURPOSE']='其它'
        #将输血记录中用血目的不是手术or其它的记录设为用血目的为治疗
        trans_merge_op=pd.merge(df_trans,trans_filter[['ID','UPDATE_KEY','PURPOSE']],on=['ID'],how='left')
        trans_merge_op.loc[trans_merge_op['PURPOSE'].isna(),'PURPOSE']='治疗'
        #与级别科室表关联，对输血表补充级别科室信息
        trans_final=pd.merge(trans_merge_op,hist_df_dict['DICT_DEPT'],left_on='APPLY_DEP',right_on=['DEPT_CODE'],how='left')
        trans_final['DEPT_CODE_L0']='0'
        
        #对用血目的为手术的输血部分计算各科室下的输血量（成分and全部），与用血的手术台数（包括用某成分血的手术台数 and 用了血的手术台数）
        #两个科室申的血对应到一台手术上了，则算为2台手术
        trans_op=trans_final.loc[trans_final['PURPOSE']=='手术']
        if len(trans_op)>0:
            df_dept_concat=[]
            n_dept_levs = len([col for col in trans_op.columns if col.startswith('DEPT_CODE_L')])
            for lev in range(0,n_dept_levs):
                
                df_sum = trans_op.groupby(f'DEPT_CODE_L{lev}').agg({'REAL_INPUT_UNIT':'sum'}).rename(columns={'REAL_INPUT_UNIT':'TRF_QB_SUM'}).reset_index()
                df_num = trans_op[[f'DEPT_CODE_L{lev}','UPDATE_KEY']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}']).agg({'UPDATE_KEY':'count'}).rename(columns={'UPDATE_KEY':'TRF_QB_SUM_OP_COUNT'}).reset_index()
                df_all=pd.merge(df_sum, df_num, on= f'DEPT_CODE_L{lev}', how='left')
                
                df_five_sum_group = trans_op.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'REAL_INPUT_UNIT':'sum'}).reset_index()
                df_five_sum = df_five_sum_group.pivot_table('REAL_INPUT_UNIT', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
                df_five_num_group = trans_op[[f'DEPT_CODE_L{lev}','BLD_TYPE_NAME','UPDATE_KEY']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'UPDATE_KEY':'count'}).reset_index()
                df_five_num = df_five_num_group.pivot_table('UPDATE_KEY', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
                cols=['红细胞','血浆','冷沉淀','全血','血小板']
                for col in cols:
                    if col not in df_five_sum.columns:
                        df_five_sum[col]=0.0   
                    if col not in df_five_num.columns:
                        df_five_num[col]=0              
                df_five_sum.rename(columns={'红细胞':'TRF_QB_CF_HXB','血浆':'TRF_QB_CF_XJ', '血小板':'TRF_QB_CF_XXB','全血':'TRF_QB_CF_QX','冷沉淀':'TRF_QB_CF_LCD'}, inplace=True)
                df_five_num.rename(columns={'红细胞':'TRF_QB_CF_HXB_OP_COUNT','血浆':'TRF_QB_CF_XJ_OP_COUNT', '血小板':'TRF_QB_CF_XXB_OP_COUNT','全血':'TRF_QB_CF_QX_OP_COUNT','冷沉淀':'TRF_QB_CF_LCD_OP_COUNT'}, inplace=True)
                df_five_sum.columns = ["".join(x) for x in df_five_sum.columns.ravel()]
                df_five_num.columns = ["".join(x) for x in df_five_num.columns.ravel()]
                df_five=pd.merge(df_five_sum, df_five_num, on= [f'DEPT_CODE_L{lev}'], how='left')
                df_result=pd.merge(df_all, df_five, on= f'DEPT_CODE_L{lev}', how='left')
                df_result.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'},inplace=True)
                if len(df_result)>0:
                    df_dept_concat.append(df_result)
            df_bld_op= pd.concat(df_dept_concat).reset_index(drop=True)
            df_bld_op['PURPOSE_TYPE']='手术'
        else:
            df_bld_op=pd.DataFrame()
            df_bld_op['DEPT_CODE']=np.NaN
            df_bld_op['PURPOSE_TYPE']=np.NaN
            df_bld_op['TRF_QB_SUM']=np.NaN
            df_bld_op['TRF_QB_SUM_OP_COUNT']=np.NaN
            df_bld_op['TRF_QB_CF_QX']=np.NaN
            df_bld_op['TRF_QB_CF_HXB']=np.NaN
            df_bld_op['TRF_QB_CF_XJ']=np.NaN
            df_bld_op['TRF_QB_CF_LCD']=np.NaN
            df_bld_op['TRF_QB_CF_XXB']=np.NaN
            df_bld_op['TRF_QB_CF_QX_OP_COUNT']=np.NaN
            df_bld_op['TRF_QB_CF_HXB_OP_COUNT']=np.NaN
            df_bld_op['TRF_QB_CF_XJ_OP_COUNT']=np.NaN
            df_bld_op['TRF_QB_CF_LCD_OP_COUNT']=np.NaN
            df_bld_op['TRF_QB_CF_XXB_OP_COUNT']=np.NaN
          

        #对用血目的为治疗的输血部分计算各科室下的输血量（成分and全部）
        trans_no_op=trans_final.loc[trans_final['PURPOSE']=='治疗']
        if len(trans_no_op)>0:
            df_dept_concat=[]
            n_dept_levs = len([col for col in trans_no_op.columns if col.startswith('DEPT_CODE_L')])
            for lev in range(0,n_dept_levs):
                
                df_sum = trans_no_op.groupby(f'DEPT_CODE_L{lev}').agg({'REAL_INPUT_UNIT':'sum'}).rename(columns={'REAL_INPUT_UNIT':'TRF_QB_SUM'}).reset_index()
                
                df_five_sum_group = trans_no_op.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'REAL_INPUT_UNIT':'sum'}).reset_index()
                df_five_sum = df_five_sum_group.pivot_table('REAL_INPUT_UNIT', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
                cols=['红细胞','血浆','冷沉淀','全血','血小板']
                for col in cols:
                    if col not in df_five_sum.columns:
                        df_five_sum[col]=0.0   
                df_five_sum.rename(columns={'红细胞':'TRF_QB_CF_HXB','血浆':'TRF_QB_CF_XJ', '血小板':'TRF_QB_CF_XXB','全血':'TRF_QB_CF_QX','冷沉淀':'TRF_QB_CF_LCD'}, inplace=True)
                df_five_sum.columns = ["".join(x) for x in df_five_sum.columns.ravel()]
                df_result=pd.merge(df_sum, df_five_sum, on= f'DEPT_CODE_L{lev}', how='left')
                df_result.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'},inplace=True)
                if len(df_result)>0:
                    df_dept_concat.append(df_result)
            df_bld_no_op= pd.concat(df_dept_concat).reset_index(drop=True)
            df_bld_no_op['PURPOSE_TYPE']='治疗'
        else:
            df_bld_no_op=pd.DataFrame()
            df_bld_no_op['DEPT_CODE']=np.NaN
            df_bld_no_op['TRF_QB_SUM']=np.NaN
            df_bld_no_op['TRF_QB_CF_HXB']=np.NaN
            df_bld_no_op['TRF_QB_CF_XXB']=np.NaN
            df_bld_no_op['TRF_QB_CF_XJ']=np.NaN
            df_bld_no_op['TRF_QB_CF_LCD']=np.NaN
            df_bld_no_op['TRF_QB_CF_QX']=np.NaN
            df_bld_no_op['PURPOSE_TYPE']=np.NaN
            
        #所有输血（不区分用血目的,设为全部）计算各科室下的输血量（成分and全部）
        if len(trans_final)>0:
            df_dept_concat=[]
            n_dept_levs = len([col for col in trans_final.columns if col.startswith('DEPT_CODE_L')])
            for lev in range(0,n_dept_levs):
                
                df_sum = trans_final.groupby(f'DEPT_CODE_L{lev}').agg({'REAL_INPUT_UNIT':'sum'}).rename(columns={'REAL_INPUT_UNIT':'TRF_QB_SUM'}).reset_index()
                
                df_five_sum_group = trans_final.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'REAL_INPUT_UNIT':'sum'}).reset_index()
                df_five_sum = df_five_sum_group.pivot_table('REAL_INPUT_UNIT', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
                cols=['红细胞','血浆','冷沉淀','全血','血小板']
                for col in cols:
                    if col not in df_five_sum.columns:
                        df_five_sum[col]=0.0   
                df_five_sum.rename(columns={'红细胞':'TRF_QB_CF_HXB','血浆':'TRF_QB_CF_XJ', '血小板':'TRF_QB_CF_XXB','全血':'TRF_QB_CF_QX','冷沉淀':'TRF_QB_CF_LCD'}, inplace=True)
                df_five_sum.columns = ["".join(x) for x in df_five_sum.columns.ravel()]
                df_result=pd.merge(df_sum, df_five_sum, on= f'DEPT_CODE_L{lev}', how='left')
                df_result.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'},inplace=True)
                if len(df_result)>0:
                    df_dept_concat.append(df_result)
            df_bld_all= pd.concat(df_dept_concat).reset_index(drop=True)
            df_bld_all['PURPOSE_TYPE']='全部'
        else:
            df_bld_all=pd.DataFrame()
            df_bld_all['DEPT_CODE']=np.NaN
            df_bld_all['TRF_QB_SUM']=np.NaN
            df_bld_all['TRF_QB_CF_QX']=np.NaN
            df_bld_all['TRF_QB_CF_HXB']=np.NaN
            df_bld_all['TRF_QB_CF_XXB']=np.NaN
            df_bld_all['TRF_QB_CF_XJ']=np.NaN
            df_bld_all['TRF_QB_CF_LCD']=np.NaN
            df_bld_all['PURPOSE_TYPE']=np.NaN


        
        #求各科室（手术表中的科室）的手术台数（包括用血与不用血）
        op_dept=pd.merge(hist_df_dict['GLB_OP_INFO'],hist_df_dict['DICT_DEPT'],left_on=['OP_DEPT_CODE'],right_on=['DEPT_CODE'],how='left')
        op_dept['DEPT_CODE_L0']='0'
        df_dept_concat=[]
        n_dept_levs = len([col for col in op_dept.columns if col.startswith('DEPT_CODE_L')])
        for lev in range(0,n_dept_levs):
            df_op_count = op_dept.groupby([f'DEPT_CODE_L{lev}']).agg({'UPDATE_KEY':'count'}).rename(columns={'UPDATE_KEY':'OP_COUNT'}).reset_index()
            df_op_count.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'},inplace=True)
            if len(df_op_count)>0:
                df_dept_concat.append(df_op_count)
        df_op_count= pd.concat(df_dept_concat).reset_index(drop=True)
        df_op_count['PURPOSE_TYPE']='手术'
        #以上所求结果聚合
        df_trans_all=pd.concat([df_bld_all,df_bld_op,df_bld_no_op],axis=0)
        df_fianl_all=pd.merge(df_trans_all,df_op_count,on=['DEPT_CODE','PURPOSE_TYPE'],how='outer')


        #补充科室名称，以及部分平均用量
        df_fianl_all = df_fianl_all.reset_index(drop=True).fillna(0)
        df_result = pd.merge(df_fianl_all,hist_df_dict['DICT_DEPT'][['DEPT_CODE','DEPT_NAME']],on ='DEPT_CODE',how='left')
        types = [col for col in df_result.columns if 'COUNT' in col]
        for key in types:
            df_result[key] = df_result[key].astype('int')
        df_result.loc[(df_result['DEPT_CODE']=='0') ,'DEPT_NAME'] = '全院'
        df_result['TRF_QB_CF_HXB_per_OP_COUNT_avg']=df_result['TRF_QB_CF_HXB']/df_result['OP_COUNT']
        df_result['TRF_QB_SUM_per_TRF_QB_SUM_OP_COUNT_avg']=df_result['TRF_QB_SUM']/df_result['TRF_QB_SUM_OP_COUNT']
        df_result['TRF_QB_SUM_per_OP_COUNT_avg']=df_result['TRF_QB_SUM']/df_result['OP_COUNT']
        df_result = df_result.fillna(0).round(2)
        

        #add columns datetime as type is timestamp
        dt_data = arrow.get(self.date, tz.gettz('Asia/Shanghai')).date()
        dt_data_str = dt_data.strftime('%Y%m') if is_month_mode else dt_data.strftime('%Y%m%d')
        df_result['dt_data'] = dt_data
        df_result['dt_data_str'] = dt_data_str
        dt_now = arrow.now().date()
        dt_now_str = dt_now.strftime('%Y%m%d')
        df_result['dt_now'] = dt_now
        df_result['dt_now_str'] = dt_now_str
        def time_convert_utc(ser):
            utc_times = pd.to_datetime(ser.tolist(), errors='coerce', utc=False)
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            return utc_times
        for dtime in df_result:
            if dtime.find('DTIME')>=0: 
                df_result[dtime] = time_convert_utc(df_result[dtime])
        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        df_result['DEPT_CODE'] = df_result['DEPT_CODE'].astype('str')
        df_result['_id'] = df_result['dt_data_str'] + '_' + df_result['DEPT_CODE'] +  '_' + df_result['PURPOSE_TYPE'].map({'全部':0, '手术':1,'治疗':2}).astype('str')
        df_result.to_pickle(self.output().path)
		
class DataConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_dept_trans_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return luigi.LocalTarget("ass_dept_trans_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
    doc_type = 'dept_trans_month' if is_month_mode else 'dept_trans_day'
    host = es_host
    port = es_port
    def requires(self):
        return DataToJson(self.start, self.stop)

if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module dp_ass_op DoctorToJson --local-scheduler --start 2017-01-01 --stop 2017-08-31