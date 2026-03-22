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

class DataFetcherOpinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_OP_INFO_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OP_INFO", flag=1, start=date_str,data_field='OP_DTIME')
        cols = ['ID', 'PATIENT_ID', 'INP_ID', 'INHOS_TIMES', 'OP_DTIME', 'OP_DEPT_CODE','OP_DOCT_ID', 'OP_DOCT_NAME','OP_DOCT_DEPT_CODE',\
                'PRE_DIAG_NAME','AFTER_DIAG_NAME','OP_NAME', 'OP_LEVEL', 'INCI_LEVEL_CODE', 'OP_BEGIN_DTIME', 'OP_END_DTIME', 'HOS_CODE']
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={'ID': 'UPDATE_KEY'}, inplace=True)
        df_loc.to_pickle(self.output().path)



class DataFetcherFaxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_SEND_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", flag=2, start=date_str,data_field='BLD_SEND_DTIME')
        cols = ['ID','PATIENT_ID','BLD_NO', 'APPLY_NO','BLD_SEND_NO','BLD_INUSE','BLD_TYPE_NAME','BLD_UNIT','BLD_SEND_DTIME']
        df_loc = df.loc[:, cols]
        df_loc['ID']=df_loc['ID'].astype('str')
        df_loc = df_loc.loc[df_loc['BLD_SEND_NO'].notna()]
        df_clean = df_loc.reset_index().drop(['index'], axis=1)
        df_clean.rename(columns={'BLD_INUSE':'SEND_BLD_INUSE'},inplace=True)
        df_clean.to_pickle(self.output().path)



class DataFetcherShenxueRec(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC", flag=2, start=date_str,data_field='APPLY_DTIME')
        df_rec = df.loc[(df['APPLY_GATHER_DTIME'].notna()) & (df['APPLY_GATHER_DTIME'] != '')]
        cols = ['PATIENT_ID','APPLY_NO','APPLY_DTIME','BLD_INUSE']
        df_rec = df_rec.loc[:, cols]
        df_rec.rename(columns={'BLD_INUSE':'APPLY_BLD_INUSE'},inplace=True)
        df_rec.to_pickle(self.output().path)


class DataFetcherShenxueCap(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_CAP.pkl")
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_CAP", flag=0)
        cols = ['APPLY_NO','APPLY_SUB_NO','BLD_TYPE_NAME','BLD_CAPACITY']
        df_cap = df.loc[:,cols]
        df_cap.to_pickle(self.output().path)



class DataFetcherXuecg(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("APP_LAB_BLD_ROUTINE_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_ROUTINE", flag=2, start=date_str,data_field='REPORT_DTIME')
        cols = ['PATIENT_ID','REPORT_DTIME']
        cols_range= ['LAB_HB']
        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={'REPORT_DTIME': 'XCG_REPORT_DTIME'}, inplace=True)
        df_loc=df_loc.loc[df_loc['LAB_HB'].notna()]
        df_loc.to_pickle(self.output().path)


#
class DataFetcherBaseinfo(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_BASE_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'BLD_GROUP_CODE', 'DATA_DTIME']
        cols_range= ['AGE', 'HEIGHT', 'WEIGHT', 'BSA']
        cols.extend(cols_range)
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)
      

    
class DataFetcherRuyuan(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_IN_HOS_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_IN_HOS_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'INHOS_DIAG_NAME', 'INHOS_DTIME']
        df_loc = df.loc[:, cols]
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

class DataFetcherDoctor(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("DICT_DOCTOR.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DOCTOR", flag=0)
        cols = ['DOCT_ID','DOCT_NAME']
        df_clean = df.loc[:, cols]
        df_clean.rename(columns={'DOCT_ID':'OP_DOCT_ID','DOCT_NAME': 'OP_DOCT_NAME'}, inplace=True)
        df_clean=df_clean.drop_duplicates('OP_DOCT_ID')
        df_clean.to_pickle(self.output().path)        
        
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
            DataFetcherShenxueCap(self.date),
            DataFetcherFaxue(self.date),
            DataFetcherXuecg(self.date),
            DataFetcherBaseinfo(),
            DataFetcherRuyuan(),
            DataFetcherDept(),
            DataFetcherDoctor(),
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
  
        def merge_filter_group(t_left, t_right, start_var, end_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None, sort_asc=False):
            def get_first(df, start_var, end_var, ms_var, grp_key, sort_asc):
                df_filter = df.loc[(df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])]
                if df_filter.empty:
                    if df.empty:
                        return pd.DataFrame()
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


        #获取配置信息，存为字典形式
        dic={}
        for row in range(len(hist_df_dict['DP_CONFIG'])):
            dic[hist_df_dict['DP_CONFIG'].loc[row]['TYPE_NAME']]=hist_df_dict['DP_CONFIG'].loc[row]['TAG']  

        df_op_info = hist_df_dict['GLB_OP_INFO']

        #定义术后期间：
        #af_op_start:术后期间的开始时间，为手术结束时间
        #af_op_end:术后期间的结束时间，为手术时间之后的92h
        df_op_info['af_op_start'] = df_op_info['OP_END_DTIME']
        df_op_info['af_op_end'  ] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=92)

        #定义手术期间： 
        #trans_start:手术期间的开始时间，应该是 手术时间-m小时
        #trans_end:手术期间的结束时间，应该是手术时间+n小时或手术结束时候+n小时
        df_op_info['trans_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=dic['DURING_OP_START'])
        if dic['DURING_OP_END_CHOOSE']==1:
            df_op_info['trans_end'] = df_op_info['OP_DTIME'] + datetime.timedelta(hours=dic['DURING_OP_END_1'])
        else:
            df_op_info['trans_end'] = df_op_info['OP_END_DTIME'] + datetime.timedelta(hours=dic['DURING_OP_END_2'])

        #定义术前期间：
        #be_op_start:术前期间的开始时间，需根据医院情况配置，默认为手术时间前360h
        #be_op_end:术前期间的结束时间，为手术期间的开始时间
        df_op_info['be_op_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=dic['BE_OP_START'])
        df_op_info['be_op_end'  ] = df_op_info['trans_start']

        #定义申请时间段
        df_op_info['apply_start'] = df_op_info['OP_DTIME'] - datetime.timedelta(hours=168)
        df_op_info['apply_end'] = df_op_info['trans_start']


        bld_send=hist_df_dict['TRF_BLD_SEND_REC']
        send_hxb_qx=bld_send.loc[(bld_send.BLD_TYPE_NAME == "红细胞") | (bld_send.BLD_TYPE_NAME == "全血")]

        #调整术后时间：（这里的输血指输的红细胞或者全血）
        #术后开始时间： 手术期间输血过血，且这次输血时间是在之前定义的术后开始时间之后的，则将术后开始时间调整为手术期间最后一次输血的输血时间
        #术后结束时间：术后开始时间到术后结束时间范围内有过输血的，则将术后结束时间调整为该范围内的第一次输血时间
        print('调整术后开始及结束时间')
        #调整术后 起止时间
        # 术后开始时间
        df_op_af_start = merge_filter_group(
            df_op_info,
            send_hxb_qx[['PATIENT_ID','BLD_SEND_DTIME']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='trans_start',
            end_var='trans_end', 
            ms_var='BLD_SEND_DTIME',
            grp_key='UPDATE_KEY'
        )
        df_op_af_start.loc[df_op_af_start['BLD_SEND_DTIME'] > df_op_af_start['af_op_start'] ,'af_op_start'] = df_op_af_start.loc[df_op_af_start['BLD_SEND_DTIME'] > df_op_af_start['af_op_start'] ,'BLD_SEND_DTIME'] 
        df_op_info = df_op_af_start[df_op_info.columns.tolist()]

        # 术后结束时间
        df_op_af_end = merge_filter_group(
            df_op_info,
            send_hxb_qx[['PATIENT_ID','BLD_SEND_DTIME']],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='BLD_SEND_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        df_op_af_end.loc[df_op_af_end['BLD_SEND_DTIME'] < df_op_af_end['af_op_end'] ,'af_op_end'] = df_op_af_end.loc[df_op_af_end['BLD_SEND_DTIME'] < df_op_af_end['af_op_end'] ,'BLD_SEND_DTIME'] 
        df_op_info = df_op_af_end[df_op_info.columns.tolist()]

        print('关联基本信息表')
        df_merge_base = pd.merge(df_op_info, hist_df_dict['GLB_BASE_INFO'], on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
        df_base_info = df_merge_base.sort_values(['UPDATE_KEY','DATA_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index().drop(['DATA_DTIME'], axis=1)


        print('关联血常规表')
        df_xuecg_be_data = merge_filter_group(
            df_base_info,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        add_cols = list(set(df_xuecg_be_data.columns.tolist()) - set(df_base_info.columns.tolist()))
        for col in add_cols:
            df_xuecg_be_data.rename(columns={col: 'BE_{}'.format(col)}, inplace=True)

        df_xuecg_af_data = merge_filter_group(
            df_xuecg_be_data,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='XCG_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(set(df_xuecg_af_data.columns.tolist()) - set(df_xuecg_be_data.columns.tolist()))
        for col in add_cols:
            df_xuecg_af_data.rename(columns={col: 'AF_{}'.format(col)}, inplace=True) 


        print('关联入院表')
        df_merge_inhosp = pd.merge(
            df_xuecg_af_data, 
            hist_df_dict['GLB_IN_HOS_INFO'],
            left_on=['PATIENT_ID', 'INHOS_TIMES'],
            right_on=['PATIENT_ID', 'INHOS_TIMES'],
            how='left'
        )
        df_inhosp_info = df_merge_inhosp.sort_values(['UPDATE_KEY','INHOS_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index()

        op_merge_trans=pd.merge(df_inhosp_info[['UPDATE_KEY','PATIENT_ID','trans_start','trans_end','apply_start','apply_end']],bld_send,on='PATIENT_ID',how='left')


        df_filter = op_merge_trans.loc[(op_merge_trans['trans_start'] < op_merge_trans['BLD_SEND_DTIME']) & (op_merge_trans['BLD_SEND_DTIME'] < op_merge_trans['trans_end'])].reset_index(drop=True)

        #因为手术期间可能是向两边扩的概念，所以可能会有一次输血对应到了2次手术，这里设定该次输血算为哪次手术
        if dic['TRANS_AS_OP'] !=0:
            df_filter=df_filter.sort_values(['ID','trans_start'],ascending=bool(dic['TRANS_AS_OP']==1)).groupby('ID').first().reset_index()


        print('得到血液来源为全部的成分血用量及总用量')
        if len(df_filter) > 0:  
            #
            op_trans_all=df_filter.groupby('UPDATE_KEY').agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'TRF_QB_SUM'}).reset_index()
            #
            op_trans_cf=df_filter.groupby(['UPDATE_KEY','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'TRF_CF_SUM'}).reset_index()
            op_trans_cf=op_trans_cf.pivot_table('TRF_CF_SUM',['UPDATE_KEY'],'BLD_TYPE_NAME',aggfunc='sum').reset_index()
            op_trans_cf.columns.name=None
            cols = ['红细胞','血浆','血小板','全血','冷沉淀']
            for col in cols:
                if col not in op_trans_cf.columns.tolist():
                    op_trans_cf[col] = np.NaN
            op_trans_cf.rename(
                columns = {
                    '红细胞':'TRF_QB_CF_HXB',
                    '血浆':'TRF_QB_CF_XJ',
                    '血小板':'TRF_QB_CF_XXB',
                    '全血':'TRF_QB_CF_QX',
                    '冷沉淀':'TRF_QB_CF_LCD'
                },inplace = True)
            op_trans_cf.columns = ["".join(x) for x in op_trans_cf.columns.ravel()]
            trans_QB_bld=pd.merge(op_trans_all,op_trans_cf,on=['UPDATE_KEY'],how='left')
        else:
            print('QB is empty，run else')
            trans_QB_bld=pd.DataFrame()
            trans_QB_bld['TRF_QB_SUM']=0.0
            trans_QB_bld['TRF_QB_CF_HXB']=0.0
            trans_QB_bld['TRF_QB_CF_XXB']=0.0
            trans_QB_bld['TRF_QB_CF_XJ']=0.0
            trans_QB_bld['TRF_QB_CF_QX']=0.0
            trans_QB_bld['TRF_QB_CF_LCD']=0.0
            trans_QB_bld['UPDATE_KEY']=np.NaN


        print('得到血液来源为非自体的成分血用量及总用量')
        #血液来源为异体的输血量
        df_filter_yiti=df_filter.loc[df_filter['SEND_BLD_INUSE'] !='自体']
        if len(df_filter_yiti) > 0:
            #
            op_trans_yiti_all=df_filter_yiti.groupby('UPDATE_KEY').agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'TRF_YT_SUM'}).reset_index()
            #
            op_trans_yiti_cf=df_filter_yiti.groupby(['UPDATE_KEY','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'TRF_CF_SUM'}).reset_index()
            op_trans_yiti_cf=op_trans_yiti_cf.pivot_table('TRF_CF_SUM',['UPDATE_KEY'],'BLD_TYPE_NAME',aggfunc='sum').reset_index()
            op_trans_yiti_cf.columns.name=None
            cols = ['红细胞','血浆','血小板','全血','冷沉淀']
            for col in cols:
                if col not in op_trans_yiti_cf.columns.tolist():
                    op_trans_yiti_cf[col] = np.NaN
            op_trans_yiti_cf.rename(
                columns = {
                    '红细胞':'TRF_YT_CF_HXB',
                    '血浆':'TRF_YT_CF_XJ',
                    '血小板':'TRF_YT_CF_XXB',
                    '全血':'TRF_YT_CF_QX',
                    '冷沉淀':'TRF_YT_CF_LCD'
                },inplace = True)
            op_trans_yiti_cf.columns = ["".join(x) for x in op_trans_yiti_cf.columns.ravel()]
            trans_YITI_bld=pd.merge(op_trans_yiti_all,op_trans_yiti_cf,on=['UPDATE_KEY'],how='left')
        else:
            print('YT is empty，run else')
            trans_YITI_bld=pd.DataFrame()
            trans_YITI_bld['TRF_YT_SUM']=0.0
            trans_YITI_bld['TRF_YT_CF_HXB']=0.0
            trans_YITI_bld['TRF_YT_CF_XXB']=0.0
            trans_YITI_bld['TRF_YT_CF_XJ']=0.0
            trans_YITI_bld['TRF_YT_CF_QX']=0.0
            trans_YITI_bld['TRF_YT_CF_LCD']=0.0
            trans_YITI_bld['UPDATE_KEY']=np.NaN


        print('得到血液来源为自体的成分血用量及总用量')
        #血液来源为自体的输血量
        df_filter_ziti=df_filter.loc[df_filter['SEND_BLD_INUSE'] =='自体']
        if len(df_filter_ziti)>0:
            #某手术手术期间血液来源为自体的全部成分用量 
            df_filter_ziti_all=df_filter_ziti.groupby('UPDATE_KEY').agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'TRF_ZT_SUM'}).reset_index()
            #某手术手术期间血液来源为自体的各成分血用量  
            df_filter_ziti_cf=df_filter_ziti.groupby(['UPDATE_KEY','BLD_TYPE_NAME']).agg({'BLD_UNIT':'sum'}).rename(columns={'BLD_UNIT':'TRF_CF_SUM'}).reset_index()
            df_filter_ziti_cf=df_filter_ziti_cf.pivot_table('TRF_CF_SUM',['UPDATE_KEY'],'BLD_TYPE_NAME',aggfunc='sum').reset_index()
            df_filter_ziti_cf.columns.name=None
            cols = ['红细胞','血浆','血小板','全血','冷沉淀']
            for col in cols:
                if col not in df_filter_ziti_cf.columns.tolist():
                    df_filter_ziti_cf[col] = np.NaN
            df_filter_ziti_cf.rename(
                columns = {
                    '红细胞':'TRF_ZT_CF_HXB',
                    '血浆':'TRF_ZT_CF_XJ',
                    '血小板':'TRF_ZT_CF_XXB',
                    '全血':'TRF_ZT_CF_QX',
                    '冷沉淀':'TRF_ZT_CF_LCD'
                },inplace = True)
            df_filter_ziti_cf.columns = ["".join(x) for x in df_filter_ziti_cf.columns.ravel()]
            trans_ZITI_bld=pd.merge(df_filter_ziti_all,df_filter_ziti_cf,on=['UPDATE_KEY'],how='left')
        else:
            print('ZT is empty，run else')
            trans_ZITI_bld=pd.DataFrame()
            trans_ZITI_bld['TRF_ZT_CF_HXB']=0.0
            trans_ZITI_bld['TRF_ZT_CF_XJ']=0.0
            trans_ZITI_bld['TRF_ZT_CF_XXB']=0.0
            trans_ZITI_bld['TRF_ZT_CF_QX']=0.0
            trans_ZITI_bld['TRF_ZT_CF_LCD']=0.0
            trans_ZITI_bld['TRF_ZT_SUM']=0.0
            trans_ZITI_bld['UPDATE_KEY']=np.NaN


        #申请表聚合
        #由于术中超量等原因后补的申请单，必须另开申请单（申请单号不能与之前一致）
        #也就时要保证persistence申请总表中申请单号唯一
        #否则在申请单总详表聚合上以及申请量的计算上都有影响
        print('申请表聚合')
        #申血处理
        df_apply_bld = pd.merge(
            hist_df_dict['TRF_BLD_APP_REC'],
            hist_df_dict['TRF_BLD_APP_CAP'],
            on=['APPLY_NO'],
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
            hist_df_dict['TRF_BLD_APP_REC'][['PATIENT_ID','APPLY_BLD_INUSE','APPLY_NO','APPLY_DTIME']],
            df_apply_pivot[['APPLY_NO','APPLY_HXB','APPLY_XXB','APPLY_XJ','APPLY_QX','APPLY_LCD']],
            on = ['APPLY_NO'],
            how = 'left'
        )
        df_apply_match=df_apply_match.drop(['PATIENT_ID'],axis=1)

        #用血的手术对应的申请
        if len(df_filter) > 0:  
            #df_apply_match  必须要保证申请单号唯一
            op_send_apply=pd.merge(df_filter.drop_duplicates(['APPLY_NO']),df_apply_match,on=['APPLY_NO'],how='left')
            op_send_apply=op_send_apply.loc[op_send_apply['APPLY_BLD_INUSE']!='自体']
            op_send_apply=op_send_apply.loc[(op_send_apply['apply_start'] <=op_send_apply['APPLY_DTIME'] ) & (op_send_apply['APPLY_DTIME'] <op_send_apply['apply_end'])]
            op_send_apply=op_send_apply[['UPDATE_KEY','APPLY_HXB','APPLY_XXB','APPLY_XJ','APPLY_QX','APPLY_LCD']]
            op_send_apply=op_send_apply.groupby('UPDATE_KEY').agg({
                        'APPLY_HXB':'sum','APPLY_XXB':'sum','APPLY_XJ':'sum','APPLY_LCD':'sum','APPLY_QX':'sum'}).reset_index()
            op_send_apply.rename(
                columns = {
                    'APPLY_HXB':'APP_YT_CF_HXB',
                    'APPLY_XXB':'APP_YT_CF_XXB',
                    'APPLY_XJ':'APP_YT_CF_XJ',
                    'APPLY_LCD':'APP_YT_CF_LCD',
                    'APPLY_QX':'APP_YT_CF_QX'
                },inplace = True)
        else:
            print('apply yiti is null')
            op_send_apply=pd.DataFrame()
            op_send_apply['APP_YT_CF_HXB']=0.0
            op_send_apply['APP_YT_CF_XXB']=0.0
            op_send_apply['APP_YT_CF_XJ']=0.0
            op_send_apply['APP_YT_CF_QX']=0.0
            op_send_apply['APP_YT_CF_LCD']=0.0
            op_send_apply['UPDATE_KEY']=np.NaN


        print('上述所用用量数据框关联聚合')

        trans_qb_yi=pd.merge(trans_QB_bld,trans_YITI_bld,on=['UPDATE_KEY'],how='left')
        trans_qb_yi_zi=pd.merge(trans_qb_yi,trans_ZITI_bld,on=['UPDATE_KEY'],how='left')
        trans_apply_yi=pd.merge(trans_qb_yi_zi,op_send_apply,on=['UPDATE_KEY'],how='left')

        #手术表与输血量及申血量关联
        df_bld=pd.merge(df_inhosp_info,trans_apply_yi,on=['UPDATE_KEY'],how='left')


        #关联科室字典表
        df_op_dept=pd.merge(df_bld,hist_df_dict['DICT_DEPT'],left_on=['OP_DEPT_CODE'],right_on=['DEPT_CODE'],how='left')
        dept_doct=pd.read_pickle('DICT_DEPT.pkl')
        for col in dept_doct:
            dept_doct.rename(columns={col:f'OP_DOCT_{col}'},inplace=True)
        #因为医生科室最低为2级别科室。这里后面需配置
        doct_dept_level=3
        save_cols=['OP_DOCT_DEPT_CODE','OP_DOCT_DEPT_NAME']
        for n in range(1,doct_dept_level):
            save_cols.append(f'OP_DOCT_DEPT_CODE_L{n}')
            save_cols.append(f'OP_DOCT_DEPT_NAME_L{n}')
        df_final=pd.merge(df_op_dept,dept_doct[save_cols],on=['OP_DOCT_DEPT_CODE'],how='left')


        #设置默认值
        default_values = {
            'APP_YT_CF_HXB' : 0.0,
            'APP_YT_CF_XXB' : 0.0,
            'APP_YT_CF_XJ' : 0.0,
            'APP_YT_CF_QX' : 0.0,
            'APP_YT_CF_LCD' : 0.0,
            'TRF_ZT_CF_HXB' : 0.0,
            'TRF_ZT_CF_XXB' : 0.0,
            'TRF_ZT_CF_XJ' : 0.0,
            'TRF_ZT_CF_QX' : 0.0,
            'TRF_ZT_CF_LCD' : 0.0,
            'TRF_ZT_SUM' : 0.0,
            'TRF_YT_CF_HXB' : 0.0,
            'TRF_YT_CF_XXB' : 0.0,
            'TRF_YT_CF_XJ' : 0.0,
            'TRF_YT_CF_QX' : 0.0,
            'TRF_YT_CF_LCD' : 0.0,
            'TRF_YT_SUM' : 0.0,
            'TRF_QB_CF_HXB' : 0.0,
            'TRF_QB_CF_XXB' : 0.0,
            'TRF_QB_CF_XJ' : 0.0,
            'TRF_QB_CF_QX' : 0.0,
            'TRF_QB_CF_LCD' : 0.0,
            'TRF_QB_SUM' : 0.0,
            'INCI_LEVEL_CODE':4,
            'SEX_CODE': 0,
            'BLD_GROUP_CODE':5,
            'OP_LEVEL' : '未知' 
        }
        df_final.fillna(value=default_values, inplace=True)
        df_final['INCI_LEVEL_CODE'] = df_final['INCI_LEVEL_CODE'].astype('int')
        df_final['SEX_CODE'] = df_final['SEX_CODE'].astype('int')
        df_final['BLD_GROUP_CODE'] = df_final['BLD_GROUP_CODE'].astype('int')
        df_final['SEX_NAME'] = df_final['SEX_CODE'].replace([1, 2, 0], ['男', '女', '未知'])
        df_final['BLD_GROUP_NAME'] = df_final['BLD_GROUP_CODE'].replace([1, 2, 3, 4, 5], ['A', 'B', 'O', 'AB', '未知'])
        df_final['INCI_LEVEL_NAME'] = df_final['INCI_LEVEL_CODE'].replace([1, 2, 3, 4], ['切口等级Ⅰ', '切口等级Ⅱ', '切口等级Ⅲ', '其他'])
        df_final['OUTP_ID'] = df_final['PATIENT_ID']
        df_final['TRANS_EXCESS'] = df_final['TRF_YT_CF_HXB'] - df_final['APP_YT_CF_HXB']
        df_final = df_final.drop(['af_op_end','af_op_start','be_op_end','be_op_start','trans_start','trans_end','apply_start','apply_end'], axis=1)
        def time_convert_utc(ser):
            utc_times = pd.to_datetime(ser.tolist(), errors='coerce', utc=False)
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            return utc_times
        for dtime in df_final:
            if dtime.find('DTIME')>=0: 
                df_final[dtime] = time_convert_utc(df_final[dtime])

        df_final.to_pickle(self.output().path)
        gc.collect() #释放内存         



# 手术信息统计
class OpinfoTotal(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_opinfo_%s.pkl" % arrow.get(self.date).format(file_format))
    def requires(self):
        return Dataprep(self.date)
    def run(self):
        df_result = pd.read_pickle(self.input().path)
        if len(df_result) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        df_result.rename(columns={'UPDATE_KEY': '_id'}, inplace=True)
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
        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        df_result.to_pickle(self.output().path)

class OpinfoConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_opinfo_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [OpinfoTotal(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) >0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
      
    
class OpinfoToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_opinfo_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return OpinfoConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        # op_doctor_name encode by base64
        def name_encode(x):
            if x is None:
                return x
            else:
                bytesString = x.encode(encoding="utf-8")
                encodestr = base64.b64encode(bytesString)
                return encodestr.decode()
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertOpinfo(CopyToIndex):
    start = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    stop = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    index = 'trf_ass'
    doc_type = 'op_info'
    host = es_host
    port = es_port
    def requires(self):
        return OpinfoToJson(self.start, self.stop)

# 术后HB分布情况统计
class AfterHbTotal(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_after_hb_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return Dataprep(self.date)
    def run(self):
        df_dp = pd.read_pickle(self.input().path)
        if len(df_dp) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        df = df_dp[(df_dp.TRF_YT_CF_HXB > 0)]
        if len(df) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        df['HB_TYPE'] = np.NaN
        df.loc[(df['AF_LAB_HB'].isna()) | (df['AF_LAB_HB']==0),'HB_TYPE'] = 'hb_null'
        df.loc[((df['AF_LAB_HB'] > 0)&(df['AF_LAB_HB'] <= 100)) ,'HB_TYPE'] = 'hb_0_100'
        df.loc[((df['AF_LAB_HB'] > 100)&(df['AF_LAB_HB'] <= 110)) ,'HB_TYPE'] = 'hb_100_110'
        df.loc[((df['AF_LAB_HB'] > 110)&(df['AF_LAB_HB'] <= 120)) ,'HB_TYPE'] = 'hb_110_120'
        df.loc[((df['AF_LAB_HB'] > 120)&(df['AF_LAB_HB'] <= 130)) ,'HB_TYPE'] = 'hb_120_130'
        df.loc[((df['AF_LAB_HB'] > 130)&(df['AF_LAB_HB'] <= 140)) ,'HB_TYPE'] = 'hb_130_140'
        df.loc[(df['AF_LAB_HB'] > 140) ,'HB_TYPE'] = 'hb_140_more'
        n_dept_levs = len([col for col in df.columns if col.startswith('DEPT_CODE_L')])
        res = []
        for lev in range(1, n_dept_levs+1):
            df_hb = df.groupby([f'DEPT_CODE_L{lev}', f'DEPT_NAME_L{lev}','HB_TYPE']).agg({'UPDATE_KEY':'count'})
            df_dept = df_hb.pivot_table('UPDATE_KEY', [f'DEPT_CODE_L{lev}', f'DEPT_NAME_L{lev}'], 'HB_TYPE').reset_index()
            df_dept.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE', f'DEPT_NAME_L{lev}':'DEPT_NAME'}, inplace=True)
            if len(df_dept) < 1:
                df_dept= pd.DataFrame()
            res.append(df_dept)
        df_hosp = df.copy()
        df_hosp['DEPT_CODE'] = '0'
        df_hosp['DEPT_NAME'] = '全院'
        df_hb_hosp = df_hosp.groupby(['DEPT_CODE','DEPT_NAME','HB_TYPE']).agg({'UPDATE_KEY':'count'})
        df_dept_hosp = df_hb_hosp.pivot_table('UPDATE_KEY', ['DEPT_CODE','DEPT_NAME'], 'HB_TYPE').reset_index()
        res.append(df_dept_hosp)
        df_dept = pd.concat(res)
        df_result = df_dept.groupby('DEPT_CODE').first().reset_index()
        df_result.columns.name=None
        types = [col for col in df_result.columns if 'hb' in col]
        for key in types:
            df_result[key] = df_result[key].fillna(0.0)
            df_result[key] = df_result[key].astype('int')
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

        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        df_result['DEPT_CODE'] = df_result['DEPT_CODE'].astype('str')
        df_result['_id'] = df_result['dt_data_str']  + '_' + df_result['DEPT_CODE']
        df_result.to_pickle(self.output().path)

class AfterHbConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_after_hb_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [AfterHbTotal(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) >0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)

class AfterHbToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_after_hb_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return AfterHbConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertAfterHb(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = 'trf_ass'
    doc_type = 'op_hb_month' if is_month_mode else 'op_hb_day'
    host = es_host
    port = es_port
    def requires(self):
        return AfterHbToJson(self.start, self.stop)


class DoctorTotal(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_doctor_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return Dataprep(self.date)
    def run(self):
        df = pd.read_pickle(self.input().path)
        if len(df) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        #对医生id为空的进行了过滤
        df = df[(df['OP_DOCT_ID'] !='') & (df['OP_DOCT_ID'].notna())]
        if len(df) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        df_sum_allcount=df.groupby(['OP_DOCT_ID','OP_DOCT_DEPT_CODE']).agg({\
                                    'UPDATE_KEY':'count','TRF_QB_SUM': 'sum','TRF_QB_CF_HXB': 'sum','TRF_QB_CF_LCD': 'sum',\
                                    'TRF_QB_CF_QX': 'sum','TRF_QB_CF_XJ': 'sum','TRF_QB_CF_XXB': 'sum'\
                                    }).reset_index().rename(columns={'UPDATE_KEY':'OP_COUNT'})
        df_counts=[]
        for col in df:
            if col.find('TRF_QB')>=0:
                df_loc=df.loc[df[col]>0]
                if len(df_loc)>0:
                    df_count=df_loc.groupby(['OP_DOCT_ID','OP_DOCT_DEPT_CODE']).agg({'UPDATE_KEY':'count'}).reset_index().rename(columns={'UPDATE_KEY':f'{col}_OP_COUNT'})
                else:
                    df_count=pd.DataFrame()
                    df_count[f'{col}_OP_COUNT']=np.NaN
                    df_count['OP_DOCT_ID']=np.NaN
                    df_count['OP_DOCT_DEPT_CODE']=np.NaN

                df_counts.append(df_count)
        for df_this in df_counts:
            df_sum_allcount=pd.merge(df_sum_allcount,df_this,on=['OP_DOCT_ID','OP_DOCT_DEPT_CODE'],how='outer')

        dept_doct=pd.read_pickle('DICT_DEPT.pkl')
        for col in dept_doct:
            dept_doct.rename(columns={col:f'OP_DOCT_{col}'},inplace=True)
        #因为医生科室最低为2级别科室。这里后面需配置
        doct_dept_level=3
        save_cols=['OP_DOCT_DEPT_CODE','OP_DOCT_DEPT_NAME']
        for n in range(1,doct_dept_level):
            save_cols.append(f'OP_DOCT_DEPT_CODE_L{n}')
            save_cols.append(f'OP_DOCT_DEPT_NAME_L{n}')
        df_result=pd.merge(df_sum_allcount,dept_doct[save_cols],on=['OP_DOCT_DEPT_CODE'],how='left')
        types = [col for col in df_result.columns if 'COUNT' in col]
        for key in types:
            df_result[key] = df_result[key].fillna(0)
            df_result[key] = df_result[key].astype('int')
        doct_dict=pd.read_pickle('DICT_DOCTOR.pkl')
        df_result=pd.merge(df_result,doct_dict,on=['OP_DOCT_ID'],how='left')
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
        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        df_result['_id'] = df_result['OP_DOCT_ID']
        df_result['OP_DOCT_DEPT_CODE'] = df_result['OP_DOCT_DEPT_CODE'].astype('str')
        df_result['_id'] = df_result['dt_data_str']  + "_" + df_result['OP_DOCT_DEPT_CODE'] + "_"+ df_result['_id']
        df_result.to_pickle(self.output().path)

class DoctorConcat(luigi.Task):
    start = luigi.DateParameter()
    stop  = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_doctor_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format), arrow.get(self.stop).format(file_format)))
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
        return [DoctorTotal(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) >0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)

class DoctorToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_doctor_{}_to_{}.json".format(arrow.get(self.start).format(file_format), arrow.get(self.stop).format(file_format)))
    def requires(self):
        return DoctorConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertDoctor(CopyToIndex):
    start = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    stop = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    index = 'trf_ass'
    doc_type = 'op_doctor_month' if is_month_mode else 'op_doctor_day' 
    host = es_host
    port = es_port
    def requires(self):
        return DoctorToJson(self.start, self.stop)
		
#特殊患者统计
class PatienTotal(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_patient_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return Dataprep(self.date)
    def run(self):
        df = pd.read_pickle(self.input().path)
        if len(df) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        df_result=df.loc[df['TRF_QB_CF_HXB']>=10].reset_index(drop=True)
        df_result.rename(columns={'UPDATE_KEY': '_id'}, inplace=True)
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
        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        
        df_result.to_pickle(self.output().path)

class PatientConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_patient_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [PatienTotal(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) >0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)

class PatientToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_patient_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
    def requires(self):
        return PatientConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)

class InsertPatient(CopyToIndex):
    start = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    stop = luigi.DateParameter(default=(datetime.date.today() - datetime.timedelta(days=1)))
    index = 'trf_ass'
    doc_type = 'op_patient_month' if is_month_mode else 'op_patient_day'
    host = es_host
    port = es_port
    def requires(self):
        return PatientToJson(self.start, self.stop)

if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module dp_ass_op DoctorToJson --local-scheduler --start 2017-01-01 --stop 2017-08-31