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

url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3306/persistence?charset=utf8"
es_host = '192.168.1.180'
es_port = 9200
is_month_mode = True
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'

#患者输血-只按月跑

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

class DataFetcherTrans(BaseFetcher):
    start = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_TRANS_REC_%s.pkl" % arrow.get(self.start).format(file_format))
    def run(self):
        date_str = arrow.get(self.start).format('YYYY-MM-DD HH:mm:ss')
        df_trans = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC", flag=1, start=date_str,data_field='TRAS_BEGIN_DTIME')
        cols = ['ID','PATIENT_ID','TRAS_BEGIN_DTIME','BLD_TYPE_NAME','REAL_INPUT_UNIT','BLD_NO']
        df_trans = df_trans[cols]
        df_trans.rename(columns={'ID':'UPDATE_KEY'},inplace=True)
        df_trans.to_pickle(self.output().path)

class DataFetcherInHosInfo(BaseFetcher):
    #提取入院表的全部数据
    def output(self):
        return luigi.LocalTarget("GLB_IN_HOS_INFO.pkl")
    def run(self):
        df_in = BaseFetcher().fetch_data(table="GLB_IN_HOS_INFO", flag=0 )
        cols = ['PATIENT_ID','INHOS_TIMES','INHOS_DTIME','INHOS_DEPT_CODE']
        df_in = df_in[cols]
        utc_times = pd.to_datetime(df_in['INHOS_DTIME'].tolist(), errors='ignore')
        utc_times = utc_times.tz_localize('utc')
        df_in['INHOS_DTIME'] = utc_times.tz_convert('Asia/Shanghai')
        df_in.to_pickle(self.output().path)
        
class DataFetcherSend(BaseFetcher):
    start = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_SEND_REC_%s.pkl" % arrow.get(self.start).format(file_format))
    def run(self):
        date_str = arrow.get(self.start).format('YYYY-MM-DD HH:mm:ss')       
        df_send = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", flag=2, start=date_str,data_field='BLD_SEND_DTIME')
        cols = ['BLD_NO','APPLY_NO']    # APPLY_NO与申血表关联，BLD_NO与用血表关联,发血表从前1个月开始
        df_send = df_send[cols]
        df_send.to_pickle(self.output().path)
        
class DataFetcherApp(BaseFetcher):
    start = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.start).format(file_format))
    def run(self):
        date_str = arrow.get(self.start).format('YYYY-MM-DD HH:mm:ss')
        df_app = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC", flag=2, start=date_str,data_field='APPLY_DTIME')
        cols = ['APPLY_NO','APPLY_DEP']    #申血表从前1个月开始
        df_app = df_app[cols]
        df_app.to_pickle(self.output().path)
                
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
        



class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_%s.pkl" % arrow.get(self.date).format(file_format))
    def requires(self):
        return [
            DataFetcherSend(self.date),
            DataFetcherApp(self.date),
            DataFetcherDept(),
            DataFetcherInHosInfo(),
            DataFetcherTrans(self.date)
        ]
    def run(self):
        #拿到以上四个数据集放入hist_df_dict中
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
        if len(hist_df_dict['TRF_BLD_TRANS_REC']) < 1:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        
        def merge_filter_group(t_left, t_right, start_var, ms_var, grp_key, left_cols=None, right_cols=None, how='left', left_on=None, right_on=None):
            def get_first(df, start_var, ms_var, grp_key):
                df_filter = df.loc[(df[start_var] < df[ms_var])]
                if df_filter.empty:
                    if df.empty:
                        return pd.DataFrame()
                    df_filter = df.head(1).copy()
                    df_filter[grp_key] = np.NaN
                    return df_filter
                df_first = df_filter.sort_values([grp_key,start_var],ascending=False).set_index(grp_key).groupby(grp_key).first().reset_index()
                return df_first
            if left_cols:
                t_left = t_left[left_cols]
            if right_cols:
                t_right = t_right[right_cols]
            df = pd.merge(t_left, t_right, left_on=left_on, right_on=right_on, how=how)
            df_one = get_first(df, start_var, ms_var, grp_key)
            not_in_left = list( set(df_one.columns) - set(t_left.columns))
            not_in_left.append(grp_key)
            return pd.merge(t_left, df_one[not_in_left], on=grp_key, how=how)

        df_m_info = merge_filter_group(
            hist_df_dict['TRF_BLD_TRANS_REC'],
            hist_df_dict['GLB_IN_HOS_INFO'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='INHOS_DTIME',
            ms_var='TRAS_BEGIN_DTIME',
            grp_key='UPDATE_KEY'
        )

        trans_m_send=pd.merge(df_m_info,hist_df_dict['TRF_BLD_SEND_REC'],on=['BLD_NO'],how='left')
        trans_m_app=pd.merge(trans_m_send,hist_df_dict['TRF_BLD_APP_REC'],on=['APPLY_NO'],how='left')
        trans_final=pd.merge(trans_m_app,hist_df_dict['DICT_DEPT'],left_on=['APPLY_DEP'],right_on=['DEPT_CODE'],how='left')
        trans_final['DEPT_CODE_L0']='0'

        df_dept_concat=[]
        n_dept_levs = len([col for col in trans_final.columns if col.startswith('DEPT_CODE_L')])
        for lev in range(0,n_dept_levs):
            all_sum=trans_final.groupby(f'DEPT_CODE_L{lev}').agg({'REAL_INPUT_UNIT':'sum'}).rename(columns={'REAL_INPUT_UNIT':'TRF_QB_SUM'}).reset_index()
            #如果次数inhos_times为空的，则记为1次
            all_num=trans_final.drop_duplicates([f'DEPT_CODE_L{lev}','PATIENT_ID','INHOS_TIMES']).groupby([f'DEPT_CODE_L{lev}']).agg({'REAL_INPUT_UNIT':'count'}).rename(columns={'REAL_INPUT_UNIT':'TRF_QB_SUM_NUM'}).reset_index()
            dept_all=pd.merge(all_sum,all_num,on=[f'DEPT_CODE_L{lev}'])
            df_five_sum_group=trans_final.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'REAL_INPUT_UNIT':'sum'}).reset_index()
            df_five_sum=df_five_sum_group.pivot_table('REAL_INPUT_UNIT', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            df_five_num_group=trans_final.drop_duplicates([f'DEPT_CODE_L{lev}','PATIENT_ID','INHOS_TIMES','BLD_TYPE_NAME']).groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'REAL_INPUT_UNIT':'count'}).reset_index()
            df_five_num=df_five_num_group.pivot_table('REAL_INPUT_UNIT', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
            cols=['红细胞','血浆','冷沉淀','全血','血小板']
            for col in cols:
                if col not in df_five_sum.columns:
                    df_five_sum[col]=0.0   
                if col not in df_five_num.columns:
                    df_five_num[col]=0
            df_five_sum.rename(columns={'红细胞':'TRF_QB_CF_HXB','血浆':'TRF_QB_CF_XJ', '血小板':'TRF_QB_CF_XXB','全血':'TRF_QB_CF_QX','冷沉淀':'TRF_QB_CF_LCD'}, inplace=True)
            df_five_num.rename(columns={'红细胞':'TRF_QB_CF_HXB_NUM','血浆':'TRF_QB_CF_XJ_NUM', '血小板':'TRF_QB_CF_XXB_NUM','全血':'TRF_QB_CF_QX_NUM','冷沉淀':'TRF_QB_CF_LCD_NUM'}, inplace=True)
            df_five_sum.columns = ["".join(x) for x in df_five_sum.columns.ravel()]      
            df_five_num.columns = ["".join(x) for x in df_five_num.columns.ravel()]   
            dept_five=pd.merge(df_five_sum,df_five_num,on=[f'DEPT_CODE_L{lev}'])
            df_result=pd.merge(dept_all, dept_five, on= f'DEPT_CODE_L{lev}', how='left')
            df_result.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'},inplace=True)
            if len(df_result)>0:
                df_dept_concat.append(df_result)
        df_bld_all= pd.concat(df_dept_concat).reset_index(drop=True)
        df_final=pd.merge(df_bld_all,hist_df_dict['DICT_DEPT'][['DEPT_CODE','DEPT_NAME']],on=['DEPT_CODE'],how='left')
        df_final.loc[df_final['DEPT_CODE']=='0','DEPT_NAME']='全院'
        df_final=df_final.fillna(0)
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
        df_final['_id'] = df_final['dt_data_str'] + '_' + df_final['DEPT_CODE']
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
    doc_type = 'dept_pat_trans_month' if is_month_mode else 'dept_pat_trans_day'
    host = es_host
    port = es_port
    def requires(self):
        return DataToJson(self.start, self.stop)
		
if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module dp_ass_op DoctorToJson --local-scheduler --start 2017-01-01 --stop 2017-08-31