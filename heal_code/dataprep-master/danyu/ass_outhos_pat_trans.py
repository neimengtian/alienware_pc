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
is_month_mode = True
#日期的格式定义
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'

# 出院患者用血统计整合,只跑月的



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


#获取出院表
class DataFetcherOUTHOS(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_OUT_HOS_INFO_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OUT_HOS_INFO", flag=1, start=date_str,data_field='OUTHOS_DTIME')
        cols = ['PATIENT_ID','INHOS_TIMES','INHOS_DTIME','OUTHOS_DTIME','OUTHOS_DEPT_CODE']
        df_loc = df.loc[:, cols]
        df_loc['UPDATE_KEY']=df_loc.index
        df_loc.to_pickle(self.output().path)

#前91天
class DataFetcherShuxue(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_TRANS_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC", flag=2, start=date_str,before=93*24,data_field='TRAS_BEGIN_DTIME')
        cols = ['PATIENT_ID','BLD_TYPE_NAME' ,'TRAS_BEGIN_DTIME','REAL_INPUT_UNIT']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)


#获取科室字典表，且根据PID情况与科室级别，将科室字典表拉横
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
            DataFetcherOUTHOS(self.date),
            DataFetcherShuxue(self.date),
            DataFetcherDept()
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
        try:    
            '''
            通过卡时间，得到过滤的输血表，剔除不在出院患者中的患者输血记录
            '''
            #出院表与输血表关联
            df_out_merge_send=pd.merge(hist_df_dict['GLB_OUT_HOS_INFO'],hist_df_dict['TRF_BLD_TRANS_REC'],on=['PATIENT_ID'],how='left')
            #取输血时间在入院时间与出院时间之间得记录
            df_filter = df_out_merge_send.loc[(df_out_merge_send['INHOS_DTIME'] < df_out_merge_send['TRAS_BEGIN_DTIME']) & (df_out_merge_send['TRAS_BEGIN_DTIME'] < df_out_merge_send['OUTHOS_DTIME'])]
            save_cols=list(set(df_filter.columns) - set(hist_df_dict['GLB_OUT_HOS_INFO'].columns))
            save_cols.append('UPDATE_KEY')
            df_filter=df_filter[save_cols]

            #出院表与输血表关联，会1对多
            df_merge_trans=pd.merge(hist_df_dict['GLB_OUT_HOS_INFO'],df_filter,on=['UPDATE_KEY'],how='left')
            #再和科室字典表左关联 
            df= pd.merge(df_merge_trans,hist_df_dict['DICT_DEPT'],left_on='OUTHOS_DEPT_CODE',right_on ='DEPT_CODE',how='left')
            df['DEPT_CODE_L0'] = '0'

            df_dept_concat=[]
            n_dept_levs = len([col for col in df.columns if col.startswith('DEPT_CODE_L')])
            for lev in range(0,n_dept_levs):
                #五种血液类型全部的用量及次数
                df_sum = df.groupby(f'DEPT_CODE_L{lev}').agg({'REAL_INPUT_UNIT':'sum'}).rename(columns={'REAL_INPUT_UNIT':'TRF_QB_SUM'}).reset_index()
                df_num = df[[f'DEPT_CODE_L{lev}','UPDATE_KEY']].drop_duplicates().groupby([f'DEPT_CODE_L{lev}']).agg({'UPDATE_KEY':'count'}).rename(columns={'UPDATE_KEY':'PATIENT_NUM'}).reset_index()
                df_all=pd.merge(df_sum, df_num, on= f'DEPT_CODE_L{lev}', how='left')
                #全部成分用量（人数使用科室下的全部人数，上步已求）
                df_five_sum_group = df.groupby([f'DEPT_CODE_L{lev}','BLD_TYPE_NAME']).agg({'REAL_INPUT_UNIT':'sum'}).reset_index()
                df_five_sum = df_five_sum_group.pivot_table('REAL_INPUT_UNIT', [f'DEPT_CODE_L{lev}'], 'BLD_TYPE_NAME').reset_index()
                cols=['红细胞','血浆','冷沉淀','全血','血小板']
                for col in cols:
                    if col not in df_five_sum.columns:
                        df_five_sum[col]=0.0   
                df_five_sum.rename(columns={'红细胞':'TRF_QB_CF_HXB','血浆':'TRF_QB_CF_XJ', '血小板':'TRF_QB_CF_XXB','全血':'TRF_QB_CF_QX','冷沉淀':'TRF_QB_CF_LCD'}, inplace=True)
                df_five_sum.columns = ["".join(x) for x in df_five_sum.columns.ravel()]
                df_result=pd.merge(df_all, df_five_sum, on= f'DEPT_CODE_L{lev}', how='left')
                df_result.rename(columns={f'DEPT_CODE_L{lev}':'DEPT_CODE'},inplace=True)
                if len(df_result) >0:
                    df_dept_concat.append(df_result)
            df_bld= pd.concat(df_dept_concat)
            df_bld = df_bld.reset_index(drop=True).fillna(0)
            df_final = pd.merge(df_bld,hist_df_dict['DICT_DEPT'][['DEPT_CODE','DEPT_NAME']],on ='DEPT_CODE',how='left')
            df_final.loc[(df_final['DEPT_CODE']=='0') ,'DEPT_NAME'] = '全院'
            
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
            gc.collect() #释放内存
        except:
            print('The program has someting wrong!')
            df_final = pd.DataFrame()
        finally:
            df_final.to_pickle(self.output().path)
            gc.collect() #释放内存

class DataConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ass_outhos_pat_trans_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return luigi.LocalTarget("ass_outhos_pat_trans_{}_to_{}.json".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
    doc_type = 'dept_pat_out_month' if is_month_mode else 'dept_pat_out_day'
    host = es_host
    port = es_port
    def requires(self):
        return DataToJson(self.start, self.stop)
		
		
if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module dp_ass_op DoctorToJson --local-scheduler --start 2017-01-01 --stop 2017-08-31