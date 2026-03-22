import datetime
import base64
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
    def fetch_data(self, table, flag, start=None, before=31*24, after=10*24,
                   is_debug=False,data_field=None):
        #设定时间：如果按天则为1天，按月则为1月
        shift_dict = {"months": 1} if is_month_mode else {"days": 1}
        #flag=0即为全表查询
        if flag == 0:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            sql = f"select * from {table}"
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        #flag=1即为查询某段时间某表的数据
        elif flag == 1:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            #start向后推一天/一个月作为end
            end = arrow.get(start).shift(
                                        **shift_dict
                                        ).format('YYYY-MM-DD HH:mm:ss')
            sql = f"select * from {table} \
                    where {data_field} >= '{start}' and {data_field} < '{end}'"
            print(sql)
            df = pd.read_sql(sql, conn)
            return df
        #flag=2即为查询某段时间在向前几天和向后几天某表的数据，这里要根据实际业务具体指定
        elif flag == 2:
            engine = create_engine(url_mysql, echo=is_debug)
            conn = engine.connect()
            end = arrow.get(start).shift(
                                        **shift_dict
                                        ).shift(
                                                hours=after
                                                ).format('YYYY-MM-DD HH:mm:ss')
            start = arrow.get(start).shift(
                                            hours=(0-before)
                                            ).format('YYYY-MM-DD HH:mm:ss')
            sql = f"select * from {table} \
                    where {data_field} >= '{start}' and {data_field} < '{end}'"
            print(sql)
            df = pd.read_sql(sql, conn)
            if len(df) <1: 
                #这里再取一条数据，防止根据以上sql筛选无数据而输出空的df
                sql_get_one = f"SELECT * FROM {table} \
                                ORDER BY {data_field} limit 1"
                df_one = pd.read_sql(sql_get_one, conn)
                df = pd.concat([df_one,df])
            return df
        else:
            print("Error! input a wrong param.")
            sys.exit(1)


class DataFetcherAntscr(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                f"APP_LAB_ANT_SCR_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_ANT_SCR", flag=1,
                                        start=date_str,
                                        data_field='DATA_DTIME')
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'RESULT', 'RESULT_I', 'RESULT_II',
                'RESULT_III', 'REPORT_NO']
        df_loc = df.loc[:, cols]
        df_loc['UPDATE_KEY'] = df_loc['PATIENT_ID']
        df_loc.to_pickle(self.output().path)


class DataFetcherLabresult(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                f"GLB_LAB_RESULT_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_LAB_RESULT", flag=1,
                                        start=date_str,
                                        data_field='REPORT_DTIME')
        cols = ['PATIENT_ID','REPORT_NO', 'APPLY_DEP', 'APPLY_DEP_NAME',
                'REPORT_DTIME']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)
        

class DataFetcherInhosinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
            f"GLB_IN_HOS_INFO_{arrow.get(self.date).format(file_format)}.pkl"
                                )
        
    def requires(self):
        return DataFetcherAntscr(self.date)
    
    def run(self):
        re_str = f'APP_LAB_ANT_SCR_{arrow.get(self.date).format(file_format)}.pkl'
        df_name = self.input().path.replace(re_str, '')
        df_name = df_name.replace('.pkl', '')
        data_df = pd.read_pickle(self.input().path)
        pid_list = data_df['PATIENT_ID'].tolist()
        pid_tuple = tuple(set(pid_list))
        sql_inhos_info = f"select * from GLB_IN_HOS_INFO \
                        where PATIENT_ID in {pid_tuple}"
        conn = create_engine(url_mysql)
        df = pd.read_sql(sql_inhos_info,conn)
        conn.dispose()
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'INHOS_DIAG_NAME', 'INHOS_DEPT_CODE']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)


class DataFetcherBaseinfo(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_BASE_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE', 'BLD_GROUP_CODE',
                'DATA_DTIME']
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
        mat = df_org[[col for col in df_org.columns 
                              if col.startswith('DEPT_CODE_')
                              ]].values
        df_org[[col for col in df_org.columns 
                        if col.startswith('DEPT_CODE_')
                        ]] = shift_mat(mat, lel_fl, nfills)
        mat = df_org[[col for col in df_org.columns 
                              if col.startswith('DEPT_NAME_')
                              ]].values
        df_org[[col for col in df_org.columns 
                        if col.startswith('DEPT_NAME_')
                        ]] = shift_mat(mat, lel_fl, nfills)
        df_loc = df_org.drop(['IS_COUNT', 'PID', 'LEVEL', 'ID'], axis=1)
        df_loc.to_pickle(self.output().path)    


class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                    f"dataprep_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def requires(self):
        return [
            DataFetcherAntscr(self.date),
            DataFetcherLabresult(self.date),
            DataFetcherInhosinfo(self.date),
            DataFetcherBaseinfo(),
            DataFetcherDept()
                ]

    def run(self):
        hist_df_dict = {}
        re_str = f'_{arrow.get(self.date).format(file_format)}.pkl'
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df

        ant_scr_df = hist_df_dict['APP_LAB_ANT_SCR']
        #标记抗筛阳性结果为阳性的患者
        ant_scr_df['IS_POSITIVE'] = 0
        ant_scr_df.loc[ant_scr_df['RESULT'] == '阳性','IS_POSITIVE'] = 1
        ant_scr_df.loc[ant_scr_df['RESULT_I'] == '阳性','IS_POSITIVE'] = 1
        ant_scr_df.loc[ant_scr_df['RESULT_II'] == '阳性','IS_POSITIVE'] = 1
        ant_scr_df.loc[ant_scr_df['RESULT_III'] == '阳性','IS_POSITIVE'] = 1
        #关联入院信息表 --- 获取入院诊断信息
        merge_antscr_inhos_df = pd.merge(
                                        ant_scr_df,
                                        hist_df_dict['GLB_IN_HOS_INFO'],
                                        on=['PATIENT_ID','INHOS_TIMES'],
                                        how = 'left'
                                    )
        
        
        print('关联入院信息表')
        #关联基本信息表 --- 获取血型,性别信息
        merge_base_df = pd.merge(
                                    merge_antscr_inhos_df,
                                    hist_df_dict['GLB_BASE_INFO'],
                                    on = ['PATIENT_ID','INHOS_TIMES'],
                                    how = 'left')
        #关联实验室检验主表 --- 获取检验时间信息
        final_df = pd.merge(
                                merge_base_df,
                                hist_df_dict['GLB_LAB_RESULT'],
                                on = ['PATIENT_ID','REPORT_NO'],
                                how = 'left')
        #关联科室字典表
        df_op_dept=pd.merge(final_df,hist_df_dict['DICT_DEPT'],
                            left_on=['INHOS_DEPT_CODE'],right_on=['DEPT_CODE'],
                            how='left')


        #设置默认值
        default_values = {
            'SEX_CODE': 0,
            'BLD_GROUP_CODE':5
        }
        df_final = df_op_dept.fillna(value=default_values)
        df_final['SEX_CODE'] = df_final['SEX_CODE'].astype('int')
        df_final['BLD_GROUP_CODE'] = df_final['BLD_GROUP_CODE'].astype('int')
        df_final['SEX_NAME'] = df_final[
                                        'SEX_CODE'
                                        ].replace([1, 2, 0], ['男', '女', '未知'])
        df_final['BLD_GROUP_NAME'] = df_final[
                                        'BLD_GROUP_CODE'
                                        ].replace(
                                    [1, 2, 3, 4, 5], ['A', 'B', 'O', 'AB', '未知']
                                                    )
        df_final.loc[
                df_final.RESULT.isnull(),'RESULT'
                ] = df_final[df_final.RESULT.isna()]['RESULT_I']
        df_final.loc[
                df_final.RESULT.isnull(),'RESULT'
                ] = df_final[df_final.RESULT.isna()]['RESULT_II']
        df_final.loc[
                df_final.RESULT.isnull(),'RESULT'
                ] = df_final[df_final.RESULT.isna()]['RESULT_III']
        df_final = df_final.drop(['INHOS_TIMES','RESULT_I','RESULT_II',
                                  'RESULT_III','REPORT_NO','INHOS_DEPT_CODE',
                                  'SEX_CODE','BLD_GROUP_CODE','DATA_DTIME',
                                  'APPLY_DEP','APPLY_DEP_NAME',
                                  'BLD_GROUP_NAME'], axis=1)
        df_final = df_final.rename(columns={
                                            'RESULT':'ANT_SCR_RESULT',
                                            'DEPT_CODE':'INHOS_DEPT_CODE',
                                            'DEPT_NAME':'INHOS_DEPT_NAME'
                                            })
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
class AntscrInfoTotal(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                    f"ass_antscrinfo_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def requires(self):
        return Dataprep(self.date)
    def run(self):
        df_result = pd.read_pickle(self.input().path)
        if len(df_result) ==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return
        #add columns datetime as type is timestamp
        dt_data = arrow.get(self.date, tz.gettz('Asia/Shanghai')).date()
        dt_data_str = dt_data.strftime('%Y%m') \
                                if is_month_mode else dt_data.strftime('%Y%m%d')
        df_result['dt_data'] = dt_data
        df_result['dt_data_str'] = dt_data_str
        dt_now = arrow.now().date()
        dt_now_str = dt_now.strftime('%Y%m%d')
        df_result['dt_now'] = dt_now
        df_result['dt_now_str'] = dt_now_str
        df_result['REPORT_DTIME_STR'] = df_result[
                'REPORT_DTIME'
                ].map(
                        lambda x : x.strftime('%Y-%m-%d %H:%M:%S')
                        )
        def time_convert_utc(ser):
            utc_times = pd.to_datetime(ser.tolist(), errors='coerce', utc=False)
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            return utc_times
        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        df_result = df_result.rename(columns={'UPDATE_KEY': '_id'})
        df_result.to_pickle(self.output().path)

class AntscrInfoConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(f"ass_antscrinfo_{arrow.get(self.start).format(file_format)}_to_{arrow.get(self.stop).format(file_format)}.pkl")
    def requires(self):
        start = arrow.get(self.start).date()
        stop = arrow.get(self.stop).date()
        dates = []
        if is_month_mode:
            while start <= stop:
                start =  datetime.date(start.year,start.month, 1)
                dates.append(start)
                start = datetime.date(start.year + start.month // 12, 
                                      1 + start.month % 12, 1)
        else:
            while start <= stop:
                dates.append(start)
                start = start + datetime.timedelta(days=1)
        return [AntscrInfoTotal(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) >0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
      
    
class AntscrInfoToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(f"ass_antscrinfo_{arrow.get(self.start).format(file_format)}_to_{arrow.get(self.stop).format(file_format)}.json")
    def requires(self):
        return AntscrInfoConcat(self.start, self.stop)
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

class InsertAntscrInfo(CopyToIndex):
    start = luigi.DateParameter(default=(datetime.date.today() 
                                            - datetime.timedelta(days=1)))
    stop = luigi.DateParameter(default=(datetime.date.today() 
                                            - datetime.timedelta(days=1)))
    index = 'bld_bigscreen'
    doc_type = 'antscr_info'
    host = es_host
    port = es_port
    def requires(self):
        return AntscrInfoToJson(self.start, self.stop)


if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module ass_wmd_antscr_test InsertAntscrInfo --local-scheduler --start 2017-01-01 --stop 2017-08-31
