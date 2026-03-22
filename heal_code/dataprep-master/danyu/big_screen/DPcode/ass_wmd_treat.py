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


class DataFetcherBldtrans(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                f"TRF_BLD_TRANS_REC_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_TRANS_REC", flag=1,
                                        start=date_str,
                                        data_field='TRAS_BEGIN_DTIME')
        cols = ['ID', 'PATIENT_ID', 'INHOS_TIMES', 'BLD_NO', 'BLD_TYPE_NAME',
                'TRAS_BEGIN_DTIME', 'TRAS_END_DTIME']
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={
                'ID': 'UPDATE_KEY',
                'TRAS_BEGIN_DTIME':'TRANS_BEGIN_DTIME',
                'TRAS_END_DTIME':'TRANS_END_DTIME'
                }, inplace=True)
        df_loc.to_pickle(self.output().path)


class DataFetcherInhosinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
            f"GLB_IN_HOS_INFO_{arrow.get(self.date).format(file_format)}.pkl"
                                )
        
    def requires(self):
        return DataFetcherBldtrans(self.date)
    
    def run(self):
        re_str = f'TRF_BLD_TRANS_REC_{arrow.get(self.date).format(file_format)}.pkl'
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
        

class DataFetcherBldroutine(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
        f"APP_LAB_BLD_ROUTINE_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_ROUTINE", flag=2,
                                        start=date_str,data_field='REPORT_DTIME')
        cols = ['PATIENT_ID', 'REPORT_DTIME', 'LAB_WBC', 'LAB_PLT', 'LAB_RBC',
                'LAB_HB', 'LAB_HCT', 'LAB_N', 'LAB_RET', 'LAB_EOS', 'LAB_RWD',
                'INHOS_TIMES']
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={'REPORT_DTIME': 'BLDROU_REPORT_DTIME'}, inplace=True)
        df_loc.to_pickle(self.output().path)
        
        
class DataFetcherBldcoagulation(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
        f"APP_LAB_BLD_COAGULATION_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_BLD_COAGULATION", flag=2,
                                        start=date_str,data_field='REPORT_DTIME')
        cols = ['PATIENT_ID', 'REPORT_DTIME', 'LAB_PT', 'LAB_APTT', 'LAB_INR',
                'LAB_FBG', 'LAB_D_DIMER', 'LAB_TT', 'LAB_BPC', 'INHOS_TIMES']
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={'REPORT_DTIME': 'BLDCOA_REPORT_DTIME'}, inplace=True)
        df_loc.to_pickle(self.output().path)
        
        
class DataFetcherFlesh(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                f"APP_LAB_FLESH_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="APP_LAB_FLESH", flag=2,
                                        start=date_str,data_field='REPORT_DTIME')
        cols = ['PATIENT_ID', 'REPORT_DTIME', 'LAB_SAO2', 'LAB_CAO2', 'LAB_CTHB',
                'LAB_HBO2', 'LAB_COHB', 'INHOS_TIMES']
        df_loc = df.loc[:, cols]
        df_loc.rename(columns={'REPORT_DTIME': 'FLESH_REPORT_DTIME'}, inplace=True)
        df_loc.to_pickle(self.output().path)


class DataFetcherBaseinfo(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_BASE_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_NAME',
                'BLD_GROUP_NAME', 'DATA_DTIME']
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
        

class DataFetcherOpinfo(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                f"GLB_OP_INFO_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="GLB_OP_INFO", flag=1,
                                        start=date_str,data_field='OP_DTIME')
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'OP_DTIME', 'OP_BEGIN_DTIME',
                'OP_END_DTIME']
        df_loc = df.loc[:, cols]
        df_loc.to_pickle(self.output().path)


class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                    f"dataprep_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def requires(self):
        return [
            DataFetcherOpinfo(self.date),
            DataFetcherBldtrans(self.date),
            DataFetcherInhosinfo(self.date),
            DataFetcherBldroutine(self.date),
            DataFetcherBldcoagulation(self.date),
            DataFetcherFlesh(self.date),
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

        #获取配置信息，存为字典形式
        df_op_info = hist_df_dict['GLB_OP_INFO']

        #定义手术期间： 
        #trans_start:手术期间的开始时间，应该是 手术时间-m小时
        #trans_end:手术期间的结束时间，应该是手术时间+n小时或手术结束时候+n小时
        df_op_info['trans_start'] = (df_op_info['OP_DTIME'] 
                                    - datetime.timedelta(hours=1))
        df_op_info['trans_end'] = ''
        df_op_info.loc[df_op_info['OP_END_DTIME'].notnull(),'trans_end'] \
                = df_op_info['OP_END_DTIME']
        df_op_info.loc[df_op_info['OP_END_DTIME'].isnull(),'trans_end'] \
                = df_op_info['OP_DTIME'] + datetime.timedelta(hours=10)


        bld_trans=hist_df_dict['TRF_BLD_TRANS_REC']
        trans_hxb_qx=bld_trans.loc[
                                    (bld_trans.BLD_TYPE_NAME == "红细胞") 
                                        | (bld_trans.BLD_TYPE_NAME == "全血")
                                ]

        #调整术后时间：（这里的输血指输的红细胞或者全血）
        #术后开始时间： 手术期间输血过血，且这次输血时间是在之前定义的术后开始时间之后的，则将术后开始时间调整为手术期间最后一次输血的输血时间
        #术后结束时间：术后开始时间到术后结束时间范围内有过输血的，则将术后结束时间调整为该范围内的第一次输血时间
        print('调整术后开始及结束时间')
        #调整术后 起止时间
        # 术后开始时间
        trans_merge_op_df = pd.merge(
                                        trans_hxb_qx,
                                        df_op_info,
                                        on=['PATIENT_ID','INHOS_TIMES'],
                                        how = 'outer'
                                    )
        #添加标志位 --- 用于记录输血是否在手术期间内
        trans_merge_op_df['isin_op'] = 1
        trans_merge_op_df.loc[(trans_merge_op_df['TRANS_BEGIN_DTIME'] 
                            < trans_merge_op_df['trans_start']),'isin_op'] = 0
        trans_merge_op_df.loc[(trans_merge_op_df['TRANS_BEGIN_DTIME'] 
                            > trans_merge_op_df['trans_end']),'isin_op'] = 0
        trans_merge_op_df.loc[trans_merge_op_df['OP_DTIME'].isnull(),'isin_op'] = 0
        #对每个血袋编号基于是否在手术期间内进行排序 --- 取第一条(用于判断假如一天有两次手术,判断该次输血是否在某次手术内)
        trans_notin_op_df = trans_merge_op_df.sort_values(
                                    ['BLD_NO','isin_op'],ascending=False
                                    ).groupby(
                                            'BLD_NO'
                                            ).head(1)
        #提取治疗用血记录
        trans_notin_op_df = trans_notin_op_df[trans_notin_op_df['isin_op']==0]
        
        print('关联入院信息表')
        merge_inhos_df = pd.merge(
                                    trans_notin_op_df,
                                    hist_df_dict['GLB_IN_HOS_INFO'],
                                    on = ['PATIENT_ID','INHOS_TIMES'],
                                    how = 'left')

        print('关联基本信息表')
        df_merge_base = pd.merge(
                                    merge_inhos_df, 
                                    hist_df_dict['GLB_BASE_INFO'],
                                    on=['PATIENT_ID', 'INHOS_TIMES'], 
                                    how='left'
                                )

        print('关联血常规表')
        df_bldrou_data = pd.merge(
            df_merge_base,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            on = ['PATIENT_ID','INHOS_TIMES'],
            how = 'left'
        )
        df_bldrou_data = df_bldrou_data[df_bldrou_data['BLDROU_REPORT_DTIME'].notnull()]
        df_bldrou_be_data = df_bldrou_data[
                                df_bldrou_data['BLDROU_REPORT_DTIME']
                                < df_bldrou_data['TRANS_BEGIN_DTIME']
                                ].sort_values(
                                    ['BLD_NO','BLDROU_REPORT_DTIME'],
                                    ascending=False
                                    ).groupby('BLD_NO').first()
        add_cols = list(
                        set(df_bldrou_be_data.columns.tolist()) 
                                - set(df_merge_base.columns.tolist())
                        )
        for col in add_cols:
            df_bldrou_be_data = df_bldrou_be_data.rename(columns={col: f'BE_{col}'})

        df_bldrou_af_data = pd.merge(
            df_bldrou_be_data,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            on = ['PATIENT_ID','INHOS_TIMES'],
            how = 'left'
        )
        df_bldrou_af_data = df_bldrou_af_data[
                                df_bldrou_af_data['BLDROU_REPORT_DTIME']
                                > df_bldrou_af_data['TRANS_BEGIN_DTIME']
                                ].sort_values(
                                    ['BLD_NO','BLDROU_REPORT_DTIME']
                                    ).groupby('BLD_NO').first()
        add_cols = list(
                        set(df_bldrou_af_data.columns.tolist()) 
                                - set(df_bldrou_be_data.columns.tolist())
                        )
        for col in add_cols:
            df_bldrou_af_data = df_bldrou_af_data.rename(columns={col: f'AF_{col}'}) 
            
        
        print('关联凝血表')
        df_bldcoa_be_data = pd.merge(
            df_bldrou_af_data,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            on = ['PATIENT_ID','INHOS_TIMES'],
            how = 'left'
        )
        df_bldcoa_be_data = df_bldcoa_be_data[
                                df_bldcoa_be_data['BLDCOA_REPORT_DTIME']
                                < df_bldcoa_be_data['TRANS_BEGIN_DTIME']
                                ].sort_values(
                                    ['BLD_NO','BLDCOA_REPORT_DTIME'],
                                    ascending=False
                                    ).groupby('BLD_NO').first()
        add_cols = list(
                        set(df_bldcoa_be_data.columns.tolist()) 
                                - set(df_bldrou_af_data.columns.tolist())
                        )
        for col in add_cols:
            df_bldcoa_be_data = df_bldcoa_be_data.rename(columns={col: f'BE_{col}'})

        df_bldcoa_af_data = pd.merge(
            df_bldcoa_be_data,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            on = ['PATIENT_ID','INHOS_TIMES'],
            how = 'left'
        )
        df_bldcoa_af_data = df_bldcoa_af_data[
                                df_bldcoa_af_data['BLDCOA_REPORT_DTIME']
                                > df_bldcoa_af_data['TRANS_BEGIN_DTIME']
                                ].sort_values(
                                    ['BLD_NO','BLDCOA_REPORT_DTIME']
                                    ).groupby('BLD_NO').first()
        add_cols = list(
                        set(df_bldcoa_af_data.columns.tolist()) 
                                - set(df_bldcoa_be_data.columns.tolist())
                        )
        for col in add_cols:
            df_bldcoa_af_data = df_bldcoa_af_data.rename(columns={col: f'AF_{col}'}) 
            
            
        print('关联血气表')
        df_flesh_be_data = pd.merge(
            df_bldcoa_af_data,
            hist_df_dict['APP_LAB_FLESH'],
            on = ['PATIENT_ID','INHOS_TIMES'],
            how = 'left'
        )
        df_flesh_be_data = df_flesh_be_data[
                                df_flesh_be_data['FLESH_REPORT_DTIME']
                                < df_flesh_be_data['TRANS_BEGIN_DTIME']
                                ].sort_values(
                                    ['BLD_NO','FLESH_REPORT_DTIME'],
                                    ascending=False
                                    ).groupby('BLD_NO').first()
        add_cols = list(
                        set(df_flesh_be_data.columns.tolist()) 
                                - set(df_bldcoa_af_data.columns.tolist())
                        )
        for col in add_cols:
            df_flesh_be_data = df_flesh_be_data.rename(columns={col: f'BE_{col}'})

        df_flesh_af_data = pd.merge(
            df_flesh_be_data,
            hist_df_dict['APP_LAB_FLESH'],
            on = ['PATIENT_ID','INHOS_TIMES'],
            how = 'left'
        )
        df_flesh_af_data = df_flesh_af_data[
                                df_flesh_af_data['FLESH_REPORT_DTIME']
                                > df_flesh_af_data['TRANS_BEGIN_DTIME']
                                ].sort_values(
                                    ['BLD_NO','FLESH_REPORT_DTIME']
                                    ).groupby('BLD_NO').first()
        add_cols = list(
                        set(df_flesh_af_data.columns.tolist()) 
                                - set(df_flesh_be_data.columns.tolist())
                        )
        for col in add_cols:
            df_flesh_af_data = df_flesh_af_data.rename(columns={col: f'AF_{col}'}) 


        #关联科室字典表
        df_op_dept=pd.merge(df_flesh_af_data,hist_df_dict['DICT_DEPT'],
                            left_on=['INHOS_DEPT_CODE'],right_on=['DEPT_CODE'],
                            how='left')


        #设置默认值
        default_values = {
            'SEX_CODE': 0,
            'BLD_GROUP_CODE':5
        }
        df_final = df_op_dept.fillna(value=default_values, inplace=True)
        df_final['SEX_CODE'] = df_final['SEX_CODE'].astype('int')
        df_final['BLD_GROUP_CODE'] = df_final['BLD_GROUP_CODE'].astype('int')
        df_final['SEX_NAME'] = df_final[
                                        'SEX_CODE'
                                        ].replace([1, 2, 9], ['男', '女', '未知'])
        df_final['BLD_GROUP_NAME'] = df_final[
                                        'BLD_GROUP_CODE'
                                        ].replace(
                                    [1, 2, 3, 4, 5], ['A', 'B', 'O', 'AB', '未知']
                                                    )
        df_final = df_final.drop(['BLD_TYPE_NAME','OP_DTIME','OP_BEGIN_DTIME',
                                  'OP_END_DTIME','trans_start','trans_end',
                                  'isin_op','SEX_CODE','BLD_GROUP_CODE',
                                  'DATA_DTIME','BE_BLDROU_REPORT_DTIME',
                                  'AF_BLDROU_REPORT_DTIME','BE_BLDCOA_REPORT_DTIME',
                                  'AF_BLDCOA_REPORT_DTIME','BE_FLESH_REPORT_DTIME',
                                  'AF_FLESH_REPORT_DTIME','INHOS_DEPT_CODE'],axis=1)
        df_final = df_final.rename(columns={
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
class TreatInfoTotal(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
                    f"ass_wmd_treatinfo_{arrow.get(self.date).format(file_format)}.pkl"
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
        df_result['TRANS_BEGIN_DTIME_STR'] = df_result[
                'TRANS_BEGIN_DTIME'
                ].map(
                        lambda x : x.strftime('%Y-%m-%d %H:%M:%S')
                        )
        df_result.loc[
                df_result['TRANS_END_DTIME'].isnull(),'TRANS_END_DTIME'
                ] = df_result.loc[
                        df_result['TRANS_END_DTIME'].isnull(),'TRANS_BEGIN_DTIME']
        df_result['TRANS_END_DTIME_STR'] = df_result[
                'TRANS_END_DTIME'
                ].map(
                        lambda x : x.strftime('%Y-%m-%d %H:%M:%S')
                        )
        def time_convert_utc(ser):
            utc_times = pd.to_datetime(ser.tolist(), errors='coerce', utc=False)
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            return utc_times
        df_result['dt_data'] = time_convert_utc(df_result['dt_data'])
        df_result['dt_now'] = time_convert_utc(df_result['dt_now'])
        df_result['UPDATE_KEY'] = df_result['dt_now_str'].astype(str) \
                                    + '_' \
                                    + df_result['BLD_NO'].astype(str)
        df_result = df_result.rename(columns={'UPDATE_KEY': '_id'})
        df_result = df_result.drop('BLD_NO',axis=1)
        df_result.to_pickle(self.output().path)

class TreatInfoConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(f"ass_wmd_treatinfo_{arrow.get(self.start).format(file_format)}_to_{arrow.get(self.stop).format(file_format)}.pkl")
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
        return [TreatInfoTotal(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df) >0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)
      
    
class TreatInfoToJson(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(f"ass_wmd_treatinfo_{arrow.get(self.start).format(file_format)}_to_{arrow.get(self.stop).format(file_format)}.json")
    def requires(self):
        return TreatInfoConcat(self.start, self.stop)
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

class InsertTreatInfo(CopyToIndex):
    start = luigi.DateParameter(default=(datetime.date.today() 
                                            - datetime.timedelta(days=1)))
    stop = luigi.DateParameter(default=(datetime.date.today() 
                                            - datetime.timedelta(days=1)))
    index = 'bld_bigscreen'
    doc_type = 'treat_info'
    host = es_host
    port = es_port
    def requires(self):
        return TreatInfoToJson(self.start, self.stop)


if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module dp_ass_op DoctorToJson --local-scheduler --start 2017-01-01 --stop 2017-08-31
