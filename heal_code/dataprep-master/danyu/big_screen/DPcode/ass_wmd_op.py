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
        cols = ['ID', 'PATIENT_ID', 'INHOS_TIMES', 'OP_RECORD_NO','OP_DTIME',
                'OP_DOCT_DEPT_CODE', 'PRE_DIAG_NAME', 'PRE_DIAG_CODE',
                'OP_NAME', 'OP_CODE', 'OP_BEGIN_DTIME', 'OP_END_DTIME']
        df_loc = df.loc[:, cols]
        df_loc = df_loc.rename(columns={
                                'ID': 'UPDATE_KEY',
                                'OP_DOCT_DEPT_CODE':'OP_DEPT_CODE'
                                })
        df_loc.to_pickle(self.output().path)


class DataFetcherBldsend(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(
            f"TRF_BLD_SEND_REC_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def run(self):
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_SEND_REC", flag=2,
                                        start=date_str,data_field='BLD_SEND_DTIME')
        cols = ['ID', 'PATIENT_ID', 'BLD_NO', 'APPLY_NO', 'BLD_SEND_NO',
                'BLD_INUSE', 'BLD_TYPE_NAME', 'BLD_UNIT', 'BLD_SEND_DTIME']
        df_loc = df.loc[:, cols]
        df_loc['ID']=df_loc['ID'].astype('str')
        df_loc = df_loc.loc[df_loc['BLD_SEND_NO'].notna()]
        df_clean = df_loc.reset_index().drop(['index'], axis=1)
        df_clean = df_clean.rename(columns={'BLD_INUSE':'SEND_BLD_INUSE'})
        df_clean.to_pickle(self.output().path)
        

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
                'LAB_HB', 'LAB_HCT', 'LAB_N', 'LAB_RET', 'LAB_EOS', 'LAB_RWD']
        df_loc = df.loc[:, cols]
        df_loc = df_loc.rename(columns={'REPORT_DTIME': 'BLDROU_REPORT_DTIME'})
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
                'LAB_FBG', 'LAB_D_DIMER', 'LAB_TT', 'LAB_BPC']
        df_loc = df.loc[:, cols]
        df_loc = df_loc.rename(columns={'REPORT_DTIME': 'BLDCOA_REPORT_DTIME'})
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
                'LAB_HBO2', 'LAB_COHB']
        df_loc = df.loc[:, cols]
        df_loc = df_loc.rename(columns={'REPORT_DTIME': 'FLESH_REPORT_DTIME'})
        df_loc.to_pickle(self.output().path)


class DataFetcherBaseinfo(BaseFetcher):
    def output(self):
        return luigi.LocalTarget("GLB_BASE_INFO.pkl")
    def run(self):
        df = BaseFetcher().fetch_data(table="GLB_BASE_INFO", flag=0)
        cols = ['PATIENT_ID', 'INHOS_TIMES', 'SEX_CODE',
                'BLD_GROUP_CODE', 'DATA_DTIME']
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
        return luigi.LocalTarget(
                    f"dataprep_{arrow.get(self.date).format(file_format)}.pkl"
                                )
    def requires(self):
        return [
            DataFetcherOpinfo(self.date),
            DataFetcherBldsend(self.date),
            DataFetcherBldroutine(self.date),
            DataFetcherBldcoagulation(self.date),
            DataFetcherFlesh(self.date),
            DataFetcherBaseinfo(),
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
  
        def merge_filter_group(t_left, t_right, start_var, end_var, ms_var,
                               grp_key, left_cols=None, right_cols=None,
                               how='left', left_on=None, right_on=None,
                               sort_asc=False):
            def get_first(df, start_var, end_var, ms_var, grp_key, sort_asc):
                df_filter = df.loc[
                        (df[start_var] < df[ms_var]) & (df[ms_var] < df[end_var])
                                    ]
                if df_filter.empty:
                    if df.empty:
                        return pd.DataFrame()
                    df_filter = df.head(1).copy()
                    df_filter[grp_key] = np.NaN
                    return df_filter
                df_fill = df_filter.sort_values(
                        [grp_key,ms_var],ascending=sort_asc
                        ).set_index(
                                grp_key
                                ).groupby(
                                        grp_key
                                        ).transform(
                                    lambda x: x.fillna(method='bfill', axis=0
                                                       ))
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
            dic[hist_df_dict['DP_CONFIG'].loc[row]['TYPE_NAME']]\
                = hist_df_dict['DP_CONFIG'].loc[row]['TAG']  

        df_op_info = hist_df_dict['GLB_OP_INFO']

        #定义术后期间：
        #af_op_start:术后期间的开始时间，为手术结束时间
        #af_op_end:术后期间的结束时间，为手术时间之后的92h
        df_op_info['af_op_start'] = df_op_info['OP_END_DTIME']
        df_op_info['af_op_end'  ] = (df_op_info['OP_DTIME'] 
                                    + datetime.timedelta(hours=92))

        #定义手术期间： 
        #trans_start:手术期间的开始时间，应该是 手术时间-m小时
        #trans_end:手术期间的结束时间，应该是手术时间+n小时或手术结束时候+n小时
        df_op_info['trans_start'] = (df_op_info['OP_DTIME'] 
                                    - datetime.timedelta(
                                                hours=dic['DURING_OP_START']
                                                        ))
        if dic['DURING_OP_END_CHOOSE']==1:
            df_op_info['trans_end'] = (df_op_info['OP_DTIME'] 
                                        + datetime.timedelta(
                                                    hours=dic['DURING_OP_END_1']
                                                    ))
        else:
            df_op_info['trans_end'] = (df_op_info['OP_END_DTIME'] 
                                        + datetime.timedelta(
                                                    hours=dic['DURING_OP_END_2']
                                                    ))

        #定义术前期间：
        #be_op_start:术前期间的开始时间，需根据医院情况配置，默认为手术时间前360h
        #be_op_end:术前期间的结束时间，为手术期间的开始时间
        df_op_info['be_op_start'] = (df_op_info['OP_DTIME'] 
                                        - datetime.timedelta(
                                                        hours=dic['BE_OP_START']
                                                        ))
        df_op_info['be_op_end'  ] = df_op_info['trans_start']

        #定义申请时间段
        df_op_info['apply_start'] = (df_op_info['OP_DTIME'] 
                                        - datetime.timedelta(hours=168))
        df_op_info['apply_end'] = df_op_info['trans_start']


        bld_send=hist_df_dict['TRF_BLD_SEND_REC']
        send_hxb_qx=bld_send.loc[
                                    (bld_send.BLD_TYPE_NAME == "红细胞") 
                                        | (bld_send.BLD_TYPE_NAME == "全血")
                                ]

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
        df_op_af_start.loc[
                df_op_af_start['BLD_SEND_DTIME'] > df_op_af_start['af_op_start'] ,'af_op_start'] \
            = df_op_af_start.loc[
                df_op_af_start['BLD_SEND_DTIME'] > df_op_af_start['af_op_start'] ,'BLD_SEND_DTIME'] 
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
        df_op_af_end.loc[
                df_op_af_end['BLD_SEND_DTIME'] < df_op_af_end['af_op_end'] ,'af_op_end'] \
            = df_op_af_end.loc[
                df_op_af_end['BLD_SEND_DTIME'] < df_op_af_end['af_op_end'] ,'BLD_SEND_DTIME'] 
        df_op_info = df_op_af_end[df_op_info.columns.tolist()]

        print('关联基本信息表')
        df_merge_base = pd.merge(df_op_info, hist_df_dict['GLB_BASE_INFO'],
                                 on=['PATIENT_ID', 'INHOS_TIMES'], how='left')
        df_base_info = df_merge_base.sort_values(
                ['UPDATE_KEY','DATA_DTIME'],ascending=False
                ).drop_duplicates(
                        subset='UPDATE_KEY',keep='first'
                                    ).reset_index(
                                            ).drop(['DATA_DTIME'], axis=1)


        print('关联血常规表')
        df_bldrou_be_data = merge_filter_group(
            df_base_info,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='BLDROU_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        add_cols = list(
                        set(df_bldrou_be_data.columns.tolist()) 
                                - set(df_base_info.columns.tolist())
                        )
        for col in add_cols:
            df_bldrou_be_data = df_bldrou_be_data.rename(columns={col: f'BE_{col}'})

        df_bldrou_af_data = merge_filter_group(
            df_bldrou_be_data,
            hist_df_dict['APP_LAB_BLD_ROUTINE'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='BLDROU_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(
                        set(df_bldrou_af_data.columns.tolist()) 
                                - set(df_bldrou_be_data.columns.tolist())
                        )
        for col in add_cols:
            df_bldrou_af_data = df_bldrou_af_data.rename(columns={col: f'AF_{col}'}) 
            
        
        print('关联凝血表')
        df_bldcoa_be_data = merge_filter_group(
            df_bldrou_af_data,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='BLDCOA_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        add_cols = list(
                        set(df_bldcoa_be_data.columns.tolist()) 
                                - set(df_bldrou_af_data.columns.tolist())
                        )
        for col in add_cols:
            df_bldcoa_be_data = df_bldcoa_be_data.rename(columns={col: f'BE_{col}'})

        df_bldcoa_af_data = merge_filter_group(
            df_bldcoa_be_data,
            hist_df_dict['APP_LAB_BLD_COAGULATION'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='BLDCOA_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(
                        set(df_bldcoa_af_data.columns.tolist()) 
                                - set(df_bldcoa_be_data.columns.tolist())
                        )
        for col in add_cols:
            df_bldcoa_af_data = df_bldcoa_af_data.rename(columns={col: f'AF_{col}'}) 
            
            
        print('关联血气表')
        df_flesh_be_data = merge_filter_group(
            df_bldcoa_af_data,
            hist_df_dict['APP_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='be_op_start',
            end_var='be_op_end', 
            ms_var='FLESH_REPORT_DTIME',
            grp_key='UPDATE_KEY'
        )
        add_cols = list(
                        set(df_flesh_be_data.columns.tolist()) 
                                - set(df_bldcoa_af_data.columns.tolist())
                        )
        for col in add_cols:
            df_flesh_be_data = df_flesh_be_data.rename(columns={col: f'BE_{col}'})

        df_flesh_af_data = merge_filter_group(
            df_flesh_be_data,
            hist_df_dict['APP_LAB_FLESH'],
            left_on=['PATIENT_ID'],
            right_on=['PATIENT_ID'],
            start_var='af_op_start',
            end_var='af_op_end', 
            ms_var='FLESH_REPORT_DTIME',
            grp_key='UPDATE_KEY',
            sort_asc=True
        )
        add_cols = list(
                        set(df_flesh_af_data.columns.tolist()) 
                                - set(df_flesh_be_data.columns.tolist())
                        )
        for col in add_cols:
            df_flesh_af_data = df_flesh_af_data.rename(columns={col: f'AF_{col}'}) 


        #关联科室字典表
        df_op_dept=pd.merge(df_flesh_af_data,hist_df_dict['DICT_DEPT'],
                            left_on=['OP_DEPT_CODE'],right_on=['DEPT_CODE'],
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
        df_final = df_final.drop(['index','OP_DTIME','af_op_start', 'af_op_end',
                                  'trans_start', 'trans_end', 'be_op_start',
                                  'be_op_end', 'apply_start', 'apply_end',
                                  'SEX_CODE', 'BLD_GROUP_CODE','BE_BLDROU_REPORT_DTIME',
                                  'AF_BLDROU_REPORT_DTIME','BE_BLDCOA_REPORT_DTIME',
                                  'AF_BLDCOA_REPORT_DTIME','BE_FLESH_REPORT_DTIME',
                                  'AF_FLESH_REPORT_DTIME', 'DEPT_NAME'],axis=1)
        df_final = df_final.rename(columns = {'DEPT_CODE':'OP_DEPT_CODE'})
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
    print(date)
    def output(self):
        return luigi.LocalTarget(
                    f"ass_wmd_opinfo_{arrow.get(self.date).format(file_format)}.pkl"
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
        df_result['OP_BEGIN_DTIME_STR'] = df_result[
                'OP_BEGIN_DTIME'
                ].map(
                        lambda x : x.strftime('%Y-%m-%d %H:%M:%S')
                        )
        df_result['OP_END_DTIME_STR'] = df_result[
                'OP_END_DTIME'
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
                                    + df_result['OP_RECORD_NO'].astype(str)
        df_result = df_result.rename(columns={'UPDATE_KEY': '_id'})
        df_result.to_pickle(self.output().path)

class OpinfoConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(f"ass_wmd_opinfo_{arrow.get(self.start).format(file_format)}_to_{arrow.get(self.stop).format(file_format)}.pkl")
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
        return luigi.LocalTarget(f"ass_wmd_opinfo_{arrow.get(self.start).format(file_format)}_to_{arrow.get(self.stop).format(file_format)}.json")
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
    start = luigi.DateParameter(default=(datetime.date.today() 
                                            - datetime.timedelta(days=1)))
    stop = luigi.DateParameter(default=(datetime.date.today() 
                                            - datetime.timedelta(days=1)))
    index = 'bld_bigscreen'
    doc_type = 'op_info'
    host = es_host
    port = es_port
    def requires(self):
        return OpinfoToJson(self.start, self.stop)


if __name__ == "__main__":
    luigi.run()
		
#luigi.build([OpinfoToJson(start=datetime.date(year=2019, month=1, day=9),stop=datetime.date(year=2019, month=1, day=9))], workers=1, local_scheduler=True)
# PYTHONPATH='.' luigi --module dp_ass_op DoctorToJson --local-scheduler --start 2017-01-01 --stop 2017-08-31
