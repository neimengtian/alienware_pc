import datetime
import gc
import os
import json
import pickle
import sys
import time
import arrow
import numpy as np
import pandas as pd
from dateutil import tz
from sqlalchemy import create_engine
from elasticsearch import Elasticsearch
import luigi
from luigi import six
from luigi.contrib.esindex import CopyToIndex

'''
模型效果，只按月统计
'''

ip = '192.0.190.88'
is_month_mode = True

#配置数据库
url_mysql = "mysql+mysqldb://healsci:Healsci#1606@{}:3308/persistence?charset=utf8".format(ip)
url_mysql_transfusion = "mysql+mysqldb://healsci:Healsci#1606@{}:3308/transfusion_view?charset=utf8".format(ip)

#配置ES
es_host = ip
es_port = 9200
file_format = 'YYYYMM' if is_month_mode else 'YYYYMMDD'
shift_dict = {"months": 1} if is_month_mode else {"days": 1}


class BaseFetcher(luigi.Task):
    def fetch_data(self, table, flag, column='DATA_DTIME', start=None, before=31, after=10, filter_cols='PATIENT_ID', filter_tuple=None):
        shift_dict = {"months": 1} if is_month_mode else {"days": 1}
        engine = create_engine(url_mysql)
        conn = engine.connect()
        if filter_tuple is not None:
            if len(filter_tuple)==0:
                filter_tuple = None
            elif len(filter_tuple)==1:
                filter_tuple = "('" + filter_tuple[0] + "')"
            else:
                pass
        df = pd.DataFrame()
        if flag == 0:
            #flag=0 即为全表查询
            sql = "select * from {}".format(table)
            print(sql)
            if (filter_cols != None) & (filter_tuple!= None):
                sql = "{} where {} in {} ".format(sql, filter_cols, filter_tuple)
            df = pd.read_sql(sql, conn)
        elif flag == 1:
            #flag=1即为查询某段时间某表的数据, start向后推一天/一个月作为end
            end = arrow.get(start).shift(**shift_dict).format('YYYY-MM-DD HH:mm:ss')
            sql = "select * from {} where {} >= '{}' and {} < '{}'".format(table, column, start, column, end)
            print(sql)
            if (filter_cols != None) & (filter_tuple!= None):
                sql = "{} AND {} in {} ".format(sql, filter_cols, filter_tuple)
            df = pd.read_sql(sql, conn)
        elif flag == 2:
            #flag=2即为查询某段时间在向前几天和向后几天某表的数据，这里要根据实际业务具体指定
            end = arrow.get(start).shift(**shift_dict).shift(days=after).format('YYYY-MM-DD HH:mm:ss')
            start = arrow.get(start).shift(days=(0-before)).format('YYYY-MM-DD HH:mm:ss')
            sql = "select * from {} where {} >= '{}' and {} < '{}'".format(table, column, start, column, end)
            print(sql)
            if (filter_cols != None) & (filter_tuple!= None):
                sql = "{} AND {} in {} ".format(sql, filter_cols, filter_tuple)
            df = pd.read_sql(sql, conn)
            if len(df) < 1: 
                #这里再取一条数据，防止根据以上sql筛选无数据而输出空的df
                sql_get_one = "SELECT * FROM {} ORDER BY {} limit 1".format(table, column)
                print(sql_get_one)
                df = pd.read_sql(sql_get_one, conn)
        else:
            print("Error! input a wrong param.")
        #返回df
        return df


class DataFetcherEs(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("ES_DATA_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        batch_size = 1000
        es_url = 'http://{}:{}'.format(es_host, es_port)
        es_index = 'trf_op'
        es_type = 'op_info'
        start_ts = arrow.get(self.date, tz.gettz('Asia/Shanghai')).timestamp * 1000
        stop_ts  = arrow.get(self.date, tz.gettz('Asia/Shanghai')).shift(**shift_dict).timestamp * 1000
        print('start_ts = ',start_ts , ' ,stop_ts = ',stop_ts)
        df = pd.DataFrame()
        es = Elasticsearch(es_url)
        for i in range(0,10):
            searched = es.search(
                index=es_index,
                body={"query":{"range":{"OP_DTIME":{"gte":int(start_ts),"lt":int(stop_ts)}}}},
                size=batch_size,
                from_=i*batch_size
            )
            dfa = pd.DataFrame()
            for hit in searched['hits']['hits']:
                if hit['_type'] == es_type:
                    aa = pd.DataFrame.from_dict(hit['_source'], orient='index').T
                    aa['_id'] = hit['_id']
                    dfa = dfa.append(aa)
            if len(dfa)==0:
                break
            num = dfa.shape[0] % batch_size
            df = pd.concat([df,dfa])
            if 0 < num < batch_size:
                break
        df.index = range(df.shape[0])    
        if len(df)==0:
            print('can not get data from es!')
            for key in ['OUTP_ID','INHOS_TIMES', 'TRANS_RBC', 'AF_LAB_HB']:
                df[key] = np.NaN
        else:
            df.rename(columns={'_id': 'UPDATE_KEY'}, inplace=True)
            for key in ['OP_DTIME']:
                df[key] = pd.to_datetime(df[key].tolist(),unit='ms', errors='coerce', utc=False).tz_localize('utc').tz_convert('Asia/Shanghai')
            for key in ['TRANS_RBC','APPLY_HXB']:
                df[key] = pd.to_numeric(df[key], errors='coerce')
        print('获得该月的数据总数为：', df.shape[0])
        df.to_pickle(self.output().path)
        #luigi.build([DataFetcherEs(date=datetime.date(year=2017, month=4, day=1))], workers=1, local_scheduler=True)


#预测信息表- 支持预测但不一定成功预测
class DataFetcherPredict301(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("PREDICT_FLOW_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        engine = create_engine(url_mysql_transfusion, echo=False)
        conn = engine.connect()
        end_ts   = arrow.get(self.date, tz.gettz('Asia/Shanghai')).shift(**shift_dict).timestamp * 1000
        start_ts = arrow.get(self.date, tz.gettz('Asia/Shanghai')).shift(days=-20).timestamp * 1000
        sql = 'select * from predict_flowing where create_time >= {} and create_time < {}'.format(start_ts, end_ts)
        print(sql)
        df = pd.read_sql(sql, conn)
        # 提取预测信息中申请单号存在且有预测结果的数据
        df = df.loc[(df.apply_num != '') & (df.apply_num.notna())]
        df = df[df['param'].notna()]# AI支持
        #df = df[(df['result'].str.contains('recommendResultUnit'))] #AI预测成功
        if len(df) > 0:
            def func_result(model_result_json):
                try:
                    param_dict = json.loads(param_json)
                    ser = pd.Series({param:param_dict[param] for param in param_dict.keys()})
                except:
                    ser = pd.Series({"recommendHb":np.NaN, "recommendResultUnit":np.NaN, 'loss':np.NaN})
                return ser
            df_model_result = df['result'].apply(func_result)

            def func_param(param_json):
                try:
                    param_dict = json.loads(param_json)
                    ser = pd.Series({param:param_dict[param] for param in param_dict.keys()})
                except:
                    ser = pd.Series({"opName":np.NaN, "labHb":None})
                return ser
            df_model_param = df['param'].apply(func_param)
            df_model_param = df_model_param[['opName', 'labHb']]
            df = df.merge(df_model_result, left_index=True, right_index=True)
            df = df.merge(df_model_param, left_index=True, right_index=True)
            cols = ['id', 'patient_id', 'visit_id', 'apply_num', 'apply_datetime', 'recommendHb', 'recommendResultUnit', 'param', 'result', 'opName', 'labHb']
            df_pred = df[cols]
        else:
            df_pred = df[['id', 'patient_id', 'visit_id', 'apply_num', 'apply_datetime','param', 'result']]
            for col in ['recommendHb', 'recommendResultUnit','opName', 'labHb']:
                df_pred[col] = np.NaN

        df_pred['result_classification'] = np.NaN
        df_pred.loc[(df_pred['result'].str.contains('预测核心参数缺失')),'result_classification'] = 2
        df_pred['apply_datetime'] = pd.to_datetime(df_pred['apply_datetime'].tolist(), errors='coerce',utc=False).tz_localize('Asia/Shanghai')
        df_pred.rename(columns={'recommendHb':'MODEL_HB',
                                'recommendResultUnit':'MODEL_HXB',
                                'opName':'MODEL_PARAM_OP_NAME',
                                'labHb':'MODEL_PARAM_BE_LAB_HB',
                                'result':'model_service_result'
                                },inplace = True)
        df_pred.to_pickle(self.output().path)
        #luigi.build([DataFetcherPredict301(date=datetime.date(year=2019, month=4, day=1))], workers=1, local_scheduler=True)


#预测信息表- 支持预测但不一定成功预测
class DataFetcherPredict(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("PREDICT_FLOW_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def run(self):
        engine = create_engine(url_mysql_transfusion, echo=False)
        conn = engine.connect()
        end_ts   = arrow.get(self.date, tz.gettz('Asia/Shanghai')).shift(**shift_dict).format('YYYY-MM-DD HH:mm:ss')
        start_ts = arrow.get(self.date, tz.gettz('Asia/Shanghai')).shift(days=-20).format('YYYY-MM-DD HH:mm:ss')
        sql = "select * from predict_flowing where created_time >= '{}' and created_time < '{}'".format(start_ts, end_ts)
        print(sql)
        df = pd.read_sql(sql, conn)
        # 提取预测信息中申请单号存在的数据
        df = df.loc[(df.apply_num != '') & (df.apply_num.notna())]
        df = df[df['param'].notna()]
        #'预测结果分类：0 成功、1 非试点科室、2 预测核心参数缺失、3 暂时不支持，例如血源是自体血、
        # 4 调用模型服务异常、5 调用外系统服务失败、6 缓存没有参数、7 服务处理错误',
        #df = df[(df.result_classification == 0)] #AI预测成功
        df = df[(df.result_classification != 1)&(df.result_classification != 3)] # AI支持
        if len(df) > 0:
            def func_result(model_result_json):
                try:
                    param_dict = json.loads(model_result_json)
                    ser = pd.Series({param:param_dict['ideal_hb'][param] for param in param_dict['ideal_hb'].keys()})
                    ser['loss'] = param_dict['loss']
                except:
                    ser = pd.Series({"hb":np.NaN, "transfusion_amount":np.NaN, "transfusion_unit":np.NaN, 'loss':np.NaN})
                return ser
            df_model_result = df['model_service_result'].apply(func_result)

            def func_param(param_json):
                try:
                    param_dict = json.loads(param_json)
                    ser = pd.Series({param:param_dict[param] for param in param_dict.keys()})
                except:
                    ser = pd.Series({"opName":np.NaN, "labHb":None})
                return ser
            df_model_param = df['param'].apply(func_param)
            df_model_param = df_model_param[['opName', 'labHb']]

            df = df.merge(df_model_result, left_index=True, right_index=True)
            df = df.merge(df_model_param, left_index=True, right_index=True)
            cols = ['id','patient_id','visit_id','apply_num','apply_datetime','hb','transfusion_unit','opName','labHb','param','model_service_result','result_classification']
            df_pred = df[cols]
        else:
            df_pred = df[['id', 'patient_id', 'visit_id', 'apply_num', 'apply_datetime','param', 'model_service_result','result_classification']]
            for col in ['hb', 'transfusion_unit','opName', 'labHb']:
                df_pred[col] = np.NaN

        df_pred['apply_datetime'] = pd.to_datetime(df_pred['apply_datetime'].tolist(), errors='coerce',utc=False).tz_localize('Asia/Shanghai')
        df_pred['visit_id'] = df_pred['visit_id'].astype('str')
        df_pred.rename(columns={'hb':'MODEL_HB',
                                'transfusion_unit':'MODEL_HXB',
                                'opName':'MODEL_PARAM_OP_NAME',
                                'labHb':'MODEL_PARAM_BE_LAB_HB',
                                },inplace = True)
        df_pred.to_pickle(self.output().path)
        # luigi.build([DataFetcherPredict(date=datetime.date(year=2017, month=3, day=1))], workers=1, local_scheduler=True)
        
#出院信息表
class DataFetcherChuyuan(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("GLB_OUT_HOS_INFO_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return DataFetcherEs(self.date)
    def run(self):
        df_op = pd.read_pickle(self.input().path)
        op_pat_list = tuple(df_op['PATIENT_ID'].drop_duplicates().tolist())
        df = BaseFetcher().fetch_data(table="GLB_OUT_HOS_INFO", flag=0, filter_cols='PATIENT_ID', filter_tuple=op_pat_list)
        cols = ['PATIENT_ID', 'INHOS_TIMES','INHOS_DTIME','OUTHOS_DTIME']
        df_outhosp = df.loc[:, cols]
        for key in ['INHOS_DTIME','OUTHOS_DTIME']:
            df_outhosp[key] = pd.to_datetime(df_outhosp[key].tolist(), errors='coerce', utc=False).tz_localize('Asia/Shanghai')             
        df_outhosp.to_pickle(self.output().path)


#申请总表
class DataFetcherShenxueRec(BaseFetcher):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("TRF_BLD_APP_REC_%s.pkl" % arrow.get(self.date).format(file_format))
    def requires(self):
        return DataFetcherEs(self.date)
    def run(self):
        df_op = pd.read_pickle(self.input().path)
        op_pat_list = tuple(df_op['PATIENT_ID'].drop_duplicates().tolist())
        date_str = arrow.get(self.date).format('YYYY-MM-DD HH:mm:ss')
        df = BaseFetcher().fetch_data(table="TRF_BLD_APP_REC", flag=2, start=date_str, filter_cols='PATIENT_ID', filter_tuple=op_pat_list)
        df_rec = df[(df['APPLY_GATHER_DTIME'].notna()) & (df['APPLY_GATHER_DTIME'] !='')]
        cols = ['PATIENT_ID','APPLY_NO','APPLY_DTIME','BLD_INUSE','PURPOSE','APPLY_GATHER_DTIME']
        df_app = df_rec.loc[:, cols]
        df_app['APPLY_DTIME'] = pd.to_datetime(df_app['APPLY_DTIME'].tolist(), errors='coerce',utc =False).tz_localize('Asia/Shanghai')
        df_app.to_pickle(self.output().path)
        #luigi.build([DataFetcherShenxueRec(date=datetime.date(year=2017, month=3, day=1))], workers=1, local_scheduler=True)

#科室字典表
class DataFetcherDept(BaseFetcher):
    def output(self):
        return luigi.LocalTarget('DICT_DEPT.pkl')
    def run(self):
        df = BaseFetcher().fetch_data(table="DICT_DEPT", flag=0)
        df = df.query('IS_COUNT != 0')
        n_dept_levs = int(df.LEVEL.max())
        df['ID'] = df['ID'].astype('str')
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
        df_dept = df_org.drop(['IS_COUNT', 'PID', 'LEVEL', 'ID'], axis=1)
        df_dept.to_pickle(self.output().path)


#dp过程 根据业务逻辑提取相关数据
class Dataprep(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("dataprep_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return [
            DataFetcherEs(self.date),
            DataFetcherPredict(self.date),
            DataFetcherShenxueRec(self.date),
            DataFetcherChuyuan(self.date),
            DataFetcherDept()
        ]
    def run(self):
        hist_df_dict = {}
        re_str = '_{}.pkl'.format(arrow.get(self.date).format(file_format))
        for input_file in self.input():
            df_name = input_file.path.replace(re_str, '')
            df_name = df_name.replace('.pkl', '')
            data_df = pd.read_pickle(input_file.path)
            hist_df_dict[df_name] = data_df
            
        if len(hist_df_dict['ES_DATA'])==0:
            df_final = pd.DataFrame()
            df_final.to_pickle(self.output().path)
            return            
        df_es = hist_df_dict['ES_DATA'][['UPDATE_KEY','PATIENT_ID','INHOS_TIMES','OP_NAME','OP_DTIME','BE_LAB_HB','AF_LAB_HB',\
                                         'AGE','SEX_CODE','TRANS_RBC','APPLY_HXB','OP_DEPT_CODE']]
        df_predict = hist_df_dict['PREDICT_FLOW']
        df_outp = hist_df_dict['GLB_OUT_HOS_INFO']
        df_app = hist_df_dict['TRF_BLD_APP_REC'][['APPLY_NO','APPLY_DTIME','APPLY_GATHER_DTIME']]
        df_es['apply_start'] = df_es['OP_DTIME'] - datetime.timedelta(days=10)
        df_es['apply_end'] = df_es['OP_DTIME']
        
        #聚合出院诊断
        print('PROCESS GLB_OUT_HOS_INFO length=', len(df_es))
        df_merge_outhosp = pd.merge(df_es, df_outp, on=['PATIENT_ID','INHOS_TIMES'], how='left')
        df_es = df_merge_outhosp.sort_values(['UPDATE_KEY','OUTHOS_DTIME'],ascending=False).groupby("UPDATE_KEY").first().reset_index()
        #预测和申请聚合
        #手术和申请预测聚合
        if (len(df_app)> 0) &(len(df_predict)> 0):
            df_app_pred = pd.merge(df_app, df_predict, left_on=['APPLY_NO'], right_on=['apply_num'], how='left')    
            df_op_pred_data = pd.merge(df_es, df_app_pred, left_on=['PATIENT_ID', 'INHOS_TIMES'], right_on=['patient_id','visit_id'],how='left')
            def get_pred_info(df):
                df_filter = df.loc[(df['apply_start'] < df['APPLY_DTIME']) & (df['APPLY_DTIME'] < df['apply_end'])]
                if df_filter.empty:
                    df_data = pd.DataFrame(columns=df_filter.columns)
                else:
                    df_data = df_filter.sort_values(['UPDATE_KEY','APPLY_DTIME'],ascending=False).groupby('UPDATE_KEY').head(1).reset_index()
                return df_data

            df_pred_data  = get_pred_info(df_op_pred_data)
            col =['UPDATE_KEY','APPLY_NO','APPLY_DTIME','MODEL_HB','MODEL_HXB','MODEL_PARAM_OP_NAME',\
                  'MODEL_PARAM_BE_LAB_HB','param','model_service_result','result_classification']
            df_pred_info = df_pred_data[col]
            df_op_pred = pd.merge(df_es, df_pred_info, on=['UPDATE_KEY'], how='left')
        else:
            df_op_pred = df_es
            for key in ['APPLY_NO','APPLY_DTIME','MODEL_HB','MODEL_HXB','MODEL_PARAM_OP_NAME','MODEL_PARAM_BE_LAB_HB','param','model_service_result','result_classification']:
                df_op_pred[key] = np.NaN

        cols = ['UPDATE_KEY','PATIENT_ID','INHOS_TIMES','OP_NAME','OP_DTIME','INHOS_DTIME','OUTHOS_DTIME','BE_LAB_HB','AF_LAB_HB','AGE','SEX_CODE',\
                'TRANS_RBC','APPLY_HXB','OP_DEPT_CODE', 'APPLY_NO','APPLY_DTIME','MODEL_HB',\
                'MODEL_HXB','MODEL_PARAM_OP_NAME', 'MODEL_PARAM_BE_LAB_HB', 'param','model_service_result','result_classification']
        df_model = df_op_pred[cols]
        df_model.rename(columns={'TRANS_RBC':'TRANS_HXB'}, inplace=True)
        df_model['TRANS_HXB'] = df_model['TRANS_HXB'].fillna(0.0)
        df_final = pd.merge(df_model,hist_df_dict['DICT_DEPT'],left_on='OP_DEPT_CODE',right_on='DEPT_CODE',how='left')
        df_final['AGE'] = df_final['AGE'].astype('float')
        df_final['SEX_CODE'] = df_final['SEX_CODE'].fillna(0)
        df_final['SEX_CODE'] = df_final['SEX_CODE'].astype('int')
        df_final['SEX_NAME'] = df_final['SEX_CODE'].replace([1, 2, 0, 9], ['男', '女', '未知', '未知']) 
        df_final.to_pickle(self.output().path)
        #luigi.build([Dataprep(date=datetime.date(year=2017, month=3, day=1))], workers=1, local_scheduler=True)


# 模型准确率-统计结果 ------------------------------------------------------------------------------------------------------------------
class ModelEffect(luigi.Task):
    date = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("MODEL_EFFECT_{}.pkl".format(arrow.get(self.date).format(file_format)))
    def requires(self):
        return Dataprep(self.date)
    def run(self):
        df = pd.read_pickle(self.input().path)
        df['AF_OP_DAYS_DIFF'] = df['OUTHOS_DTIME'] - df['OP_DTIME']
        df['AF_OP_DAYS'] = df['AF_OP_DAYS_DIFF'].apply(lambda x : round(x.days + x.seconds/ (3600 * 24),2))
        # 用血依从: 模型预测输红量和真实输血的差距小于等于一
        df['TRANS_MODEL_DIFF'] = df['TRANS_HXB'] - df['MODEL_HXB']
        df['TRANS_COMPLIED'] =  np.NaN
        df.loc[(np.abs(df['TRANS_MODEL_DIFF']) <= 1),'TRANS_COMPLIED'] = 'Yes'
        df.loc[(np.abs(df['TRANS_MODEL_DIFF']) > 1),'TRANS_COMPLIED'] = 'No'
        def mapper(df):
            #住院手术台数
            OP_COUNT = df.shape[0]
            df_result = pd.DataFrame({'OP_COUNT': [OP_COUNT]})
            #AI支持手术总台数
            df_result['AI_OP_COUNT'] = df[df['param'].notna()].shape[0]
            #AI预测核心参数缺失台数
            df_result['AI_OP_MISS_PARAM_COUNT'] = df[(df['result_classification']==2)].shape[0]
            #AI预测手术成功总台数
            df_result['AI_OP_SUCCESS_COUNT'] = df[(df['MODEL_HXB'].notna())].shape[0]
            #用血手术总台数
            df_result['TRANS_OP_COUNT']   = df[(df['TRANS_HXB']>0)].shape[0]
            #手术围手术期间红细胞用血总量
            df_result['OP_TRANS_SUM'] = df['TRANS_HXB'].sum()
            #术后HB  整体|依从组|不依从组  台数和均值
            df_result['TRANS_OP_AF_HB_COUNT']            = df[(df['AF_LAB_HB'].notna())&(df['TRANS_HXB']>0)].shape[0]
            df_result['TRANS_OP_COMPLIED_AF_HB_COUNT']   = df[(df['AF_LAB_HB'].notna())&(df['TRANS_HXB']>0)&(df['TRANS_COMPLIED']=='Yes')].shape[0]
            df_result['TRANS_OP_UNCOMPLIED_AF_HB_COUNT'] = df[(df['AF_LAB_HB'].notna())&(df['TRANS_HXB']>0)&(df['TRANS_COMPLIED']=='No' )].shape[0]
            df_result['TRANS_OP_AF_HB_AVG']              = df[(df['AF_LAB_HB'].notna())&(df['TRANS_HXB']>0)]['AF_LAB_HB'].mean()
            df_result['TRANS_OP_COMPLIED_AF_HB_AVG']     = df[(df['AF_LAB_HB'].notna())&(df['TRANS_HXB']>0)&(df['TRANS_COMPLIED']=='Yes')]['AF_LAB_HB'].mean()
            df_result['TRANS_OP_UNCOMPLIED_AF_HB_AVG'  ] = df[(df['AF_LAB_HB'].notna())&(df['TRANS_HXB']>0)&(df['TRANS_COMPLIED']=='No' )]['AF_LAB_HB'].mean()
            #术后住院天数  整体|依从组|不依从组  台数和均值 
            df_result['TRANS_OP_AF_DAYS_COUNT']            = df[(df['OUTHOS_DTIME'].notna())&(df['APPLY_HXB']>0)].shape[0]
            df_result['TRANS_OP_COMPLIED_AF_DAYS_COUNT']   = df[(df['OUTHOS_DTIME'].notna())&(df['APPLY_HXB']>0)&(df['TRANS_COMPLIED']=='Yes')].shape[0]
            df_result['TRANS_OP_UNCOMPLIED_AF_DAYS_COUNT'] = df[(df['OUTHOS_DTIME'].notna())&(df['APPLY_HXB']>0)&(df['TRANS_COMPLIED']=='No' )].shape[0]
            df_result['TRANS_OP_AF_DAYS_AVG']              = df[(df['OUTHOS_DTIME'].notna())&(df['APPLY_HXB']>0)]['AF_OP_DAYS'].mean()
            df_result['TRANS_OP_COMPLIED_AF_DAYS_AVG']     = df[(df['OUTHOS_DTIME'].notna())&(df['APPLY_HXB']>0)&(df['TRANS_COMPLIED']=='Yes')]['AF_OP_DAYS'].mean()
            df_result['TRANS_OP_UNCOMPLIED_AF_DAYS_AVG'  ] = df[(df['OUTHOS_DTIME'].notna())&(df['APPLY_HXB']>0)&(df['TRANS_COMPLIED']=='No' )]['AF_OP_DAYS'].mean()
            #依从组&不依从组：手术台数、#用血手术台数
            df_result['OP_COMPLIED_COUNT']         = df[(df['TRANS_COMPLIED']=='Yes')].shape[0]
            df_result['OP_UNCOMPLIED_COUNT']       = df[(df['TRANS_COMPLIED']=='No')].shape[0]
            df_result['TRANS_OP_COMPLIED_COUNT']   = df[(df['TRANS_COMPLIED']=='Yes')&(df['TRANS_HXB']>0)].shape[0]
            df_result['TRANS_OP_UNCOMPLIED_COUNT'] = df[(df['TRANS_COMPLIED']=='No' )&(df['TRANS_HXB']>0)].shape[0]
            return df_result

        df['DEPT_CODE_L0'] = '0'
        df['DEPT_NAME_L0'] = '全院'
        dept_level_list = [col for col in df.columns if 'DEPT_CODE_L' in col]
        df_dept = pd.DataFrame()
        for i in range(0,len(dept_level_list)):
            df_dept_level = df.set_index([f'DEPT_CODE_L{i}',f'DEPT_NAME_L{i}']).groupby([f'DEPT_CODE_L{i}',f'DEPT_NAME_L{i}']).apply(mapper).reset_index()
            df_dept_level.rename(columns={f'DEPT_CODE_L{i}':'DEPT_CODE',f'DEPT_NAME_L{i}':'DEPT_NAME'}, inplace=True)
            df_dept = pd.concat([df_dept, df_dept_level])
        df_final = df_dept.reset_index(drop=True)
        df_final = df_final[['DEPT_CODE', 'DEPT_NAME', 'OP_COUNT', 'AI_OP_COUNT', 'AI_OP_MISS_PARAM_COUNT',
                            'AI_OP_SUCCESS_COUNT','TRANS_OP_COUNT','OP_TRANS_SUM',
                           'TRANS_OP_AF_HB_COUNT', 'TRANS_OP_COMPLIED_AF_HB_COUNT', 'TRANS_OP_UNCOMPLIED_AF_HB_COUNT',
                           'TRANS_OP_AF_HB_AVG', 'TRANS_OP_COMPLIED_AF_HB_AVG', 'TRANS_OP_UNCOMPLIED_AF_HB_AVG',
                           'TRANS_OP_AF_DAYS_COUNT', 'TRANS_OP_COMPLIED_AF_DAYS_COUNT', 'TRANS_OP_UNCOMPLIED_AF_DAYS_COUNT',
                           'TRANS_OP_AF_DAYS_AVG', 'TRANS_OP_COMPLIED_AF_DAYS_AVG', 'TRANS_OP_UNCOMPLIED_AF_DAYS_AVG',
                           'OP_COMPLIED_COUNT', 'OP_UNCOMPLIED_COUNT', 'TRANS_OP_COMPLIED_COUNT', 'TRANS_OP_UNCOMPLIED_COUNT']]
        dt_data = arrow.get(self.date, tz.gettz('Asia/Shanghai')).date()
        dt_data_str = dt_data.strftime('%Y%m') if is_month_mode else dt_data.strftime('%Y%m%d')
        dt_now = arrow.now().date()
        dt_now_str = dt_now.strftime('%Y%m%d')
        df_final['dt_data'] = dt_data
        df_final['dt_data_str'] = dt_data_str
        df_final['dt_now'] = dt_now
        df_final['dt_now_str'] = dt_now_str
        for key in ['dt_data','dt_now']:
            utc_times = pd.to_datetime(df_final[key].tolist(), errors='coerce', utc=False)
            df_final[key] = utc_times.tz_localize('Asia/Shanghai')
        df_final['_id'] = dt_data_str  + '_' + df_final['DEPT_CODE']
        df_final.to_pickle(self.output().path)        
        

class ModelEffectConcat(luigi.Task):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("MODEL_EFFECT_{}_to_{}.pkl".format(arrow.get(self.start).format(file_format),arrow.get(self.stop).format(file_format)))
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
        return [ModelEffect(date) for date in dates]
    def run(self):
        df_all = pd.DataFrame()
        for input_file in self.input():
            data_df = pd.read_pickle(input_file.path)
            if len(data_df)>0:
                df_all = pd.concat([df_all, data_df])
        df_all.to_pickle(self.output().path)

class ModelEffectToJson(luigi.Task):
    """ data convert to json """
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget("MODEL_EFFECT_{}_to_{}.json".format(arrow.get(self.start).format(file_format), arrow.get(self.stop).format(file_format)))
    def requires(self):
        return ModelEffectConcat(self.start, self.stop)
    def run(self):
        df = pd.read_pickle(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)


class InsertModelEffect(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    host = es_host
    port = es_port
    index = 'model_dashboard'
    doc_type = 'model_effect'
    timeout = 1000
    def requires(self):
        return ModelEffectToJson(self.start, self.stop)


class CleanHistoryData(luigi.Task):
    def run(self):
        os.system('ls | grep -v ".py$" | xargs rm -rf')


if __name__ == "__main__":
    luigi.run()
    #按月跑
    # PYTHONPATH='.' luigi --module dp_model_effect InsertModelEffect --local-scheduler --start 2019-05-01 --stop 2019-08-31
    #luigi.build([InsertModelEffect(start=datetime.date(year=2019, month=2, day=1),stop=datetime.date(year=2019, month=2, day=1))], workers=1, local_scheduler=True)

