# -*- coding: utf-8 -*-
"""
Created on Wed Jul 24 12:58:29 2019
@author: xuzh
"""
from loguru import logger
import pandas as pd
from sklearn.externals import joblib
import warnings
warnings.filterwarnings("ignore")
from elasticsearch import Elasticsearch
import luigi
from luigi.contrib.esindex import CopyToIndex
import os
#ICD编码转换
from icd_encoder.SearchCode.searchEngine import icd_adapter
from utils.s3_opt import download_s3_file
from config import config_cls
from icd_encoder import get_icd9_code
config = config_cls[os.getenv('ENV', 'default')]()

warnings.filterwarnings('ignore')

class DownloadData(luigi.Task):
    """ load DP from s3 """
    start = luigi.DateParameter()
    end = luigi.DateParameter()
    
    def output(self):
         return luigi.LocalTarget(f"/tmp/DownloadData{self.start}-{self.end}.pkl")
    def run(self):
        self.start = pd.Timestamp(self.start)
        self.end = pd.Timestamp(self.end)
        bucket = config.S3_DP_TRANS_BUCKET_NAME
        local_path = config.LOCAL_PATH
        download_s3_file(config, bucket, local_path)
        files = os.listdir(local_path)
        data = pd.DataFrame()
        for fi in files:
            tmp = pd.read_pickle(f'{local_path}{fi}')
            data = data.append(tmp)
        if 'APPLY_HXB' not in data.columns:
            data['APPLY_HXB'] = data['TRANS_RBC'].copy()
        logger.info(f'原始数据size:{data.shape[0]}')
        data.drop_duplicates(subset=['OUTP_ID', 'INHOS_TIMES'],keep='first',inplace=True)
        logger.info(f'剔除一次住院多次手术患者后剩余size:{data.shape[0]}')
        data = data.reset_index(drop=True)
        data['APPLY_HXB'] = data['APPLY_HXB'] + data['AUTO_BLD_ABNORMAL'] 
        data['TRANS_RBC'] = data['TRANS_RBC'] + data['AUTO_BLD_ABNORMAL']
        data['TRANS_RBC'] = data['TRANS_RBC'] * 150
        
        if 'APPLY_HXB' in data.columns:
            #如果没有申血量，不对数据进行筛选
            #如果有申血量，对数据提出无备血的数据，这部分手术不需要计算ICD9 code
            data = data[((data['TRANS_RBC']>0)|(data['APPLY_HXB']>0))]
        self.start = pd.to_datetime(self.start).tz_localize('Asia/Shanghai')
        self.end = pd.to_datetime(self.end).tz_localize('Asia/Shanghai')
        data = data[(data.OP_DTIME>=self.start)&(data.OP_DTIME<=self.end)]
        logger.info(f'按时间范围筛选后剩余数据size{data.shape}')
        data = data.reset_index(drop=True)
        
        #只保留需要的列
        data = data[['TRANS_RBC', 'PATIENT_ID', 'INHOS_TIMES', 'OP_DTIME', 'OP_DOCT_NAME', 'DEPT_NAME', 'OP_NAME']]
        joblib.dump(data, self.output().path)
        
class ICD9Encode(luigi.Task):
    """ opname convert to icd9 code """    
    start = luigi.DateParameter()
    end = luigi.DateParameter()    
    def output(self):
         return luigi.LocalTarget(f"/tmp/EncodedICD9{self.start}-{self.end}.pkl")
    def requires(self):
         return DownloadData(self.start, self.end)
    def run(self):
        data = joblib.load(self.input().path)
        data['icd9_ret'] = data['OP_NAME'].apply(lambda x: get_icd9_code(x, icd_search_type=0, max_candidate_num=1,
                                                 matchBody=1, score_thre=0, supportMethod=['jieba']))
        data['icd9_code'] = data['icd9_ret'].apply(lambda x: x if len(x)>0 else 'unk')
        joblib.dump(data, self.output().path)

class DataToJson(luigi.Task):
    """ data convert to json """
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    def output(self):
        return luigi.LocalTarget(f"/tmp/icd9encode{self.start}-{self.stop}.json")
    def requires(self):
        return ICD9Encode(self.start, self.stop)
    def run(self):
        df = joblib.load(self.input().path)
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)        
        
class InsertToEs(CopyToIndex):
    start = luigi.DateParameter()
    stop = luigi.DateParameter()
    index = luigi.Parameter()#'icd9'
    doc_type = luigi.Parameter()#'icd9_type'
    port = int(config.ES_PORT)
    host = config.ES_HOST
    def requires(self):
        return DataToJson(self.start, self.stop)

def cl_es(host):
    es = Elasticsearch(host)
    if 'update_log' in list(es.indices.get_alias('*')):
        es.indices.delete(index='update_log')
        
# if __name__ == "__main__":    
#     #连接s3
#     s3_client = s3conn()
    
#     #对手术进行icd转换
#     start = pd.Timestamp(2013,1,1)
#     end = pd.Timestamp(2013,5,1)
#     luigi.build([InsertToEs(start, end)], 
#                  workers=1, local_scheduler=True)