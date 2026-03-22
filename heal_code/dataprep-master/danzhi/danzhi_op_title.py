# coding: utf-8
import luigi
import pandas as pd
from luigi import six
from luigi.contrib.esindex import CopyToIndex
es_host = '192.168.132.63'
es_port = 9200

class DataToJson(luigi.Task):
    def output(self):
        return luigi.LocalTarget("df_name.json")
    def run(self):
        df = pd.read_csv('name.csv')
        df = df[['title','column','rank','enable']]
        df = df.loc[df.title.notna()]
        df['rank'] = df['rank'].astype('int')
        df['enable'] = df['enable'].astype('int')
        df['_id'] = df['column'].apply(lambda x:str(x))+'_'+df['rank'].apply(lambda x:str(x))
        result = df.to_json(orient='records', lines=True)
        with self.output().open('w') as f:
            f.write(result)
class InsertToEs(CopyToIndex):
    index = 'dp_danzhi_op'
    doc_type = 'trf_title'
    port = es_port
    host = es_host
    def requires(self):
        return DataToJson()

luigi.build([InsertToEs()], workers=1, local_scheduler=True)
