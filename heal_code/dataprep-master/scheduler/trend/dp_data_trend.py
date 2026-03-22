import pandas as pd
from sqlalchemy import create_engine
import arrow
import os
import re
import sys
from elasticsearch import Elasticsearch
import datetime
import numpy as np
# from Crypto.Cipher import AES
# from binascii import b2a_hex, a2b_hex

url = 'mysql+mysqldb://root:bigdata@192.0.190.88:3308/monitor?charset=utf8'

class PrpCrypt(object):
    BLOCK_SIZE = 16
    AES_KEY = 'com.healscitech.'
    AES_IV = b'0000000000000000'
    AES_PADDING = '\0'
    def __init__(self):
        self.key = AES_KEY.encode('utf-8')
        self.mode = AES.MODE_CBC
 
    def encrypt(self, text):
        text = text.encode('utf-8')
        cryptor = AES.new(self.key, self.mode, AES_IV)
        count = len(text)
        if count < BLOCK_SIZE:
            add = (BLOCK_SIZE - count)
            text = text + (AES_PADDING * add).encode('utf-8')
        elif count > BLOCK_SIZE:
            add = (BLOCK_SIZE - (count % length))
            text = text + (AES_PADDING * add).encode('utf-8')
        self.ciphertext = cryptor.encrypt(text)
        return b2a_hex(self.ciphertext)
 
    def decrypt(self, text):
        cryptor = AES.new(self.key, self.mode, AES_IV)
        plain_text = cryptor.decrypt(a2b_hex(text))
        return bytes.decode(plain_text).rstrip(AES_PADDING)

class Tool:
    #获取任务列表
    def get_task(self,is_debug=False):
        engine = create_engine(url,echo=is_debug)
        conn = engine.connect()
        try:
            sql = 'select * from MNT_DATATREND_CFG_DATASOURCE a left join (select ID AS TABLE_ID,TABLE_NAME,DATASOURCE_ID,QUERY_SQL,BIZ_ID,BIZ_START_DATE from MNT_DATATREND_CFG_STAT_DATA where STATUS = 1) b on a.ID = b.DATASOURCE_ID'
            df = pd.read_sql(sql,conn)
            li = list()
            df = df[df['QUERY_SQL'].notna()].reset_index()
            # pc = PrpCrypt()
            for i in range(len(df)):
                # password = pc.decrypt(df.loc[i,'PASSWORD'])
                if df.loc[i,'TYPE']==1:
                    li.append(df.loc[i,'TABLE_ID'])
                    li.append('mysql+mysqldb://'+df.loc[i,'USER_NAME']+":"+df.loc[i,'PASSWORD']+'@'+df.loc[i,'HOST']+':'+df.loc[i,'PORT']+'/'+df.loc[i,'SCHEMA_NAME']+'?charset=utf8')
                    li.append(df.loc[i,'QUERY_SQL'])
                    li.append(df.loc[i,'TABLE_NAME'])
                    li.append(df.loc[i,'SCHEMA_NAME'])
                    li.append(df.loc[i,'TYPE'])
                    li.append(df.loc[i,'BIZ_START_DATE'])
                    li.append(df.loc[i,'HOST'])
                    li.append(df.loc[i,'PORT'])
                elif df.loc[i,'TYPE']==2:
                    li.append(df.loc[i,'TABLE_ID'])
                    li.append('http://'+df.loc[i,'HOST']+':'+df.loc[i,'PORT']+'/')
                    li.append(df.loc[i,'QUERY_SQL'])
                    li.append(df.loc[i,'TABLE_NAME'])
                    li.append(df.loc[i,'SCHEMA_NAME'])
                    li.append(df.loc[i,'TYPE'])
                    li.append(df.loc[i,'BIZ_START_DATE'])
                    li.append(df.loc[i,'HOST'])
                    li.append(df.loc[i,'PORT'])
        finally:
            conn.close()
        return li
    
    def transform_date_format(self,datetime):
        dt = datetime.split(' ')
        if len(dt)==2:
            date = dt[0].replace('yyyy','YYYY').replace('mm','MM').replace('dd','DD')
            time = dt[1].replace('hh','HH').replace('MM','mm').replace('SS','ss')
            return date+' '+time
        elif len(dt)==1:
            date = dt[0].replace('yyyy','YYYY').replace('mm','MM').replace('dd','DD')
            return date
        else:
            print('Usage: parameter should be date("YYYY-MM-DD") or datetime(YYYY-MM-DD HH:mm:ss)')

    #替换sql中的时间
    def replace_time_in_sql(self,sql,start_time,end_time):
        re_replace = re.findall("#{[\S\s]+?}",sql)
        columns_name = {'DATA_START_TIME':start_time,'DATA_END_TIME':end_time}
        for i in range(len(re_replace)):
            column = re.findall("#{([\s\S]+?)\|'",re_replace[i])
            time_format = re.findall("\|'([\s\S]+?)'}",re_replace[i])
            if len(time_format)==1:
                sql = sql.replace(re_replace[i],"'{}'".format(arrow.get(columns_name[column[0].strip()]).format(self.transform_date_format(time_format[0].strip()))))
            elif len(time_format)==0:
                column = re.findall("#{([\s\S]+?)}",re_replace[i])
                sql = sql.replace(re_replace[i],str(arrow.get(columns_name[column[0]]).shift(hours=-8).timestamp* 1000))
        return sql

    #判断mysql中是否已经生成了周报和月报，生成了则返回False；反之。
    def is_mysql_have(self,time,type,task_id=None):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        df = pd.DataFrame()
        try:
            sql = 'select * from MNT_DATATREND_REPORT where DATA_START_DATE <= "{}" and DATA_END_DATE > "{}" and TYPE = {}'.format(time,time,type)
            if task_id != None:
                sql = 'select * from MNT_DATATREND_REPORT where DATA_START_DATE <= "{}" and DATA_END_DATE > "{}" and TYPE = {} and STAT_DATA_ID = {}'.format(time,time,type,task_id)
            df = pd.read_sql(sql,conn)
        finally:
            conn.close()
            if len(df) > 0:
                return True
            else :
                return False
        
    #从mysql中拿表数据
    def get_last_report(self,time,num_day,type):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        df = pd.DataFrame()
        try:
            if type == 'day':
                last_time = arrow.get(time).shift(days=-int(num_day)).format('YYYY-MM-DD HH:mm:ss')
            elif type == 'week':
                last_time = arrow.get(time).shift(days=-int(num_day*7)).format('YYYY-MM-DD HH:mm:ss')
            sql = 'select * from MNT_DATATREND_REPORT where DATA_START_DATE >= "{}" and DATA_START_DATE < "{}" and TYPE=1'.format(last_time,time)
            df = pd.read_sql(sql,conn)
        finally:
            conn.close()
        return df
    
    #获取报警规则
    def get_rules(self):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        df = pd.DataFrame()
        try:
            rule_sql = 'select * from MNT_DATATREND_CFG_WARNING_RULE where STATUS = 1 order by `ORDER` asc'
            df = pd.read_sql(rule_sql,conn)
        finally:
            conn.close()
        return df.reset_index(drop=True)
    #用于周环比
    def one_of_week(self,today,datetimes):
        today_week = pd.to_datetime(today,format='%Y-%m-%d %H:%M:%S').strftime("%w")
        week = pd.to_datetime(datetimes,format='%Y-%m-%d %H:%M:%S').strftime("%w")
        if today_week == week:
            return datetimes

    #用于判断规则是否为必要，如果是必要的，返回False
    def rule_type(self,type,conditin1):
        conditin_1 = (pd.to_datetime(conditin1,format='%Y-%m-%d %H:%M:%S').strftime("%w") == '6') | (pd.to_datetime(conditin1,format='%Y-%m-%d %H:%M:%S').strftime("%w") == '0')
        if (type == 1) & (conditin_1):
            return True
        else:
            return False
        
    #错误数据重跑部分功能代码
    #传入一个开始开始，返回统计N天/周的平均值。用于报警系统中
    def get_former_data(self,time,num,table_id,type='day'):
        time = arrow.get(time).format('YYYY-MM-DD HH:mm:ss')
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        result = 0
        try:
            last_time = arrow.get(time).shift(days=-int(num)).format('YYYY-MM-DD HH:mm:ss')
            if type == 'week':
                last_time = arrow.get(time).shift(weeks=-int(num)).format('YYYY-MM-DD HH:mm:ss')
            sql = 'select * from MNT_DATATREND_REPORT where DATA_START_DATE >= "{}" and DATA_START_DATE < "{}" and STAT_DATA_ID = {} and TYPE=1'.format(last_time,time,table_id)
            df = pd.read_sql(sql,conn)
            print(sql)
            if type == 'week':
                df['DATA_START_DATE'] = df['DATA_START_DATE'].apply(lambda x:self.one_of_week(time,x))
                df = df[df['DATA_START_DATE'].notna()]
            if len(df) > 0:
                result = df.agg({'RESULT':'mean'})[0]
        finally:
            conn.close()
        return result

    #查看指定日期前多少天是否有数据，判断是否达到需要统计的天数
    def is_count(self,time,num_day,is_stat,type):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        res = None
        try:
            if type == 'day':
                last_time = arrow.get(time).shift(days=-int(num_day*is_stat)).format('YYYY-MM-DD HH:mm:ss')
            elif type == 'week':
                last_time = arrow.get(time).shift(days=-int(num_day*7*is_stat)).format('YYYY-MM-DD HH:mm:ss')          
            res = conn.execute('select * from MNT_DATATREND_REPORT where DATA_START_DATE <= "{}" and TYPE=1'.format(last_time))
        finally:
            conn.close()
            if res.fetchone() != None:
                return True
            else:
                return False

    #数据比较，用于新生成报警规则
    def data_compare_incr(self,avg,last_avg,min,max, report_id,warning_rule_id,warning_rule_name,status):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        last_avg = float(last_avg)
        df_temp = pd.DataFrame()
        try:
            if (not np.isnan(min)) & (not np.isnan(max)):
                if (min >= 0) & (min < max) :
                    if (avg > last_avg*max):
                        df_temp['REPORT_ID'] = [report_id]
                        df_temp['WARNING_RULE_ID'] = [warning_rule_id]
                        df_temp['STATUS'] = [status]
                        df_temp['CONTENT'] = ['当前值('+ str(avg) +')大于'+warning_rule_name+'('+str(round(last_avg,2))+')的'+str(max*100)+'%']
                        df_temp['CREATE_TIME'] = [arrow.now().format('YYYY-MM-DD HH:mm:ss')]
                    elif (avg < last_avg*min):
                        df_temp['REPORT_ID'] = [report_id]
                        df_temp['WARNING_RULE_ID'] = [warning_rule_id]
                        df_temp['STATUS'] = [status]
                        df_temp['CONTENT'] = ['当前值('+ str(avg) +')小于'+warning_rule_name+'('+str(round(last_avg,2))+')的'+str(min*100)+'%']
                        df_temp['CREATE_TIME'] = [arrow.now().format('YYYY-MM-DD HH:mm:ss')]
                elif (np.isnan(min)) & (not np.isnan(max)):
                    if (avg > (last_avg*max)):
                        df_temp['REPORT_ID'] = [report_id]
                        df_temp['WARNING_RULE_ID'] = [warning_rule_id]
                        df_temp['STATUS'] = [status]
                        df_temp['CONTENT'] = ['当前值('+ str(avg) +')大于'+warning_rule_name+'('+str(round(last_avg,2))+')的'+str(max*100)+'%']
                        df_temp['CREATE_TIME'] = [arrow.now().format('YYYY-MM-DD HH:mm:ss')]
                elif (not np.isnan(min)) & (np.isnan(max)):
                    if (avg < last_avg*min):
                        df_temp['REPORT_ID'] = [report_id]
                        df_temp['WARNING_RULE_ID'] = [warning_rule_id]
                        df_temp['STATUS'] = [status]
                        df_temp['CONTENT'] = ['当前值('+ str(avg) +')小于'+warning_rule_name+'('+str(round(last_avg,2))+')的'+str(min*100)+'%']
                        df_temp['CREATE_TIME'] = [arrow.now().format('YYYY-MM-DD HH:mm:ss')]
        finally:
            conn.close()
        return  df_temp
    
    #用于报警数据重跑时的状态更新
    def data_compare(self,avg,last_avg,min,max,rule_id,rule_name,report_id):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        last_avg = float(last_avg)
        flag = 0
        try:
            if (not np.isnan(min)) & (not np.isnan(max)):
                if (avg >= last_avg*min) & (avg  <= last_avg*max):
                    print('update MNT_DATATREND_WARNING set STATUS = 4 where REPORT_ID = "{}"'.format(report_id))
                    conn.execute('update MNT_DATATREND_WARNING set STATUS = 4 where REPORT_ID = "{}"'.format(report_id))
                    flag = 4
                elif (avg < last_avg*min) & (avg  < last_avg*max) :
                    conn.execute('update MNT_DATATREND_WARNING set WARNING_RULE_ID={},STATUS = 5,CONTENT = "{}" where REPORT_ID = "{}"'.format(rule_id,'当前值('+ str(avg) +')小于'+rule_name+'('+str(round(last_avg,2))+')的'+str(min*100)+'%%',report_id))
                    flag = 5
                elif (avg > last_avg*min) & (avg  > last_avg*max):
                    conn.execute('update MNT_DATATREND_WARNING set WARNING_RULE_ID={},STATUS = 5,CONTENT = "{}" where REPORT_ID = "{}"'.format(rule_id,'当前值('+ str(avg) +')大于'+rule_name+'('+str(round(last_avg,2))+')的'+str(max*100)+'%%',report_id))
                    flag = 5
            elif (not np.isnan(min)) & (np.isnan(max)):
                if (avg >= last_avg*min):
                    conn.execute('update MNT_DATATREND_WARNING set STATUS = 4 where REPORT_ID = "{}"'.format(report_id))
                    flag = 4
                else:
                    conn.execute('update MNT_DATATREND_WARNING set WARNING_RULE_ID={},STATUS = 5,CONTENT = "{}" where REPORT_ID = "{}"'.format(rule_id,'当前值('+ str(avg) +')小于'+rule_name+'('+str(round(last_avg,2))+')的'+str(min*100)+'%%',report_id))
                    flag = 5
            elif (np.isnan(min)) & (not np.isnan(max)):
                if (avg  <= last_avg*max):
                    print('update MNT_DATATREND_WARNING set STATUS = 4 where REPORT_ID = "{}"'.format(report_id))
                    conn.execute('update MNT_DATATREND_WARNING set STATUS = 4 where REPORT_ID = "{}"'.format(report_id))
                    flag = 4
                else:
                    conn.execute('update MNT_DATATREND_WARNING set WARNING_RULE_ID={},STATUS = 5,CONTENT = "{}" where REPORT_ID = "{}"'.format(rule_id,'当前值('+ str(avg) +')大于'+rule_name+'('+str(round(last_avg,2))+')的'+str(max*100)+'%%',report_id))
                    flag = 5
        finally:
            conn.close()
        return flag

    def update_data(self,target_url, command, time,date_type,data_source_type,table_id,es_host,es_port,es_index,es_type):
        time = arrow.get(time).format('YYYY-MM-DD HH:mm:ss')
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        try:
            res = conn.execute('select * from MNT_DATATREND_REPORT where DATA_START_DATE <= "{}" and DATA_END_DATE > "{}" and TYPE = {} and STAT_DATA_ID = {}'.format(time,time,date_type,table_id))
            res = res.fetchone()
            if res != None:
                #获取目标表的数据
                sql = Tool().replace_time_in_sql(sql=command,start_time=res['DATA_START_DATE'],end_time=res['DATA_END_DATE'])
                result = self.diff_datasource(target_url=target_url,command=sql,es_host=es_host,es_port=es_port,es_index=es_index,es_type=es_type)
                print('update MNT_DATATREND_REPORT set RESULT = {} where DATA_START_DATE <= "{}" and DATA_END_DATE > "{}" and TYPE = {} and STAT_DATA_ID = {}'.format(result,time,time,date_type,table_id))
                conn.execute('update MNT_DATATREND_REPORT set RESULT = {} where DATA_START_DATE <= "{}" and DATA_END_DATE > "{}" and TYPE = {} and STAT_DATA_ID = {}'.format(result,time,time,date_type,table_id))
        finally:
            conn.close()
    #获取报警任务的相关配置信息
    def get_warning_task(self,report_id):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        df_final = pd.DataFrame()
        try:
            report_sql = 'select * from MNT_DATATREND_REPORT where ID = {}'.format(report_id)
            df_report = pd.read_sql(report_sql,conn)
            stat_data_sql = 'select * from MNT_DATATREND_CFG_DATASOURCE a left join (select ID AS TABLE_ID,TABLE_NAME,DATASOURCE_ID,QUERY_SQL,BIZ_ID from MNT_DATATREND_CFG_STAT_DATA where STATUS = 1 AND id = {}) b on a.ID = b.DATASOURCE_ID'.format(df_report.loc[0,'STAT_DATA_ID'])
            df_final = pd.read_sql(stat_data_sql,conn)
            df_final = df_final[df_final['QUERY_SQL'].notna()]
            df_final['START_TIME'] = df_report.loc[0,'DATA_START_DATE']
            df_final['END_TIME'] = df_report.loc[0,'DATA_END_DATE']
        finally:
            conn.close
        return df_final
    
    def split_date(self,start_time,end_time):
        dates = []
        while start_time <= end_time:
            dates.append(start_time)
            start_time = arrow.get(start_time).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
        return dates
    #统计不同数据源的值
    def diff_datasource(self,target_url,command,es_host,es_port,es_index,es_type):
        count = 0
        if ('mysql' in target_url):
            target_engine = create_engine(target_url,echo=False)
            target_conn = target_engine.connect()
            try:
                df_sql = pd.read_sql(command,target_conn)
                print(df_sql)
                count = df_sql.iloc[0,0]
            finally:
                target_conn.close()
        elif 'http://' in target_url:
            es = Elasticsearch([{'host':es_host, 'port': es_port}])
            res = es.search(
                index = es_index,
                doc_type = es_type,
                body = command
            )
            size = len(res.get('aggregations'))
            count = 0
            if size > 1:
                for j in range(size):
                    count += res.get('aggregations').get('aggs_result'+str(j+1)).get('value')
            else:
                count = res.get('aggregations').get('aggs_result').get('value')
        return count
    
    def until_now(self,start_time,end_time,task_id):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        try:
            sql = 'select * from  MNT_DATATREND_REPORT where STAT_DATA_ID = "{}" and TYPE = 1 ORDER BY DATA_START_DATE desc limit 1'.format(task_id)
            res = conn.execute(sql)
            res = res.fetchone()
            start_time = arrow.get(start_time).format('YYYY-MM-DD HH:mm:ss')
            if res != None:
                res = arrow.get(res['DATA_START_DATE']).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
                start_time = max(start_time,res)
            end_time = arrow.get(end_time).shift(days=-1).format('YYYY-MM-DD HH:mm:ss')
        finally:
            conn.close()
        return self.split_date(start_time,end_time)
    
class WarningRules:
    def insert_warning(self,df_rules,avg,report_id,table_id,start_time):
        end_time = arrow.get(start_time).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
        df_warning = pd.DataFrame()
        for i in range(len(df_rules)):
            pass
            rule_types = df_rules.loc[i,'TYPE']
            rule_key = df_rules.loc[i,'KEY']
            max = df_rules.loc[i,'ALARM_THRESHOLD_HIGH']
            min = df_rules.loc[i,'ALARM_THRESHOLD_LOWER']
            if Tool().rule_type(df_rules.loc[i,'TYPE'],start_time.format('YYYY-MM-DD HH:mm:ss')):
                break
            elif rule_types == 0:
                if rule_key == 'day-in-week-average-8':
                    last_avg = Tool().get_former_data(end_time,num=8,table_id=table_id,type='week')
                    print(last_avg)
                    df = Tool().data_compare_incr(avg=avg,last_avg=last_avg,min=min,max=max, report_id=report_id,warning_rule_id=df_rules.loc[i,'ID'],warning_rule_name=df_rules.loc[i,'NAME'],status=1)
                    df_warning = pd.concat([df_warning,df])
                    if len(df) > 0:
                        break
                elif rule_key == 'average-60':
                    last_avg = Tool().get_former_data(end_time,num=60,table_id=table_id,type='day')
                    print(last_avg)
                    df = Tool().data_compare_incr(avg=avg,last_avg=last_avg,min=min,max=max, report_id=report_id,warning_rule_id=df_rules.loc[i,'ID'],warning_rule_name=df_rules.loc[i,'NAME'],status=1)
                    df_warning = pd.concat([df_warning,df])
                    if len(df) > 0:
                        break
                elif rule_key == 'jundge-weekend':
                    df = is_weekend(df_now,df_rules[df_rules.index == i],start_time)
                    df_warning = pd.concat([df_warning,df])
                    if len(df) > 0:
                        break
        return df_warning

    def update_warning(self,df_rules,avg,report_id,table_id,start_time):
        end_time = arrow.get(start_time).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
        for i in range(len(df_rules)):
            max = df_rules.loc[i,'ALARM_THRESHOLD_HIGH']
            min = df_rules.loc[i,'ALARM_THRESHOLD_LOWER']
            if Tool().rule_type(df_rules.loc[i,'TYPE'],start_time.format('YYYY-MM-DD HH:mm:ss')):
                engine = create_engine(url,echo=False)
                conn = engine.connect()
                try:
                    conn.execute('update MNT_DATATREND_WARNING set STATUS = "4" where REPORT_ID = "{}"'.format(report_id))
                    update_flag = 4
                finally:
                    conn.close()
            elif df_rules.loc[i,'TYPE'] == 0:
                if df_rules.loc[i,'KEY'] == 'day-in-week-average-8':
                    last_avg = Tool().get_former_data(end_time,num=8,table_id=table_id,type='week')
                    update_flag = Tool().data_compare(avg=avg,last_avg=last_avg,min=min,max=max,rule_id=df_rules.loc[i,'ID'],rule_name=df_rules.loc[i,'NAME'],report_id=report_id)
                    if update_flag == 5:
                        break
                elif df_rules.loc[i,'KEY'] == 'average-60':
                    last_avg = Tool().get_former_data(end_time,num=60,table_id=table_id,type='day')
                    update_flag = Tool().data_compare(avg=avg,last_avg=last_avg,min=min,max=max,rule_id=df_rules.loc[i,'ID'],rule_name=df_rules.loc[i,'NAME'],report_id=report_id)
                    if update_flag == 5:
                        break
                elif df_rules.loc[i,'KEY'] == 'jundge-weekend':
                    #双休日怎么解决
                    pass

    #判断是否双休
    def is_weekend(self,df_today,df_rule,time):
        df_today = df_today.reset_index(drop=True)
        df_rule = df_rule.reset_index(drop=True)
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        week = pd.to_datetime(time,format='%Y-%m-%d %H:%M:%S').strftime("%w")
        df_unnormal = pd.DataFrame()
        try:
            for i in range(len(df_today)):
                if (week == '0') | (week == '6'):
                    conn.execute('update MNT_DATATREND_REPORT set STATUS=2 where ID={}'.format(df_today.loc[i,'ID']))
                    df_temp = pd.DataFrame()
                    df_temp['REPORT_ID'] = [df_today.loc[i,'ID']]
                    df_temp['WARNING_RULE_ID'] = [df_rule.loc[0,'ID']]
                    df_temp['STATUS'] = [1]
                    df_temp['CONTENT'] = ['统计日期为双休日']
                    df_temp['CREATE_TIME'] = [arrow.now().format('YYYY-MM-DD HH:mm:ss')]
                    df_unnormal = pd.concat([df_unnormal,df_temp])
                else :
                    conn.execute('update MNT_DATATREND_REPORT set STATUS=2 where ID={}'.format(df_today.loc[i,'ID']))
        finally:
            conn.close()
        return df_unnormal
    
class DefineModel:
    def auto_collect(self,start_time):
        tasks = Tool().get_task()
        i = 0
        while i < len(tasks):
            dates = Tool().until_now(tasks[i+6],start_time,tasks[i])
            for date in dates:
                engine = create_engine(url,echo=False)
                conn = engine.connect()
                try:
                    if Tool().is_mysql_have(date,1,int(tasks[i])):
                        task = tasks[i:i+9]
                        end_time = arrow.get(date).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
                        dm = DefineModel()
                        dm.dayStat(date,end_time,task)
                        dm.warning(date,end_time,sql)
                        if not Tool().is_mysql_have(date,2,int(tasks[i])):
                            #无周报
                            dm.weekStat(date,date,task)
                        else:
                            #有周报
                            Tool().update_data(target_url=tasks[i+1], command=tasks[i+2], time=date,date_type=2,data_source_type=tasks[i+5],table_id=int(tasks[i]),es_host=tasks[i+7],es_port=tasks[i+8],es_index=tasks[i+4],es_type=tasks[i+3])
                        if not Tool().is_mysql_have(date,3,int(tasks[i])):
                            #无月报
                            dm.monthStat(date,date,task)
                        else:
                            #有月报
                            Tool().update_data(target_url=tasks[i+1], command=tasks[i+2], time=date,date_type=3,data_source_type=tasks[i+5],table_id=int(tasks[i]),es_host=tasks[i+7],es_port=tasks[i+8],es_index=tasks[i+4],es_type=tasks[i+3])
                finally:
                    conn.close()
            i += 9
        print('collect is finish')
        
    #查看是否报警数据需要重跑--跑报警数据
    def run_warning_task(self):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        warning_sql = 'select * from MNT_DATATREND_WARNING where STATUS = 3'
        df = pd.read_sql(warning_sql,conn)
        df_rules = Tool().get_rules()
        df_now_data = pd.DataFrame()
        try:
            if len(df) > 0:
                #遍历错误信息
                for index,info in df.iterrows():
                    report_id = info['REPORT_ID']
                    df_info = Tool().get_warning_task(report_id).reset_index(drop=True)
                    #判断是哪个数据源
                    start_time = arrow.get(df_info.loc[0,'START_TIME'])
                    end_time = arrow.get(df_info.loc[0,'END_TIME'])
                    command = df_info.loc[0,'QUERY_SQL']
                    sql = Tool().replace_time_in_sql(sql=command,start_time=start_time,end_time=end_time)
                    if df_info.loc[0,'TYPE']==1:
                        data_url = 'mysql+mysqldb://'+df_info.loc[0,'USER_NAME']+":"+df_info.loc[0,'PASSWORD']+'@'+df_info.loc[0,'HOST']+':'+df_info.loc[0,'PORT']+'/'+df_info.loc[0,'SCHEMA_NAME']+'?charset=utf8'
                        data_engine = create_engine(data_url,echo=False)
                        data_conn = data_engine.connect()
                        try:
                            df_sql = pd.read_sql(sql,data_conn)
                            data_conn.close()
                            print(df_sql)
                            count = df_sql.iloc[0,0]
                        finally:
                            data_conn.close()
                    elif df_ino.loc[0,'TYPE']==2:
                        es = Elasticsearch([{'host':df_info.loc[0,'HOST'], 'port': df_info.loc[0,'PORT']}])
                        res = es.search(
                            index = df_info.loc[0,'SCHEMA_NAME'],
                            doc_type = df_info.loc[0,'TABLE_NAME'],
                            body = sql
                        )
                        size = len(res.get('aggregations'))
                        count = 0
                        if size > 1:
                            for j in range(size):
                                sum += res.get('aggregations').get('aggs_result'+str(j+1)).get('value')
                        else:
                            count = res.get('aggregations').get('aggs_result').get('value')
                    conn.execute('update MNT_DATATREND_REPORT set RESULT = "{}" where ID = {}'.format(count,report_id))
                    #报警规则检验
                    WarningRules().update_warning(df_rules=df_rules,avg=count,report_id=info['REPORT_ID'],table_id=int(df_info.loc[0,'ID']),start_time=start_time)
                    #更新周报
                    Tool().update_data(target_url=data_url, command=command, time=start_time,date_type=2,data_source_type=df_info.loc[0,'TYPE'],table_id=int(df_info.loc[0,'TABLE_ID']),es_host=df_info.loc[0,'HOST'],es_port=df_info.loc[0,'PORT'],es_index=df_info.loc[0,'SCHEMA_NAME'],es_type=df_info.loc[0,'TABLE_NAME'])
                    #更新月报
                    Tool().update_data(target_url=data_url, command=command, time=start_time,date_type=3,data_source_type=df_info.loc[0,'TYPE'],table_id=int(df_info.loc[0,'TABLE_ID']),es_host=df_info.loc[0,'HOST'],es_port=df_info.loc[0,'PORT'],es_index=df_info.loc[0,'SCHEMA_NAME'],es_type=df_info.loc[0,'TABLE_NAME'])
        finally:
            conn.close()
        print('check over')

    def dayStat(self,start_time,end_time,mysql_url=None):
        if mysql_url == None:
            mysql_url = Tool().get_task()
        i = 0
        df_final = pd.DataFrame()
        while i < len(mysql_url):
            sql = Tool().replace_time_in_sql(sql=mysql_url[i+2],start_time=start_time,end_time=end_time)
            print(sql)
            flag = Tool().is_mysql_have(time=start_time,type=1,task_id=int(mysql_url[i]))
            if flag:
                Tool().update_data(target_url=mysql_url[i+1], command=mysql_url[i+2], time=start_time,date_type=1,data_source_type=mysql_url[i+5],table_id=int(mysql_url[i]),es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
            else:
                df = pd.DataFrame()
                count = Tool().diff_datasource(target_url=mysql_url[i+1],command=sql,es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                df['RESULT'] = [count]
                df['STAT_DATA_ID'] = [int(mysql_url[i])]
                df['DATA_START_DATE'] = [start_time]
                df['DATA_END_DATE'] = [end_time]
                df_final = pd.concat([df_final,df])
            i += 9
        if len(df_final)>0:
            df_final['TYPE'] = 1
            df_final['STATUS'] = 1
            df_final['CREATE_TIME'] = arrow.now().format('YYYY-MM-DD HH:mm:ss')
            df_final = df_final.reset_index(drop=True)
            engine_to_mysql = create_engine(url,echo=False)
            conn_to_mysql = engine_to_mysql.connect()
            try:
                print(df_final)
                df_final.to_sql('MNT_DATATREND_REPORT',con=conn_to_mysql,if_exists='append',index=False)
            finally:
                conn_to_mysql.close()

    def befer_now_data(self,start_time,days=30):
        end_time = start_time
        start_time = arrow.get(start_time).shift(days=-days).format('YYYY-MM-DD HH:mm:ss')
        dates = Tool().split_date(start_time,end_time)
        mysql_url = Tool().get_task()
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        try:
            for start in dates:
                end = arrow.get(start).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
                i = 0
                while i<len(mysql_url):
                    sql = Tool().replace_time_in_sql(sql=mysql_url[i+2],start_time=start,end_time=end)
                    count = Tool().diff_datasource(target_url=mysql_url[i+1],command=sql,es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                    origin_res = conn.execute('select * from MNT_DATATREND_REPORT where DATA_START_DATE >= "{}" and DATA_START_DATE < "{}" and TYPE = 1 and STAT_DATA_ID = {}'.format(start,end,int(mysql_url[i])))
                    origin_res = origin_res.fetchone()
                    if origin_res != None:
                        origin_result = origin_res['RESULT']
                        df_rules = Tool().get_rules()
                        if origin_result != count:
                            print('data changes ! update data !')
                            conn.execute('update MNT_DATATREND_REPORT set RESULT = {} where DATA_START_DATE >= "{}" and DATA_START_DATE < "{}" and TYPE = 1 and STAT_DATA_ID = {}'.format(count,start,end,int(mysql_url[i])))
                            #更新周报
                            Tool().update_data(target_url=mysql_url[i+1], command=sql, time=start,date_type=2,data_source_type=mysql_url[i+5],table_id=int(mysql_url[i]),es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                            #更新月报
                            Tool().update_data(target_url=mysql_url[i+1], command=sql, time=start,date_type=3,data_source_type=mysql_url[i+5],table_id=int(mysql_url[i]),es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                            print('check data')
                            res = conn.execute('select * from MNT_DATATREND_WARNING where REPORT_ID = {}'.format(origin_res['ID']))
                            if res.fetchone() != None:
                                #如果warning表中有数据，update
                                WarningRules().update_warning(df_rules=df_rules,avg=count,report_id=origin_res['ID'],table_id=origin_res['STAT_DATA_ID'],start_time=start)
                            else:
                                #如果warning表中无数据，insert
                                df = WarningRules().insert_warning(df_rules=df_rules,avg=count,report_id=origin_res['ID'],table_id=origin_res['STAT_DATA_ID'],start_time=start)
                                df.to_sql('MNT_DATATREND_WARNING',con=conn,if_exists='append',index=False)
                        else:
                            print('data did not change')
                    i += 9
        finally:
            conn.close()

    def warning(self,start_time,end_time,sql=None):
        engine = create_engine(url,echo=False)
        conn = engine.connect()
        try:
            if sql == None:
                sql = 'select * from MNT_DATATREND_REPORT where DATA_START_DATE >= "{}" and  DATA_END_DATE <= "{}" and TYPE = 1 and STATUS = 1'.format(start_time,end_time)
            df_now = pd.read_sql(sql,conn)
            df_now = df_now.reset_index(drop=True)
            warning_rules = Tool().get_rules()
            warning_rules = warning_rules.sort_values(by='ORDER',ascending=True).reset_index(drop=True)
            df_warning = pd.DataFrame()
            for i in range(len(df_now)):
                avg = df_now.loc[i,'RESULT']
                df = WarningRules().insert_warning(df_rules=warning_rules,avg=avg,report_id=df_now.loc[i,'ID'],table_id=df_now.loc[i,'STAT_DATA_ID'],start_time=start_time)
                df_warning = pd.concat([df_warning,df])
            # print(df_warning)
            df_warning.to_sql('MNT_DATATREND_WARNING',con=conn,if_exists='append',index=False)
        finally:
            conn.close()

    def weekStat(self,start_time,end_time,mysql_url=None):
        # start = start_time
        is_monday = (pd.to_datetime(arrow.get((arrow.get(end_time))).format('YYYY-MM-DD HH:mm:ss')).strftime('%w') == '1')
        if mysql_url == None:
            mysql_url = Tool().get_task()
            start_time = arrow.get(end_time).shift(weeks=-1).format('YYYY-MM-DD HH:mm:ss')
        else:
            while pd.to_datetime(start_time).strftime('%w') != '1':
                start_time = arrow.get(start_time).shift(days=-1).format('YYYY-MM-DD HH:mm:ss')
            while (pd.to_datetime(end_time).strftime('%w') != '1'):
                end_time = arrow.get(end_time).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
            if (start_time == end_time) & (pd.to_datetime(start_time).strftime('%w') == '1'):
                end_time = arrow.get(end_time).shift(weeks=1).format('YYYY-MM-DD HH:mm:ss')
            is_monday = True
        i = 0
        df_final = pd.DataFrame()
        while i < len(mysql_url):
            is_mysql_exists = not Tool().is_mysql_have(start_time,2,int(mysql_url[i]))
            if is_monday & is_mysql_exists:
                sql = Tool().replace_time_in_sql(sql=mysql_url[i+2],start_time=start_time,end_time=end_time)
                flag = Tool().is_mysql_have(time=start_time,type=2,task_id=int(mysql_url[i]))
                if flag:
                    Tool().update_data(target_url=mysql_url[i+1], command=mysql_url[i+2], time=start_time,date_type=2,data_source_type=mysql_url[i+5],table_id=int(mysql_url[i]),es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                else:
                    df_temp = pd.DataFrame()
                    count = Tool().diff_datasource(target_url=mysql_url[i+1],command=sql,es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                    df_temp['STAT_DATA_ID'] = [int(mysql_url[i])]
                    df_temp['DATA_START_DATE'] = [start_time]
                    df_temp['DATA_END_DATE'] = [end_time]
                    df_temp['RESULT'] = [count]
                    df_final = pd.concat([df_final,df_temp])
            i += 9
        if len(df_final)>0:
            df_final['TYPE'] = 2
            df_final['STATUS'] = 1
            df_final['CREATE_TIME'] = arrow.now().format('YYYY-MM-DD HH:mm:ss')
            df_final = df_final.reset_index(drop=True)
            engine_to_mysql = create_engine(url,echo=False)
            conn_to_mysql = engine_to_mysql.connect()
            try:
                print(df_final)
                df_final.to_sql('MNT_DATATREND_REPORT',con=conn_to_mysql,if_exists='append',index=False)
            finally:
                conn_to_mysql.close()
            
    def monthStat(self,start_time,end_time,mysql_url=None):
        first_of_month = (pd.to_datetime(arrow.get((arrow.get(end_time))).format('YYYY-MM-DD HH:mm:ss')).strftime('%d') == '01')
        if mysql_url == None:
            mysql_url = Tool().get_task()
            start_time = arrow.get(end_time).shift(months=-1).format('YYYY-MM-DD HH:mm:ss')
        else:
            while pd.to_datetime(start_time).strftime('%d') != '01':
                start_time = arrow.get(start_time).shift(days=-1).format('YYYY-MM-DD HH:mm:ss')
            while (pd.to_datetime(end_time).strftime('%d') != '01'):
                end_time = arrow.get(end_time).shift(days=1).format('YYYY-MM-DD HH:mm:ss')
            if (start_time == end_time) & (pd.to_datetime(start_time).strftime('%d') == '01'):
                end_time = arrow.get(end_time).shift(months=1).format('YYYY-MM-DD HH:mm:ss')
            first_of_month = True
        i = 0
        df_final = pd.DataFrame()
        while i < len(mysql_url):
            is_mysql_exists = not Tool().is_mysql_have(start_time,3,int(mysql_url[i]))
            if first_of_month & (is_mysql_exists):
                sql = Tool().replace_time_in_sql(sql=mysql_url[i+2],start_time=start_time,end_time=end_time)
                flag = Tool().is_mysql_have(time=start_time,type=3,task_id=int(mysql_url[i]))
                if flag:
                    Tool().update_data(target_url=mysql_url[i+1], command=mysql_url[i+2], time=start_time,date_type=3,data_source_type=mysql_url[i+5],table_id=int(mysql_url[i]),es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                else:
                    df_temp = pd.DataFrame()
                    count = Tool().diff_datasource(target_url=mysql_url[i+1],command=sql,es_host=mysql_url[i+7],es_port=mysql_url[i+8],es_index=mysql_url[i+4],es_type=mysql_url[i+3])
                    df_temp['STAT_DATA_ID'] = [int(mysql_url[i])]
                    df_temp['DATA_START_DATE'] = [start_time]
                    df_temp['DATA_END_DATE'] = [end_time]
                    df_temp['RESULT'] = [count]
                    df_final = pd.concat([df_final,df_temp])
            i += 9
        if len(df_final)>0:
            df_final['TYPE'] = 3
            df_final['STATUS'] = 1
            df_final['CREATE_TIME'] = arrow.now().format('YYYY-MM-DD HH:mm:ss')
            df_final = df_final.reset_index(drop=True)
            engine_to_mysql = create_engine(url,echo=False)
            conn_to_mysql = engine_to_mysql.connect()
            try:
                print(df_final)
                df_final.to_sql('MNT_DATATREND_REPORT',con=conn_to_mysql,if_exists='append',index=False)
            finally:
                conn_to_mysql.close()

class DefineFlow:
    def __init__(self,start_time,end_time):
        self.start_time = start_time
        self.end_time = end_time
        
    def flow(self):
        dates = Tool().split_date(self.start_time,self.end_time)
        models = DefineModel()
        models.befer_now_data(start_time=self.start_time)
        for start in dates:
            end = arrow.get(start).shift(days=1).strftime('%Y-%m-%d %H:%M:%S')
            print('check data of the past')
            models.auto_collect(start_time=start)
            print('The data of the past are completed')
            print('check warning of th past')
            models.run_warning_task()
            print('The warning of the past are completed')
            models.dayStat(start_time=start,end_time=end)
            print('Complete daily statistics')
            models.warning(start_time=start,end_time=end)
            print('Check completed')
            models.weekStat(start_time=start,end_time=end)
            print('Complete weekly statistics')
            models.monthStat(start_time=start,end_time=end)
            print('Complete monthly statistics')
            print('Task is successfully and no failed')
            
if __name__ == "__main__":
    print('number of parameters is ' + str(len(sys.argv)))
    if len(sys.argv) != 3:
        print('Uage: python file_name start_time end_time')
        sys.exit(1)
    start_time = arrow.get(sys.argv[1]).format('YYYY-MM-DD HH:mm:ss')
    end_time = arrow.get(sys.argv[2]).format('YYYY-MM-DD HH:mm:ss')
    run = DefineFlow(start_time,end_time)
    run.flow()
    print(arrow.now().format('YYYY-MM-DD HH:mm:ss'))