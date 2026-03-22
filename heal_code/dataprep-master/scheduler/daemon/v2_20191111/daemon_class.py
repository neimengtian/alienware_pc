from elasticsearch import Elasticsearch
import os
import sys
import time
from sqlalchemy import create_engine
import numpy as np
import pandas as pd
import datetime
import threading
import atexit
import arrow
import signal
import re
import pymysql
import random
import logging
from auto_daemon import get_logger, run_sql

es_host = 'es-node1'
es_port = 9200
mysql_url = 'mysql+mysqldb://root:bigdata@mysql_master:3306/monitor?charset=utf8'
# mysql_url = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/monitor?charset=utf8'

daemon_work_path = os.path.dirname(os.path.abspath(__file__))
daemon_log_path = os.path.join(daemon_work_path,'logs')
dp_work_path = os.path.join(daemon_work_path,os.pardir,'dp_code')
dp_log_path = os.path.join(dp_work_path,'logs')

class Daemon:
    def __init__(self, pidfile=f'{daemon_log_path}/daemon.pid',stdin='/dev/null',stdout='/dev/null',stderr='/dev/null' , logger=''):
        self.pidfile = pidfile
        self.stdin = stdin
        self.stdout = stdout
        self.stderr = stderr
        self.logger = logger

    def daemonize(self):
        if os.path.exists(self.pidfile):
            self.logger.warning('Already running')
            sys.exit(1)
        try:
            if os.fork() > 0:
                sys.exit(0)
        except OSError as e:
            self.logger.error("fork #1 faild:(%d) %s\n" % (e.errno,e.strerror))
            sys.exit(1)
        
        os.chdir(daemon_work_path)
        os.umask(0)
        os.setsid()

        try:
            if os.fork() > 0:
                sys.exit(0)
        except OSError as e:
            self.logger.error("fork #2 faild:(%d) %s\n" % (e.errno,e.strerror))
            sys.exit(1)
        
        sys.stdout.flush()
        sys.stderr.flush()

        if os.path.isdir(daemon_log_path):
            pass
        else:
            os.mkdir(daemon_log_path)

        with open(self.stdin,'r') as si:
            os.dup2(si.fileno(),sys.stdin.fileno())
        with open(self.stdout,'a+') as so:
            os.dup2(so.fileno(),sys.stdin.fileno())
        with open(self.stderr,'a+') as se:
            os.dup2(se.fileno(),sys.stdin.fileno())

        pid = os.getpid()
        with open(self.pidfile,'w') as pf:
            print(pid,file=pf)

        atexit.register(lambda : (self.logger.warning(f'process is killed. pid = {pid}'), os.remove(self.pidfile)))
        signal.signal(signal.SIGTERM,self._sigterm_handler) 

    @staticmethod
    def _sigterm_handler(signo,frame):
        raise SystemExit(1)

    def start(self,command,type,model,code,code_models):
        try:
            self.daemonize()
        except RuntimeError as e:
            self.logger.error(e)
            sys.exit(1)
        self.run(command,type,model,code,code_models)

    def stop(self,path):
        try:
            if os.path.exists(path):
                with open(path) as f:
                    os.kill(int(f.read()),signal.SIGKILL)
                os.remove(path)
            else:
                self.logger.error('Not running.')
                sys.exit(1)
        except OSError as e:
            if 'No such process' in str(e) and os.path.exists(self.pidfile):
                self.logger.error(e)
                os.remove(self.pidfile)

    def restart(self,command,type,model,code,code_models):
        self.stop(f'{daemon_log_path}/{model}_daemon.pid')
        self.start(command,type,model,code,code_models)

    def run(self,command,type,model,code,code_models):
        self.logger.warning(f'Daemon started with pid {os.getpid()}\n')
        while True:
            time_now = arrow.now().format('YYYYMMDD')
            self.logger.info('开始获取任务')
            apply_sql = "select * from MNT_SCHEDULE_TASK where SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 150 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 150 minute) AND STATUS = 0".format(model)
            # df = pd.read_sql(apply_sql,conn)
            df = run_sql(url=mysql_url,sql=apply_sql,return_df=True, logger=self.logger)
            self.logger.info('获取到的任务数量为：'+str(len(df)))
            for i in range(len(df)):
                status = df.loc[i,'STATUS']
                if status == 0:
                    retry_times = df.loc[i,'RETRY_TIMES']
                    self.logger.info('开始执行第'+str(i+1)+'个任务')
                    if type=='day':
                        start_time = arrow.get(df.loc[i,'DATA_FROM_TIME']).shift(days=-6).format('YYYY-MM-DD')
                        end_time = arrow.get(df.loc[i,'DATA_TO_TIME']).format('YYYY-MM-DD')
                    elif type == 'month':
                        start_time = arrow.get(df.loc[i,'DATA_FROM_TIME']).shift(months=-2).format('YYYY-MM-DD')
                        end_time = arrow.get(df.loc[i,'DATA_TO_TIME']).shift(months=-1).format('YYYY-MM-DD')
                    if (df.loc[i,'TRIGGER_TYPE'] == 1)&(command == 'luigi'):
                        es = Elasticsearch([{'host':es_host,'port':es_port}])
                        if 'update_log' in list(es.indices.get_alias('*')):
                            es.indices.delete(index='update_log')
                    runing_sql = "UPDATE MNT_SCHEDULE_TASK SET STATUS = 1,WORK_START_TIME='{}' WHERE SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 150 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 150 minute) AND STATUS = 0".format(arrow.now().format('YYYY-MM-DD HH:mm:ss'),model)
                    run_sql(url=mysql_url,sql=runing_sql,return_df=False, logger=self.logger)
                    self.logger.info('更新任务状态为：1----任务正在运行')
                    codes = code_models.split(',')
                    if command == 'luigi':
                        for code_model in codes:
                            self.logger.info(f"执行命令：PYTHONPATH='{dp_work_path}' luigi --module {code} {code_model} --local-scheduler --start {start_time} --stop {end_time}")
                            try:
                                if code_model == codes[0]:
                                    os.system(f"PYTHONPATH='{dp_work_path}' luigi --module {code} {code_model} --local-scheduler --start {start_time} --stop {end_time} > {dp_log_path}/{model}/{model}_{time_now}_{retry_times}.log 2>&1")
                                else:
                                    os.system(f"PYTHONPATH='{dp_work_path}' luigi --module {code} {code_model} --local-scheduler --start {start_time} --stop {end_time} >> {dp_log_path}/{model}/{model}_{time_now}_{retry_times}.log 2>&1")
                            except:
                                self.logger.error("Error -- 任务报错")
                    elif command == 'python':
                        self.logger.info(f"执行命令：python {dp_work_path}/{code}.py {start_time} {end_time}" )
                        try:
                            os.system(f"python {dp_work_path}/{code}.py {start_time} {end_time} > {dp_log_path}/{model}/{model}_{time_now}_{retry_times}.log 2>&1")
                        except:
                            self.logger.error("Error -- 任务报错")
                    self.logger.info('第'+str(i+1)+'个任务已完成')       
                    fd = open(f"{dp_log_path}/{model}/{model}_{time_now}_{retry_times}.log",'r')
                    lines = fd.readlines()
                    fd.close()
                    log = ''.join(lines)
                    tasks_num = 1
                    if command == 'luigi':
                        tasks_num = len(codes)
                    success_flag = len(re.findall(r'successfully',log)) + len(re.findall(r'Did not run any tasks',log))
                    no_failed_flag = len(re.findall(r'no failed',log))
                    self.logger.warning('tasks_num = ' + str(tasks_num))
                    self.logger.warning('sucess_flag_num = ' + str(success_flag))
                    self.logger.warning('no_failed_flag_num = ' + str(no_failed_flag))
                    if (success_flag == no_failed_flag) & (success_flag== tasks_num):
                        
                        success_sql = "UPDATE MNT_SCHEDULE_TASK SET STATUS = 2,WORK_END_TIME='{}',RESULT='成功' WHERE SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 150 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 150 minute) AND STATUS = 1".format(arrow.now().format('YYYY-MM-DD HH:mm:ss'),model)
                        run_sql(url=mysql_url,sql=success_sql,return_df=False, logger=self.logger)
                        self.logger.warning('更改任务完成状态:2')

                    else:
                        faild_sql = "UPDATE MNT_SCHEDULE_TASK SET STATUS=3,WORK_END_TIME='{}',RESULT='失败' WHERE SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 150 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 150 minute)  AND STATUS = 1".format(arrow.now().format('YYYY-MM-DD HH:mm:ss'),model)
                        run_sql(url=mysql_url,sql=faild_sql,return_df=False, logger=self.logger)
                        self.logger.error('更改任务完成状态:3')
                    if command == 'luigi':
                        self.logger.info('删除执行任务时生成的PKL文件')
                        os.system(f"rm -rf {daemon_work_path}/*.pkl")
                        os.system(f"rm -rf {daemon_work_path}/*.json")
                        os.system(f"rm -rf {dp_work_path}/*.pkl")
                        os.system(f"rm -rf {dp_work_path}/*.json")
                else:
                    print('status is not ready')
                self.logger.info('第'+ str(i+1) +'个任务已完成')
            self.logger.info('-----------------------------'*2)
            if type == 'month':
                time.sleep(random.randint(60*60*1,60*60*2))
            else:
                time.sleep(random.randint(0,300))

if __name__ == "__main__":
    command_type = sys.argv[2] # luigi/python
    exec_style = sys.argv[3] # day/month
    scheudle_name = sys.argv[4] # 任务名 DP_DANQIAO
    code_name = sys.argv[5] # 脚本名
    code_module = sys.argv[6] # 脚本内的任务名(方法名/类名)

    if not os.path.isdir(f'{dp_log_path}/{scheudle_name}'):
        os.mkdir(f'{dp_log_path}/{scheudle_name}')

    PIDFILE = f'{daemon_log_path}/{scheudle_name}_daemon.pid'
    errpath = outpath = f'{daemon_log_path}/{scheudle_name}.log'

    logger = get_logger(scheudle_name, logging.INFO, outpath)
    daemon = Daemon(pidfile=PIDFILE,stdout=outpath,stderr=errpath, logger=logger)

    daemon.start(command=command_type, type=exec_style, model=scheudle_name, code=code_name,code_models=code_module)
