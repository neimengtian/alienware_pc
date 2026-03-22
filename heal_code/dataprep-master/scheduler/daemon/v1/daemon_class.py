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

es_host = 'es-node1'
es_port = 9200
mysql_url = 'mysql+mysqldb://root:bigdata@mysql_master:3306/monitor?charset=utf8'
class Daemon:
    def __init__(self, pidfile='/scheduler/daemon/logs/daemon.pid',stdin='/dev/null',stdout='/dev/null',stderr='/dev/null'):
        self.pidfile = pidfile
        self.stdin = stdin
        self.stdout = stdout
        self.stderr = stderr

    def daemonize(self):
        if os.path.exists(self.pidfile):
            sys.stderr.write('Already running')
            sys.exit(1)
        try:
            if os.fork() > 0:
                sys.exit(0)
        except OSError as e:
            sys.stderr.write("fork #1 faild:(%d) %s\n" % (e.errno,e.strerror))
            sys.exit(1)
        
        os.chdir('/scheduler/daemon/')
        os.umask(0)
        os.setsid()

        try:
            if os.fork() > 0:
                sys.exit(0)
        except OSError as e:
            sys.stderr.write("fork #2 faild:(%d) %s\n" % (e.errno,e.strerror))
            sys.exit(1)
        
        sys.stdout.flush()
        sys.stderr.flush()

        if os.path.isdir('/scheduler/daemon/logs/'):
            pass
        else:
            os.mkdir('/scheduler/daemon/logs/')

        with open(self.stdin,'r') as si:
            os.dup2(si.fileno(),sys.stdin.fileno())
        with open(self.stdout,'a+') as so:
            os.dup2(so.fileno(),sys.stdin.fileno())
        with open(self.stderr,'a+') as se:
            os.dup2(se.fileno(),sys.stdin.fileno())

        with open(self.pidfile,'w') as pf:
            print(os.getpid(),file=pf)

        atexit.register(lambda : os.remove(self.pidfile))
        signal.signal(signal.SIGTERM,self._sigterm_handler) 

    @staticmethod
    def _sigterm_handler(signo,frame):
        raise SystemExit(1)

    def start(self,command,type,model,code,code_models):
        try:
            self.daemonize()
        except RuntimeError as e:
            print(e,file=sys.stderr)
            sys.exit(1)
        self.run(command,type,model,code,code_models)

    def stop(self,path):
        try:
            if os.path.exists(path):
                with open(path) as f:
                    os.kill(int(f.read()),signal.SIGKILL)
                os.remove(path)
            else:
                print('Not running.', file=sys.stderr)
                sys.exit(1)
        except OSError as e:
            if 'No such process' in str(e) and os.path.exists(self.pidfile):
                os.remove(self.pidfile)

    def restart(self,command,type,model,code,code_models):
        self.stop('/scheduler/daemon/logs/' + model + '_daemon.pid')
        self.start(command,type,model,code,code_models)
    def run_sql(self,url,sql,return_df):
        self.printfile('开始连接数据库',self.stdout)
        engine = create_engine(mysql_url,echo=False,pool_recycle=3600)
        conn = engine.connect()
        self.printfile('连接成功',self.stdout)
        try:
            if return_df:
                df = pd.read_sql(sql,conn)
                return df
            else:
                conn.execute(sql)
            self.printfile('正常断开连接',self.stdout)
        except:
            self.printfile('Error -- 数据库连接中断',self.stderr)
        finally:
            conn.close()

    def printfile(self,content,path):
        with open(path, 'a') as f:
            print(arrow.now().format('YYYY-MM-DD HH:mm:ss') + ' -- ' + content, file=f)

    def run(self,command,type,model,code,code_models):
        sys.stdout.write('Daemon started with pid {}\n'.format(os.getpid()))
        while True:
            time_now = arrow.now().format('YYYY-MM-DD')
            self.printfile('开始获取任务',self.stdout)
            apply_sql = "select * from MNT_SCHEDULE_TASK where SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 30 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 30 minute) AND STATUS = 0".format(model)
            # df = pd.read_sql(apply_sql,conn)
            df = self.run_sql(url=mysql_url,sql=apply_sql,return_df=True)
            self.printfile('获取到的任务数量为：'+str(len(df)),self.stdout)
            for i in range(len(df)):
                status = df.loc[i,'STATUS']
                if status == 0:
                    self.printfile('开始执行第'+str(i+1)+'个任务',self.stdout)
                    if type=='day':
                        start_time = arrow.get(df.loc[i,'DATA_FROM_TIME']).shift(days=-6).format('YYYY-MM-DD')
                        end_time = arrow.get(df.loc[i,'DATA_TO_TIME']).format('YYYY-MM-DD')
                    elif type == 'month':
                        start_time = arrow.get(df.loc[i,'DATA_FROM_TIME']).shift(months=-3).format('YYYY-MM-DD')
                        end_time = arrow.get(df.loc[i,'DATA_TO_TIME']).format('YYYY-MM-DD')
                    if (df.loc[i,'TRIGGER_TYPE'] == 1)&(command == 'luigi'):
                        es = Elasticsearch([{'host':es_host,'port':es_port}])
                        if 'update_log' in list(es.indices.get_alias('*')):
                            es.indices.delete(index='update_log')
                    runing_sql = "UPDATE MNT_SCHEDULE_TASK SET STATUS = 1,WORK_START_TIME='{}' WHERE SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 30 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 30 minute) AND STATUS = 0".format(arrow.now().format('YYYY-MM-DD HH:mm:ss'),model)
                    self.run_sql(url=mysql_url,sql=runing_sql,return_df=False)
                    self.printfile('更新任务状态为：1----任务正在运行',self.stdout)
                    if command == 'luigi':
                        for code_model in code_models.split(','):
                            self.printfile("执行命令：PYTHONPATH='/scheduler/dp_code/.' luigi --module " + code + " " + code_model +" --local-scheduler --start "+ start_time + " --stop " + end_time,self.stdout)
                            try:
                                os.system("PYTHONPATH='/scheduler/dp_code/.' luigi --module " + code + " " + code_model +" --local-scheduler --start "+ start_time + " --stop " + end_time + " >> /scheduler/dp_code/logs/" + model + "/" + model + "_" + time_now + ".log 2>&1")
                            except:
                                self.printfile("Error -- 任务报错",self.stdout)
                    elif command == 'python':
                        self.printfile("执行命令：python /scheduler/dp_code/"+code + ".py " + start_time + " " + end_time,self.stdout)
                        try:
                            os.system("python /scheduler/dp_code/"+code + ".py " + start_time + " " + end_time + " >> /scheduler/dp_code/logs/" + model + "/" + model + "_" + time_now + ".log 2>&1")
                        except:
                            self.printfile("Error -- 任务报错",self.stdout)
                    self.printfile('第'+str(i+1)+'个任务已完成',self.stdout)
                    log_file = os.popen("cat /scheduler/dp_code/logs/" + model + "/" + model + "_" + time_now + ".log")
                    log = log_file.read()
                    print(log)
                    if ((log.find('successfully') != -1) | (log.find('Did not run any tasks') != -1)) & (log.find('no failed') != -1):
                        success_sql = "UPDATE MNT_SCHEDULE_TASK SET STATUS = 2,WORK_END_TIME='{}',RESULT='成功' WHERE SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 30 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 30 minute) AND STATUS = 1".format(arrow.now().format('YYYY-MM-DD HH:mm:ss'),model)
                        self.run_sql(url=mysql_url,sql=success_sql,return_df=False)
                        self.printfile('更改任务完成状态:2',self.stdout)
                        os.system("rm -rf /scheduler/dp_code/logs/" + model + "/" + model + "_" + time_now + ".log")
                    else:
                        faild_sql = "UPDATE MNT_SCHEDULE_TASK SET STATUS=3,WORK_END_TIME='{}',RESULT='失败' WHERE SYSTEM_ID = '{}' AND PLAN_WORK_TIME >= date_sub(now(), interval 30 minute) AND PLAN_WORK_TIME <= date_add(now(), interval 30 minute)  AND STATUS = 1".format(arrow.now().format('YYYY-MM-DD HH:mm:ss'),model)
                        self.run_sql(url=mysql_url,sql=faild_sql,return_df=False)
                        self.printfile('更改任务完成状态:3',self.stdout)
                    if command == 'luigi':
                        self.printfile('删除执行任务时生成的PKL文件',self.stdout)
                        os.system("rm -rf /scheduler/daemon/*.pkl")
                        os.system("rm -rf /scheduler/daemon/*.json")
                        os.system("rm -rf /scheduler/dp_code/*.pkl")
                        os.system("rm -rf /scheduler/dp_code/*.json")
                else:
                    print('status is not ready')
                self.printfile('第'+ str(i+1) +'个任务已完成',self.stdout)
            self.printfile('-----------------------------'*2,self.stdout)
            if type == 'month':
                time.sleep(random.randint(60*60*1,60*60*2))
            else:
                time.sleep(random.randint(0,300))

if __name__ == "__main__":
    # if not os.path.isdir('/scheduler/dp_code/logs/' + sys.argv[4] + '/'):
    #     os.mkdir('/scheduler/dp_code/logs/' + sys.argv[4] + '/')
    # if not os.path.isdir('/scheduler/daemon/logs/' + sys.argv[4] + '/'):
    #     os.mkdir('/scheduler/daemon/logs/' + sys.argv[4] + '/')

    PIDFILE = '/scheduler/daemon/logs/' + sys.argv[4] + '_daemon.pid'
    outpath = '/scheduler/daemon/logs/' + sys.argv[4] + '.log'#+arrow.now().format('YYYYMMDD')+'.log'
    errpath = '/scheduler/daemon/logs/' + sys.argv[4] + '.log'#+arrow.now().format('YYYYMMDD')+'.log'
    daemon = Daemon(pidfile=PIDFILE,stdout=outpath,stderr=errpath)

    daemon.start(command=sys.argv[2],type=sys.argv[3],model=sys.argv[4],code=sys.argv[5],code_models=sys.argv[6])
