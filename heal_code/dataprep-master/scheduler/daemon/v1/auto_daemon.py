import pymysql
import time
import pandas as pd
import os
from sqlalchemy import create_engine
import random

url = 'mysql+mysqldb://root:bigdata@mysql_master:3306/monitor?charset=utf8'
os.system('rm -rf  /scheduler/daemon/logs/*.pid')
if not os.path.exists('/scheduler/daemon/logs/'):
    os.system('mkdir -p /scheduler/daemon/logs/')
if not os.path.exists('/scheduler/dp_code/logs/'):
    os.system('mkdir -p /scheduler/dp_code/logs/')
while True:
    engine = create_engine(url,echo=False,pool_recycle=3600)
    conn = engine.connect()
    try:
        sql = 'select * from MNT_DP_TASKS WHERE STATUS = 1'
        df = pd.read_sql(sql,conn)
    except:
        df = pd.DataFrame()
    finally:
        conn.close()
    for i in range(len(df)):
        if not os.path.exists('/scheduler/daemon/logs/'+str(df.loc[i,'MODULE_NAME'])+'_daemon.pid'):
            os.system('python /scheduler/daemon/daemon_class.py start ' + df.loc[i,'COMMAND_TYPE'] + ' ' + df.loc[i,'DATE_TYPE'] + ' ' + df.loc[i,'MODULE_NAME'] + ' ' + df.loc[i,'CODE_NAME'] + ' ' + str(df.loc[i,'CODE_MODULE']))
    time.sleep(random.randint(0,300))