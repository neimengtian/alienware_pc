import pymysql
import time
import pandas as pd
import os
from sqlalchemy import create_engine
import random
import logging

def get_logger(logger_name, logger_level, log_abs_file):
    logger = logging.getLogger(logger_name)
    logger.setLevel(logger_level)
    fh = logging.FileHandler(filename=log_abs_file)
    datefmt = '%z, %d %b %Y %H:%M:%S'
    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s', datefmt)
    fh.setFormatter(formatter)
    logger.addHandler(fh)
    return logger

def kill_waste_process(compile='] <defunct>'):
    lines = os.popen('ps -lax').read().split('\n')
    for line in lines:
        if compile in line:
            pid = [i for i in line.split(' ') if i != ''][2]
            os.system(f'kill {pid}')

def create_conn(url, logger):
    try:
        logger.info('开始创建数据库连接')
        engine = create_engine(url,echo=False,pool_recycle=3600)
        conn = engine.connect()
        logger.info('创建数据库连接成功')
        return conn
    except Exception as e:
        logger.error('创建数据库连接失败')
        logger.error(e)

def run_sql(url,sql,return_df,logger):
    conn = create_conn(url, logger)
    if return_df:
        if conn:
            try:
                logger.info('准备执行SQL......')
                df = pd.read_sql(sql,conn)
                logger.info('执行SQL成功')
            except Exception as e:
                logger.error(e)
        else:
            df = pd.DataFrame()
        return df
    else:
        if conn:
            try:
                logger.info('准备执行SQL......')
                conn.execute(sql)
                logger.info('执行SQL成功')
            except Exception as e:
                logger.error(e)
    if conn:
        conn.close()
    
def main(url, log_path, dp_log_path, ):
    if not os.path.exists(log_path):
        os.system(f'mkdir -p {log_path}')
    if not os.path.exists(dp_log_path):
        os.system(f'mkdir -p {dp_log_path}')

    boot_logger = get_logger('BOOT_PROCESS', logging.WARNING, os.path.join(log_path, 'BOOT_PROCESS.log'))

    while True:
        sql = 'select * from MNT_DP_TASKS WHERE STATUS = 1'
        df = run_sql(url, sql, True, boot_logger)
        for i in range(len(df)):
            if not os.path.exists(f"{log_path}/{str(df.loc[i,'MODULE_NAME'])}_daemon.pid"):
                os.system(f"python {work_path}/daemon_class.py start {df.loc[i,'COMMAND_TYPE']} {df.loc[i,'DATE_TYPE']} {df.loc[i,'MODULE_NAME']} {df.loc[i,'CODE_NAME']} {str(df.loc[i,'CODE_MODULE'])}")
                boot_logger.warning(f"{df.loc[i,'MODULE_NAME']} - 守护进程已启动")
        kill_waste_process()
        time.sleep(random.randint(0,300))

if __name__ == '__main__':
    # url = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/monitor?charset=utf8'
    url = 'mysql+mysqldb://root:bigdata@mysql_master:3306/monitor?charset=utf8'
    work_path = os.path.dirname(os.path.abspath(__file__))
    log_path = os.path.join(work_path,'logs')
    dp_log_path = os.path.join(work_path,os.pardir,'dp_code','logs')
    os.system(f'rm -rf  {log_path}/*.pid')
    main(url, log_path, dp_log_path)