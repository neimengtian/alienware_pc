import os
import datetime
import click
import sys
import unittest
from functools import partial
from asyncjob import run_factory
import json
from loguru import logger
from config import config_cls, FUNC_LIST, __version__
from confluent_kafka import Consumer
from joblib import load
from utils import async_ms, DummpyMsg
from sofa.flows import sofa_nearby_func, sofa_worst_func
from aki.flows import aki_pred_func
from apache.flows import apache_func
from sepsis.flows import sepsis_func
import pandas as pd
import redis
from utils.simulator import (
    Simulator, get_events, sql2event, 
)
from utils.checker import (
    df_s3_profile, 
)
# For pickle pipeline, in the __main__ module, preprocessing must be defined.
# from trans.inference import load_pipe


config = config_cls[os.getenv('ENV', 'default')]()


log_config = {
    "handlers": [
        {"sink": sys.stdout, "level": "DEBUG" if config.DEBUG else "INFO"},
    ],
}


logger.configure(**log_config)
if config.LOG_FILE:
    logger.add(config.LOG_FILE, rotation="500 MB")
logger.info(f"ENV = {os.getenv('ENV', 'default')}")

@click.group()
def cli():
    pass

# shorter than 2 is a magic number to disable redis cache
if len(config.REDIS_HOST) > 2:
    REDIS_POOL = redis.ConnectionPool(
        host=config.REDIS_HOST,
        port=config.REDIS_PORT,
        db=config.REDIS_DEFAULT_DB,
    )
else:
    REDIS_POOL = None

from utils.queue_api import produce_msgs

# output_schema, do we need generte timestamp for kafka?
OUTPUT_SCHEMA = {
    'SCHEDULED_TIME': None,
    'EXT': None, # '扩展字段，解决差异性'
    'FINISH_STATUS': None, # '完成状态，1-未完成、2-已完成、3-不适用',
    'PATIENT_ID': None, 
    'INHOS_TIMES': None,
    'PARAM': None,  # '预测参数详情，json结构'
    'MODEL_KEY': None,  # '子类型，11-贫血、12-失血量，13-输血不良反应、21-输血推荐',
    'VERSION': None,
    'WARNING_STATUS': None,
    'PARAM_LOCATION_TYPE': None, #参数存放位置
    'DIAG_TYPE': None, #诊断类型
    'RESULT': None
}

@cli.command()
@click.option('--start', default='2017-01-01',
              help='Run tests under code coverage.')
@click.option('--end', default=f'2017-01-01',
              help='Run tests under code coverage.')

def sameop(start, end):
    from trans.inference.change_to_icd9 import InsertToEs, cl_es
    start = pd.Timestamp(start)
    end = pd.Timestamp(end)
    index = config.ES_INDEX
    doc_type = config.ES_DOC_TYPE
    # always remove update_log before inserting
    cl_es(config.ES_HOST)
    luigi.build([InsertToEs(start, end, index, doc_type)], 
                 workers=1, local_scheduler=True)

@cli.command()
@click.option('--ints', default=2,
              type=int,
              help='shortest intervals.')
@click.option('--inte', default=5,
              type=int,
              help='longest intervals.')
@click.option('--nb', default=5,
              type=int,
              help='total number of batchs.')
def sim(ints, inte, nb, ):
    "生成测试event"
    assert ints <= inte
    intervals = (ints, inte)
    events = get_events(config, limit=1000)
    sims = Simulator(events, nb, intervals)
    for sim in sims:
        produce_msgs(
            [json.dumps(event) for event in sim],
            [None] * len(sim),
            config.KAFKA_SVR,
            config.KAFKA_LISTEN_TOPIC, use_delta=False)

@cli.command()
@click.option(
    '--sql_equery',
    default='select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO limit 5',
    type=str,
    help='query str that might include params or id.')
@click.option(
    '--param', '-p', is_flag=True,)
@click.option(
    '--topic',
    type=str,
    help='Kafka topic.')
@click.option(
    '--file',
    type=str,
    default=None,
    help='Event file.')
def rollback(sql_equery, param, topic, file):
    "重新运行特定的event"
    if file:
        logger.warning(f'{file} will be used as data source')
        events = json.load(open(file, 'r'))
    else:
        events = sql2event(config, sql_equery, need_parmas=param)
    produce_msgs(
        [json.dumps(event) for event in events],
        [None] * len(events),
        config.KAFKA_SVR,
        topic, use_delta=False)


@cli.command()
@click.option('--bz', default=32,
              type=int,
              help='Batch size.')
@click.option('--njobs', default=2,
              type=int,
              help='N jobs.')
@click.option('--mode', default='off',
              type=str,
              help='off--offline prediction.on--online prediction.')
def run(bz, njobs, mode, ):
    "启动模型服务"
    if mode == 'off':
        run_factory(
            config, bz, njobs, offline_job_getter,
            config.KAFKA_TOPICS['off']
        )
    elif mode == 'on':
        run_factory(
            config, bz, njobs, online_job_getter,
            config.KAFKA_TOPICS['on']
        )

def _batch(iterable, bz:int):
    len_ = len(iterable)
    for ndx in range(0, len_, bz):
        yield iterable[ndx:min(ndx + bz, len_)], ndx // bz

@cli.command()
@click.option(
    '--sql_equery',
    default='select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO limit 5',
    type=str,
    help='query str that might include params or id.')
@click.option('--ms_type', default='trans',
              type=click.Choice(FUNC_LIST),
              help='model type.  eg. --ms_type proc')
@click.option(
    '--out', '-o', is_flag=True,)
@click.option('--nsamples', default=1000,
              type=int,
              help='Sample size. 0 means not sample at all')
@click.option(
    '--s3', '-s', is_flag=True, help='是否需要将结果上传s3')
@click.option(
    '--dump', '-d', is_flag=True, help='是否需要dump输出？')
@click.option(
    '--profile', '-p', is_flag=True, help='是否需要产生输出报告？')
@click.option(
    '--bz', '-b', default=1000,
    type=int, help='每一批运行的ID个数')
def runb(sql_equery, ms_type, out, nsamples, s3, dump, profile, bz):
    "通过sql批量预测一种模型的结果，适用于填充数据和调试"
    pipe = None
    from utils.checker import check_output
    if ms_type == 'sofaNearby':
        from sofa.flows import sofa_nearby_func as flow_func
    elif ms_type == 'sofaWorst':
        from sofa.flows import sofa_worst_func as flow_func
    elif ms_type == 'apache':
        from apache.flows import apache_func as flow_func
    elif ms_type == 'sepsis':
        from sepsis.flows import sepsis_func as flow_func
    elif ms_type == 'aki':
        from aki.flows import aki_pred_func as flow_func

    id_vars = ['PATIENT_ID', 'INHOS_TIMES']
    from sqlalchemy import create_engine

    intput_engine = create_engine(
        config.INPUT_SQLALCHEMY_DATABASE_URI,
        pool_recycle=config.SQLALCHEMY_POOL_RECYCLE,
        pool_size=5, max_overflow=5)
    input_con = intput_engine.connect()

    output_engine = create_engine(
        config.OUTPUT_SQLALCHEMY_DATABASE_URI,
        pool_recycle=config.SQLALCHEMY_POOL_RECYCLE,
        pool_size=5, max_overflow=5)
    output_con = output_engine.connect()

    msgs = [
        DummpyMsg(
            json.dumps(data)
        )
        for data in sql2event(
            config, sql_equery,
            need_parmas=False
        )
    ]
    for msgs_, idx in _batch(msgs, bz):
        res, _, errors = flow_func(
            msgs_, input_con, pipe,
            id_vars, is_online=False
        )
        if (
            (res is None) or
            (
                isinstance(res, pd.DataFrame) and res.empty
            )
        ):
            # ignore inserting if no result generated
            logger.warning('Result is empty')
        else:
            @check_output(mustbe_cols=list(OUTPUT_SCHEMA.keys()))
            def _dump_func():
                return res
            # check output
            _dump_func()
            if config.OUTPUT_TABLE and out:
                res.to_sql(
                    name=config.OUTPUT_TABLE, con=output_con,
                    if_exists='append', index=False
                )
            current_time = datetime.datetime.now().strftime('%Y-%m-%d-%H:%M:%S')
            _file_id = f'brun_{ms_type}_{idx}_{current_time}'
            df_s3_profile(
                config,
                res, 
                _file_id, 
                nsamples,
                dump_df=dump,
                profile_df=profile,
                upload_s3=s3,
                prefix=None,
            )
        if errors:
            logger.error(errors)

def _update_pipe_config(sys_conf):
    # data model, need customerize
    pipe = load_pipe()
    for i in range(len(pipe['binary']['models'])):
        pipe['binary']['models'][i].n_jobs = sys_conf.N_JOBS
    for i in range(len(pipe['rbc']['models'])):
        pipe['rbc']['models'][i].n_jobs = sys_conf.N_JOBS
    for i in range(len(pipe['loss']['models'])):
        pipe['loss']['models'][i].n_jobs = sys_conf.N_JOBS
    return pipe


def online_job_getter(
    sys_conf, input_con, output_con, mnt_con,
    trans_topics=['perioprt'],
    func_mark='async_ms_'
):
    # trans
    trans_cons = Consumer(
        {**sys_conf.get_kafka_config(consumer_id=f'{func_mark}trans')}
    )
    trans_cons.subscribe(trans_topics)
    pipe = _update_pipe_config(sys_conf)
    sys_conf.OUTPUT_TABLE = None  # disable DB for online Mode
    jobs = [
        # async_ms(
        #     sys_conf, input_con, output_con, mnt_con, trans_cons,
        #     proc_func, output_schema=OUTPUT_SCHEMA, pipe=pipe, is_online=True)
    ]
    return jobs


def offline_job_getter(
    sys_conf, input_con, output_con, mnt_con,
    sofaNearby_topics=['icu-sofa-hour'], sofaWorst_topics=['icu-sofa-day'], apache_topics=['icu-apache'],
    sepsis_topics=['icu-sepsis'], aki_topics=['icu-aki'], func_mark='async_ms_'
):
    sys_conf.OUTPUT_KAFKA_TOPIC = None  # disable ouput kafka for offline Mode
    def _get_kafka_con(consumer_id, topics):
        logger.info(f'_get_kafka_con:{func_mark}{consumer_id}')
        cons = Consumer(
            {**sys_conf.get_kafka_config(f'{func_mark}{consumer_id}')}
        )
        cons.subscribe(topics)
        return cons
    ms_fn = partial(
        async_ms, sys_conf, input_con, output_con, mnt_con, is_online=False, output_schema=OUTPUT_SCHEMA)

    jobs = []
    if not sys_conf.FORCE_DISABLE_SOFANEARBY:
        jobs.append(
            ms_fn(_get_kafka_con('sofaNearby', sofaNearby_topics), sofa_nearby_func,)
        )
    if not sys_conf.FORCE_DISABLE_SOFAWORST:
        jobs.append(
            ms_fn(_get_kafka_con('sofaWorst', sofaWorst_topics), sofa_worst_func,)
        )
    if not sys_conf.FORCE_DISABLE_APACHE:
        jobs.append(
            ms_fn(_get_kafka_con('apache', apache_topics), apache_func,)
        )
    if not sys_conf.FORCE_DISABLE_SEPSIS:
        jobs.append(
            ms_fn(_get_kafka_con('sepsis', sepsis_topics), sepsis_func,)
        )
    if not sys_conf.FORCE_DISABLE_AKI:
        jobs.append(
            ms_fn(_get_kafka_con('aki', aki_topics), aki_pred_func,)
        )
    return jobs


@cli.command()
@click.option('--is_coverage', default=False,
              help='Run tests under code coverage.')
@click.option('--test_type', default='trans',
              type=click.Choice(FUNC_LIST),
              help='model test.  eg. --test_type proc')
@click.option('--ptn', default='*',
              type=click.Choice(['inference', 'flows', 'dp']),
              help='Run tests under code coverage.')
def test(is_coverage=False, test_type='sofaNearby', ptn='*'):
    "单元测试入口"
    import coverage
    if is_coverage:
        COV = coverage.coverage(branch=True, include=['app/*'])
        COV.start()
    # for debug only
    if test_type == 'sofaNearby':
        if ptn == '*':
            tests = unittest.TestLoader().discover('tests/sofaNearby')
        else:
            # '*inference*'
            tests = unittest.TestLoader().discover(
                'tests/sofaNearby', pattern=f'*{ptn}*')
    if test_type == 'sofaWorst':
        if ptn == '*':
            tests = unittest.TestLoader().discover('tests/sofaWorst')
        else:
            # '*inference*'
            tests = unittest.TestLoader().discover(
                'tests/sofaWorst', pattern=f'*{ptn}*')
    if test_type == 'apache':
        if ptn == '*':
            tests = unittest.TestLoader().discover('tests/apache')
        else:
            # '*inference*'
            tests = unittest.TestLoader().discover(
                'tests/apache', pattern=f'*{ptn}*')
    if test_type == 'aki':
        if ptn == '*':
            tests = unittest.TestLoader().discover('tests/aki')
        else:
            # '*inference*'
            tests = unittest.TestLoader().discover(
                'tests/aki', pattern=f'*{ptn}*')
    if test_type == 'sepsis':
        if ptn == '*':
            tests = unittest.TestLoader().discover('tests/sepsis')
        else:
            # '*inference*'
            tests = unittest.TestLoader().discover(
                'tests/sepsis', pattern=f'*{ptn}*')

    unittest.TextTestRunner(verbosity=2).run(tests)
    if is_coverage:
        COV.stop()
        COV.save()
        logger.info('Coverage Summary:')
        COV.report()
        basedir = os.path.abspath(os.path.dirname(__file__))
        covdir = os.path.join(basedir, 'tmp/coverage')
        COV.html_report(directory=covdir)
        logger.info('HTML version: file://%s/index.html' % covdir)
        COV.erase()


if __name__ == '__main__':
    cli()
