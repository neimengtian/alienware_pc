import sys
import matplotlib
matplotlib.use('Agg')

from config import basedir, FUNC_LIST
PROJ_ROOT = basedir
sys.path.append(PROJ_ROOT)

from trans.inference import load_pipe
from trans.inference.models import pred_func
import time
import numpy as np
import pandas as pd
import os
from loguru import logger
import random
import datetime
from sqlalchemy import create_engine, MetaData
import click
from utils.data_dependency import (input_tbls, input_tbl_info)
from model_run import config
from utils.checker import (
    df_s3_profile, check_db_for_dp
)
def blockPrint():
    sys.stdout = open(os.devnull, 'w')

# Restore
def enablePrint():
    sys.stdout = sys.__stdout__

@click.group()
def cli():
    pass


@cli.command()
@click.option('--nrounds', '-n', default=3,
              type=int,
              help='Number of rounds.')
@click.option('--dump', '-d', default='output.out',
              type=str,
              help='Dump file name.')
@click.option('--njobs', '-j', default=4,
              type=int,
              help='NThreads for boosters.')
def ptrans(nrounds, dump, njobs):
    "测试当前环境的预测速度，在大部分情况下预测时长为2.5s +- 0.5s"
    DATA_ROOT = f'{PROJ_ROOT}/tests'
    df = pd.read_csv(
        f'{DATA_ROOT}/trans/data/dp_out_xiangya2.csv', dtype={'PATIENT_ID': 'str', })
    df['BE_LAB_HB'] = random.randint(80, 130)
    df['OP_NAME'] = '髋关节置换'

    pipe = load_pipe()
    for i in range(len(pipe['binary']['models'])):
        pipe['binary']['models'][i].n_jobs = njobs
    for i in range(len(pipe['rbc']['models'])):
        pipe['rbc']['models'][i].n_jobs = njobs
    for i in range(len(pipe['loss']['models'])):
        pipe['loss']['models'][i].n_jobs = njobs
    logger.info(pipe['loss']['models'][i].n_jobs)
    ids = pd.DataFrame({
        'PATIENT_ID': ['000006646719'],
        'INHOS_TIMES': [1]
    })
    log_config = {
        "handlers": [
            {"sink": sys.stdout, "level": "INFO"},
        ],
    }
    logger.configure(**log_config)
    blockPrint()

    times = np.zeros(nrounds)
    for idx in range(nrounds):
        t_s = time.time()
        pred_func(pipe=pipe, df=df, id_vars=ids.columns.tolist(), is_online=True)
        times[idx] = (time.time() - t_s)
    if dump:
        np.savetxt(dump, times, delimiter=',')
    logger.info(f'Results in {dump}, mean: {times.mean()}, std {times.std()}')


@cli.command()
@click.option('--cgroups', '-c', default='def',
              type=str,
              help='consumer group.')
@click.option('--nrounds', '-n', default=3,
              type=int,
              help='Number of rounds.')
def ponline(nrounds, cgroups):
    "test online prediction performance"
    import uuid, json
    from utils.queue_api import produce_msgs
    from confluent_kafka import Producer, Consumer
    pon_topic = config.KAFKA_TOPICS['on']['trans_topics'][0]
    test_data = {
        'AFTER_DIAG_NAME': '膝关节前十字韧带完全断裂', 'BE_SH_REPORT_DTIME': '2019-06-02 13:58:47+08:00', 
        'AF_LAB_P50': None, 'NURSING_LEVEL': 'None', 'AF_LAB_EOS': None, 'AF_LAB_IGG': None, 
        'BE_LAB_CK_MB': None, 'BE_SYSTOLIC_PRESSURE_MAX': 146.0, 
        'AF_LAB_TCO2': None, 'AF_LAB_COHB': None, 'AF_LAB_GSP': None, 
        'AF_GLU': None, 'AF_LAB_IGA': None, 'AF_LAB_PDW': None, 
        'BE_LAB_WBC': 5.25, 'AF_LAB_CA': None, 
        'INCI_LEVEL_NAME': '其他', 'INHOS_DIAG_NAME': '膝关节前十字韧带完全断裂||膝半月板损伤', 
        'BE_LAB_EO': None, 'BSA': None, 'AF_LAB_CK': None, 
        'AF_LAB_WBC': None, 'AF_LAB_CL': None, 'TRANS_QX_SUM': 0.0, 
        'OP_BEGIN_DTIME': '2019-06-03 14:30:00+08:00',
        'BE_LAB_GSP': None, 'BE_LAB_IGA': None, 'BE_LAB_PDW': None,
        'BE_NX_REPORT_DTIME': '2019-06-02 12:40:16+08:00', 'BE_LAB_EOS': 0.16,
        'BE_LAB_IGG': None, 'AF_LAB_TG': None, 'TRANS_RBC_SUM': 0.0, 'WEIGHT': None,
        'AF_LAB_CR': None, 'BE_LAB_P50': None, 'BE_OP_TRANS_RBC': 0.0,
        'ISOLATION_FLAG': '否', 'AF_NX_REPORT_DTIME': 'NaT',
        'TRANS_XXB_AUTO': 0.0, 'AF_LAB_TM': None,
        'BE_LAB_TP': 77.9, 'AF_LAB_SAO2': None,
        'BE_LAB_TT': 17.4, 'BE_LAB_TG': None, 'AF_LAB_TT': None,
        'AF_LAB_HCY': None, 'AF_LAB_TP': None, 'BE_LAB_TM': None,
        'AF_LAB_PTA': None, 'AF_LAB_HCT': None, 'BE_LAB_UA': 332.8,
        'AF_LAB_UA': None, 'BE_LAB_FBG': 2.82, 'dt_data_str': '20190603',
        'INHOS_DTIME': '2019-06-01 10:00:00+08:00', 'BE_LAB_MPV': None,
        'ICU_DAYS': 'None', 'OP_RECORD_NO': '1', 'BE_LAB_PACO2': None,
        'AF_LAB_CK_MB': None, 'AF_LAB_RWD': None, 'BE_LAB_FO2HB': None, 'BE_SPHYGMUS': 63.0,
        'BE_OP_TRANS_RBC_TIMES': 0.0, 'AF_SYSTOLIC_PRESSURE': None, 'BE_LAB_CTHB': None,
        'AF_LAB_HDL_C': None, 'AF_LAB_DBIL': None, 'TRANS_HXB_AUTO': 0.0, 'AF_LAB_CYC': None, 'BE_LAB_APOC2': None, 'AF_LAB_APOE': None, 'BE_LAB_APOC3': None, 'AUTO_BLD_ABNORMAL': 0.0, 'BE_LAB_FE': None, 'AF_LAB_BE': None, 'AF_LAB_LP_A': None, 'INFECT_FLAG_NAME': 'None', 'AF_LAB_RET': None, 'BE_LAB_MCHC': 322.0, 'AF_LAB_BA': None, 'BE_RESPIRATORY_RATE': 20.0, 'AF_LAB_PVO2': None, 'AF_LAB_HB_MEAN': None, 'BE_LAB_TPA': None, 'OP_DEPT_NAME': '骨科', 'BE_LAB_HHB': None, 'BE_LAB_K': 3.81, 'AF_LAB_C3': None, 'BE_LAB_M': 0.35, 'AF_LAB_C4': None, 'BE_LAB_L': 32.2, 'AF_LAB_APOB': None, 'BE_LAB_HBDH': None, 'BE_OP_TRANS_RBC_BE': 0.0, 'AF_LAB_HBO2': None, 'AF_DIASTOLIC_PRESSURE': None, 'AF_XQ_LAB_CO2CP': None, 'AF_LAB_AST': None, 'BE_GLU': None, 'AF_LAB_BUN': None, 'BE_LAB_UIBC': None, 'OUTH_DIAG_NAME': 'None', 'AF_LAB_PACO2': None, 'AF_LAB_PC': None, 'BE_LAB_SOD': None, 'TRANS_CRYOPRECIPITATE': 0.0, 'AF_LAB_D_DIMER': None, 'BE_LAB_IP': 1.32, 'AF_LAB_UIBC': None, 'BE_LAB_HB': 153.0, 'AF_LAB_PH': None, 'BE_LAB_GGT': None, 'AF_LAB_HB_STD': None, 'AF_LAB_TBIL': None, 'BE_LAB_MCH': 29.5, 'AF_LAB_PS': None, 'BE_LAB_ALB': 47.7, 'BE_DIASTOLIC_PRESSURE': 109.0, 'INCI_LEVEL_CODE': '4', 'BE_LAB_MCV': 91.5, 'dt_data': '2019-06-03 00:00:00+08:00', 'BE_LAB_ALP': None, 'AF_LAB_APOA2': None, 'AF_LAB_PT': None, 'AF_LAB_APOA1': None, 'BE_LAB_ALT': 32.5, 'AF_LAB_UREA': None, 'PATIENT_ID': '111111', 'AF_LAB_HCO3': None, 'AF_LAB_ATIII': None, 'BE_LAB_LDL_C': None, 'AF_LAB_MG': None, 'BE_OP_TRANS_RBC_BE_TIMES': 0.0, 'DEPT_NAME': '骨科', 'INHOS_SOURCE': 'None', 'TRANS_XXB_SUM': 0.0, 'AF_LAB_BEECF': None, 'BE_LAB_TBA': 10.5, 'OP_NAME': '膝关节镜检查[左膝关节镜检+前交叉韧带重建+半月板成形+关节清理术]', 'X_CORRELATION_ID': '111111_1_transfusion_f73bf00a5004aa4c9e457c7d5ef211eb', 'BLD_GROUP_CODE': 'O', 'AF_LAB_PAO2_DIFF': None, 'AF_LAB_K': None, 'BE_LAB_TSA': None, 'AF_LAB_NA': None, 'AF_LAB_RBC': None, 'AF_LAB_GLU': None, 'INHOS_WARD_NAME': '骨科四病区', 'AGE': 29.0, 'AF_LAB_GLO': None, 'BLD_RH_TYPE': '阳性', 'BE_LAB_BPC': None, 'AF_LAB_MHB': None, 'AF_LAB_N': None, 'BE_LAB_TCH': None, 'AF_LAB_CO2CP': None,
        'AF_LAB_L': None, 'AF_LAB_M': None, 'BE_LAB_FCA2': None, 'AF_LAB_P': None,
        'AF_XCG_REPORT_DTIME': 'NaT', 'AF_LAB_APOC2': None, 'BE_LAB_CRP': None, 'ANES_WAY_CODE': 'None', 'BE_LAB_TIBC': None, 'AF_LAB_APOC3': None, 'BE_LAB_PAO2': None, 'BE_SYSTOLIC_PRESSURE': 109.0, 'BE_LAB_HDL_C': None, 'BE_LAB_INR': 0.95, 'BE_XQ_COUNT': 4.0, 'BE_LAB_LDH': None, 'BE_LAB_MG': 1.06, 'AF_RESPIRATORY_RATE': 20.0, 'BE_LAB_PLT': 152.0, 'INP_ID': 'None', 'AF_LAB_PLT': None, 'BE_LAB_HB_STD': 0.0, 'OP_APPLY_NO': 'None', 'BIRTH_DATE': '1989-10-16', 'INHOS_TIMES': '1', 'AF_LAB_LDH': None, 'BE_LAB_COHB': None, 'AF_LAB_INR': None, 'BE_LAB_PVO2': None, 'OP_BLD_LOSE': None, 'BE_XCG_REPORT_DTIME': '2019-06-02 10:19:28+08:00', 'BE_LAB_HB_MIN': 153.0, 'DEPT_CODE': '1040300', 'BE_LAB_LP_A': None, 'BE_SPO2': None, 'AF_LAB_CRP': None, 'AF_LAB_FCA2': None, 'BE_LAB_PAO2_DIFF': None, 'AF_LAB_TCH': None, 'AF_LAB_BPC': None, 'AF_LAB_PAO2': None, 'AF_LAB_TIBC': None, 'BE_LAB_HBO2': None, 'BE_LAB_MHB': None, 'TRANS_WHOLEBLD': 0.0, 'BE_LAB_APOE': None, 'TRANS_RBC': 0.0, 'AUTO_BLD_NORMAL': 0.0, 'BE_LAB_APOB': None, 'PRE_DIAG_NAME': '膝关节前十字韧带完全断裂', 'BE_LAB_GLO': None, 'BE_LAB_DBIL': 2.9, 'TRANS_PLT': 0.0, 'BE_LAB_GLU': None, 'BE_XCG_COUNT': 2.0, 'OP_DTIME': '2019-06-03 13:50:00+08:00', 'AF_LAB_CTHB': None, 'OUTP_ID': '000298644533', 'BE_LAB_RBC': 5.19, 'AF_LAB_TSA': None, 'TRANS_RBC_LOSS': None, 'INHOS_DEPT_NAME': '骨科', 'PART_NAME': '膝关节镜检查[左膝关节镜检+前交叉韧带重建+半月板成形+关节清理术]', 'AF_LAB_IP': None, 'AF_LAB_TBA': None, 'OP_LEVEL': '操作', 'AF_LAB_ALT': None, 'TRANS_QX_AUTO': 0.0, 'AF_LAB_ALP': None, 'AF_SPHYGMUS': 86.0, 'BE_LAB_NA': 141.7, 'BE_LAB_TBIL': 9.8, 'AF_LAB_MCV': None, 'AUTO_BE_OP_DAYS': None, 'OP_END_DTIME': '2019-06-03 16:20:00+08:00', 'BE_NX_COUNT': 2.0, 'BE_LAB_UREA': 4.18, 'OP_BLD_SELF': None, 'BE_XQ_LAB_TCO2': None, 'AF_LAB_ALB': None, 'AF_LAB_GGT': None, 'AF_LAB_MCH': None, 'BE_LAB_HCO3': None, 'BE_SMTZ_COUNT': 2.0, 'HOS_CODE': '000002', 'SEX_NAME': '男', 'AF_MEASURING_TIME': '2019-06-04 00:00:00+08:00', 'AF_LAB_SOD': None, 'AF_LAB_LDL_C': None, 'AF_OP_TRANS_RBC_TIMES': 0.0, 'BE_LAB_N': 3.03, 'BE_LAB_P': None, 'AF_LAB_APTT': None, 'BE_LAB_BUN': None, 'BE_MEASURING_TIME': '2019-06-03 00:00:00+08:00', 'AF_LAB_FO2HB': None, 'AF_XQ_REPORT_DTIME': 'NaT', 'BE_LAB_APTT': 35.7, 'BE_LAB_AST': 24.9, 'TRANS_PLASMA': 0.0, 'BE_DIASTOLIC_PRESSURE_MAX': 146.0, 'BE_LAB_BEECF': None, 'BE_LAB_CO2CP': 23.6, 'AF_LAB_HB': None, 'BE_LAB_APOA1': None, 'BE_LAB_APOA2': None, 'AF_LAB_MCHC': None, 'INFECT_FLAG': 'None', 'AF_LAB_TPA': None, 'AF_LAB_HHB': None, 'BE_LAB_PC': None, 'AF_TEMPERATURE': 36.4, 'BE_LAB_ATIII': 98.0, 'BLD_GROUP_NAME': 'O', 'BE_LAB_PH': 7.0, 'BE_LAB_RET': None, 'INHOS_WARD_CODE': 'None', 'BE_LAB_PAI1': None, 'BE_TEMPERATURE': 36.3, 'BE_LAB_PS': None, 'BE_LAB_PT': 12.7, '_id': 182.0, 'AF_LAB_HBDH': None, 'BE_LAB_CYC': None, 'AF_OP_TRANS_RBC': 0.0, 'BE_LAB_CAO2': None, 'BE_LAB_D_DIMER': 0.25, 'OP_DEPT_CODE': 'None', 'BE_LAB_CA': 2.35, 'AF_LAB_EO': None, 'BE_LAB_RWD': None, 'SEX_CODE': '男', 'BE_LAB_HB_MAX': 153.0, 'BE_LAB_CR': 76.8, 'AF_LAB_MPV': None, 'BE_XQ_REPORT_DTIME': '2019-06-02 13:58:47+08:00', 'AF_SH_REPORT_DTIME': 'NaT', 'BE_SH_COUNT': 2.0, 'AF_LAB_CAO2': None, 'BE_LAB_CL': 105.0, 'BE_LAB_CK': None, 'AF_LAB_FBG': None, 'BE_LAB_BA': 3.0, 'BE_XQ_LAB_CO2CP': 23.6, 'BE_LAB_HCT': 0.475, 'BE_LAB_SAO2': None, 'BE_LAB_PTA': 110.0, 'HEIGHT': None, 'AF_LAB_FE': None, 'AF_XQ_LAB_TCO2': None, 'AF_SPO2': None, 'BE_LAB_HCY': None, 'BE_LAB_HB_MEAN': '153.0', 'INHOS_DEPT_CODE': '1040300', 'BE_LAB_C4': None, 'BE_LAB_TCO2': None, 'BE_LAB_C3': None, 'BE_LAB_BE': None, 'AF_LAB_PAI1': None, 'OP_DOCT_NAME': '毛新展'
    }
    usages = []
    for idx in range(nrounds):
        test_data['X_CORRELATION_ID'] = str(uuid.uuid4())
        test_data['BE_LAB_HB'] = random.randint(75, 150)
        produce_msgs(
            [json.dumps(test_data)],
            [None],
            config.KAFKA_SVR,
            pon_topic, use_delta=False)
        start_dt = time.time()
        c = Consumer(
            {**config.get_kafka_config(consumer_id=cgroups)}
        )
        c.subscribe([config.OUTPUT_KAFKA_TOPIC])
        try:
            while True:
                msg = c.poll(0.1)  # Wait for message or event/error
                if msg is None:
                    # No message available within timeout.
                    # Initial message consumption may take up to `session.timeout.ms` for
                    #   the group to rebalance and start consuming.
                    continue
                if msg.error():
                    # Errors are typically temporary, print error and continue.
                    continue
                # print('consumed: {}'.format(json.loads(msg.value())))
                data = json.loads(msg.value())
                if data['X_CORRELATION_ID'] != test_data['X_CORRELATION_ID']:
                    continue
                usage = time.time() - start_dt
                break
        except KeyboardInterrupt:
            pass
        finally:
            # Leave group and commit final offsets
            c.close()
        usages.append(usage)
    logger.info(f'TIME USAGE: {usages}')
        

def _sql2ids(sql_equery, intput_engine):
    return (
        pd.read_sql(
            sql_equery,
            intput_engine
        )
        .rename(
            {
                "patient_id": "PATIENT_ID",
                "inhost_times": "INHOS_TIMES",
            },
            axis=1
        )
    )


@cli.command()
@click.option(
    '--sql_equery',
    default='select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO limit 100',
    type=str,
    help='query str that might include params or id.')
@click.option('--test_type', default='trans',
              type=click.Choice(FUNC_LIST),
              help='model test.  eg. --test_type proc')
@click.option('--nsamples', default=1000,
              type=int,
              help='Sample size. 0 means not sample at all')
@click.option(
    '--s3', '-s', is_flag=True, help='是否需要将结果上传s3')
@click.option(
    '--dump', '-d', is_flag=True, help='是否需要dump输出？')
@click.option(
    '--profile', '-p', is_flag=True, help='是否需要产生输出报告？')
def cdb(sql_equery, test_type, nsamples, s3, dump, profile):
    "测试P2数据库是否符合DP的需求"
    intput_engine = create_engine(
        config.INPUT_SQLALCHEMY_DATABASE_URI,
        pool_recycle=config.SQLALCHEMY_POOL_RECYCLE,
        pool_size=5, max_overflow=5)
    
    # 1. Validity: Schema check
    check_db_for_dp(intput_engine, input_tbls, input_tbl_info)

    # 2. Reasonableness
    # Categorical: Enum as predefined
    # Continous: histgram
    # 3. Uniqueness
    # duplicate rate of predefined column
    # 4. Completeness (Sparcity):
    # missing rate
    # The above check can be validated through data profiling
    if test_type == 'trans':
        from trans.dp.dp import load_db
    elif test_type == 'anemia':
        from anemia.dp.dp import load_db
    elif test_type == 'autob':
        from auto_blood.dp.dp import load_db
    elif test_type == 'recyb':
        from recyb.dp.dp import load_db
    ids = _sql2ids(sql_equery, intput_engine)
    hist_df_dict = load_db(ids, intput_engine)

    current_time = datetime.datetime.now().strftime('%Y-%m-%d-%H:%M:%S')
    prefix = f'{test_type}_dt_{current_time}'
    for tbl_name in hist_df_dict:
        if hist_df_dict[tbl_name].empty:
            logger.warning(f'{tbl_name} is empty!!!')
            continue
        _file_id = f'raw_{tbl_name}'
        df_s3_profile(
            config,
            hist_df_dict[tbl_name], 
            _file_id, 
            nsamples,
            dump_df=dump,
            profile_df=profile,
            upload_s3=s3,
            prefix=prefix,
            )

    # 5. Consistency
    # One column id form A Table should be a subset of B table’s id column, so that they are able to merge



@cli.command()
@click.option(
    '--sql_equery',
    default='select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO limit 100',
    type=str,
    help='query str that might include params or id.')
@click.option('--test_type', default='trans',
              type=click.Choice(FUNC_LIST),
              help='model test.  eg. --test_type trans')
@click.option('--nsamples', default=1000,
              type=int,
              help='Sample size. 0 means not sample at all')
@click.option(
    '--s3', '-s', is_flag=True, help='是否需要将结果上传s3')
@click.option(
    '--dump', '-d', is_flag=True, help='是否需要dump输出？')
@click.option(
    '--profile', '-p', is_flag=True, help='是否需要产生输出报告？')
def cdp(sql_equery, test_type, nsamples, s3, dump, profile):
    "测试DP产生的结果是否符合模型的输入，此步骤会生成数据质量检查报告"
    intput_engine = create_engine(
        config.INPUT_SQLALCHEMY_DATABASE_URI,
        pool_recycle=config.SQLALCHEMY_POOL_RECYCLE,
        pool_size=5, max_overflow=5)
    if test_type == 'trans':
        from trans.dp.dp import dp_func
    elif test_type == 'anemia':
        from anemia.dp.dp import dp_func
    elif test_type == 'autob':
        from auto_blood.dp.dp import dp_func
    elif test_type == 'recyb':
        from recyb.dp.dp import dp_func
    logger.info(f'Start dp...')
    ids = _sql2ids(sql_equery, intput_engine)
    df = dp_func(ids, intput_engine)
    logger.info(f'After dp we collect {len(df)} samples')
    current_time = datetime.datetime.now().strftime('%Y-%m-%d-%H:%M:%S')
    _file_id = f'dp_{test_type}_dt_{current_time}'
    df_s3_profile(
        config,
        df, 
        _file_id, 
        nsamples,
        dump_df=dump,
        profile_df=profile,
        upload_s3=s3,
        prefix=None,
    )


if __name__ == '__main__':
    cli()
