import asyncio
import json
from collections import deque
from functools import partial
from typing import List
from collections import Counter
import socket, time, os, base64
import redis
from enum import Enum, auto
from loguru import logger
from confluent_kafka import KafkaError

import pandas as pd
import numpy as np
import requests

class ErrorType(Enum):
    def __str__(self):
            return str(self.name)
    KAFKA_ERR = auto()
    PARAM_SER_ERR = auto()
    PARAM_CHK_ERR = auto()
    ML_PRED_ERR = auto()
    INSERT_DB_ERR = auto()

def push(job_name, instance, data, pushgateway_uri):
    headers = {'X-Requested-With': 'Python requests', 'Content-type': 'text/xml'}
    _ = requests.post(f'http://{pushgateway_uri}/metrics/job/{job_name}/instance/{instance}', data=data, headers=headers)

def push_metrics(metrics, job_name, instance, pushgateway_uri):
    # job_name = 'pushgateway'
    # instance = 'monitor'
    for key, value in metrics.items():
        metrice_value = '%s{label="%s"} %s\n' %(key, key, value)
        push(job_name=job_name, instance=instance, data=metrice_value, pushgateway_uri=pushgateway_uri)

def cache_filter(fls):
    from model_run import REDIS_POOL, config
    if not config.ENABLE_CACHING:
        # ignore caching steps
        return fls
    if REDIS_POOL:
        # enble redis store
        cache_q = None
        redis_store = redis.Redis(connection_pool=REDIS_POOL)
    else:
        cache_q = deque(maxlen=30)
        redis_store = None
    
    remove_duplicates = []
    try:
        for msg in fls:
            # X_CORRELATION_ID + msg.topic()唯一缓存ID
            id_ = json.loads(msg.value().decode('utf-8'))['X_CORRELATION_ID'] + msg.topic()
            if redis_store and redis_store.exists(id_):
                pass
            elif cache_q and (id_ in cache_q):
                pass
            else:
                remove_duplicates.append(msg)
                if redis_store:
                    redis_store.set(id_, 0, ex=config.SAVE_TIME_IN_REDIS)
                elif cache_q:
                    cache_q.append(id_)
    except Exception as e:
        logger.error(e)
    return remove_duplicates


async def async_ms(
        sys_conf,
        input_con, output_con, mnt_con,
        cons, func, output_schema, pipe=None, is_online:bool=False):
    # utils, in case loop importing
    from utils.queue_api import produce_msgs
    from utils.checker import check_output
    from utils import get_conn
    from utils import upsert

    service_uri = sys_conf.KAFKA_CONSUMER_ID
    job_type = func.__name__
    hostname = socket.gethostname()
    try:
        while True:
            await asyncio.sleep(0)
            msgs = cons.consume(sys_conf.CONSUMER_BZ, sys_conf.CONSUMER_TIMEOUT)
            if not msgs:
                continue
            
            if sys_conf.DISABLE_POOLING:
                input_con, output_con, mnt_con = get_conn(
                    sys_conf, is_pooling=False)

            process_id = base64.b64encode(
                os.urandom(6)).decode('ascii')
            metrics = {}
            start_t = time.time()
            fls, errors = fl_msg(msgs)
            if len(fls)>0:
                logger.info(f'receive messages num: {len(msgs)}')
                logger.info(f'fl_msg messages num: {len(fls)}')
            proc_errors = []
            fls = cache_filter(fls)
            if len(fls)>0:
                logger.info(f'cache_filter messages num: {len(fls)}')
            if fls:
                # processing
                res, status_df, proc_errors = func(
                    fls,
                    input_con=input_con,
                    pipe=pipe, id_vars=['PATIENT_ID', 'INHOS_TIMES'], other_vars=['IN_ICU_TIME','SCHEDULED_TIME','MODEL_KEY'], 
                    sys_conf = sys_conf,
                    process_id=process_id, is_online=is_online
                )
                if len(fls) != len(res):
                    logger.warning(
                        f'PROC_ID: {process_id} {job_type} instance num mismatch in {len(fls)}, out {len(res)}')
                af_msg_t = time.time()
                if (
                    (res is None) or
                    (
                        isinstance(res, pd.DataFrame) and res.empty
                    )
                ):
                    # ignore inserting if no result generated
                    pass
                else:
                    try:
                        
                        @check_output(mustbe_cols=list(output_schema.keys()))
                        def _dump_func():
                            return res
                        # check output
                        _dump_func()
                        # insert/update results in to db
                        if sys_conf.OUTPUT_TABLE:
                            # res.to_sql(
                            #     name=sys_conf.OUTPUT_TABLE, con=output_con,
                            #     if_exists='append', index=False
                            # )
                            logger.info(f'upsert db records num: {len(res)}')
                            res_db = res.copy()
                            res_db.drop(columns=['X_CORRELATION_ID'],inplace=True)
                            upsert(con=output_con,tablename=sys_conf.OUTPUT_TABLE,df_data=res_db)

                        # insert events to db
                        if sys_conf.OUTPUT_KAFKA_TOPIC:
                            produce_msgs(
                                [json.dumps(event) for event in res.to_dict('records')],
                                res['X_CORRELATION_ID'].tolist(),
                                sys_conf.KAFKA_SVR, sys_conf.OUTPUT_KAFKA_TOPIC,
                                use_delta=False
                            )
                    except Exception as exp:
                        logger.exception(exp)
                        for msg in fls:
                            errors.append(
                                {
                                    'error_type': ErrorType.INSERT_DB_ERR,
                                    'error_msg': msg
                                }
                            )
            else:
                af_msg_t = time.time()
        af_sql_t = time.time()
        errors = errors + proc_errors
        # Function Profiling
        if mnt_con:
            # record messages in monitor db
            status_df.assign(create_time=int(time.time() * 1e3)).to_sql(
                name=sys_conf.MNT_TABLE, con=mnt_con,
                if_exists='append', index=False
            )

            # Dead letter queue injection
            if errors and sys_conf.KAFKA_DLQ:
                produce_msgs(
                    [error['error_msg'].value() for error in errors],
                    [error['error_msg'].key() for error in errors],
                    sys_conf.KAFKA_SVR, sys_conf.KAFKA_DLQ,
                    use_delta=False
                )
            af_kafka_t = time.time()

            # Performance Profiling
            if sys_conf.URI_PROMETHUS:
                error_stats = Counter([error['error_type'].name for error in errors])
                metrics = {
                    f'{job_type}_t_total': af_kafka_t - start_t,
                    f'{job_type}_t_dp_pred': af_msg_t - start_t,
                    f'{job_type}_t_tosql': af_sql_t - af_msg_t,
                    f'{job_type}_t_monitor': af_kafka_t - af_sql_t,
                    f'{job_type}_cnt_suc_msg': len(msgs) - len(errors),
                    f'{job_type}_cnt_fail_msg': len(errors),
                    **{f'{job_type}_cnt_{key}':error_stats[key] for key in error_stats}
                }
                push_metrics(
                    metrics, service_uri, hostname, sys_conf.URI_PROMETHUS)
            # clean connect if needed:
            if sys_conf.DISABLE_POOLING:
                if input_con: input_con.close()
                if output_con: output_con.close()
                if mnt_con: mnt_con.close()
    except KeyboardInterrupt:
        logger.warning('Aborted by user')
    finally:
        # Close down consumer to commit final offsets.
        cons.close()

def run_factory(sys_conf, bz, njobs, job_getter, getter_params):
    """
    Model service 有几种部署方式：
    1. 一个进程中同时部署多个service： 内存占用少，同样的code base
    2. 不同的container分别启动不同的service，代码隔离程度高，系统资源占用大。

    如果将在线和离线任务同时部署到相同的进程中，在线任务进入后无法保障中断离线任务取得资源占用，因此推荐分开部署。
    离线任务可以部署到一个进程中，考虑到资源使用和管理便捷。

    离线任务：
    1. 不同的离线任务，记录的数据库，来源的数据库，metric的配置是一样的。
    2. kafka server 是一样的，读取的topic是不一样的 
    """
    # intput db
    # https://docs.sqlalchemy.org/en/latest/core/pooling.html
    # update config
    logger.info('run_factory start.................')
    sys_conf.CONSUMER_BZ = bz
    sys_conf.N_JOBS = njobs
    from utils import get_conn
    # This is for pooling use
    if sys_conf.DISABLE_POOLING:
        input_con, output_con, mnt_con = None, None, None
    else:
        input_con, output_con, mnt_con = get_conn(
            sys_conf, is_pooling=True)
    

    # different run time
    jobs = job_getter(sys_conf, input_con, output_con,
                      mnt_con, **getter_params)
    logger.info(f'run jobs num = {len(jobs)}')

    loop = asyncio.get_event_loop()
    try:
        loop.run_until_complete(asyncio.gather(
            *jobs
        ))
    # try to fix coredump, temp solution
    # todo
    # except Exception as exp:
    #     logger.exception(exp)
    #     raise exp
    finally:
        if output_con: output_con.close()
        if input_con: input_con.close()
        if mnt_con: mnt_con.close()
        if loop: loop.close()

def process_track(func_name, process_id, loc_mark):
    return f"PROC_ID: {process_id} {func_name} [{loc_mark}] "

def param_check(param, mustbe_vars):
    " check for this model service if the param is legal"
    for var in mustbe_vars:
        if (var in param) and (param[var] is not None):
            continue
        else:
            return False
    return True

def flows_func(
        msgs, input_con, pipe,
        id_vars, other_vars, sys_conf, corr_id_var,
        tgt_corr_id_var, dp_func, model_func, 
        **kwargs
    ):
    from utils import df2json, timer
    from datetime import datetime
    from utils.s3_opt import update_s3
    
    process_id = kwargs["process_id"] if "process_id" in kwargs else "####"
    is_online = kwargs["is_online"] if "is_online" in kwargs else False
    mark_fn = partial(process_track, f"ff_{dp_func.__name__}_{model_func.__name__}", process_id)

    error_types = []
    error_msgs = []
    proc_msgs = []
    params = []
    logger.debug(f"{mark_fn('01')} #{len(msgs)} msgs")
    # print all message
    # logger.debug(msgs)
    for msg in msgs:
        try:
            param = json.loads(msg.value().decode('utf-8'))
            # event params check, defined by model service
            if param_check(param, id_vars+[corr_id_var]):
                params.append(param)
                proc_msgs.append(msg)
            else:
                error_types.append(ErrorType.PARAM_CHK_ERR)
                error_msgs.append(msg)
        except Exception as exp:
            logger.exception(exp)
            error_types.append(ErrorType.PARAM_SER_ERR)
            error_msgs.append(msg)
    unique_params = []
    ids = set()
    for param in params:
        if param[corr_id_var] in ids:
            continue
        ids.add(param[corr_id_var])
        unique_params.append(param)
    logger.info(
        f"{mark_fn('02')} #{len(params)} valid param msgs, #{len(error_msgs)} invalid msgs, #{len(unique_params)} unique msgs")
    params = unique_params
    # DP pipe & ML pipe
    # here if one fail, all fail
    df, res, id_df = pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
    if params:
        try:
            # 用于预测的参数目前逻辑
            # 如果包含了feature，则不进行dp
            # 如果不包含任何feature，则进行dp
            params_df = pd.DataFrame(params).rename(
                {corr_id_var: tgt_corr_id_var}, axis=1)
            # to make id strings shorter
            corr_ids = ', '.join([
                id_[-4:]
                for id_ in params_df[tgt_corr_id_var].tolist()
            ])
            logger.info(
                f"{mark_fn('021')} {tgt_corr_id_var}s: {corr_ids}"
            )
            id_df = params_df[id_vars + [tgt_corr_id_var]]
            feats = list(set(params_df.columns) - set(id_vars + other_vars + [tgt_corr_id_var]))
            cached_mask = params_df[feats].isna().all(axis=1) # need to do dp
            cached_param = params_df[~cached_mask]
            logger.debug(f"{mark_fn('022')} #{len(cached_param)} cached param msgs, #{len(params_df[cached_mask])} dp msgs")
            is_dp_output_empty = False
            if not params_df[cached_mask].empty:
                pre_dp_ids = params_df[cached_mask][id_vars + [tgt_corr_id_var]]
                with timer(f"{mark_fn('023')} DP"):
                    compute_df = dp_func(
                        params_df[cached_mask][id_vars], params_df[cached_mask][id_vars + other_vars], input_con)
                # ID does not exist
                if compute_df.empty:
                    is_dp_output_empty = True
                    # for model serivce, mustbe vars won't cause failuare
                    compute_df = params_df[cached_mask][id_vars+['SCHEDULED_TIME']]
            else:
                compute_df = cached_param.head(0) # just copy strcutre
                pre_dp_ids = None
            logger.debug(
                f"{mark_fn('03')} {len(cached_param)}/{len(params_df)} cached params,"
                f" {len(compute_df)}/{len(params_df)} compute params")
            # unify id's type
            right_df = params_df[cached_mask][id_vars + [tgt_corr_id_var, 'SCHEDULED_TIME']].astype('str')
            compute_df[id_vars+['SCHEDULED_TIME']] = compute_df[id_vars+['SCHEDULED_TIME']].astype('str')
            # merge to add tgt_corr_id_var back
            compute_df = pd.merge(
                compute_df, right_df, how='left', on=id_vars+['SCHEDULED_TIME'])
            if pre_dp_ids is not None:
                post_dp_ids = compute_df[id_vars + [tgt_corr_id_var]]
                dp_left = pre_dp_ids.merge(post_dp_ids.drop_duplicates(), how='outer', indicator=True).query('_merge != "both"').drop('_merge', axis=1)
                if not dp_left.empty:
                    logger.warning(f'IDs disappear during DP, possiblely due to the miss of data in center table {df2json(dp_left)}')
            df =  pd.concat(
                [cached_param, compute_df], 
                axis=0,
                sort=False,
                join='outer'
            ).reset_index(drop=True)
            df[id_vars] = df[id_vars].astype('str')
            if not is_dp_output_empty:
                logger.debug(f"{mark_fn('04')} #{len(df)} msgs to pred")
                with timer(f"{mark_fn('041')} pred"):
                    res = model_func(
                        pipe=pipe, df=df, id_vars=id_vars+[tgt_corr_id_var], is_online=is_online)                                             
            else:
                res = pd.DataFrame()
                logger.debug(f"{mark_fn('04')} #0 msgs to pred, dp output zero")
 
            # 存储dp中间结果    
            with timer(f"{mark_fn('042')} save dp result"):       
                dp_result_store_type = sys_conf.DP_RESULT_STORE_TYPE
                dp_result_store_dir = sys_conf.DP_RESULT_STORE_DIR

                res['PARAM_LOCATION_TYPE'] = dp_result_store_type
                if dp_result_store_type == 0:
                    res['PARAM'] = df2json(df)
                elif dp_result_store_type == 1 or dp_result_store_type == 2:                   
                    dt = datetime.now()  
                    current_time = dt.strftime('%Y%m%d%H%M%S')  

                    isExists = os.path.exists(dp_result_store_dir)
                    if not isExists:
                        os.makedirs(dp_result_store_dir)   

                    dp_file_name = f'{dp_func.__name__}_{current_time}.pkl'
                    dp_file_path = f'{dp_result_store_dir}{dp_file_name}'            
                    df.to_pickle(dp_file_path)
                    res['PARAM'] = dp_file_path

                    if dp_result_store_type == 1:
                        update_s3(sys_conf,dp_file_path,sys_conf.S3_DP_RESULT_BUCKET_NAME,dp_file_name)
                            
            logger.debug(f"{mark_fn('05')} #{len(df)} preds")
            # id_df has id while res does not
            # if not res.empty:
            #     id_df = pd.merge(
            #         id_df[[tgt_corr_id_var] + id_vars],
            #         res[[tgt_corr_id_var, 'FINISH_STATUS']],
            #         on=tgt_corr_id_var, how='left'
            #     ).rename({'FINISH_STATUS': 'IS_SUCC'}, axis=1)
            # else:
            id_df = id_df[[tgt_corr_id_var] + id_vars].assign(
                IS_SUCC=np.NaN) 
            id_df['IS_SUCC'] = id_df.IS_SUCC.fillna(0)
        except Exception as exp:
            for param in params:
                logger.error(param)
            logger.exception(exp)
            for msg in proc_msgs:
                error_types.append(ErrorType.ML_PRED_ERR)
                error_msgs.append(msg)
    else:
        logger.warning(
            f"{mark_fn('055')} "
            f"0 valid params"
        )
    # catch df into redis, no need for now
    if df is not None:
        pass
    types_ = res.MODEL_KEY.value_counts().to_json() if 'MODEL_KEY' in res.columns else {}
    logger.info(
        f"{mark_fn('07')} "
        f"{len(msgs)} input msgs,"
        f"{len(id_df)} status msgs,"
        f"{len(res)} res msgs,"
        f"{types_} type msgs,"
        f"error msgs: {Counter(error_types)}"
    )
    if (
        (ErrorType.PARAM_CHK_ERR in error_types) or
        (ErrorType.PARAM_SER_ERR in error_types)
    ):
        logger.warning("PARAM_CHK_ERR or PARAM_SER_ERR will not occur in status_df")
    return res, id_df, [
        {
            'error_type': error_type,
            'error_msg': error_msg
        } for error_type, error_msg in zip(error_types, error_msgs)]

def pred_func(df:pd.DataFrame, id_vars:List[str], mustbe_vars:List[str], pred_fn, **pred_fn_params):
    """[summary]
    
    Arguments:
        pipe {[dict]} -- [Load storage from files, and contruct an uniform API for prediction]
        input_df {[type]} -- [description]
        mustbe_vars: determine if the mode can run
    Returns:
        [type] -- [description]
    """
    from utils import df2json

    # mustbe_vars_mapping from dict, no need to put it into pred_fn params
    mustbe_vars_mapping = pred_fn_params.pop('mustbe_vars_mapping', None)
    version = pred_fn_params.pop('version', '0.0.1')
    sub_key = pred_fn_params.pop('sub_key', None)

    # ML checker, check if the param is good to predict or need some other params
    # current predict params check
    # if the check fails, the event should still be completed successful
    feats = df.columns.tolist()

    # defensive rules
    extend_mustbe_vars = list(set(mustbe_vars) - set(df.columns))
    if extend_mustbe_vars:
        df = df.assign(**{
            key: np.NaN
            for key in extend_mustbe_vars
        })
    need_param_ids = df.loc[df[mustbe_vars].isna().any(axis=1), id_vars].to_dict(orient='list')
    # logger.info(need_param_ids)
    need_param_res = pd.DataFrame(
        {
            **need_param_ids,
            'SCHEDULED_TIME': '', # '完成状态，1-未完成(缺乏预测参数)、2-已完成
            'need_params': '',
            'RESULT': '{}',
            'MODEL_KEY': sub_key,
            'PARAM': df2json(df[df[mustbe_vars].isna().any(axis=1)][feats]),
            'PARAM_LOCATION_TYPE': 0, # 0-mysql 1-minio
            'DIAG_TYPE':0,
            'WARNING_STATUS': 0,
            'FINISH_STATUS': 1
        }
    )

    # check which parameters are needed
    str_params = set([var for var in id_vars if df[var].dtype == 'O'])
    for irow, ser in need_param_res.iterrows():
        # for str type or other type from df
        # todo, we need more decent ways to do
        query = ' & '.join(
            [
                f'{id} == "{str(val)}"' if id in str_params else f'{id} == {str(val)}'
                for id, val in zip(id_vars, ser[id_vars].tolist())])
        df_ser = df.query(query)
        for col in mustbe_vars:
            # logger.info(df_ser[col])
            if pd.isna(df_ser[col]).any():
                # need_param_res.loc[need_param_res.index[irow], 'need_params'] = need_param_res.loc[need_param_res.index[irow], 'need_params'] + f', {col}'
                # for pandas 0.24.1
                need_param_res.loc[irow, 'need_params'] = need_param_res.loc[irow, 'need_params'] + f', {col}'
    
    need_param_res['EXT'] = [
        json.dumps({'need_params': val})
        for val in need_param_res.need_params.tolist()
    ]
    
    input_df = df[~df[mustbe_vars].isna().any(axis=1)]
    pred_param_ids = df.loc[~df[mustbe_vars].isna().any(axis=1), id_vars].to_dict(orient='list')

    preds = pred_fn(input_df=input_df, pred_param_ids=pred_param_ids, **pred_fn_params)
    res = (
        pd.concat([preds, need_param_res], sort=True).
        reset_index(drop=True).
        drop('need_params', axis=1)
    )
    res['VERSION'] = version # '模型版本',
    if mustbe_vars_mapping:
        def mapping(x):
            if isinstance(x, dict):
                pass
            else:
                x = json.loads(x)
            x = '' if 'need_params' not in x else x['need_params']
            map_dict = {}
            for k in x.split(', '):
                if k in mustbe_vars_mapping.keys():
                    map_dict[k] = mustbe_vars_mapping[k]
                else:
                    map_dict[k] = {}
            if '' in map_dict.keys():
                map_dict.pop('')
            return json.dumps({'need_params': map_dict}, ensure_ascii=False) if map_dict else json.dumps({})
        res['EXT'] = res['EXT'].apply(lambda x:mapping(x)) 
    return res

def fl_msg(msglist):
    'batch process need denote which item is wrong'
    fls = []
    errors = []
    for msg in msglist:
        if msg.error():
            # PARTITION_EOF is not a real error
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            logger.error("Consumer error: {}".format(msg.error()))
            errors.append(
                {
                    'error_type': ErrorType.KAFKA_ERR,
                    'error_msg': msg
                }
            )
        else:
            fls.append(msg)
    return fls, errors