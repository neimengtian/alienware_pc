from functools import wraps
import sys
import pandas as pd
from loguru import logger
from sqlalchemy import MetaData
import pandas_profiling
from typing import List, Dict

def check_output(mustbe_cols=[], missing_rate={}, dtype={}, ):
    def decorator(func, ):
        " logging decorator"
        @wraps(func)
        def wrapper(*args, **kwargs):
            " wrapper "
            try:
                return_val = func(*args, **kwargs)
                check_df(return_val, func.__name__, mustbe_cols, missing_rate, dtype,)
            except Exception as exp:
                logger.exception(exp)
                raise exp
            return return_val
        return wrapper
    return decorator

def check_input(mustbe_cols: List=[], missing_rate: Dict={}, dtype: Dict={},):
    def decorator(func, ):
        " logging decorator"
        @wraps(func)
        def wrapper(*args, **kwargs):
            " wrapper "
            try:
                if 'df' in kwargs.keys():
                    check_df(kwargs['df'], func.__name__, mustbe_cols, missing_rate, dtype,)
                else:
                    raise Exception(f"{func.__name__}'s can not perform input check")
                return_val = func(*args, **kwargs)
            except Exception as exp:
                logger.exception(exp)
                raise exp
            return return_val
        return wrapper
    return decorator

def _exp_str(fn_name, key, expected, real):
    return f"{fn_name}'s {key}: expected {expected}, real {real}"

def check_df(df: pd.DataFrame, fn_name: str, mustbe_cols: List, missing_rate: Dict, dtype: Dict,):
    assert isinstance(df, pd.DataFrame)
    # check coloum missing rate
    if mustbe_cols:
        if not set(mustbe_cols).issubset(set(df.columns)):
            need = set(mustbe_cols) - set(df.columns)
            raise Exception(f"{fn_name}'s output need: {need}")

    # check coloum missing rate
    if missing_rate:
        missing_dict = (df[df.keys()].isna().sum() / len(df)).to_dict()
        for key in missing_rate:
            if not missing_rate[key] > missing_dict[key]:
                raise Exception(
                    _exp_str(fn_name, key, missing_rate[key], missing_dict[key]))
    
    # check col dtype
    if dtype:
        dtype_dict = df.dtypes.to_dict()
        for key in dtype:
            if not dtype[key] == dtype_dict[key]:
                raise Exception(
                    _exp_str(fn_name, key, dtype[key], dtype_dict[key]))

def df_s3_profile(
    config,
    df: pd.DataFrame, 
    _file_id: str, 
    nsamples: int=1000,
    dump_df:bool=False,
    profile_df:bool=False,
    upload_s3: bool=False,
    prefix:str=None,
    ):
    """[summary]
    
    Arguments:
        config {Config} -- app's config
        df {pd.DataFrame} -- input dataframe
        _file_id {str} -- report or dump file id
    
    Keyword Arguments:
        nsamples {int} -- # samples to dump or upload (default: {1000})
        dump_df {bool} -- if is needed to dump sampled dataframe (default: {False})
        upload_s3 {bool} -- if is needed to upload generated files to s3 (default: {False})
        prefix {str} -- s3 prefix for this dataframe, this is used for grouping files (default: {None})
    """
    if nsamples == 0:
        logger.warning('Ignore sampling may lead to huge file size or long processing time.')
    elif len(df) > nsamples:
        raw_sz = len(df)
        df = df.sample(nsamples)
        logger.info(f'Org size: {raw_sz}, We use {len(df)} samples to report')
    else:
        logger.info(f'We use {len(df)} samples to report')
    logger.info(f'Process result for {_file_id}...')
    local_profile_file = f"{_file_id}.html"
    local_dump_file = f"{_file_id}.csv"
    if profile_df:
        profile = df.profile_report(
            title=_file_id, style={'full_width':True},
            check_correlation_pearson=False, check_correlation_cramers=False,
            missing_diagrams={'dendrogram': False, 'heatmap': False},
            correlations={
                'pearson': False,
                'spearman': False,
                'kendall': False,
                'phi_k': False,
                'cramers': False,
                'recoded':False})
        profile.to_file(output_file=local_profile_file)
    if dump_df:
        df.to_csv(local_dump_file, index=False)
    if upload_s3:
        def _upload_s3(local_file, prefix):
            with open(local_file, 'r') as file_obj:
                content = file_obj.read()
            from utils.s3_opt import update_s3_content
            logger.info(f'Update report to s3...')
            prefix = config.S3_PREFIX if not prefix else f'{config.S3_PREFIX}/{prefix}'
            return update_s3_content(config, content, s3_key=local_file, s3_prefix=prefix)
        if profile_df:
            logger.info(
                f'Please check report @ {_upload_s3(local_profile_file, prefix)}'
            )
        if dump_df:
            logger.info(
                f'Please check data @ {_upload_s3(local_dump_file, prefix)}'
            )
    else:
        if profile_df:
            logger.info(
                f'Please check report @ {local_profile_file}'
            )
        if dump_df:
            logger.info(
                f'Please check data @ {local_dump_file}'
            )

def _norm_name(org_name: str):
    return org_name.upper()

def check_db_for_dp(intput_engine, input_tbls: Dict, input_tbl_info: Dict):
    meta = MetaData()
    logger.info('Reflect db table...')
    meta.reflect(bind=intput_engine)
    logger.info('Compare table columns and types...')
    error_info = []
    for task_name in input_tbls:
        for tbl_name in meta.tables.keys():
            if _norm_name(tbl_name) not in input_tbls[task_name]:
                # ignore tables which are not included in predefined config
                continue
            cols_info = {
                _norm_name(col.name): col.type for col in meta.tables[tbl_name].columns
            }
            # mapping from db's tables to predefined configs
            # input_cols_info contains upper
            input_cols_info = input_tbl_info[task_name][_norm_name(tbl_name)]
            for tbl_col in input_cols_info:
                # todo simple check here
                # ensure normalized
                if _norm_name(tbl_col) not in cols_info:
                    error_info.append(f'Table {tbl_name} do not have {tbl_col}, so {task_name} might not be completed!')
    if error_info:
        logger.error('\n'.join(error_info))
        sys.exit()
    else:
        logger.info('Table columns and types check done.')