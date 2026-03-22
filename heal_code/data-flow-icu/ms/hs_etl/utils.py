import collections
import hashlib
import itertools
import json
import logging
import os
import pickle
import shutil
import time
from functools import reduce

import boto3
import botocore
import dask.dataframe as dd
import pandas as pd
import numpy as np
import structlog
from dask import delayed
from retrying import retry

from hs_etl import logged


def profile(func):
    def wrap(*args, **kwargs):
        started_at = time.time()
        result = func(*args, **kwargs)
        print("{} took : {} s".format(func.__name__, time.time() - started_at))
        return result

    return wrap


def find_relation_path(graph, start, end, path=None):
    '''from graph to find relation path'''
    if path is None:
        path = []
    path = path + [start]
    if start == end:
        return path
    if not start in graph:
        return None
    for node in graph[start]:
        if node not in path:
            newpath = find_relation_path(graph, node, end, path)
            if newpath:
                return newpath
    return None


def dataframe_cloumn_convert_type(df):
    ''' columns type convert '''
    int_list = ['INHOS_TIMES', 'AGE']
    str_list = [
        'OUTP_ID', 'INP_ID', 'OP_NAME', 'OP_LEVEL', 'INCI_LEVEL_CODE',
        'SEX_CODE', 'BLD_TYPE_CODE', 'HOS_CODE', 'INHOS_DEPT_NAME',
        'INHOS_DIAG_NAME'
    ]
    date_list = ['OP_DTIME']

    float_list = []
    base_exclude = ['AGE', 'HEIGHT', 'WEIGHT', 'BSA']
    sh_exclude = [
        'LAB_GLU', 'LAB_CK_MB', 'LAB_K', 'LAB_TBIL', 'LAB_CR', 'LAB_ALT',
        'LAB_LDH', 'LAB_CL', 'LAB_CA', 'LAB_UREA'
    ]
    nx_exclude = [
        'LAB_PT', 'LAB_APTT', 'LAB_PTA', 'LAB_INR', 'LAB_FBG', 'LAB_D_DIMER'
    ]
    xuecg_exclude = [
        'LAB_WBC', 'LAB_PLT', 'LAB_L', 'LAB_RBC', 'LAB_HB', 'LAB_HCT'
    ]
    xq_exclude = [
        'LAB_PH', 'LAB_PACO2', 'LAB_BE', 'LAB_PAO2', 'LAB_HCO3', 'LAB_SAO2'
    ]
    smtz_exclude = [
        'SYSTOLIC_PRESSURE', 'DIASTOLIC_PRESSURE', 'TEMPERATURE',
        'RESPIRATORY_RATE', 'SPHYGMUS', 'SPO2', 'GLU'
    ]
    float_type_all = [
        base_exclude, sh_exclude, nx_exclude, xuecg_exclude, xq_exclude,
        smtz_exclude
    ]
    re_num = r'[^0-9.]+'
    for i in float_type_all:
        float_list.extend(i)

    for name in float_list:
        df[name] = df[name].replace(re_num, "")
        df[name] = df[name].astype('float64', errors='ignore')
    return df


@logged()
def next_batch(dl_meta_table, update_conditions, batch_size=100, **kw):
    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(dl_meta_table)

    param_dict = {
        "Limit": batch_size,
        "FilterExpression": update_conditions,
        "ExclusiveStartKey": None
    }

    @retry(
        wait_random_min=1000, wait_random_max=2000, stop_max_attempt_number=7)
    def fetch_items():
        " fetch_items "
        items = []
        while True:
            valid_dict = {
                key: param_dict[key]
                for key in param_dict.keys() if param_dict[key]
            }
            response = table.scan(**valid_dict)
            if 'LastEvaluatedKey' in response:
                param_dict["ExclusiveStartKey"] = response['LastEvaluatedKey']
            else:
                break
            items.extend(response['Items'])
        return items

    meta_data = []
    log = kw['log']
    try:
        items = fetch_items()
    except Exception:
        log.info("can not fetch infor from dynamodb", exec_info=True)
        items = []

    for item in items:
        try:
            sds = json.loads(item['Source_Data_Structure'])
            meta_data.append({
                "table_name": sds['table_name'],
                "bucket": item["Persistence_Bucket_Name"],
                "csv_key": item["Id"]
            })
        except Exception:
            log.info("can not fetch meta data from dynamodb", exec_info=True)
            continue
    return meta_data


def download_s3_file(bucket_name, key, local_file_name, callback=None):
    "download file from s3"
    transfer = boto3.resource('s3').Bucket(bucket_name)
    return_value = local_file_name
    try:
        transfer.download_file(key, local_file_name, callback)
    except botocore.exceptions.ClientError as err_msg:
        if err_msg.response['Error']['Code'] == "404":
            logging.error("File %s does not exist in %s.", key, bucket_name)
            return_value = None
        else:
            raise
    return return_value


def serialize_kvs(msg, **kw):
    " serialize kvs for logging "
    return msg + ' '.join(
        ["{}:{}".format(key, value) for key, value in kw.items()])


def update_s3_single_file(bucket_name, key, local_dir):
    "Update a file to s3"
    s3_resouce = boto3.resource('s3')
    try:
        s3_resouce.Bucket(bucket_name).upload_file(local_dir, key)
    except botocore.exceptions.ClientError as err_msg:
        if err_msg.response['Error']['Code'] == "404":
            logger = structlog.get_logger(__name__)
            logger.error(
                "process_response",
                bucket_name=bucket_name,
                file=local_dir,
                err_msg=err_msg)
            return False
        else:
            raise
    return True


def clean_play_ground(*file_tuple):
    "clean local dir"
    for elem in file_tuple:
        if os.path.isfile(elem):
            os.remove(elem)
        if os.path.isdir(elem):
            shutil.rmtree(elem)


def get_file(bucket_name,
             key,
             untar=False,
             md5_hash=None,
             file_hash=None,
             cache_subdir='datasets',
             hash_algorithm='auto',
             extract=False,
             archive_format='auto',
             cache_dir=None,
             verbose=False):
    """Downloads a file from a URL if it not already in the cache.
    By default the file at the url `origin` is downloaded to the
    cache_dir `~/.keras`, placed in the cache_subdir `datasets`,
    and given the filename `fname`. The final location of a file
    `example.txt` would therefore be `~/.keras/datasets/example.txt`.
    Files in tar, tar.gz, tar.bz, and zip formats can also be extracted.
    Passing a hash will verify the file after download. The command line
    programs `shasum` and `sha256sum` can compute the hash.
    # Arguments
        fname: Name of the file. If an absolute path `/path/to/file.txt` is
            specified the file will be saved at that location.
        origin: Original URL of the file.
        untar: Deprecated in favor of 'extract'.
            boolean, whether the file should be decompressed
        md5_hash: Deprecated in favor of 'file_hash'.
            md5 hash of the file for verification
        file_hash: The expected hash string of the file after download.
            The sha256 and md5 hash algorithms are both supported.
        cache_subdir: Subdirectory under the Keras cache dir where the file is
            saved. If an absolute path `/path/to/folder` is
            specified the file will be saved at that location.
        hash_algorithm: Select the hash algorithm to verify the file.
            options are 'md5', 'sha256', and 'auto'.
            The default 'auto' detects the hash algorithm in use.
        extract: True tries extracting the file as an Archive, like tar or zip.
        archive_format: Archive format to try for extracting the file.
            Options are 'auto', 'tar', 'zip', and None.
            'tar' includes tar, tar.gz, and tar.bz files.
            The default 'auto' is ['tar', 'zip'].
            None or an empty list will return no matches found.
        cache_dir: Location to store cached files, when None it
            defaults to the [Keras Directory](/faq/#where-is-the-keras-configuration-filed-stored).
    # Returns
        Path to the downloaded file
    """
    if cache_dir is None:
        cache_dir = os.path.expanduser(os.path.join('~', '.dataprep_cache'))
    if md5_hash is not None and file_hash is None:
        file_hash = md5_hash
        hash_algorithm = 'md5'
    datadir_base = os.path.expanduser(cache_dir)
    if not os.access(datadir_base, os.W_OK):
        datadir_base = os.path.join('/tmp', '.dataprep_cache')
    datadir = os.path.join(datadir_base, cache_subdir)
    if not os.path.exists(datadir):
        os.makedirs(datadir)

    fname = key.replace("/", "_")
    if untar:
        untar_fpath = os.path.join(datadir, fname)
        fpath = untar_fpath + '.tar.gz'
    else:
        fpath = os.path.join(datadir, fname)

    download = False
    if os.path.exists(fpath):
        # File found; verify integrity if a hash was provided.
        if file_hash is not None:
            pass  # comment out keras 
            # if not validate_file(fpath, file_hash, algorithm=hash_algorithm):
            #     print('A local file was found, but it seems to be '
            #           'incomplete or outdated because the ' + hash_algorithm +
            #           ' file hash does not match the original value of ' +
            #           file_hash + ' so we will re-download the data.')
            #     download = True
    else:
        download = True

    if download:
        if verbose:
            print('Downloading s3://{}/{} from s3'.format(bucket_name, key))
        error_msg = 'URL fetch failure on {}: {} -- {}'
        try:
            try:
                download_s3_file(bucket_name, key,
                                 fpath)  # , callback=dl_progress
            except Exception as e:
                raise Exception(error_msg.format(bucket_name, key, e))
        except (Exception, KeyboardInterrupt) as e:
            if os.path.exists(fpath):
                os.remove(fpath)
            raise
    else:
        if verbose:
            print('Use cached version of s3://{}/{} from {}'.format(
                bucket_name, key, fpath))
    # comment out keras
    # if untar:
    #     if not os.path.exists(untar_fpath):
    #         _extract_archive(fpath, datadir, archive_format='tar')
    #     return untar_fpath

    # if extract:
    #     _extract_archive(fpath, datadir, archive_format)

    return fpath


def get_token(*keys):
    m2 = hashlib.md5()
    m2.update(''.join(keys).encode('utf-8'))
    return m2.hexdigest()


def cached_pds(bucket_name):
    def warps(f):
        def wrapper(*args, **kw):
            is_fetch_all = kw['is_fetch_all']

            if is_fetch_all:
                # if needed, use locker to facilitate distributed parallel
                # todo
                pass
                # fetch cache file list and their respective pds
                files, df_dict = load_dfs(kw['token'], bucket_name)
                # remove cached file name from meta_data
                kw['meta_data'] = list(
                    filter(lambda x: x['csv_key'] not in files, kw[
                        'meta_data']))
            update_df_dict = f(*args, **kw)
            if is_fetch_all:
                # concat dfs
                for key in update_df_dict.keys():
                    if key not in df_dict:
                        df_dict[key] = update_df_dict[key]
                    else:
                        df_dict[key] = pd.concat(
                            [df_dict[key], update_df_dict[key]])
                return df_dict
            else:
                return update_df_dict

        return wrapper

    return warps


def dump_dfs(token, files, pf_dict, bucket_name='hs-test'):
    pf_dict["__files__"] = files
    with open('{}.pkl'.format(token), 'wb') as handle:
        pickle.dump(pf_dict, handle, protocol=pickle.HIGHEST_PROTOCOL)
    update_s3_single_file(bucket_name, '{}.pkl'.format(token),
                          '{}.pkl'.format(token))
    clean_play_ground('{}.pkl'.format(token))


def load_dfs(token, bucket_name):
    try:
        fdir = get_file(bucket_name=bucket_name, key='{}.pkl'.format(token))
        with open(fdir, 'rb') as handle:
            pf_dict = pickle.load(handle)
    except Exception as exp:
        return [], {}
    return pf_dict.pop('__files__'), pf_dict


@logged()
@cached_pds(bucket_name='hs-test')
def fetch_pds(meta_data, **kw):
    "fetch pds from new updated files and and cached s3"
    # download csv files from s3
    tables = delayed(
        map, nout=len(meta_data))(
            lambda x: get_file(bucket_name=x['bucket'], key=x['csv_key']),
            meta_data)
    dirs = map(lambda x: x['table_name'], meta_data)
    tables, dirs = list(tables.compute()), list(dirs)

    def merge_files(agg_dict, next_paris):
        agg_dict[next_paris[0]].append(next_paris[1])
        return agg_dict

    file_dict = reduce(merge_files,
                       zip(dirs, tables), collections.defaultdict(list))

    # load data from csv to dataframe
    df_dict = {}
    for table in file_dict.keys():
        dfs = delayed(
            map, nout=len(file_dict[table]))(
                lambda x: pd.read_csv(x, sep='&#44;'), file_dict[table])
        df = delayed(reduce)(lambda x, y: pd.concat([x, y]), dfs)
        df_dict[table] = df.compute()

    return df_dict


def dump_dfs(token: str,
             meta_datas: tuple,
             df_dicts: tuple,
             bucket_name: str='hs-test') -> bool:
    # concatenate dataframes and file list
    #     for 
    file_set = set()
    for meta_data in itertools.chain(*meta_datas):
        for file in meta_data['csv_key']:
            file_set.add(file)
    df_dict = {}
    for dfd in df_dicts:
        for key, value in dfd.items():
            if key in df_dict.keys():
                df_dict[key] = pd.concat([df_dict[key], value])
            else:
                df_dict[key] = value

    df_dict["__files__"] = list(file_set)
    try:
        with open('{}.pkl'.format(token), 'wb') as handle:
            pickle.dump(df_dict, handle, protocol=pickle.HIGHEST_PROTOCOL)
        update_s3_single_file(bucket_name, '{}.pkl'.format(token),
                              '{}.pkl'.format(token))
        clean_play_ground('{}.pkl'.format(token))
    except Exception:
        logger = logging.getLogger(__name__)
        logger.info("can not fetch meta data from dynamodb", exc_info=True)
        return False
    return True


def group_apply_parallel(df,
                         groupby,
                         agg_func,
                         npartitions=4):
    " grouping and apply parrallel version"
    dd_df = dd.from_pandas(df, npartitions)
    out_meta = {col : df[col].dtype for col in df.columns}
    dd_result = dd_df.groupby(groupby).apply(lambda x: agg_func(x), meta=out_meta)
    df = dd_result.compute()
    if df.index.nlevels > 1:
        df.index = df.index.droplevel()
    return df
