"""
    Data Extraction and fundamental trasforming
"""
import re
from functools import partial
from itertools import chain

import numpy as np
import pandas as pd

from hs_etl import SRC_META
from hs_etl.utils import group_apply_parallel


def read_clean_csv_meta(filename, table_name, isutc=False, **parms):
    " read_clean_csv_meta "
    df = SRC_META[SRC_META['TABLE'] == table_name]
    df_clean = read_clean_csv(
        filename,
        int_cols=df[df["DTYPE"] == 'int32']["COLUMN"].tolist(),
        float_cols=df[df["DTYPE"] == 'float32']["COLUMN"].tolist(),
        tstamp_cols=df[df["DTYPE"] == 'tstamp']["COLUMN"].tolist(),
        tstr_cols=df[df["DTYPE"] == 'tstr']["COLUMN"].tolist(),
        isutc=isutc,
        **parms)
    return df_clean


def read_clean_sql_meta(sql, table_name, isutc=False, **parms):
    " read_clean_sql_meta "
    df = SRC_META[SRC_META['TABLE'] == table_name]
    df_clean = read_clean_sql(
        sql,
        int_cols=df[df["DTYPE"] == 'int32']["COLUMN"].tolist(),
        float_cols=df[df["DTYPE"] == 'float32']["COLUMN"].tolist(),
        tstamp_cols=df[df["DTYPE"] == 'tstamp']["COLUMN"].tolist(),
        tstr_cols=df[df["DTYPE"] == 'tstr']["COLUMN"].tolist(),
        isutc=isutc,
        **parms)
    return df_clean


def read_clean_csv(filename,
                   int_cols=[],
                   float_cols=[],
                   tstamp_cols=[],
                   tstr_cols=[],
                   isutc=False,
                   **parms):
    "read_csv with clean dataformat"
    df_raw = pd.read_csv(
        filename,
        dtype={key: str for key in chain(int_cols, float_cols)},
        **parms)
    return clean_df(df_raw, int_cols, float_cols, tstamp_cols, tstr_cols, isutc)


def read_clean_sql(sql,
                   int_cols=[],
                   float_cols=[],
                   tstamp_cols=[],
                   tstr_cols=[],
                   isutc=False,
                   **parms):
    "read_sql with clean dataformat"
    df_raw = pd.read_sql(sql, **parms)
    return clean_df(df_raw, int_cols, float_cols, tstamp_cols, tstr_cols, isutc)


def get_safe_cols(df, cols):
    "return NaN cols if cols do not exist"
    new_cols = [col for col in cols if col not in df.columns]
    df_len = len(df)
    for col in new_cols:
        df[col] = [np.NaN] * df_len
    return df


# def get_valid_row(df, date_col, tpivot, twinbydays=7, isprev=False):
#     " get a row which contain latest info"
#     if df.empty:
#         return df
#     tdelta = pd.to_timedelta(twinbydays, 'D')
#     if isprev:
#         df = df[(df[date_col] >= tpivot - tdelta) &
#                 (df[date_col] < tpivot)]
#     else:
#         df = df[(df[date_col] >= tpivot) &
#                 (df[date_col] < tpivot + tdelta)]
#     df.sort_values(by=date_col, ascending=isprev, inplace=True)
#     df.fillna(method='bfill', inplace=True, axis=0)
#     return df.loc[0], len(df)


def clean_df(df_raw,
             int_cols=[],
             float_cols=[],
             tstamp_cols=[],
             tstr_cols=[],
             isutc=False):
    """
    The assumption is that timestamp should be UTC time, while time string is
    configurable
    return value is always Beijing time clean string in numeric columns
    """

    def match_int(x):
        if x is None:
            return np.NaN
        elif isinstance(x, int):
            return x
        else:
            result = re.findall(r"-?\d+", x)
            if result:
               return int(result[0])
            else:
               return np.NaN

    def match_float(x):
        if x is None:
            return np.NaN
        elif isinstance(x, float):
            return x
        else:
            result = re.findall(r"-?\d+\.?\d*", x)
            if result:
               return float(result[0])
            else:
               return np.NaN

    # remove any column that is not int
    df_raw[int_cols] = df_raw[int_cols].applymap(match_int)
    # remove any column that is not float
    df_raw[float_cols] = df_raw[float_cols].applymap(match_float)

    for tstamp_col in tstamp_cols:
        utc_times = pd.to_datetime(df_raw[tstamp_col].tolist(), unit="ms", utc=True)
        df_raw[tstamp_col] = utc_times.tz_convert('Asia/Shanghai')

    for tstr_col in tstr_cols:
        utc_times = pd.to_datetime(
            df_raw[tstr_col].tolist(), errors='coerce', utc=isutc)
        if isutc:
            utc_times = utc_times.tz_localize('utc')
            df_raw[tstr_col] = utc_times.tz_convert('Asia/Shanghai')
        else:
            utc_times = utc_times.tz_localize('Asia/Shanghai')
            df_raw[tstr_col] = utc_times
    return df_raw


def clean_df_meta(df_raw, table_name, cols, isutc=False):
    " clean df by meta data"
    df = SRC_META[SRC_META['TABLE'] == table_name]
    df = df[df['COLUMN'].map(lambda x: x in cols)]
    df_clean = clean_df(
        df_raw,
        int_cols=df[df["DTYPE"] == 'int32']["COLUMN"].tolist(),
        float_cols=df[df["DTYPE"] == 'float32']["COLUMN"].tolist(),
        tstamp_cols=df[df["DTYPE"] == 'tstamp']["COLUMN"].tolist(),
        tstr_cols=df[df["DTYPE"] == 'tstr']["COLUMN"].tolist(),
        isutc=isutc)
    return df_clean

def clean_df_range(df_raw, cols):
    def match_range(x):
        if x is np.NaN:
            return np.NaN
        elif x < 0:
            return np.NaN
        else:
            return x
    df_raw[cols] = df_raw[cols].applymap(match_range)
    return df_raw

def merge_apply(t_left,
                t_right,
                mapper=None,
                left_cols=None,
                right_cols=None,
                how='left',
                left_on=None,
                right_on=None,
                out_exclude=[],
                out_include={}):
    "merge apply"
    if (not left_on) and (not right_on):
        mgns = [
            'CREATE_USER', 'HOS_CODE', 'ID', 'UPDATE_USER', 'CREATE_TIME',
            'UPDATE_TIME'
        ]
        ignore_keys = []
        ignore_keys.extend(mgns)
        left_on = list(set(t_left.columns.tolist()) & set(t_right.columns.tolist()) - set(ignore_keys))
        if left_cols:
            left_on = list(set(left_on) & set(left_cols))
        if right_cols:
            left_on = list(set(left_on) & set(right_cols))
        right_on = left_on
    if not left_cols:
        left_cols = t_left.columns.tolist()
    if not right_cols:
        right_cols = t_right.columns.tolist()
    df_merge = pd.merge(
        t_left[left_cols],
        t_right[right_cols],
        how=how,
        left_on=left_on,
        right_on=right_on,
        suffixes=('', '_y'))

    if mapper:
        for key, value in out_include.items():
            df_merge[key] = pd.Series([np.nan] * len(df_merge), dtype=value)

        def safe_mapper(df, mapper, keep_cols=[]):
            " safe mappers"
            proc_df = mapper(df)
            if proc_df.empty and (not df.empty):
                res_cols = list(set(df.columns) - set(keep_cols))
                for col in res_cols:
                    df[col].iloc[:] = np.NaN
                df.drop_duplicates(keep_cols, inplace=True)
                return df.reindex(sorted(df.columns), axis=1)
            else:
                return proc_df.reindex(sorted(proc_df.columns), axis=1)

        safe_func = partial(
            safe_mapper,
            mapper=mapper["func"],
            keep_cols=left_cols)

        df_merge = group_apply_parallel(
            df_merge,
            mapper["groupby"],
            safe_func)

        if df_merge.index.nlevels > 1:
            df_merge.index = df_merge.index.droplevel()
            
    return df_merge.reset_index(drop=True).drop(out_exclude, axis=1), left_on, right_on

