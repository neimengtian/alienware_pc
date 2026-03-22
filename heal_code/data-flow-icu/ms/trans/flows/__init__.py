
import asyncio
import json
import socket
import time
import pathlib
from collections import Counter
from enum import Enum, auto
from confluent_kafka import Consumer, KafkaError
import pandas as pd
import numpy as np
import requests
from trans.dp import dp
import trans.inference as inference
from utils.queue_api import produce_msgs  
from utils import ErrorType, flows_func

from loguru import logger

def proc_func(msgs, input_con, pipe, id_vars, **kwargs):
    return flows_func(msgs, input_con, pipe, id_vars,
        corr_id_var='X_CORRELATION_ID', tgt_corr_id_var='X_CORRELATION_ID',
        dp_func=dp.dp_func, model_func=inference.pred_func, **kwargs)

def afterop_func(msgs, input_con, pipe, id_vars, **kwargs):
    return flows_func(msgs, input_con, pipe, id_vars,
        corr_id_var='X_CORRELATION_ID', tgt_corr_id_var='X_CORRELATION_ID',
        dp_func=dp.dp_after_func, model_func=inference.pred_after_func, **kwargs)
        