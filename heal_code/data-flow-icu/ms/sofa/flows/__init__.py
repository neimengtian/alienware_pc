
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
from sofa.dp import dp
from sofa import inference
from utils.queue_api import produce_msgs  
from utils import ErrorType, flows_func

from loguru import logger

def sofa_nearby_func(msgs, input_con, pipe, id_vars, other_vars, sys_conf, **kwargs):
    return flows_func(msgs, input_con, pipe, id_vars, other_vars, sys_conf,
        corr_id_var = 'X_CORRELATION_ID',tgt_corr_id_var = 'X_CORRELATION_ID',
        dp_func=dp.dp_nearby_func,model_func=inference.nearby_func, **kwargs)

def sofa_worst_func(msgs, input_con, pipe, id_vars, other_vars, sys_conf, **kwargs):
    return flows_func(msgs, input_con, pipe, id_vars, other_vars, sys_conf,
            corr_id_var = 'X_CORRELATION_ID',tgt_corr_id_var = 'X_CORRELATION_ID',
            dp_func=dp.dp_worst_func,model_func=inference.worst_func, **kwargs)