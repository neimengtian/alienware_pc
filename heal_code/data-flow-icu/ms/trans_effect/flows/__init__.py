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
from loguru import logger

from utils.queue_api import produce_msgs  
from utils import ErrorType, flows_func
from trans_effect.dp import dp
import trans_effect.inference as inference

def trans_effect_func(msgs, input_con, pipe, id_vars, **kwargs):
    return flows_func(msgs, input_con, pipe, id_vars,
        corr_id_var = 'X_CORRELATION_ID',tgt_corr_id_var = 'X_CORRELATION_ID',
        dp_func=dp.dp_func,model_func=inference.effect_func, **kwargs)