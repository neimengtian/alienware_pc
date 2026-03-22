__version__ = '0.0.1'
import logging
import logging.config
import sys
from logging.handlers import TimedRotatingFileHandler
import time
import uuid
import os
from functools import wraps
import structlog
from structlog import configure
from structlog.processors import JSONRenderer
from structlog.stdlib import LoggerFactory, filter_by_level
import boto3
import pandas as pd

APP_DIR = os.path.dirname(__file__)

boto3.setup_default_session(region_name='cn-north-1')


def setup_default_meta(meta_filename):
    return pd.read_csv(meta_filename)


SRC_META = setup_default_meta(
    os.getenv("HS_META_FILE", APP_DIR + '/metadata/trans_meta_301.csv'))

timestamper = structlog.processors.TimeStamper(fmt="%Y-%m-%d %H:%M:%S")
pre_chain = [
    # Add the log level and a timestamp to the event_dict if the log entry
    # is not from structlog.
    structlog.stdlib.add_log_level,
    timestamper,
]
DEBUG = os.getenv("ENV") != 'prod' and os.getenv("ENV") != 'test'

if DEBUG:
    logging.config.dictConfig({
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "plain": {
                "()": structlog.stdlib.ProcessorFormatter,
                "processor": structlog.dev.ConsoleRenderer(colors=False),
                "foreign_pre_chain": pre_chain,
            }
        },
        "handlers": {
            "default": {
                "level": "INFO",
                "class": "logging.StreamHandler",
                "formatter": "plain",
            }
        },
        "loggers": {
            "": {
                "handlers": ["default"],
                "level": "INFO",
                "propagate": True,
            },
        }
    })
else:
    logging.config.dictConfig({
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "plain": {
                "()": structlog.stdlib.ProcessorFormatter,
                "processor": structlog.dev.ConsoleRenderer(colors=False),
                "foreign_pre_chain": pre_chain,
            }
        },
        "handlers": {
            "default": {
                "level": "INFO",
                "class": "logging.StreamHandler",
                "formatter": "plain",
            },
            "file": {
                "level": "INFO",
                "class": "logging.handlers.TimedRotatingFileHandler",
                "filename": "/var/log/dataprep/dp.log",
                "when": "W6",
                "formatter": "plain",
            },
        },
        "loggers": {
            "": {
                "handlers": ["default", "file"],
                "level": "INFO",
                "propagate": True,
            },
        }
    })

logging.getLogger('boto3').setLevel(logging.WARNING)
logging.getLogger('botocore').setLevel(logging.WARNING)
logging.getLogger('elasticsearch').setLevel(logging.WARNING)

configure(logger_factory=LoggerFactory())

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.UnicodeDecoder(), filter_by_level, JSONRenderer(
            sort_keys=True)
    ],
    logger_factory=structlog.stdlib.LoggerFactory())


def logged():
    '''
    Add logging to a function.  level is the logging
    level, name is the log name, and message is the
    log message.  If name and message aren't specified,
    they default to the function's module and name.
    '''

    def decorator(func, message=None):
        " logging decorator"
        logmsg = message if message else func.__name__

        @wraps(func)
        def wrapper(*args, **kwargs):
            " wrapper "
            if "log" not in kwargs:
                logger = structlog.get_logger(__name__)
                correlation_id = str(uuid.uuid4())
                log = logger.new(
                    correlationId=correlation_id, )
                kwargs["log"] = log
                kwargs["correlation_id"] = correlation_id

            log = kwargs.pop("log", None)
            log.info(
                "func_start",
                func=logmsg,
                # ignore parameters for enhancing performance
                # positional_param=args, 
                # dict_param=kwargs
            )
            kwargs["log"] = log
            start_time = time.time()
            return_val = func(*args, **kwargs)
            end_time = time.time()
            # specific config
            log.info(
                "func_end",
                func=logmsg,
                #  return_val=return_val,
                time_usage=int((end_time - start_time) * 1000))
            return return_val

        return wrapper

    return decorator
