import os
import sys
import uuid

basedir = os.path.abspath(os.path.dirname(__file__))
FUNC_LIST = ['sofaNearby', 'sofaWorst', 'apache', 'sepsis', 'aki']
PYTHON_VERSION = sys.version_info[0]
if PYTHON_VERSION == 3:
    import urllib.parse
else:
    import urlparse

__version__ = "0.0.1"

class Config:
    JSON_AS_ASCII = False
    DEBUG = True
    SECRET_KEY = os.environ.get('SECRET_KEY') or 'hard to guess string'
    DISABLE_OP_TIME_FLT = os.getenv(
        'DISABLE_OP_TIME_FLT',
        0
    )
    DISABLE_POOLING = os.getenv(
        'DISABLE_POOLING',
        1
    )

    # DB config
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SQLALCHEMY_RECORD_QUERIES = True
    SQLALCHEMY_POOL_RECYCLE = 60*60*6

    # kafka
    KAFKA_LISTEN_TOPIC = 'DEFAULT_TOPICS'
    KAFKA_SVR = '0.0.0.0:9092'
    KAFKA_CONSUMER_ID = f'DEFAULT_CUS_ID'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': ['icu-apache'], 
            'sofaNearby_topics': ['icu-sofa-hour'],
            'sofaWorst_topics': ['icu-sofa-day'], 
            'sepsis_topics': ['icu-sepsis'],
            'aki_topics': ['icu-aki']
        },
        'on': {}
    }

    @property
    def KAFKA_CONSUMER_CONF(self):
        return {
            'bootstrap.servers': self.KAFKA_SVR,
            'group.id': self.KAFKA_CONSUMER_ID,
            'session.timeout.ms': 60000,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'auto.commit.interval.ms': 1000
        }
    def get_kafka_config(self, consumer_id):
        return {
            'bootstrap.servers': self.KAFKA_SVR,
            'group.id': consumer_id,
            'session.timeout.ms': 60000,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'auto.commit.interval.ms': 1000
        }

    # Perfmance related
    CONSUMER_BZ = 4
    CONSUMER_TIMEOUT = 1
    N_JOBS = 4

    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.182:3308/persistence?charset=utf8'
    # data target
    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.180:3308/persistence_crf?charset=utf8'
    OUTPUT_TABLE = 'A_PREDICT'

    OUTPUT_KAFKA_TOPIC = 'pbm-before-oper-online-reponse'

    # monitor
    MNT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'MNT_SQLALCHEMY_DATABASE_URI',
        None
    )
    URI_PROMETHUS = '192.168.1.182:9091'


    # flow control
    FORCE_DISABLE_SOFANEARBY = os.getenv(
        'FORCE_DISABLE_SOFANEARBY',
        0
    )
    FORCE_DISABLE_SOFAWORST = os.getenv(
        'FORCE_DISABLE_SOFAWORST',
        0
    )
    FORCE_DISABLE_APACHE = os.getenv(
        'FORCE_DISABLE_APACHE',
        0
    )
    FORCE_DISABLE_SEPSIS = os.getenv(
        'FORCE_DISABLE_SEPSIS',
        0
    )

    FORCE_DISABLE_AKI = os.getenv(
        'FORCE_DISABLE_AKI',
        0
    )
    
    FORCE_DISABLE_AKI = os.getenv(
        'FORCE_DISABLE_AKI',
        0
    )

    FORCE_DISABLE_EFFECT = os.getenv(
        'FORCE_DISABLE_EFFECT',
        0
    )

    LOG_FILE = os.getenv(
        'LOG_FILE',
        '/icu/logs/dataflow-icu.log'
    )
    @property
    def MNT_TABLE(self):
        return f'MNT_{self.KAFKA_CONSUMER_ID.upper()}'

    # local s3 setting
    AWS_ACCESS_KEY = os.getenv(
        'AWS_ACCESS_KEY',
        'AKIAIOSFODNN7EXAMPLE'
    )
    AWS_SECRET = os.getenv(
        'AWS_SECRET',
        'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
    )
    AWS_ENDPOINT = os.getenv(
        'AWS_ENDPOINT',
        'http://192.168.1.201:9001'
    )
    AWS_REGION_NAME = os.getenv(
        'AWS_REGION_NAME',
        'us-east-1'
    )
    S3_BUCKET_NAME = os.getenv(
        'S3_BUCKET_NAME',
        'msreport'
    )
    S3_PREFIX = os.getenv(
        'S3_PREFIX',
        'pbm'
    )
    S3_DP_TRANS_BUCKET_NAME = os.getenv(
        'S3_DP_TRANS_BUCKET_NAME',
        'dp-danqiao-op'
    )
    LOCAL_PATH = os.getenv(
        'LOCAL_PATH',
        '/opt/data/'
    )
    # es host port
    ES_HOST = os.getenv(
        'ES_HOST',
        '192.168.1.180'
        )
    ES_PORT = os.getenv(
        'ES_PORT',
        9200
    )
    ES_INDEX = os.getenv(
        'ES_INDEX',
        'icd9'
    ) 
    ES_DOC_TYPE = os.getenv(
        'ES_DOC_TYPE',
        'icd9_type'
    )

    ENABLE_CACHING = os.getenv(
        'ENABLE_CACHING',
        1 # default cache 1
    )
    # REDIS
    SAVE_TIME_IN_REDIS = os.getenv(
        'SAVE_TIME_IN_REDIS',
        60*60 # default cache 1 hour
    )
    REDIS_DEFAULT_DB = os.getenv(
        'DEFAULT_DB',
        2
    ) # redis for store
    REDIS_HOST = os.getenv(
        'REDIS_HOST',
        'redis'
    )
    REDIS_PORT = os.getenv(
        'REDIS_PORT',
        '6379'
    )
    # DP结果存储方式, 0:mysql, 1:minio, 2:持久化文件, 3:不存
    DP_RESULT_STORE_TYPE = os.getenv(
        'DP_RESULT_STORE_TYPE',
        1
    )
    DP_RESULT_STORE_DIR = os.getenv(
        'DP_RESULT_STORE_DIR',
        '/icu/dp-result/'
    )
    S3_DP_RESULT_BUCKET_NAME = os.getenv(
        'S3_DP_RESULT_BUCKET_NAME',
        'dp-result'
    )


class LocalDevConfig(Config):
    DEBUG = os.getenv(
        'MS_VERBOSE',
        1
    )
    # kafka
    KAFKA_SVR = '0.0.0.0:9092'
    KAFKA_CONSUMER_ID = f'pred_trans_demo_{str(uuid.uuid4())[:5]}'
    KAFKA_LISTEN_TOPIC = 'patient_pred_ptm_be_oper'
    KAFKA_DLQ = f'{KAFKA_LISTEN_TOPIC}_{KAFKA_CONSUMER_ID}_DLQ'

    # monitor
    MNT_SQLALCHEMY_DATABASE_URI = None
    URI_PROMETHUS = None


class SmokeTestConfig(Config):
    DEBUG = os.getenv(
        'MS_VERBOSE',
        0
    )
    KAFKA_CONSUMER_ID = f'perioprt'
    KAFKA_LISTEN_TOPIC = 'smoke'# f'SMOKE_{str(uuid.uuid4())[:5]}'

    # kafka
    KAFKA_SVR = '192.168.1.206:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': [KAFKA_LISTEN_TOPIC], 
            'sofaNearby_topics': [KAFKA_LISTEN_TOPIC],
            'sofaWorst_topics': [KAFKA_LISTEN_TOPIC], 
            'sepsis_topics': [KAFKA_LISTEN_TOPIC],
            'aki_topics': [KAFKA_LISTEN_TOPIC]
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'INPUT_SQLALCHEMY_DATABASE_URI',
        'mysql+mysqldb://root:bigdata@192.168.1.206:3308/persistence?charset=utf8'
    )
    OUTPUT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'OUTPUT_SQLALCHEMY_DATABASE_URI',
        'mysql+mysqldb://root:bigdata@192.168.1.206:3308/icu_app?charset=utf8'
    )
    OUTPUT_TABLE = os.getenv(
        'OUTPUT_TABLE',
        'A_PREDICT_FLOWING_PERF'
    )
    URI_PROMETHUS = None


class PerfTestConfig(Config):
    DEBUG = os.getenv(
        'MS_VERBOSE',
        0
    )
    KAFKA_CONSUMER_ID = f'perioprt'
    KAFKA_LISTEN_TOPIC = 'perform_test1'
    # kafka
    KAFKA_SVR = '192.168.1.206:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': [KAFKA_LISTEN_TOPIC], 
            'sofaNearby_topics': [KAFKA_LISTEN_TOPIC],
            'sofaWorst_topics': [KAFKA_LISTEN_TOPIC], 
            'sepsis_topics': [KAFKA_LISTEN_TOPIC],
            'aki_topics': [KAFKA_LISTEN_TOPIC]
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/persistence?charset=utf8'

    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'A_PREDICT_FLOWING_PERF'

    URI_PROMETHUS = '192.168.1.205:9091'

class ProdConfig(Config):
    DEBUG = os.getenv(
        'MS_VERBOSE',
        0
    )
    KAFKA_CONSUMER_ID = f'ms_prod'

    # kafka
    KAFKA_SVR = os.getenv('KAFKA_SVR', 'kafka_se:9097')
    KAFKA_DLQ = os.getenv('KAFKA_DLQ', None)
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': ['icu-apache'], 
            'sofaNearby_topics': ['icu-sofa-hour'],
            'sofaWorst_topics': ['icu-sofa-day'], 
            'sepsis_topics': ['icu-sepsis'],
            'aki_topics': ['icu-aki'] #需要跟杰哥在确认一下
        },
        'on': {}
    }
    INPUT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'INPUT_SQLALCHEMY_DATABASE_URI',
        'mysql+mysqldb://root:bigdata@mysql_master:3306/persistence?charset=utf8'
    )
    OUTPUT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'OUTPUT_SQLALCHEMY_DATABASE_URI',
        'mysql+mysqldb://root:bigdata@mysql_master:3306/icu_app?charset=utf8'
    )
    OUTPUT_TABLE = os.getenv(
        'OUTPUT_TABLE',
        'A_ICU_MODEL_FLOWING'
    )
    OUTPUT_KAFKA_TOPIC = os.getenv(
        'OUTPUT_KAFKA_TOPIC',
        'pbm-before-oper-online-response'
    )
    URI_PROMETHUS = os.getenv('URI_PROMETHUS', None)
    ES_HOST = os.getenv(
        'ES_HOST',
        '172.17.200.198'
        )
class InteTestConfig(Config):
    DEBUG = os.getenv(
        'MS_VERBOSE',
        0
    )
    KAFKA_CONSUMER_ID = f'ms_test'

    # kafka
    KAFKA_SVR = os.getenv('KAFKA_SVR', '192.168.1.206:9097')
    KAFKA_DLQ = os.getenv('KAFKA_DLQ', None)
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': ['icu-apache'], 
            'sofaNearby_topics': ['icu-sofa-hour'],
            'sofaWorst_topics': ['icu-sofa-day'], 
            'sepsis_topics': ['icu-sepsis'],
            'aki_topics': ['icu-aki']
        },
        'on': {}
    }
    INPUT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'INPUT_SQLALCHEMY_DATABASE_URI',
        'mysql+mysqldb://root:bigdata@192.168.1.206:3310/persistence?charset=utf8'
    )
    OUTPUT_SQLALCHEMY_DATABASE_URI = os.getenv(
        'OUTPUT_SQLALCHEMY_DATABASE_URI',
        'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    )
    OUTPUT_TABLE = os.getenv(
        'OUTPUT_TABLE',
        'A_ICU_MODEL_FLOWING'
    )
    OUTPUT_KAFKA_TOPIC = os.getenv(
        'OUTPUT_KAFKA_TOPIC',
        'pbm-before-oper-online-response'
    )
    URI_PROMETHUS = os.getenv('URI_PROMETHUS', None)

class DebugConfig(Config):
    DEBUG = True
    KAFKA_CONSUMER_ID = f'perioprt'
    KAFKA_LISTEN_TOPIC = 'DEBUG_TOPICS4'

    # kafka
    KAFKA_SVR = '192.168.1.206:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': ['icu-apache'], 
            'sofaNearby_topics': ['icu-sofa-hour'],
            'sofaWorst_topics': ['icu-sofa-day'], 
            'sepsis_topics': ['icu-sepsis'],
            'aki_topics': ['icu-aki']
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/persistence?charset=utf8'

    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'A_ICU_MODEL_FLOWING'

    URI_PROMETHUS = None

class dyConfig(Config):
    DEBUG = True
    KAFKA_CONSUMER_ID = f'perioprt'
    KAFKA_LISTEN_TOPIC = 'icu-sofa-hour'

    # kafka
    KAFKA_SVR = '192.168.1.206:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': ['icu-apache'], 
            'sofaNearby_topics': ['icu-sofa-hour'],
            'sofaWorst_topics': ['icu-sofa-day'], 
            'sepsis_topics': ['icu-sepsis'],
            'aki_topics': ['icu-aki']
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/persistence?charset=utf8'

    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'a_icu_model_flowing'

    URI_PROMETHUS = None
    
class dengyuanConfig(Config):
    DEBUG = True
    KAFKA_CONSUMER_ID = f'perioprt'
    # KAFKA_LISTEN_TOPIC = 'icu-aki'
    KAFKA_LISTEN_TOPIC = 'DEBUG_TOPICS4'

    # kafka
    KAFKA_SVR = '192.168.1.203:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            # 'apache_topics': ['icu-apache'], 
            # 'sofaNearby_topics': ['icu-sofa-hour'],
            # 'sofaWorst_topics': ['icu-sofa-day'], 
            # 'sepsis_topics': ['icu-sepsis'],
            'aki_topics': ['DEBUG_TOPICS4']
            # 'aki_topics': ['icu-aki']
            
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence_icu_yuan?charset=utf8'

    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'a_icu_model_flowing'

    URI_PROMETHUS = None  
    
# class dengyuanConfig(Config):
#     DEBUG = True
#     KAFKA_CONSUMER_ID = f'perioprt'
#     KAFKA_LISTEN_TOPIC = 'icu-aki'

#     # kafka
#     KAFKA_SVR = '192.168.1.206:9097'
#     KAFKA_DLQ = None
#     KAFKA_TOPICS = {
#         'off': {
#             # 'apache_topics': ['icu-apache'], 
#             # 'sofaNearby_topics': ['icu-sofa-hour'],
#             # 'sofaWorst_topics': ['icu-sofa-day'], 
#             # 'sepsis_topics': ['icu-sepsis'],
#             'aki_topics': ['icu-aki']
#         },
#         'on': {}
#     }
#     # data sources
#     INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/persistence?charset=utf8'

#     OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
#     OUTPUT_TABLE = 'a_icu_model_flowing'

#     URI_PROMETHUS = None      
     
    
    
class zhangtianConfig(Config):
    DEBUG = True
    KAFKA_CONSUMER_ID = f'perioprt'
    # KAFKA_LISTEN_TOPIC = 'icu-aki'
    KAFKA_LISTEN_TOPIC = 'DEBUG_TOPICS4'

    # kafka
    KAFKA_SVR = '192.168.1.203:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            'apache_topics': ['DEBUG_TOPICS4'], 
            # 'apache_topics': ['icu-apache'], 
            # 'sofaNearby_topics': ['icu-sofa-hour'],
            # 'sofaWorst_topics': ['icu-sofa-day'], 
            # 'sepsis_topics': ['icu-sepsis'],
            # 'aki_topics': ['DEBUG_TOPICS4']
            # 'aki_topics': ['icu-aki']
            
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence_icu_tian?charset=utf8'

    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'a_icu_model_flowing'

    URI_PROMETHUS = None     


class sybConfig(Config):
    DEBUG = True
    KAFKA_CONSUMER_ID = f'perioprt'
    KAFKA_LISTEN_TOPIC = 'icu-aki'
    # KAFKA_LISTEN_TOPIC = 'DEBUG_TOPICS4'

    # kafka
    KAFKA_SVR = '192.168.1.203:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            # 'apache_topics': ['DEBUG_TOPICS4'], 
            # 'apache_topics': ['icu-apache'], 
            # 'sofaNearby_topics': ['icu-sofa-hour'],
            # 'sofaWorst_topics': ['icu-sofa-day'], 
            # 'sepsis_topics': ['icu-sepsis'],
            # 'aki_topics': ['DEBUG_TOPICS4']
            'aki_topics': ['icu-aki']
            
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3308/persistence?charset=utf8'

    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'a_icu_model_flowing'
    URI_PROMETHUS = None     

class sepsisConfig(Config):
    DEBUG = True
    KAFKA_CONSUMER_ID = f'perioprt'
    # KAFKA_LISTEN_TOPIC = 'icu-aki'
    KAFKA_LISTEN_TOPIC = 'DEBUG_TOPICS4'

    # kafka
    KAFKA_SVR = '192.168.1.203:9097'
    KAFKA_DLQ = None
    KAFKA_TOPICS = {
        'off': {
            # 'apache_topics': ['icu-apache'], 
            # 'sofaNearby_topics': ['icu-sofa-hour'],
            # 'sofaWorst_topics': ['icu-sofa-day'], 
            'sepsis_topics': ['icu-sepsis'],
            # 'aki_topics': ['DEBUG_TOPICS4']
            # 'aki_topics': ['icu-aki']
        },
        'on': {}
    }
    # data sources
    INPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.201:3308/persistence_icu?charset=utf8'
    OUTPUT_SQLALCHEMY_DATABASE_URI = 'mysql+mysqldb://root:bigdata@192.168.1.206:3310/icu_app?charset=utf8'
    OUTPUT_TABLE = 'a_icu_model_flowing'
    URI_PROMETHUS = None

config_cls = {
    'development': LocalDevConfig,
    'smoke': SmokeTestConfig,
    'default': LocalDevConfig,
    'perf': PerfTestConfig,
    'debug': DebugConfig,
    'dy':dyConfig,
    'dengyuan':dengyuanConfig,
    'zhangtian':zhangtianConfig,
    'sepsis':sepsisConfig,
    'syb':sybConfig,
    'swprod': ProdConfig, # docker swarm prod
    'itest': InteTestConfig
}
