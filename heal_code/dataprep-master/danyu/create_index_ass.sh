#!/bin/bash

ES_HOSTNAME=192.0.190.88
ES_PORT=9200

INDEX_NAME=trf_ass

#创建索引
curl -XPUT 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME'' -d'
{
  "settings":{
      "number_of_shards":5,
      "number_of_replicas":2,
      "index.mapping.ignore_malformed": true,

      "analysis":{
         "analyzer":{
            "default":{ 
               "tokenizer":"ik_max_word",
               "filter":["word_delimiter"]
            }
         }
      }
  }
}'

TYPE_NAME=op_info
#创建mapping
curl -XPOST http://$ES_HOSTNAME:$ES_PORT/$INDEX_NAME/$TYPE_NAME/_mapping -d'
{
    "'$TYPE_NAME'": {
        "_all": {
          "analyzer": "ik_max_word",
          "search_analyzer": "ik_max_word",
          "term_vector": "no",
          "store": "false"
        },
		"properties": {
          "AFTER_DIAG_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "AF_LAB_HB": {
            "type": "float"
          },
          "AF_XCG_REPORT_DTIME": {
            "type": "long"
          },
          "AGE": {
            "type": "float"
          },
          "APPLY_NO_YT": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "APPLY_NO_ZT": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "APP_YT_CF_HXB": {
            "type": "double"
          },
          "APP_YT_CF_LCD": {
            "type": "double"
          },
          "APP_YT_CF_QX": {
            "type": "double"
          },
          "APP_YT_CF_XJ": {
            "type": "double"
          },
          "APP_YT_CF_XXB": {
            "type": "double"
          },
          "APP_ZT_CF_HXB": {
            "type": "double"
          },
          "APP_ZT_CF_LCD": {
            "type": "double"
          },
          "APP_ZT_CF_QX": {
            "type": "double"
          },
          "APP_ZT_CF_XJ": {
            "type": "double"
          },
          "APP_ZT_CF_XXB": {
            "type": "double"
          },
          "BE_LAB_HB": {
            "type": "float"
          },
          "BE_XCG_REPORT_DTIME": {
            "type": "long"
          },
          "BLD_GROUP_CODE": {
            "type": "long"
          },
          "BLD_GROUP_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "BSA": {
            "type": "float"
          },
          "DEPT_CODE": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "DEPT_CODE_L1": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "DEPT_CODE_L2": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "DEPT_CODE_L3": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "DEPT_NAME": {
            "type": "text",
            "boost": 8,
            "term_vector": "with_positions_offsets",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            },
            "analyzer": "ik_max_word"
          },
          "DEPT_NAME_L1": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "DEPT_NAME_L2": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "DEPT_NAME_L3": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "HEIGHT": {
            "type": "float"
          },
          "HOS_CODE": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "INCI_LEVEL_CODE": {
            "type": "long"
          },
          "INCI_LEVEL_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "INHOS_DIAG_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "INHOS_DTIME": {
            "type": "long"
          },
          "INHOS_TIMES": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "INP_ID": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_BEGIN_DTIME": {
            "type": "long"
          },
          "OP_DEPT_CODE": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_DEPT_CODE": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_DEPT_CODE_L1": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_DEPT_CODE_L2": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_DEPT_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_DEPT_NAME_L1": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_DEPT_NAME_L2": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_ID": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DOCT_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_DTIME": {
            "type": "long"
          },
          "OP_END_DTIME": {
            "type": "long"
          },
          "OP_LEVEL": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OP_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "OUTP_ID": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "PATIENT_ID": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "PRE_DIAG_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "SEX_CODE": {
            "type": "long"
          },
          "SEX_NAME": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "TRANS_EXCESS": {
            "type": "float"
          },
          "TRF_QB_CF_HXB": {
            "type": "double"
          },
          "TRF_QB_CF_LCD": {
            "type": "double"
          },
          "TRF_QB_CF_QX": {
            "type": "double"
          },
          "TRF_QB_CF_XJ": {
            "type": "double"
          },
          "TRF_QB_CF_XXB": {
            "type": "double"
          },
          "TRF_QB_SUM": {
            "type": "double"
          },
          "TRF_YT_CF_HXB": {
            "type": "double"
          },
          "TRF_YT_CF_LCD": {
            "type": "double"
          },
          "TRF_YT_CF_QX": {
            "type": "double"
          },
          "TRF_YT_CF_XJ": {
            "type": "double"
          },
          "TRF_YT_CF_XXB": {
            "type": "double"
          },
          "TRF_YT_SUM": {
            "type": "double"
          },
          "TRF_ZT_CF_HXB": {
            "type": "double"
          },
          "TRF_ZT_CF_LCD": {
            "type": "double"
          },
          "TRF_ZT_CF_QX": {
            "type": "double"
          },
          "TRF_ZT_CF_XJ": {
            "type": "double"
          },
          "TRF_ZT_CF_XXB": {
            "type": "double"
          },
          "TRF_ZT_SUM": {
            "type": "double"
          },
          "WEIGHT": {
            "type": "float"
          },
          "dt_data": {
            "type": "date"
          },
          "dt_data_str": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          },
          "dt_now": {
            "type": "date"
          },
          "dt_now_str": {
            "type": "text",
            "fields": {
              "keyword": {
                "type": "keyword",
                "ignore_above": 256
              }
            }
          }
       }
    }
}'