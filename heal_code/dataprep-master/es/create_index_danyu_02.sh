#!/bin/bash
ES_HOSTNAME=192.168.1.180
ES_PORT=9200

if [ -n "${1}" ]; then
  ES_HOSTNAME=${1}
  echo $ES_HOSTNAME
fi

##用血患者输血量月统计

#####################丹裕索引定义开始########################
#INDEX_NAME_TRF_ASS=trf_ass_test_0404
INDEX_NAME_TRF_ASS=trf_ass

#######患者输血(月)########
TYPE_NAME_PAT_TRANS_MONTH=pat_trans_month

#####################丹裕索引定义结束########################

#创建index
curl -XPUT 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_ASS'/'$TYPE_NAME_PAT_TRANS_MONTH'/_mapping' -d'
{
    "'$TYPE_NAME_PAT_TRANS_MONTH'": {
      "properties": {
        "PATIENT_ID": {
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
        "AGE": {
          "type": "float"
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
        "DEPT_CODE": {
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
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 256
            }
          }
        },
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "INHOS_DTIME": {
          "type": "long"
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
        "dt_data": {
          "type": "long"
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
          "type": "long"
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