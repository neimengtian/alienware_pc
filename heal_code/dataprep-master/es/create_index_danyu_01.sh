#!/bin/bash
ES_HOSTNAME=192.168.1.180
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

##第一个放op_info，调整顺序（金全建议）
##reindex而不是delete(邓袁)
##ip传入（邓袁）
##命名可读性强（邓袁）
## 必要注释（邓袁）

#####################丹裕索引定义开始########################
INDEX_NAME_TRF_ASS=trf_ass

#######手术相关########
TYPE_NAME_OP_DOCTOR_DAY=op_doctor_day
TYPE_NAME_OP_DOCTOR_MONTH=op_doctor_month
TYPE_NAME_OP_HB_DAY=op_hb_day
TYPE_NAME_OP_HB_MONTH=op_hb_month
TYPE_NAME_OP_INFO=op_info
TYPE_NAME_OP_PATIENT_DAY=op_patient_day
TYPE_NAME_OP_PATIENT_MONTH=op_patient_month

#######申血相关########
TYPE_NAME_DEPT_APPLY_DAY=dept_apply_day
TYPE_NAME_DEPT_APPLY_MONTH=dept_apply_month

#######发血相关########
TYPE_NAME_DEPT_SEND_DAY=dept_send_day
TYPE_NAME_DEPT_SEND_MONTH=dept_send_month

#######输血相关########
TYPE_NAME_DEPT_TRANS_DAY=dept_trans_day
TYPE_NAME_DEPT_TRANS_MONTH=dept_trans_month

#######出院患者用血(月)########
TYPE_NAME_DEPT_PAT_OUT_MONTH=dept_pat_out_month

#######患者输血(月)########
TYPE_NAME_DEPT_PAT_TRANS_MONTH=dept_pat_trans_month

#####################丹裕索引定义结束########################

#删除index
curl -XDELETE 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_ASS''


#创建index
curl -XPUT 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_ASS'' -d'
{
  "settings": {
    "number_of_shards": 5,
    "number_of_replicas": 2,
    "index.mapping.ignore_malformed": true,
    "analysis": {
      "analyzer": {
        "default": {
          "tokenizer": "ik_max_word",
          "filter": [
            "word_delimiter"
          ]
        }
      }
    }
  },
  "mappings": {
    "'$TYPE_NAME_DEPT_PAT_TRANS_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "TRF_QB_CF_HXB_NUM": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_LCD_NUM": {
          "type": "float"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_QX_NUM": {
          "type": "float"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XJ_NUM": {
          "type": "float"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_CF_XXB_NUM": {
          "type": "float"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_QB_SUM_NUM": {
          "type": "long"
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
    },
    "'$TYPE_NAME_DEPT_PAT_OUT_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "PATIENT_NUM": {
          "type": "long"
        },
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_SUM": {
          "type": "float"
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
    },
    "'$TYPE_NAME_DEPT_APPLY_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
        "APP_QB_CF_HXB": {
          "type": "float"
        },
        "APP_QB_CF_LCD": {
          "type": "float"
        },
        "APP_QB_CF_QX": {
          "type": "float"
        },
        "APP_QB_CF_XJ": {
          "type": "float"
        },
        "APP_QB_CF_XXB": {
          "type": "float"
        },
        "APP_QB_SUM": {
          "type": "float"
        },
        "APP_QB_ZP_FZJCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "APP_QB_ZP_FZQBXBQX": {
          "type": "long"
        },
        "APP_QB_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "APP_QB_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "APP_QB_ZP_FZQX": {
          "type": "long"
        },
        "APP_QB_ZP_FZXDHXB": {
          "type": "long"
        },
        "APP_QB_ZP_FZXFHXB": {
          "type": "float"
        },
        "APP_QB_ZP_JCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_LCD": {
          "type": "float"
        },
        "APP_QB_ZP_NSXXB": {
          "type": "long"
        },
        "APP_QB_ZP_None": {
          "type": "long"
        },
        "APP_QB_ZP_PTBDXJ": {
          "type": "float"
        },
        "APP_QB_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "APP_QB_ZP_QBXBHXB": {
          "type": "float"
        },
        "APP_QB_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_QBXBQX": {
          "type": "long"
        },
        "APP_QB_ZP_QBXBXJ": {
          "type": "float"
        },
        "APP_QB_ZP_QX": {
          "type": "float"
        },
        "APP_QB_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "APP_QB_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "APP_QB_ZP_RHYXLDQX": {
          "type": "long"
        },
        "APP_QB_ZP_RHYXQGYB": {
          "type": "long"
        },
        "APP_QB_ZP_RhYXQX": {
          "type": "long"
        },
        "APP_QB_ZP_SJX": {
          "type": "long"
        },
        "APP_QB_ZP_XDHXB": {
          "type": "float"
        },
        "APP_QB_ZP_XFHXB": {
          "type": "float"
        },
        "APP_QB_ZP_XXBDXJ": {
          "type": "float"
        },
        "APP_QB_ZP_XXBDXJB": {
          "type": "float"
        },
        "APP_QB_ZP_XXYTXJ": {
          "type": "float"
        },
        "APP_QB_ZP_YXXDHXB": {
          "type": "long"
        },
        "APP_QB_ZP_ZBDHXB": {
          "type": "long"
        },
        "APP_YT_CF_HXB": {
          "type": "float"
        },
        "APP_YT_CF_LCD": {
          "type": "float"
        },
        "APP_YT_CF_QX": {
          "type": "float"
        },
        "APP_YT_CF_XJ": {
          "type": "float"
        },
        "APP_YT_CF_XXB": {
          "type": "float"
        },
        "APP_YT_SUM": {
          "type": "float"
        },
        "APP_YT_ZP_FZJCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "APP_YT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "APP_YT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "APP_YT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "APP_YT_ZP_FZQX": {
          "type": "long"
        },
        "APP_YT_ZP_FZXDHXB": {
          "type": "long"
        },
        "APP_YT_ZP_FZXFHXB": {
          "type": "float"
        },
        "APP_YT_ZP_JCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_LCD": {
          "type": "float"
        },
        "APP_YT_ZP_NSXXB": {
          "type": "long"
        },
        "APP_YT_ZP_None": {
          "type": "long"
        },
        "APP_YT_ZP_PTBDXJ": {
          "type": "float"
        },
        "APP_YT_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "APP_YT_ZP_QBXBHXB": {
          "type": "float"
        },
        "APP_YT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_QBXBQX": {
          "type": "long"
        },
        "APP_YT_ZP_QBXBXJ": {
          "type": "float"
        },
        "APP_YT_ZP_QX": {
          "type": "float"
        },
        "APP_YT_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "APP_YT_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "APP_YT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "APP_YT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "APP_YT_ZP_RhYXQX": {
          "type": "long"
        },
        "APP_YT_ZP_SJX": {
          "type": "long"
        },
        "APP_YT_ZP_XDHXB": {
          "type": "float"
        },
        "APP_YT_ZP_XFHXB": {
          "type": "float"
        },
        "APP_YT_ZP_XXBDXJ": {
          "type": "float"
        },
        "APP_YT_ZP_XXBDXJB": {
          "type": "float"
        },
        "APP_YT_ZP_XXYTXJ": {
          "type": "float"
        },
        "APP_YT_ZP_YXXDHXB": {
          "type": "long"
        },
        "APP_YT_ZP_ZBDHXB": {
          "type": "long"
        },
        "APP_ZT_CF_HXB": {
          "type": "float"
        },
        "APP_ZT_CF_LCD": {
          "type": "long"
        },
        "APP_ZT_CF_QX": {
          "type": "float"
        },
        "APP_ZT_CF_XJ": {
          "type": "float"
        },
        "APP_ZT_CF_XXB": {
          "type": "float"
        },
        "APP_ZT_SUM": {
          "type": "float"
        },
        "APP_ZT_ZP_FZJCXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBJCXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBXBHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQX": {
          "type": "long"
        },
        "APP_ZT_ZP_FZXDHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZXFHXB": {
          "type": "float"
        },
        "APP_ZT_ZP_JCXXB": {
          "type": "float"
        },
        "APP_ZT_ZP_LCD": {
          "type": "long"
        },
        "APP_ZT_ZP_NSXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_None": {
          "type": "long"
        },
        "APP_ZT_ZP_PTBDXJ": {
          "type": "float"
        },
        "APP_ZT_ZP_QBRHYXHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_QBXBHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "APP_ZT_ZP_QBXBQX": {
          "type": "long"
        },
        "APP_ZT_ZP_QBXBXJ": {
          "type": "float"
        },
        "APP_ZT_ZP_QX": {
          "type": "float"
        },
        "APP_ZT_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "APP_ZT_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "APP_ZT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "APP_ZT_ZP_RhYXQX": {
          "type": "long"
        },
        "APP_ZT_ZP_SJX": {
          "type": "long"
        },
        "APP_ZT_ZP_XDHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_XFHXB": {
          "type": "float"
        },
        "APP_ZT_ZP_XXBDXJ": {
          "type": "float"
        },
        "APP_ZT_ZP_XXBDXJB": {
          "type": "long"
        },
        "APP_ZT_ZP_XXYTXJ": {
          "type": "long"
        },
        "APP_ZT_ZP_YXXDHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_ZBDHXB": {
          "type": "long"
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
        "PURPOSE_TYPE": {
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
    },
    "'$TYPE_NAME_DEPT_APPLY_DAY'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
        "APP_QB_CF_HXB": {
          "type": "float"
        },
        "APP_QB_CF_LCD": {
          "type": "float"
        },
        "APP_QB_CF_QX": {
          "type": "float"
        },
        "APP_QB_CF_XJ": {
          "type": "float"
        },
        "APP_QB_CF_XXB": {
          "type": "float"
        },
        "APP_QB_SUM": {
          "type": "float"
        },
        "APP_QB_ZP_FZJCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "APP_QB_ZP_FZQBXBQX": {
          "type": "long"
        },
        "APP_QB_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "APP_QB_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "APP_QB_ZP_FZQX": {
          "type": "long"
        },
        "APP_QB_ZP_FZXDHXB": {
          "type": "long"
        },
        "APP_QB_ZP_FZXFHXB": {
          "type": "float"
        },
        "APP_QB_ZP_JCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_LCD": {
          "type": "float"
        },
        "APP_QB_ZP_NSXXB": {
          "type": "long"
        },
        "APP_QB_ZP_None": {
          "type": "long"
        },
        "APP_QB_ZP_PTBDXJ": {
          "type": "float"
        },
        "APP_QB_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "APP_QB_ZP_QBXBHXB": {
          "type": "float"
        },
        "APP_QB_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "APP_QB_ZP_QBXBQX": {
          "type": "long"
        },
        "APP_QB_ZP_QBXBXJ": {
          "type": "float"
        },
        "APP_QB_ZP_QX": {
          "type": "float"
        },
        "APP_QB_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "APP_QB_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "APP_QB_ZP_RHYXLDQX": {
          "type": "long"
        },
        "APP_QB_ZP_RHYXQGYB": {
          "type": "long"
        },
        "APP_QB_ZP_RhYXQX": {
          "type": "long"
        },
        "APP_QB_ZP_SJX": {
          "type": "long"
        },
        "APP_QB_ZP_XDHXB": {
          "type": "float"
        },
        "APP_QB_ZP_XFHXB": {
          "type": "float"
        },
        "APP_QB_ZP_XXBDXJ": {
          "type": "float"
        },
        "APP_QB_ZP_XXBDXJB": {
          "type": "float"
        },
        "APP_QB_ZP_XXYTXJ": {
          "type": "float"
        },
        "APP_QB_ZP_YXXDHXB": {
          "type": "long"
        },
        "APP_QB_ZP_ZBDHXB": {
          "type": "long"
        },
        "APP_YT_CF_HXB": {
          "type": "float"
        },
        "APP_YT_CF_LCD": {
          "type": "float"
        },
        "APP_YT_CF_QX": {
          "type": "float"
        },
        "APP_YT_CF_XJ": {
          "type": "float"
        },
        "APP_YT_CF_XXB": {
          "type": "float"
        },
        "APP_YT_SUM": {
          "type": "float"
        },
        "APP_YT_ZP_FZJCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "APP_YT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "APP_YT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "APP_YT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "APP_YT_ZP_FZQX": {
          "type": "long"
        },
        "APP_YT_ZP_FZXDHXB": {
          "type": "long"
        },
        "APP_YT_ZP_FZXFHXB": {
          "type": "float"
        },
        "APP_YT_ZP_JCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_LCD": {
          "type": "float"
        },
        "APP_YT_ZP_NSXXB": {
          "type": "long"
        },
        "APP_YT_ZP_None": {
          "type": "long"
        },
        "APP_YT_ZP_PTBDXJ": {
          "type": "float"
        },
        "APP_YT_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "APP_YT_ZP_QBXBHXB": {
          "type": "float"
        },
        "APP_YT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "APP_YT_ZP_QBXBQX": {
          "type": "long"
        },
        "APP_YT_ZP_QBXBXJ": {
          "type": "float"
        },
        "APP_YT_ZP_QX": {
          "type": "float"
        },
        "APP_YT_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "APP_YT_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "APP_YT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "APP_YT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "APP_YT_ZP_RhYXQX": {
          "type": "long"
        },
        "APP_YT_ZP_SJX": {
          "type": "long"
        },
        "APP_YT_ZP_XDHXB": {
          "type": "float"
        },
        "APP_YT_ZP_XFHXB": {
          "type": "float"
        },
        "APP_YT_ZP_XXBDXJ": {
          "type": "float"
        },
        "APP_YT_ZP_XXBDXJB": {
          "type": "float"
        },
        "APP_YT_ZP_XXYTXJ": {
          "type": "float"
        },
        "APP_YT_ZP_YXXDHXB": {
          "type": "long"
        },
        "APP_YT_ZP_ZBDHXB": {
          "type": "long"
        },
        "APP_ZT_CF_HXB": {
          "type": "float"
        },
        "APP_ZT_CF_LCD": {
          "type": "long"
        },
        "APP_ZT_CF_QX": {
          "type": "float"
        },
        "APP_ZT_CF_XJ": {
          "type": "float"
        },
        "APP_ZT_CF_XXB": {
          "type": "float"
        },
        "APP_ZT_SUM": {
          "type": "float"
        },
        "APP_ZT_ZP_FZJCXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBJCXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBXBHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZQX": {
          "type": "long"
        },
        "APP_ZT_ZP_FZXDHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_FZXFHXB": {
          "type": "float"
        },
        "APP_ZT_ZP_JCXXB": {
          "type": "float"
        },
        "APP_ZT_ZP_LCD": {
          "type": "long"
        },
        "APP_ZT_ZP_NSXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_None": {
          "type": "long"
        },
        "APP_ZT_ZP_PTBDXJ": {
          "type": "float"
        },
        "APP_ZT_ZP_QBRHYXHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_QBXBHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "APP_ZT_ZP_QBXBQX": {
          "type": "long"
        },
        "APP_ZT_ZP_QBXBXJ": {
          "type": "float"
        },
        "APP_ZT_ZP_QX": {
          "type": "float"
        },
        "APP_ZT_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "APP_ZT_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "APP_ZT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "APP_ZT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "APP_ZT_ZP_RhYXQX": {
          "type": "long"
        },
        "APP_ZT_ZP_SJX": {
          "type": "long"
        },
        "APP_ZT_ZP_XDHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_XFHXB": {
          "type": "float"
        },
        "APP_ZT_ZP_XXBDXJ": {
          "type": "float"
        },
        "APP_ZT_ZP_XXBDXJB": {
          "type": "long"
        },
        "APP_ZT_ZP_XXYTXJ": {
          "type": "long"
        },
        "APP_ZT_ZP_YXXDHXB": {
          "type": "long"
        },
        "APP_ZT_ZP_ZBDHXB": {
          "type": "long"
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
        "PURPOSE_TYPE": {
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
    },
    "'$TYPE_NAME_DEPT_SEND_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "PURPOSE_TYPE": {
          "type": "text",
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 256
            }
          }
        },
        "SED_QB_CF_HXB": {
          "type": "float"
        },
        "SED_QB_CF_HXB_NUM": {
          "type": "long"
        },
        "SED_QB_CF_LCD": {
          "type": "float"
        },
        "SED_QB_CF_LCD_NUM": {
          "type": "long"
        },
        "SED_QB_CF_QX": {
          "type": "float"
        },
        "SED_QB_CF_QX_NUM": {
          "type": "long"
        },
        "SED_QB_CF_XJ": {
          "type": "float"
        },
        "SED_QB_CF_XJ_NUM": {
          "type": "long"
        },
        "SED_QB_CF_XXB": {
          "type": "float"
        },
        "SED_QB_CF_XXB_NUM": {
          "type": "long"
        },
        "SED_QB_SUM": {
          "type": "float"
        },
        "SED_QB_SUM_NUM": {
          "type": "long"
        },
        "SED_QB_ZP_FZJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "SED_QB_ZP_FZQBXBQX": {
          "type": "long"
        },
        "SED_QB_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "SED_QB_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "SED_QB_ZP_FZQX": {
          "type": "long"
        },
        "SED_QB_ZP_FZXDHXB": {
          "type": "long"
        },
        "SED_QB_ZP_FZXFHXB": {
          "type": "long"
        },
        "SED_QB_ZP_JCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_LCD": {
          "type": "float"
        },
        "SED_QB_ZP_NSXXB": {
          "type": "long"
        },
        "SED_QB_ZP_None": {
          "type": "long"
        },
        "SED_QB_ZP_PTBDXJ": {
          "type": "float"
        },
        "SED_QB_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "SED_QB_ZP_QBXBHXB": {
          "type": "float"
        },
        "SED_QB_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_QBXBQX": {
          "type": "long"
        },
        "SED_QB_ZP_QBXBXJ": {
          "type": "float"
        },
        "SED_QB_ZP_QX": {
          "type": "float"
        },
        "SED_QB_ZP_RHYXHXBXY": {
          "type": "float"
        },
        "SED_QB_ZP_RHYXJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_RHYXLDQX": {
          "type": "long"
        },
        "SED_QB_ZP_RHYXQGYB": {
          "type": "long"
        },
        "SED_QB_ZP_RhYXQX": {
          "type": "long"
        },
        "SED_QB_ZP_SJX": {
          "type": "long"
        },
        "SED_QB_ZP_XDHXB": {
          "type": "float"
        },
        "SED_QB_ZP_XFHXB": {
          "type": "float"
        },
        "SED_QB_ZP_XXBDXJ": {
          "type": "float"
        },
        "SED_QB_ZP_XXBDXJB": {
          "type": "long"
        },
        "SED_QB_ZP_XXYTXJ": {
          "type": "long"
        },
        "SED_QB_ZP_YXXDHXB": {
          "type": "long"
        },
        "SED_QB_ZP_ZBDHXB": {
          "type": "long"
        },
        "SED_YT_CF_HXB": {
          "type": "float"
        },
        "SED_YT_CF_HXB_NUM": {
          "type": "long"
        },
        "SED_YT_CF_LCD": {
          "type": "float"
        },
        "SED_YT_CF_LCD_NUM": {
          "type": "long"
        },
        "SED_YT_CF_QX": {
          "type": "float"
        },
        "SED_YT_CF_QX_NUM": {
          "type": "long"
        },
        "SED_YT_CF_XJ": {
          "type": "float"
        },
        "SED_YT_CF_XJ_NUM": {
          "type": "long"
        },
        "SED_YT_CF_XXB": {
          "type": "float"
        },
        "SED_YT_CF_XXB_NUM": {
          "type": "long"
        },
        "SED_YT_SUM": {
          "type": "float"
        },
        "SED_YT_SUM_NUM": {
          "type": "long"
        },
        "SED_YT_ZP_FZJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "SED_YT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "SED_YT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "SED_YT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "SED_YT_ZP_FZQX": {
          "type": "long"
        },
        "SED_YT_ZP_FZXDHXB": {
          "type": "long"
        },
        "SED_YT_ZP_FZXFHXB": {
          "type": "long"
        },
        "SED_YT_ZP_JCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_LCD": {
          "type": "float"
        },
        "SED_YT_ZP_NSXXB": {
          "type": "long"
        },
        "SED_YT_ZP_None": {
          "type": "long"
        },
        "SED_YT_ZP_PTBDXJ": {
          "type": "float"
        },
        "SED_YT_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "SED_YT_ZP_QBXBHXB": {
          "type": "float"
        },
        "SED_YT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_QBXBQX": {
          "type": "long"
        },
        "SED_YT_ZP_QBXBXJ": {
          "type": "float"
        },
        "SED_YT_ZP_QX": {
          "type": "float"
        },
        "SED_YT_ZP_RHYXHXBXY": {
          "type": "float"
        },
        "SED_YT_ZP_RHYXJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "SED_YT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "SED_YT_ZP_RhYXQX": {
          "type": "long"
        },
        "SED_YT_ZP_SJX": {
          "type": "long"
        },
        "SED_YT_ZP_XDHXB": {
          "type": "float"
        },
        "SED_YT_ZP_XFHXB": {
          "type": "float"
        },
        "SED_YT_ZP_XXBDXJ": {
          "type": "float"
        },
        "SED_YT_ZP_XXBDXJB": {
          "type": "long"
        },
        "SED_YT_ZP_XXYTXJ": {
          "type": "long"
        },
        "SED_YT_ZP_YXXDHXB": {
          "type": "long"
        },
        "SED_YT_ZP_ZBDHXB": {
          "type": "long"
        },
        "SED_ZT_CF_HXB": {
          "type": "float"
        },
        "SED_ZT_CF_HXB_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_LCD": {
          "type": "long"
        },
        "SED_ZT_CF_LCD_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_QX": {
          "type": "float"
        },
        "SED_ZT_CF_QX_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_XJ": {
          "type": "float"
        },
        "SED_ZT_CF_XJ_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_XXB": {
          "type": "float"
        },
        "SED_ZT_CF_XXB_NUM": {
          "type": "long"
        },
        "SED_ZT_SUM": {
          "type": "float"
        },
        "SED_ZT_SUM_NUM": {
          "type": "long"
        },
        "SED_ZT_ZP_FZJCXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBJCXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBXBHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQX": {
          "type": "long"
        },
        "SED_ZT_ZP_FZXDHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZXFHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_JCXXB": {
          "type": "float"
        },
        "SED_ZT_ZP_LCD": {
          "type": "long"
        },
        "SED_ZT_ZP_NSXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_None": {
          "type": "long"
        },
        "SED_ZT_ZP_PTBDXJ": {
          "type": "float"
        },
        "SED_ZT_ZP_QBRHYXHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_QBXBHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "SED_ZT_ZP_QBXBQX": {
          "type": "long"
        },
        "SED_ZT_ZP_QBXBXJ": {
          "type": "float"
        },
        "SED_ZT_ZP_QX": {
          "type": "float"
        },
        "SED_ZT_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "SED_ZT_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "SED_ZT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "SED_ZT_ZP_RhYXQX": {
          "type": "long"
        },
        "SED_ZT_ZP_SJX": {
          "type": "long"
        },
        "SED_ZT_ZP_XDHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_XFHXB": {
          "type": "float"
        },
        "SED_ZT_ZP_XXBDXJ": {
          "type": "float"
        },
        "SED_ZT_ZP_XXBDXJB": {
          "type": "long"
        },
        "SED_ZT_ZP_XXYTXJ": {
          "type": "long"
        },
        "SED_ZT_ZP_YXXDHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_ZBDHXB": {
          "type": "long"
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
    },
    "'$TYPE_NAME_DEPT_SEND_DAY'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "PURPOSE_TYPE": {
          "type": "text",
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 256
            }
          }
        },
        "SED_QB_CF_HXB": {
          "type": "float"
        },
        "SED_QB_CF_HXB_NUM": {
          "type": "long"
        },
        "SED_QB_CF_LCD": {
          "type": "float"
        },
        "SED_QB_CF_LCD_NUM": {
          "type": "long"
        },
        "SED_QB_CF_QX": {
          "type": "float"
        },
        "SED_QB_CF_QX_NUM": {
          "type": "long"
        },
        "SED_QB_CF_XJ": {
          "type": "float"
        },
        "SED_QB_CF_XJ_NUM": {
          "type": "long"
        },
        "SED_QB_CF_XXB": {
          "type": "float"
        },
        "SED_QB_CF_XXB_NUM": {
          "type": "long"
        },
        "SED_QB_SUM": {
          "type": "float"
        },
        "SED_QB_SUM_NUM": {
          "type": "long"
        },
        "SED_QB_ZP_FZJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "SED_QB_ZP_FZQBXBQX": {
          "type": "long"
        },
        "SED_QB_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "SED_QB_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "SED_QB_ZP_FZQX": {
          "type": "long"
        },
        "SED_QB_ZP_FZXDHXB": {
          "type": "long"
        },
        "SED_QB_ZP_FZXFHXB": {
          "type": "long"
        },
        "SED_QB_ZP_JCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_LCD": {
          "type": "float"
        },
        "SED_QB_ZP_NSXXB": {
          "type": "long"
        },
        "SED_QB_ZP_None": {
          "type": "long"
        },
        "SED_QB_ZP_PTBDXJ": {
          "type": "float"
        },
        "SED_QB_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "SED_QB_ZP_QBXBHXB": {
          "type": "float"
        },
        "SED_QB_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_QBXBQX": {
          "type": "long"
        },
        "SED_QB_ZP_QBXBXJ": {
          "type": "float"
        },
        "SED_QB_ZP_QX": {
          "type": "float"
        },
        "SED_QB_ZP_RHYXHXBXY": {
          "type": "float"
        },
        "SED_QB_ZP_RHYXJCXXB": {
          "type": "float"
        },
        "SED_QB_ZP_RHYXLDQX": {
          "type": "long"
        },
        "SED_QB_ZP_RHYXQGYB": {
          "type": "long"
        },
        "SED_QB_ZP_RhYXQX": {
          "type": "long"
        },
        "SED_QB_ZP_SJX": {
          "type": "long"
        },
        "SED_QB_ZP_XDHXB": {
          "type": "float"
        },
        "SED_QB_ZP_XFHXB": {
          "type": "float"
        },
        "SED_QB_ZP_XXBDXJ": {
          "type": "float"
        },
        "SED_QB_ZP_XXBDXJB": {
          "type": "long"
        },
        "SED_QB_ZP_XXYTXJ": {
          "type": "long"
        },
        "SED_QB_ZP_YXXDHXB": {
          "type": "long"
        },
        "SED_QB_ZP_ZBDHXB": {
          "type": "long"
        },
        "SED_YT_CF_HXB": {
          "type": "float"
        },
        "SED_YT_CF_HXB_NUM": {
          "type": "long"
        },
        "SED_YT_CF_LCD": {
          "type": "float"
        },
        "SED_YT_CF_LCD_NUM": {
          "type": "long"
        },
        "SED_YT_CF_QX": {
          "type": "float"
        },
        "SED_YT_CF_QX_NUM": {
          "type": "long"
        },
        "SED_YT_CF_XJ": {
          "type": "float"
        },
        "SED_YT_CF_XJ_NUM": {
          "type": "long"
        },
        "SED_YT_CF_XXB": {
          "type": "float"
        },
        "SED_YT_CF_XXB_NUM": {
          "type": "long"
        },
        "SED_YT_SUM": {
          "type": "float"
        },
        "SED_YT_SUM_NUM": {
          "type": "long"
        },
        "SED_YT_ZP_FZJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_FZQBJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_FZQBXBHXB": {
          "type": "float"
        },
        "SED_YT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "SED_YT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "SED_YT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "SED_YT_ZP_FZQX": {
          "type": "long"
        },
        "SED_YT_ZP_FZXDHXB": {
          "type": "long"
        },
        "SED_YT_ZP_FZXFHXB": {
          "type": "long"
        },
        "SED_YT_ZP_JCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_LCD": {
          "type": "float"
        },
        "SED_YT_ZP_NSXXB": {
          "type": "long"
        },
        "SED_YT_ZP_None": {
          "type": "long"
        },
        "SED_YT_ZP_PTBDXJ": {
          "type": "float"
        },
        "SED_YT_ZP_QBRHYXHXB": {
          "type": "float"
        },
        "SED_YT_ZP_QBXBHXB": {
          "type": "float"
        },
        "SED_YT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_QBXBQX": {
          "type": "long"
        },
        "SED_YT_ZP_QBXBXJ": {
          "type": "float"
        },
        "SED_YT_ZP_QX": {
          "type": "float"
        },
        "SED_YT_ZP_RHYXHXBXY": {
          "type": "float"
        },
        "SED_YT_ZP_RHYXJCXXB": {
          "type": "float"
        },
        "SED_YT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "SED_YT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "SED_YT_ZP_RhYXQX": {
          "type": "long"
        },
        "SED_YT_ZP_SJX": {
          "type": "long"
        },
        "SED_YT_ZP_XDHXB": {
          "type": "float"
        },
        "SED_YT_ZP_XFHXB": {
          "type": "float"
        },
        "SED_YT_ZP_XXBDXJ": {
          "type": "float"
        },
        "SED_YT_ZP_XXBDXJB": {
          "type": "long"
        },
        "SED_YT_ZP_XXYTXJ": {
          "type": "long"
        },
        "SED_YT_ZP_YXXDHXB": {
          "type": "long"
        },
        "SED_YT_ZP_ZBDHXB": {
          "type": "long"
        },
        "SED_ZT_CF_HXB": {
          "type": "float"
        },
        "SED_ZT_CF_HXB_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_LCD": {
          "type": "long"
        },
        "SED_ZT_CF_LCD_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_QX": {
          "type": "float"
        },
        "SED_ZT_CF_QX_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_XJ": {
          "type": "float"
        },
        "SED_ZT_CF_XJ_NUM": {
          "type": "long"
        },
        "SED_ZT_CF_XXB": {
          "type": "float"
        },
        "SED_ZT_CF_XXB_NUM": {
          "type": "long"
        },
        "SED_ZT_SUM": {
          "type": "float"
        },
        "SED_ZT_SUM_NUM": {
          "type": "long"
        },
        "SED_ZT_ZP_FZJCXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBJCXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBXBHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBXBQX": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBYXHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQBYXXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZQX": {
          "type": "long"
        },
        "SED_ZT_ZP_FZXDHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_FZXFHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_JCXXB": {
          "type": "float"
        },
        "SED_ZT_ZP_LCD": {
          "type": "long"
        },
        "SED_ZT_ZP_NSXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_None": {
          "type": "long"
        },
        "SED_ZT_ZP_PTBDXJ": {
          "type": "float"
        },
        "SED_ZT_ZP_QBRHYXHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_QBXBHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_QBXBJCXXB": {
          "type": "float"
        },
        "SED_ZT_ZP_QBXBQX": {
          "type": "long"
        },
        "SED_ZT_ZP_QBXBXJ": {
          "type": "float"
        },
        "SED_ZT_ZP_QX": {
          "type": "float"
        },
        "SED_ZT_ZP_RHYXHXBXY": {
          "type": "long"
        },
        "SED_ZT_ZP_RHYXJCXXB": {
          "type": "long"
        },
        "SED_ZT_ZP_RHYXLDQX": {
          "type": "long"
        },
        "SED_ZT_ZP_RHYXQGYB": {
          "type": "long"
        },
        "SED_ZT_ZP_RhYXQX": {
          "type": "long"
        },
        "SED_ZT_ZP_SJX": {
          "type": "long"
        },
        "SED_ZT_ZP_XDHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_XFHXB": {
          "type": "float"
        },
        "SED_ZT_ZP_XXBDXJ": {
          "type": "float"
        },
        "SED_ZT_ZP_XXBDXJB": {
          "type": "long"
        },
        "SED_ZT_ZP_XXYTXJ": {
          "type": "long"
        },
        "SED_ZT_ZP_YXXDHXB": {
          "type": "long"
        },
        "SED_ZT_ZP_ZBDHXB": {
          "type": "long"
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
    },
    "'$TYPE_NAME_DEPT_TRANS_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "OP_COUNT": {
          "type": "long"
        },
        "PURPOSE_TYPE": {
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
        "TRF_QB_CF_HXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_HXB_per_OP_COUNT_avg": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_LCD_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_QX_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XJ_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_CF_XXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_QB_SUM_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_SUM_per_OP_COUNT_avg": {
          "type": "float"
        },
        "TRF_QB_SUM_per_TRF_QB_SUM_OP_COUNT_avg": {
          "type": "float"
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
    },
    "'$TYPE_NAME_DEPT_TRANS_DAY'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "OP_COUNT": {
          "type": "long"
        },
        "PURPOSE_TYPE": {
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
        "TRF_QB_CF_HXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_HXB_per_OP_COUNT_avg": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_LCD_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_QX_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XJ_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_CF_XXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_QB_SUM_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_SUM_per_OP_COUNT_avg": {
          "type": "float"
        },
        "TRF_QB_SUM_per_TRF_QB_SUM_OP_COUNT_avg": {
          "type": "float"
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
    },
    "'$TYPE_NAME_OP_PATIENT_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "AF_LAB_HB": {
          "type": "float"
        },
        "AF_XCG_REPORT_DTIME": {
          "type": "long"
        },
        "BE_LAB_HB": {
          "type": "float"
        },
        "BE_XCG_REPORT_DTIME": {
          "type": "long"
        },
        "APP_YT_CF_HXB": {
          "type": "float"
        },
        "APP_YT_CF_LCD": {
          "type": "float"
        },
        "APP_YT_CF_QX": {
          "type": "float"
        },
        "APP_YT_CF_XJ": {
          "type": "float"
        },
        "APP_YT_CF_XXB": {
          "type": "float"
        },
        "AFTER_DIAG_NAME": {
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
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 256
            }
          }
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
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_YT_CF_HXB": {
          "type": "float"
        },
        "TRF_YT_CF_LCD": {
          "type": "float"
        },
        "TRF_YT_CF_QX": {
          "type": "float"
        },
        "TRF_YT_CF_XJ": {
          "type": "float"
        },
        "TRF_YT_CF_XXB": {
          "type": "float"
        },
        "TRF_YT_SUM": {
          "type": "float"
        },
        "TRF_ZT_CF_HXB": {
          "type": "float"
        },
        "TRF_ZT_CF_LCD": {
          "type": "float"
        },
        "TRF_ZT_CF_QX": {
          "type": "float"
        },
        "TRF_ZT_CF_XJ": {
          "type": "float"
        },
        "TRF_ZT_CF_XXB": {
          "type": "float"
        },
        "TRF_ZT_SUM": {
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
        "OP_BEGIN_DTIME": {
          "type": "long"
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
        "HEIGHT": {
          "type": "float"
        },
        "WEIGHT": {
          "type": "float"
        },
        "TRANS_EXCESS": {
          "type": "float"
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
    },
    "'$TYPE_NAME_OP_PATIENT_DAY'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "AF_LAB_HB": {
          "type": "float"
        },
        "AF_XCG_REPORT_DTIME": {
          "type": "long"
        },
        "BE_LAB_HB": {
          "type": "float"
        },
        "BE_XCG_REPORT_DTIME": {
          "type": "long"
        },
        "APP_YT_CF_HXB": {
          "type": "float"
        },
        "APP_YT_CF_LCD": {
          "type": "float"
        },
        "APP_YT_CF_QX": {
          "type": "float"
        },
        "APP_YT_CF_XJ": {
          "type": "float"
        },
        "APP_YT_CF_XXB": {
          "type": "float"
        },
        "AFTER_DIAG_NAME": {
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
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 256
            }
          }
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
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_YT_CF_HXB": {
          "type": "float"
        },
        "TRF_YT_CF_LCD": {
          "type": "float"
        },
        "TRF_YT_CF_QX": {
          "type": "float"
        },
        "TRF_YT_CF_XJ": {
          "type": "float"
        },
        "TRF_YT_CF_XXB": {
          "type": "float"
        },
        "TRF_YT_SUM": {
          "type": "float"
        },
        "TRF_ZT_CF_HXB": {
          "type": "float"
        },
        "TRF_ZT_CF_LCD": {
          "type": "float"
        },
        "TRF_ZT_CF_QX": {
          "type": "float"
        },
        "TRF_ZT_CF_XJ": {
          "type": "float"
        },
        "TRF_ZT_CF_XXB": {
          "type": "float"
        },
        "TRF_ZT_SUM": {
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
        "OP_BEGIN_DTIME": {
          "type": "long"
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
        "HEIGHT": {
          "type": "float"
        },
        "WEIGHT": {
          "type": "float"
        },
        "TRANS_EXCESS": {
          "type": "float"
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
    },
    "'$TYPE_NAME_OP_INFO'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        "AF_LAB_HB": {
          "type": "float"
        },
        "AF_XCG_REPORT_DTIME": {
          "type": "long"
        },
        "BE_LAB_HB": {
          "type": "float"
        },
        "BE_XCG_REPORT_DTIME": {
          "type": "long"
        },
        "APP_YT_CF_HXB": {
          "type": "float"
        },
        "APP_YT_CF_LCD": {
          "type": "float"
        },
        "APP_YT_CF_QX": {
          "type": "float"
        },
        "APP_YT_CF_XJ": {
          "type": "float"
        },
        "APP_YT_CF_XXB": {
          "type": "float"
        },
        "AFTER_DIAG_NAME": {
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
          "fields": {
            "keyword": {
              "type": "keyword",
              "ignore_above": 256
            }
          }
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
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_YT_CF_HXB": {
          "type": "float"
        },
        "TRF_YT_CF_LCD": {
          "type": "float"
        },
        "TRF_YT_CF_QX": {
          "type": "float"
        },
        "TRF_YT_CF_XJ": {
          "type": "float"
        },
        "TRF_YT_CF_XXB": {
          "type": "float"
        },
        "TRF_YT_SUM": {
          "type": "float"
        },
        "TRF_ZT_CF_HXB": {
          "type": "float"
        },
        "TRF_ZT_CF_LCD": {
          "type": "float"
        },
        "TRF_ZT_CF_QX": {
          "type": "float"
        },
        "TRF_ZT_CF_XJ": {
          "type": "float"
        },
        "TRF_ZT_CF_XXB": {
          "type": "float"
        },
        "TRF_ZT_SUM": {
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
        "OP_BEGIN_DTIME": {
          "type": "long"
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
        "HEIGHT": {
          "type": "float"
        },
        "WEIGHT": {
          "type": "float"
        },
        "TRANS_EXCESS": {
          "type": "float"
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
    },
    "'$TYPE_NAME_OP_HB_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        },
        "hb_0_100": {
          "type": "float"
        },
        "hb_100_110": {
          "type": "float"
        },
        "hb_110_120": {
          "type": "float"
        },
        "hb_120_130": {
          "type": "float"
        },
        "hb_130_140": {
          "type": "float"
        },
        "hb_140_more": {
          "type": "float"
        },
        "hb_null": {
          "type": "float"
        }
      }
    },
    "'$TYPE_NAME_OP_HB_DAY'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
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
        },
        "hb_0_100": {
          "type": "float"
        },
        "hb_100_110": {
          "type": "float"
        },
        "hb_110_120": {
          "type": "float"
        },
        "hb_120_130": {
          "type": "float"
        },
        "hb_130_140": {
          "type": "float"
        },
        "hb_140_more": {
          "type": "float"
        },
        "hb_null": {
          "type": "float"
        }
      }
    },
    "'$TYPE_NAME_OP_DOCTOR_MONTH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
        "OP_COUNT": {
          "type": "long"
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
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "TRF_QB_CF_HXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_LCD_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_QX_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XJ_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_CF_XXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_QB_SUM_OP_COUNT": {
          "type": "long"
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
    },
    "'$TYPE_NAME_OP_DOCTOR_DAY'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
        "OP_COUNT": {
          "type": "long"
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
        "TRF_QB_CF_HXB": {
          "type": "float"
        },
        "TRF_QB_CF_HXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_LCD": {
          "type": "float"
        },
        "TRF_QB_CF_LCD_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_QX": {
          "type": "float"
        },
        "TRF_QB_CF_QX_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XJ": {
          "type": "float"
        },
        "TRF_QB_CF_XJ_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_CF_XXB": {
          "type": "float"
        },
        "TRF_QB_CF_XXB_OP_COUNT": {
          "type": "long"
        },
        "TRF_QB_SUM": {
          "type": "float"
        },
        "TRF_QB_SUM_OP_COUNT": {
          "type": "long"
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
  }
}'

