#!/bin/bash
ES_HOSTNAME=192.168.1.180
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

#####################丹智索引定义开始########################
##########1.围术期1357定义##########
#1.1 index名称
INDEX_NAME_DP_DANZHI_OP=dp_danzhi_op

#1.2 type名称
TYPE_NAME_TRF_OP=trf_op
TYPE_NAME_TRF_TITLE=trf_title

##########2.病例库定义##########
#2.1 index名称
INDEX_NAME_TRF_SEARCH=trf_search

#2.2 type名称
TYPE_NAME_PARENT_TRF_BASE_INFO=trf_base_info
TYPE_NAME_CHILD_TRF_LAB_BLD_ROUTINE=trf_lab_bld_routine
TYPE_NAME_CHILD_TRF_BLD_APP_REC=trf_bld_app_rec
TYPE_NAME_CHILD_TRF_BLD_SEND_REC=trf_bld_send_rec
TYPE_NAME_CHILD_TRF_BLD_TRANS_REC=trf_bld_trans_rec
TYPE_NAME_CHILD_TRF_IN_HOS_INFO=trf_in_hos_info
TYPE_NAME_CHILD_TRF_LAB_ANT_SCR=trf_lab_ant_scr
TYPE_NAME_CHILD_TRF_LAB_BCM=trf_lab_bcm
TYPE_NAME_CHILD_TRF_LAB_BLD_COAGULATION=trf_lab_bld_coagulation
TYPE_NAME_CHILD_TRF_LAB_BLD_TYPE=trf_lab_bld_type
TYPE_NAME_CHILD_TRF_LAB_DIR_ANT=trf_lab_dir_ant
TYPE_NAME_CHILD_TRF_LAB_FLESH=trf_lab_flesh
TYPE_NAME_CHILD_TRF_LAB_TUM_MARK=trf_lab_tum_mark
TYPE_NAME_CHILD_TRF_LAB_URI_ROUTINE=trf_lab_uri_routine
TYPE_NAME_CHILD_TRF_OP_INFO=trf_op_info
TYPE_NAME_CHILD_TRF_OUT_HOS_INFO=trf_out_hos_info
TYPE_NAME_CHILD_TRF_ADVERSE_REACTION=trf_adverse_reaction
TYPE_NAME_CHILD_TRF_ORDER_REC=trf_order_rec

#####################丹智索引定义结束########################

#删除index
curl -XDELETE 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_DP_DANZHI_OP''
curl -XDELETE 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_SEARCH''


#创建index
curl -XPUT 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_DP_DANZHI_OP'' -d'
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
	},
	"mappings":{
		"'$TYPE_NAME_TRF_OP'": {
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
				"AF_DAY1_DIASTOLIC_PRESSURE": {
					"type": "float"
				},
				"AF_DAY1_GLU": {
					"type": "float"
				},
				"AF_DAY1_LAB_ALB": {
					"type": "float"
				},
				"AF_DAY1_LAB_ALT": {
					"type": "float"
				},
				"AF_DAY1_LAB_APTT": {
					"type": "float"
				},
				"AF_DAY1_LAB_AST": {
					"type": "float"
				},
				"AF_DAY1_LAB_BE": {
					"type": "float"
				},
				"AF_DAY1_LAB_CA": {
					"type": "float"
				},
				"AF_DAY1_LAB_CK_MB": {
					"type": "float"
				},
				"AF_DAY1_LAB_CL": {
					"type": "float"
				},
				"AF_DAY1_LAB_CR": {
					"type": "float"
				},
				"AF_DAY1_LAB_CRP": {
					"type": "float"
				},
				"AF_DAY1_LAB_D_DIMER": {
					"type": "float"
				},
				"AF_DAY1_LAB_FBG": {
					"type": "float"
				},
				"AF_DAY1_LAB_GLU": {
					"type": "float"
				},
				"AF_DAY1_LAB_HB": {
					"type": "float"
				},
				"AF_DAY1_LAB_HCO3": {
					"type": "float"
				},
				"AF_DAY1_LAB_HCT": {
					"type": "float"
				},
				"AF_DAY1_LAB_INR": {
					"type": "float"
				},
				"AF_DAY1_LAB_K": {
					"type": "float"
				},
				"AF_DAY1_LAB_L": {
					"type": "float"
				},
				"AF_DAY1_LAB_LDH": {
					"type": "float"
				},
				"AF_DAY1_LAB_M": {
					"type": "float"
				},
				"AF_DAY1_LAB_MCH": {
					"type": "float"
				},
				"AF_DAY1_LAB_MCHC": {
					"type": "float"
				},
				"AF_DAY1_LAB_MCV": {
					"type": "float"
				},
				"AF_DAY1_LAB_N": {
					"type": "float"
				},
				"AF_DAY1_LAB_PACO2": {
					"type": "float"
				},
				"AF_DAY1_LAB_PAO2": {
					"type": "float"
				},
				"AF_DAY1_LAB_PH": {
					"type": "float"
				},
				"AF_DAY1_LAB_PLT": {
					"type": "float"
				},
				"AF_DAY1_LAB_PT": {
					"type": "float"
				},
				"AF_DAY1_LAB_PTA": {
					"type": "float"
				},
				"AF_DAY1_LAB_RBC": {
					"type": "float"
				},
				"AF_DAY1_LAB_SAO2": {
					"type": "float"
				},
				"AF_DAY1_LAB_TBIL": {
					"type": "float"
				},
				"AF_DAY1_LAB_UREA": {
					"type": "float"
				},
				"AF_DAY1_LAB_WBC": {
					"type": "float"
				},
				"AF_DAY1_MEASURING_TIME": {
					"type": "date"
				},
				"AF_DAY1_NX_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY1_RESPIRATORY_RATE": {
					"type": "float"
				},
				"AF_DAY1_SH_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY1_SPHYGMUS": {
					"type": "float"
				},
				"AF_DAY1_SPO2": {
					"type": "float"
				},
				"AF_DAY1_SYSTOLIC_PRESSURE": {
					"type": "float"
				},
				"AF_DAY1_TEMPERATURE": {
					"type": "float"
				},
				"AF_DAY1_XCG_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY1_XQ_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY3_DIASTOLIC_PRESSURE": {
					"type": "float"
				},
				"AF_DAY3_GLU": {
					"type": "float"
				},
				"AF_DAY3_LAB_ALB": {
					"type": "float"
				},
				"AF_DAY3_LAB_ALT": {
					"type": "float"
				},
				"AF_DAY3_LAB_APTT": {
					"type": "float"
				},
				"AF_DAY3_LAB_AST": {
					"type": "float"
				},
				"AF_DAY3_LAB_BE": {
					"type": "float"
				},
				"AF_DAY3_LAB_CA": {
					"type": "float"
				},
				"AF_DAY3_LAB_CK_MB": {
					"type": "float"
				},
				"AF_DAY3_LAB_CL": {
					"type": "float"
				},
				"AF_DAY3_LAB_CR": {
					"type": "float"
				},
				"AF_DAY3_LAB_CRP": {
					"type": "float"
				},
				"AF_DAY3_LAB_D_DIMER": {
					"type": "float"
				},
				"AF_DAY3_LAB_FBG": {
					"type": "float"
				},
				"AF_DAY3_LAB_GLU": {
					"type": "float"
				},
				"AF_DAY3_LAB_HB": {
					"type": "float"
				},
				"AF_DAY3_LAB_HCO3": {
					"type": "float"
				},
				"AF_DAY3_LAB_HCT": {
					"type": "float"
				},
				"AF_DAY3_LAB_INR": {
					"type": "float"
				},
				"AF_DAY3_LAB_K": {
					"type": "float"
				},
				"AF_DAY3_LAB_L": {
					"type": "float"
				},
				"AF_DAY3_LAB_LDH": {
					"type": "float"
				},
				"AF_DAY3_LAB_M": {
					"type": "float"
				},
				"AF_DAY3_LAB_MCH": {
					"type": "float"
				},
				"AF_DAY3_LAB_MCHC": {
					"type": "float"
				},
				"AF_DAY3_LAB_MCV": {
					"type": "float"
				},
				"AF_DAY3_LAB_N": {
					"type": "float"
				},
				"AF_DAY3_LAB_PACO2": {
					"type": "float"
				},
				"AF_DAY3_LAB_PAO2": {
					"type": "float"
				},
				"AF_DAY3_LAB_PH": {
					"type": "float"
				},
				"AF_DAY3_LAB_PLT": {
					"type": "float"
				},
				"AF_DAY3_LAB_PT": {
					"type": "float"
				},
				"AF_DAY3_LAB_PTA": {
					"type": "float"
				},
				"AF_DAY3_LAB_RBC": {
					"type": "float"
				},
				"AF_DAY3_LAB_SAO2": {
					"type": "float"
				},
				"AF_DAY3_LAB_TBIL": {
					"type": "float"
				},
				"AF_DAY3_LAB_UREA": {
					"type": "float"
				},
				"AF_DAY3_LAB_WBC": {
					"type": "float"
				},
				"AF_DAY3_MEASURING_TIME": {
					"type": "date"
				},
				"AF_DAY3_NX_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY3_RESPIRATORY_RATE": {
					"type": "float"
				},
				"AF_DAY3_SH_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY3_SPHYGMUS": {
					"type": "float"
				},
				"AF_DAY3_SPO2": {
					"type": "float"
				},
				"AF_DAY3_SYSTOLIC_PRESSURE": {
					"type": "float"
				},
				"AF_DAY3_TEMPERATURE": {
					"type": "float"
				},
				"AF_DAY3_XCG_REPORT_DTIME": {
					"type": "date"
				},
				"AF_DAY3_XQ_REPORT_DTIME": {
					"type": "date"
				},
				"AGE": {
					"type": "integer"
				},
				"ANES_WAY_CODE": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"APPLY_DEP": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"APPLY_DEP_CODE": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"APPLY_DEP_NAME": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"APPLY_DTIME": {
					"type": "date"
				},
				"APPLY_HXB": {
					"type": "float"
				},
				"APPLY_LCD": {
					"type": "float"
				},
				"APPLY_NO": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"APPLY_QX": {
					"type": "float"
				},
				"APPLY_XJ": {
					"type": "float"
				},
				"APPLY_XXB": {
					"type": "float"
				},
				"BE_DIASTOLIC_PRESSURE": {
					"type": "float"
				},
				"BE_DIASTOLIC_PRESSURE_MAX": {
					"type": "float"
				},
				"BE_GLU": {
					"type": "float"
				},
				"BE_LAB_ALB": {
					"type": "float"
				},
				"BE_LAB_ALT": {
					"type": "float"
				},
				"BE_LAB_APTT": {
					"type": "float"
				},
				"BE_LAB_AST": {
					"type": "float"
				},
				"BE_LAB_BE": {
					"type": "float"
				},
				"BE_LAB_CA": {
					"type": "float"
				},
				"BE_LAB_CK_MB": {
					"type": "float"
				},
				"BE_LAB_CL": {
					"type": "float"
				},
				"BE_LAB_CR": {
					"type": "float"
				},
				"BE_LAB_CRP": {
					"type": "float"
				},
				"BE_LAB_DBIL": {
					"type": "float"
				},
				"BE_LAB_D_DIMER": {
					"type": "float"
				},
				"BE_LAB_FBG": {
					"type": "float"
				},
				"BE_LAB_GLU": {
					"type": "float"
				},
				"BE_LAB_HB": {
					"type": "float"
				},
				"BE_LAB_HB_MAX": {
					"type": "float"
				},
				"BE_LAB_HB_MIN": {
					"type": "float"
				},
				"BE_LAB_HCO3": {
					"type": "float"
				},
				"BE_LAB_HCT": {
					"type": "float"
				},
				"BE_LAB_INR": {
					"type": "float"
				},
				"BE_LAB_K": {
					"type": "float"
				},
				"BE_LAB_L": {
					"type": "float"
				},
				"BE_LAB_LDH": {
					"type": "float"
				},
				"BE_LAB_M": {
					"type": "float"
				},
				"BE_LAB_MCH": {
					"type": "float"
				},
				"BE_LAB_MCHC": {
					"type": "float"
				},
				"BE_LAB_MCV": {
					"type": "float"
				},
				"BE_LAB_N": {
					"type": "float"
				},
				"BE_LAB_PACO2": {
					"type": "float"
				},
				"BE_LAB_PAO2": {
					"type": "float"
				},
				"BE_LAB_PH": {
					"type": "float"
				},
				"BE_LAB_PLT": {
					"type": "float"
				},
				"BE_LAB_PT": {
					"type": "float"
				},
				"BE_LAB_PTA": {
					"type": "float"
				},
				"BE_LAB_RBC": {
					"type": "float"
				},
				"BE_LAB_SAO2": {
					"type": "float"
				},
				"BE_LAB_TBIL": {
					"type": "float"
				},
				"BE_LAB_TP": {
					"type": "float"
				},
				"BE_LAB_UREA": {
					"type": "float"
				},
				"BE_LAB_WBC": {
					"type": "float"
				},
				"BE_MEASURING_TIME": {
					"type": "date"
				},
				"BE_NX_REPORT_DTIME": {
					"type": "date"
				},
				"BE_RESPIRATORY_RATE": {
					"type": "float"
				},
				"BE_SH_REPORT_DTIME": {
					"type": "date"
				},
				"BE_SPHYGMUS": {
					"type": "float"
				},
				"BE_SPO2": {
					"type": "float"
				},
				"BE_SYSTOLIC_PRESSURE": {
					"type": "float"
				},
				"BE_SYSTOLIC_PRESSURE_MAX": {
					"type": "float"
				},
				"BE_TEMPERATURE": {
					"type": "float"
				},
				"BE_XCG_REPORT_DTIME": {
					"type": "date"
				},
				"BE_XQ_REPORT_DTIME": {
					"type": "date"
				},
				"BIRTH_DATE": {
					"type": "date"
				},
				"BLD_GROUP_CODE": {
					"type": "integer"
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
				"BLD_INUSE": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"BLD_RH_TYPE": {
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
					"type": "integer"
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
				"INHOS_DEPT_CODE": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"INHOS_DEPT_NAME": {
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
				"DIAG_NAME": {
					"type": "text"
				},
				"INHOS_DIAG_NAME": {
					"type": "text"
				},
				"ICU_DAYS": {
					"type": "float"
				},
				"INFECT_FLAG_NAME": {
					"type": "text"
				},
				"INHOS_DTIME": {
					"type": "date"
				},
				"INHOS_SOURCE": {
					"type": "text"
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
				"INHOS_WARD_NAME": {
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
				"ISOLATION_FLAG": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"NURSING_LEVEL": {
					"type": "text"
				},
				"OP_APPLY_NO": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"OP_BEGIN_DTIME": {
					"type": "date"
				},
				"OP_BLD_LOSE": {
					"type": "float"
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
				"OP_DEPT_CODE": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"OP_DEPT_NAME": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"OP_DTIME": {
					"type": "date"
				},
				"OP_END_DTIME": {
					"type": "date"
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
				"OP_RECORD_NO": {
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
				"PART_NAME": {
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
				"PURPOSE": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"SEX_CODE": {
					"type": "integer"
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
				"TRANS_CRYOPRECIPITATE": {
					"type": "float"
				},
				"TRANS_HXB_AUTO": {
					"type": "float"
				},
				"TRANS_PLASMA": {
					"type": "float"
				},
				"TRANS_PLT": {
					"type": "float"
				},
				"TRANS_QX_AUTO": {
					"type": "float"
				},
				"TRANS_QX_SUM": {
					"type": "float"
				},
				"TRANS_RBC": {
					"type": "float"
				},
				"TRANS_RBC_SUM": {
					"type": "float"
				},
				"TRANS_WHOLEBLD": {
					"type": "float"
				},
				"WEIGHT": {
					"type": "float"
				},
				"dt_data": {
					"type": "date"
				},
				"dt_data_str": {
					"type": "text"
				},
				"dt_now": {
					"type": "date"
				},
				"dt_now_str": {
					"type": "text"
				}

			}
		},
		"'$TYPE_NAME_TRF_TITLE'": {
			"_all": {
				"analyzer": "ik_max_word",
				"search_analyzer": "ik_max_word",
				"term_vector": "no",
				"store": "false"
			},
			"properties": {
			  "column": {
				"type": "text",
				"fields": {
				  "keyword": {
					"type": "keyword",
					"ignore_above": 256
				  }
				}
			  },
			  "enable": {
				"type": "long"
			  },
			  "rank": {
				"type": "long"
			  },
			  "title": {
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


curl -XPUT 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_SEARCH'' -d'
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
    "'$TYPE_NAME_PARENT_TRF_BASE_INFO'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "properties": {
        "AGE": {
          "type": "integer"
        },
        "HEIGHT": {
          "type": "float"
        },
        "WEIGHT": {
          "type": "float"
        },
        "BSA": {
          "type": "float"
        },
        "SEX_CODE": {
          "type": "integer"
        },
        "BIRTH_DATE": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_BLD_ROUTINE'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "LAB_WBC": {
          "type": "float"
        },
        "LAB_PLT": {
          "type": "float"
        },
        "LAB_L": {
          "type": "float"
        },
        "LAB_RBC": {
          "type": "float"
        },
        "LAB_HB": {
          "type": "float"
        },
        "LAB_HCT": {
          "type": "float"
        },
        "LAB_MCV": {
          "type": "float"
        },
        "LAB_MCHC": {
          "type": "float"
        },
        "LAB_MCH": {
          "type": "float"
        },
        "LAB_PDW": {
          "type": "float"
        },
        "LAB_N": {
          "type": "float"
        },
        "LAB_M": {
          "type": "float"
        },
        "LAB_MPV": {
          "type": "float"
        },
        "LAB_RET": {
          "type": "float"
        },
        "LAB_EO": {
          "type": "float"
        },
        "LAB_BA": {
          "type": "float"
        },
        "LAB_EOS": {
          "type": "float"
        },
        "LAB_RWD": {
          "type": "float"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_BLD_APP_REC'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "BLD_CAPACITY": {
          "type": "integer"
        },
        "APPLY_PLATELET_COUNT": {
          "type": "integer"
        },
        "APPLY_PLASMA_COUNT": {
          "type": "integer"
        },
        "APPLY_WHOLE_COUNT": {
          "type": "integer"
        },
        "APPLY_CRYOPRECITATION_COUNT": {
          "type": "integer"
        },
        "APPLY_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_BLD_SEND_REC'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "BLD_SAVED_DAYS": {
          "type": "float"
        },
        "BLD_TYPE_NAME": {
          "type": "text",
          "fields": {
            "keyword": {
              "type": "keyword"
            }
          }
        },
        "BLD_TYPES_NAME": {
          "type": "text",
          "fields": {
            "keyword": {
              "type": "keyword"
            }
          }
        },
        "BLD_UNIT": {
          "type": "float"
        },
        "BLD_GROUP_CODE": {
          "type": "integer"
        },
        "BLD_SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "BLD_COLLECT_TIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "BLD_EXPIRATION_TIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_BLD_TRANS_REC'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "REAL_INPUT_COUNT": {
          "type": "float"
        },
        "TRAS_BEGIN_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TRAS_END_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_IN_HOS_INFO'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "HEIGHT": {
          "type": "float"
        },
        "WEIGHT": {
          "type": "float"
        },
        "INHOS_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_ANT_SCR'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "DATA_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_BCM'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "LAB_ALB": {
          "type": "float"
        },
        "LAB_TP": {
          "type": "float"
        },
        "LAB_GLU": {
          "type": "float"
        },
        "LAB_AST": {
          "type": "float"
        },
        "LAB_CK_MB": {
          "type": "float"
        },
        "LAB_K": {
          "type": "float"
        },
        "LAB_TBIL": {
          "type": "float"
        },
        "LAB_DBIL": {
          "type": "float"
        },
        "LAB_CR": {
          "type": "float"
        },
        "LAB_ALT": {
          "type": "float"
        },
        "LAB_LDH": {
          "type": "float"
        },
        "LAB_CL": {
          "type": "float"
        },
        "LAB_CA": {
          "type": "float"
        },
        "LAB_UREA": {
          "type": "float"
        },
        "LAB_BUN": {
          "type": "float"
        },
        "LAB_CO2CP": {
          "type": "float"
        },
        "LAB_TCH": {
          "type": "float"
        },
        "LAB_GGT": {
          "type": "float"
        },
        "LAB_ALP": {
          "type": "float"
        },
        "LAB_GLO": {
          "type": "float"
        },
        "LAB_TG": {
          "type": "float"
        },
        "LAB_HDL_C": {
          "type": "float"
        },
        "LAB_LDL_C": {
          "type": "float"
        },
        "LAB_CK": {
          "type": "float"
        },
        "LAB_HBDH": {
          "type": "float"
        },
        "LAB_TBA": {
          "type": "float"
        },
        "LAB_IGG": {
          "type": "float"
        },
        "LAB_IGA": {
          "type": "float"
        },
        "LAB_C3": {
          "type": "float"
        },
        "LAB_C4": {
          "type": "float"
        },
        "LAB_IP": {
          "type": "float"
        },
        "LAB_HCY": {
          "type": "float"
        },
        "LAB_UA": {
          "type": "float"
        },
        "LAB_APOA1": {
          "type": "float"
        },
        "LAB_APOB": {
          "type": "float"
        },
        "LAB_LP_A": {
          "type": "float"
        },
        "LAB_GSP": {
          "type": "float"
        },
        "LAB_FCA2": {
          "type": "float"
        },
        "LAB_CYC": {
          "type": "float"
        },
        "LAB_TSA": {
          "type": "float"
        },
        "LAB_MG": {
          "type": "float"
        },
        "LAB_UIBC": {
          "type": "float"
        },
        "LAB_TIBC": {
          "type": "float"
        },
        "LAB_APOA2": {
          "type": "float"
        },
        "LAB_APOC2": {
          "type": "float"
        },
        "LAB_APOC3": {
          "type": "float"
        },
        "LAB_APOE": {
          "type": "float"
        },
        "LAB_P": {
          "type": "float"
        },
        "LAB_FE": {
          "type": "float"
        },
        "LAB_TCO2": {
          "type": "float"
        },
        "LAB_CRP": {
          "type": "float"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_BLD_COAGULATION'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "LAB_PT": {
          "type": "float"
        },
        "LAB_APTT": {
          "type": "float"
        },
        "LAB_PTA": {
          "type": "float"
        },
        "LAB_INR": {
          "type": "float"
        },
        "LAB_FBG": {
          "type": "float"
        },
        "LAB_D_DIMER": {
          "type": "float"
        },
        "LAB_PC": {
          "type": "float"
        },
        "LAB_PS": {
          "type": "float"
        },
        "LAB_ATIII": {
          "type": "float"
        },
        "LAB_TM": {
          "type": "float"
        },
        "LAB_TPA": {
          "type": "float"
        },
        "LAB_PAI1": {
          "type": "float"
        },
        "LAB_TT": {
          "type": "float"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_BLD_TYPE'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_DIR_ANT'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_FLESH'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "LAB_PH": {
          "type": "float"
        },
        "LAB_PACO2": {
          "type": "float"
        },
        "LAB_BE": {
          "type": "float"
        },
        "LAB_PAO2": {
          "type": "float"
        },
        "LAB_HCO3": {
          "type": "float"
        },
        "LAB_SAO2": {
          "type": "float"
        },
        "LAB_PVO2": {
          "type": "float"
        },
        "LAB_CAO2": {
          "type": "float"
        },
        "LAB_PAO2_DIFF": {
          "type": "float"
        },
        "LAB_TCO2": {
          "type": "float"
        },
        "LAB_CO2CP": {
          "type": "float"
        },
        "LAB_CTHB": {
          "type": "float"
        },
        "LAB_HHB": {
          "type": "float"
        },
        "LAB_P50": {
          "type": "float"
        },
        "LAB_MHB": {
          "type": "float"
        },
        "LAB_BEECF": {
          "type": "float"
        },
        "LAB_FO2HB": {
          "type": "float"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_TUM_MARK'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "LAB_CEA": {
          "type": "float"
        },
        "LAB_AFP": {
          "type": "float"
        },
        "LAB_HCG": {
          "type": "float"
        },
        "LAB_CA_125": {
          "type": "float"
        },
        "LAB_CA19_9": {
          "type": "float"
        },
        "LAB_CA15_3": {
          "type": "float"
        },
        "LAB_CYFRA21_1": {
          "type": "float"
        },
        "LAB_SCC": {
          "type": "float"
        },
        "LAB_SF": {
          "type": "float"
        },
        "LAB_CA_724": {
          "type": "float"
        },
        "LAB_NSE": {
          "type": "float"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_LAB_URI_ROUTINE'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "LAB_HB": {
          "type": "float"
        },
        "LAB_WBC": {
          "type": "float"
        },
        "LAB_RBC": {
          "type": "float"
        },
        "LAB_URO": {
          "type": "float"
        },
        "LAB_BIL": {
          "type": "float"
        },
        "SEND_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TEST_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "REPORT_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_OP_INFO'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "OP_RECORD_NO": {
          "type": "text",
          "fields": {
            "keyword": {
              "type": "keyword"
            }
          }
        },
        "ISOLATION_FLAG": {
          "type": "integer"
        },
        "INCI_LEVEL_CODE": {
          "type": "integer"
        },
        "OP_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "OP_BEGIN_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "OP_END_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_OUT_HOS_INFO'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "FEE_TOTAL": {
          "type": "float"
        },
        "FEE_OP": {
          "type": "float"
        },
        "FEE_BLOOD": {
          "type": "float"
        },
        "INHOS_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "OUTHOS_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_ADVERSE_REACTION'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "ADVERSE_REACTION_SCORE": {
          "type": "float"
        },
        "ADVERSE_REACTION_TYPE": {
          "type": "text",
          "fields": {
            "keyword": {
              "type": "keyword"
            }
          }
        },
        "TRANSFUSION_TIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "TRANSFUSION_EMR_INTERVAL": {
          "type": "float"
        }
      }
    },
    "'$TYPE_NAME_CHILD_TRF_ORDER_REC'": {
      "_all": {
        "analyzer": "ik_max_word",
        "search_analyzer": "ik_max_word",
        "term_vector": "no",
        "store": "false"
      },
      "_parent": {
        "type": "'$TYPE_NAME_PARENT_TRF_BASE_INFO'"
      },
      "_routing": {
        "required": true
      },
      "properties": {
        "ORDER_NO": {
          "type": "integer"
        },
        "ORDER_SUB_NO": {
          "type": "integer"
        },
        "DOSE_NUM": {
          "type": "float"
        },
        "ORDER_START_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        },
        "ORDER_END_DTIME": {
          "type": "date",
          "format": "epoch_millis"
        }
      }
    }
  }
}'



