#!/bin/bash

#默认IP
ES_HOSTNAME=192.168.1.201
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

INDEX_NAME=model_dashboard

:<<!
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
!
TYPE_NAME=kpi_month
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
			"DEPT_CODE" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"TRANS_COMPLIANCE" : {
				"type" : "integer"
			},
			"COUNT" : {
				"type" : "integer"
			},

			"TRANS_HXB_SUM" : {
				"type" : "double"
			},
			"TRANS_HXB_DAY" : {
				"type" : "double"
			},	
			"HB_MAX_BE_16" : {
				"type" : "double"
			},
			"HB_MAX_BW_1660" : {
				"type" : "double"
			},
			"HB_MAX_AF_60" : {
				"type" : "double"
			},
			"HB_MIN_BE_16" : {
				"type" : "double"
			},
			"HB_MIN_BW_1660" : {
				"type" : "double"
			},
			"HB_MIN_AF_60" : {
				"type" : "double"
			},
			"HB_MEDIAN_BE_16" : {
				"type" : "double"
			},
			"HB_MEDIAN_BW_1660" : {
				"type" : "double"
			},
			"HB_MEDIAN_AF_60" : {
				"type" : "double"
			},
			"HB_Q1_BE_16" : {
				"type" : "double"
			},
			"HB_Q1_BW_1660" : {
				"type" : "double"
			},
			"HB_Q1_AF_60" : {
				"type" : "double"
			},
			"HB_Q3_BE_16" : {
				"type" : "double"
			},
			"HB_Q3_BW_1660" : {
				"type" : "double"
			},
			"HB_Q3_AF_60" : {
				"type" : "double"
			},
			"HB_SUM_BE_16" : {
				"type" : "double"
			},
			"HB_SUM_BW_1660" : {
				"type" : "double"
			},
			"HB_SUM_AF_60" : {
				"type" : "double"
			},
			"HB_COUNT_BE_16" : {
				"type" : "integer"
			},
			"HB_COUNT_BW_1660" : {
				"type" : "integer"
			},
			"HB_COUNT_AF_60" : {
				"type" : "integer"
			},
			"HB_AVG_BE_16" : {
				"type" : "double"
			},
			"HB_AVG_BW_1660" : {
				"type" : "double"
			},
			"HB_AVG_AF_60" : {
				"type" : "double"
			},
			"HB_LIST_BE_16" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"HB_LIST_BW_1660" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},			
			"HB_LIST_AF_60" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"dt_data" : {
				"type" : "date"
			},
			"dt_data_str" : {
				"type" : "text"
			},
			"dt_now" : {
				"type" : "date"
			},
			"dt_now_str" : {
				"type" : "text"
			}
		}
	}
}'



TYPE_NAME2=kpi_day
#创建mapping
curl -XPOST http://$ES_HOSTNAME:$ES_PORT/$INDEX_NAME/$TYPE_NAME2/_mapping -d'
{
	"'$TYPE_NAME2'": {
		"_all": {
			"analyzer": "ik_max_word",
			"search_analyzer": "ik_max_word",
			"term_vector": "no",
			"store": "false"
		},
		"properties": {
			"DEPT_CODE" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"TRANS_COMPLIANCE" : {
				"type" : "integer"
			},
			"COUNT" : {
				"type" : "integer"
			},

			"TRANS_HXB_SUM" : {
				"type" : "double"
			},
			"TRANS_HXB_DAY" : {
				"type" : "double"
			},	
			"HB_MAX_BE_16" : {
				"type" : "double"
			},
			"HB_MAX_BW_1660" : {
				"type" : "double"
			},
			"HB_MAX_AF_60" : {
				"type" : "double"
			},
			"HB_MIN_BE_16" : {
				"type" : "double"
			},
			"HB_MIN_BW_1660" : {
				"type" : "double"
			},
			"HB_MIN_AF_60" : {
				"type" : "double"
			},
			"HB_MEDIAN_BE_16" : {
				"type" : "double"
			},
			"HB_MEDIAN_BW_1660" : {
				"type" : "double"
			},
			"HB_MEDIAN_AF_60" : {
				"type" : "double"
			},
			"HB_Q1_BE_16" : {
				"type" : "double"
			},
			"HB_Q1_BW_1660" : {
				"type" : "double"
			},
			"HB_Q1_AF_60" : {
				"type" : "double"
			},
			"HB_Q3_BE_16" : {
				"type" : "double"
			},
			"HB_Q3_BW_1660" : {
				"type" : "double"
			},
			"HB_Q3_AF_60" : {
				"type" : "double"
			},
			"HB_SUM_BE_16" : {
				"type" : "double"
			},
			"HB_SUM_BW_1660" : {
				"type" : "double"
			},
			"HB_SUM_AF_60" : {
				"type" : "double"
			},
			"HB_COUNT_BE_16" : {
				"type" : "integer"
			},
			"HB_COUNT_BW_1660" : {
				"type" : "integer"
			},
			"HB_COUNT_AF_60" : {
				"type" : "integer"
			},
			"HB_AVG_BE_16" : {
				"type" : "double"
			},
			"HB_AVG_BW_1660" : {
				"type" : "double"
			},
			"HB_AVG_AF_60" : {
				"type" : "double"
			},
			"HB_LIST_BE_16" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"HB_LIST_BW_1660" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},			
			"HB_LIST_AF_60" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"dt_data" : {
				"type" : "date"
			},
			"dt_data_str" : {
				"type" : "text"
			},
			"dt_now" : {
				"type" : "date"
			},
			"dt_now_str" : {
				"type" : "text"
			}
		}
	}
}'

TYPE_NAME3=kpi_app_month
#创建mapping
curl -XPOST http://$ES_HOSTNAME:$ES_PORT/$INDEX_NAME/$TYPE_NAME3/_mapping -d'
{
	"'$TYPE_NAME3'": {
		"_all": {
			"analyzer": "ik_max_word",
			"search_analyzer": "ik_max_word",
			"term_vector": "no",
			"store": "false"
		},
		"properties": {
			"DEPT_CODE" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"COUNT" : {
				"type" : "integer"
			},
			"TRANS_HXB_SUM" : {
				"type" : "double"
			},
			"TRANS_HXB_AVG" : {
				"type" : "double"
			},
			"APPLY_COMPLIANCE" : {
				"type" : "integer"
			},
			"APPLY_NOT_COMPLIANCE" : {
				"type" : "integer"
			},
			"TRANS_COMPLIANCE" : {
				"type" : "integer"
			},
			"TRANS_NOT_COMPLIANCE" : {
				"type" : "integer"
			},
			"APPLY_HXB_SUM" : {
				"type" : "double"
			},
			"APPLY_ACCPET" : {
				"type" : "integer"
			},
			"APPLY_ADD" : {
				"type" : "integer"
			},
			"APPLY_REDUCE" : {
				"type" : "integer"
			},
			"MODEL_HXB_SUM" : {
				"type" : "double"
			},
			"MODEL_ACCPET" : {
				"type" : "integer"
			},
			"MODEL_ADD" : {
				"type" : "integer"
			},
			"MODEL_REDUCE" : {
				"type" : "integer"
			},
			"dt_data" : {
				"type" : "date"
			},
			"dt_data_str" : {
				"type" : "text"
			},
			"dt_now" : {
				"type" : "date"
			},
			"dt_now_str" : {
				"type" : "text"
			}
		}
	}
}'




TYPE_NAME4=kpi_app_day
#创建mapping
curl -XPOST http://$ES_HOSTNAME:$ES_PORT/$INDEX_NAME/$TYPE_NAME4/_mapping -d'
{
	"'$TYPE_NAME4'": {
		"_all": {
			"analyzer": "ik_max_word",
			"search_analyzer": "ik_max_word",
			"term_vector": "no",
			"store": "false"
		},
		"properties": {
			"DEPT_CODE" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"COUNT" : {
				"type" : "integer"
			},
			"TRANS_HXB_SUM" : {
				"type" : "double"
			},
			"TRANS_HXB_AVG" : {
				"type" : "double"
			},
			"APPLY_COMPLIANCE" : {
				"type" : "integer"
			},
			"APPLY_NOT_COMPLIANCE" : {
				"type" : "integer"
			},
			"TRANS_COMPLIANCE" : {
				"type" : "integer"
			},
			"TRANS_NOT_COMPLIANCE" : {
				"type" : "integer"
			},
			"APPLY_HXB_SUM" : {
				"type" : "double"
			},
			"APPLY_ACCPET" : {
				"type" : "integer"
			},
			"APPLY_ADD" : {
				"type" : "integer"
			},
			"APPLY_REDUCE" : {
				"type" : "integer"
			},
			"MODEL_HXB_SUM" : {
				"type" : "double"
			},
			"MODEL_ACCPET" : {
				"type" : "integer"
			},
			"MODEL_ADD" : {
				"type" : "integer"
			},
			"MODEL_REDUCE" : {
				"type" : "integer"
			},
			"dt_data" : {
				"type" : "date"
			},
			"dt_data_str" : {
				"type" : "text"
			},
			"dt_now" : {
				"type" : "date"
			},
			"dt_now_str" : {
				"type" : "text"
			}
		}
	}
}'
