#!/bin/bash

#默认IP
ES_HOSTNAME=192.168.1.201
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

INDEX_NAME=model_dashboard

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

TYPE_NAME=model_opinfo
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
			"OP_NAME": {
				"type" : "text",
				"analyzer": "ik_max_word",
				"search_analyzer": "ik_max_word",
				"include_in_all": "true",
				"boost": 8,
				"term_vector": "with_positions_offsets",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"PATIENT_ID" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"INHOS_TIMES" : {
				"type" : "text"
			},
			"OP_DTIME" : {
				"type" : "date"
			},
			"SEX_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"BLD_GROUP_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"AGE" : {
				"type" : "double"
			},
			"BE_LAB_HB" : {
				"type" : "double"
			},			
			"AF_LAB_HB" : {
				"type" : "double"
			},
			"TRANS_HXB" : {
				"type" : "double"
			},
			"APPLY_HXB" : {
				"type" : "double"
			},
			"MODEL_HXB" : {
				"type" : "double"
			},
			"MODEL_HXB_AF" : {
				"type" : "double"
			},

			"MODEL_HB" : {
				"type" : "text"
			},
			"TRANS_COMPLIED" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"PRED_RESULT" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"OP_DEPT_CODE" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"OP_DEPT_NAME" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_CODE_L1" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME_L1" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_CODE_L2" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME_L2" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_CODE_L3" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME_L3" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_CODE_L4" : {
				"type" : "text",
				"fields": {
					"keyword": {
						"type" : "keyword"
					}
				}
			},
			"DEPT_NAME_L4" : {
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


TYPE_NAME2=model_accuracy_summary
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
			"AI_OP_COUNT" : {
				"type" : "integer"
			},
			"AI_TRANS_OP_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_COMPLIED_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_COMPLIED_TRANS_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_COMPLIED_UNTRANS_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_UNCOMPLIED_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_UNCOMPLIED_TRANS_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_UNCOMPLIED_UNTRANS_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_COMPLIED_TRANS_EXACT_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_COMPLIED_UNTRANS_EXACT_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_UNCOMPLIED_EXACT_COUNT" : {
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


TYPE_NAME3=model_effect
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
			"OP_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_MISS_PARAM_COUNT" : {
				"type" : "integer"
			},
			"AI_OP_SUCCESS_COUNT" : {
				"type" : "integer"
			},
			"OP_TRANS_SUM" : {
				"type" : "double"
			},
			"TRANS_OP_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_AF_HB_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_COMPLIED_AF_HB_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_UNCOMPLIED_AF_HB_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_AF_HB_AVG" : {
				"type" : "double"
			},
			"TRANS_OP_COMPLIED_AF_HB_AVG" : {
				"type" : "double"
			},
			"TRANS_OP_UNCOMPLIED_AF_HB_AVG" : {
				"type" : "double"
			},
			"TRANS_OP_AF_DAYS_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_COMPLIED_AF_DAYS_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_UNCOMPLIED_AF_DAYS_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_AF_DAYS_AVG" : {
				"type" : "double"
			},
			"TRANS_OP_COMPLIED_AF_DAYS_AVG" : {
				"type" : "double"
			},
			"TRANS_OP_UNCOMPLIED_AF_DAYS_AVG" : {
				"type" : "double"
			},
			"OP_COMPLIED_COUNT" : {
				"type" : "integer"
			},
			"OP_UNCOMPLIED_COUNT" : {
				"type" : "integer"
			},

			"TRANS_OP_COMPLIED_COUNT" : {
				"type" : "integer"
			},
			"TRANS_OP_UNCOMPLIED_COUNT" : {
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
