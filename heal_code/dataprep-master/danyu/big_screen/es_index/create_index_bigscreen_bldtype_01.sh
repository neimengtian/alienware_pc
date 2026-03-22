#!/bin/bash
ES_HOSTNAME=192.168.1.203
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

#####################丹桥索引定义开始########################
INDEX_NAME_TRF_OP=bld_bigscreen

TYPE_NAME_OP_INFO=rare_bld_group_info
#####################丹桥索引定义结束########################

#删除index
curl -XDELETE 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_OP''

#创建index
curl -XPUT 'http://'$ES_HOSTNAME':'$ES_PORT'/'$INDEX_NAME_TRF_OP'' -d'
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
		"'$TYPE_NAME_OP_INFO'": {
			"_all": {
				"analyzer": "ik_max_word",
				"search_analyzer": "ik_max_word",
				"term_vector": "no",
				"store": "false"
			},
			"properties": {
				"INHOS_DEPT_CODE" : {
					"type" : "text"
				},
				"INHOS_DEPT_NAME" : {
					"type" : "text"
				},
				"DEPT_CODE_L1" : {
					"type" : "text"
				},
				"DEPT_NAME_L1" : {
					"type" : "text"
				},
				"DEPT_CODE_L2" : {
					"type" : "text"
				},
				"DEPT_NAME_L2" : {
					"type" : "text"
				},
				"DEPT_CODE_L3" : {
					"type" : "text"
				},
				"DEPT_NAME_L3" : {
					"type" : "text"
				},
				"DEPT_CODE_L4" : {
					"type" : "text"
				},
				"DEPT_NAME_L4" : {
					"type" : "text"
				},
				"PATIENT_ID" : {
					"type" : "text",
					"fields": {
						"keyword": {
							"type" : "keyword"
						}
					}
				},
				"INHOS_DIAG_NAME" : {
					"type" : "text"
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
				"IS_POSITIVE" : {
					"type" : "integer"
				},
				"RH_D" : {
					"type" : "text"
				},
				"REPORT_DTIME" : {
					"type" : "date"
				},
				"REPORT_DTIME_STR" : {
					"type" : "text"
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
	}
}'

