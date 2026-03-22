#!/bin/bash
ES_HOSTNAME=192.168.1.203
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

#####################丹桥索引定义开始########################
INDEX_NAME_TRF_OP=bld_bigscreen

TYPE_NAME_OP_INFO=op_info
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
				"OP_CODE" : {
					"type" : "text"
				},
				"OP_BEGIN_DTIME" : {
					"type" : "date"
				},
				"OP_BEGIN_DTIME_STR" : {
					"type" : "text"
				},
				"OP_END_DTIME" : {
					"type" : "date"
				},
				"OP_END_DTIME_STR" : {
					"type" : "text"
				},
				"OP_DEPT_CODE" : {
					"type" : "text"
				},
				"OP_RECORD_NO" : {
					"type" : "text",
									"fields": {
											"keyword": {
													"type" : "keyword"
											}
									}
				},
				"OP_DEPT_NAME" : {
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
				"INHOS_TIMES" : {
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
				"OP_DIAG_NAME" : {
					"type" : "text"
				},
				"OP_DIAG_CODE" : {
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
				"BE_LAB_WBC" : {
					"type" : "double"
				},
				"AF_LAB_WBC" : {
					"type" : "double"
				},
				"BE_LAB_PLT" : {
					"type" : "double"
				},
				"AF_LAB_PLT" : {
					"type" : "double"
				},
				"BE_LAB_RBC" : {
					"type" : "double"
				},
				"AF_LAB_RBC" : {
					"type" : "double"
				},
				"BE_LAB_HB" : {
					"type" : "double"
				},
				"AF_LAB_HB" : {
					"type" : "double"
				},
				"BE_LAB_HCT" : {
					"type" : "double"
				},
				"AF_LAB_HCT" : {
					"type" : "double"
				},
				"BE_LAB_N" : {
					"type" : "double"
				},
				"AF_LAB_N" : {
					"type" : "double"
				},
				"BE_LAB_RET" : {
					"type" : "double"
				},
				"AF_LAB_RET" : {
					"type" : "double"
				},
				"BE_LAB_EOS" : {
					"type" : "double"
				},
				"AF_LAB_EOS" : {
					"type" : "double"
				},
				"BE_LAB_RWD" : {
					"type" : "double"
				},
				"AF_LAB_RWD" : {
					"type" : "double"
				},
				"BE_LAB_PT" : {
					"type" : "double"
				},
				"AF_LAB_PT" : {
					"type" : "double"
				},
				"BE_LAB_APTT" : {
					"type" : "double"
				},
				"AF_LAB_APTT" : {
					"type" : "double"
				},
				"BE_LAB_INR" : {
					"type" : "double"
				},
				"AF_LAB_INR" : {
					"type" : "double"
				},
				"BE_LAB_FBG" : {
					"type" : "double"
				},
				"AF_LAB_FBG" : {
					"type" : "double"
				},
				"BE_LAB_D_DIMER" : {
					"type" : "double"
				},
				"AF_LAB_D_DIMER" : {
					"type" : "double"
				},
				"BE_LAB_TT" : {
					"type" : "double"
				},
				"AF_LAB_TT" : {
					"type" : "double"
				},
				"BE_LAB_BPC" : {
					"type" : "double"
				},
				"AF_LAB_BPC" : {
					"type" : "double"
				},
				"BE_LAB_SAO2" : {
					"type" : "double"
				},
				"AF_LAB_SAO2" : {
					"type" : "double"
				},
				"BE_LAB_CAO2" : {
					"type" : "double"
				},
				"AF_LAB_CAO2" : {
					"type" : "double"
				},
				"BE_LAB_CTHB" : {
					"type" : "double"
				},
				"AF_LAB_CTHB" : {
					"type" : "double"
				},
				"BE_LAB_HBO2" : {
					"type" : "double"
				},
				"AF_LAB_HBO2" : {
					"type" : "double"
				},
				"BE_LAB_COHB" : {
					"type" : "double"
				},
				"AF_LAB_COHB" : {
					"type" : "double"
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

