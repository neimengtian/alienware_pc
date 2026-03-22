#!/bin/bash
ES_HOSTNAME=192.168.1.180
ES_PORT=9200

if [ -n "${1}" ]; then
	ES_HOSTNAME=${1}
	echo $ES_HOSTNAME
fi

#####################丹桥索引定义开始########################
INDEX_NAME_TRF_OP=trf_op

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
				"OP_DTIME" : {
					"type" : "date"
				},
				"OP_BEGIN_DTIME" : {
					"type" : "date"
				},
				"OP_END_DTIME" : {
					"type" : "date"
				},
				"OP_DOCT_NAME" : {
					"type" : "text",
					"fields": {
						"keyword": {
							"type" : "keyword"
						}
					}
				},
				"OP_LEVEL" : {
					"type" : "text",
									"fields": {
											"keyword": {
													"type" : "keyword"
											}
									}
				},
				"OP_APPLY_NO" : {
					"type" : "text",
									"fields": {
											"keyword": {
													"type" : "keyword"
											}
									}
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
				"OP_BLD_LOSE" : {
					"type" : "double"
				},
				"OP_BLD_SELF" : {
					"type" : "double"
				},
				"PATIENT_ID" : {
					"type" : "text",
					"fields": {
						"keyword": {
							"type" : "keyword"
						}
					}
				},
				"OUTP_ID" : {
					"type" : "text",
					"fields": {
						"keyword": {
							"type" : "keyword"
						}
					}
				},
				"INP_ID" : {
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
				"AFTER_DIAG_NAME" : {
					"type" : "text"
				},
				"AGE" : {
					"type" : "integer"
				},
				"ANES_WAY_CODE" : {
					"type" : "text"
				},
				"BIRTH_DATE" : {
					"type" : "date"
				},
				"BLD_GROUP_CODE" : {
					"type" : "integer"
				},
				"BLD_GROUP_NAME" : {
					"type" : "text",
									"fields": {
											"keyword": {
													"type" : "keyword"
											}
									}
				},
				"BLD_INUSE" : {
					"type" : "text"
				},
				"BLD_RH_TYPE" : {
					"type" : "text"
				},
				"BSA" : {
					"type" : "double"
				},
				"DEPT_CODE" : {
					"type" : "text"
				},
				"DEPT_NAME" : {
					"type" : "text",
					"fields": {
						"keyword" : {
							"type" : "keyword"
						}
					}
				},
				"HEIGHT" : {
					"type" : "double"
				},
				"HOS_CODE" : {
					"type" : "text"
				},
				"ICU_DAYS" : {
					"type" : "text"
				},
				"INCI_LEVEL_CODE" : {
					"type" : "integer"
				},
				"INCI_LEVEL_NAME" : {
					"type" : "text",
					"fields": {
						"keyword" : {
							"type" : "keyword"
						}
					}
				},
				"INFECT_FLAG" : {
					"type" : "text"
				},
				"INFECT_FLAG_NAME" : {
					"type" : "text"
				},
				"INHOS_DIAG_NAME" : {
					"type" : "text"
				},
				"INHOS_DTIME" : {
					"type" : "date"
				},
				"INHOS_SOURCE" : {
					"type" : "text"
				},
				"INHOS_WARD_NAME" : {
					"type" : "date"
				},
				"ISOLATION_FLAG" : {
					"type" : "text"
				},
				"MATCH_APPLY_NO" : {
					"type" : "text"
				},
				"NURSING_LEVEL" : {
					"type" : "text"
				},
				"PART_NAME" : {
					"type" : "text"
				},
				"PRE_DIAG_NAME" : {
					"type" : "text"
				},
				"PURPOSE" : {
					"type" : "text"
				},
				"SEX_CODE" : {
					"type" : "integer"
				},
				"SEX_NAME" : {
					"type" : "text",
									"fields": {
											"keyword": {
													"type" : "keyword"
											}
									}
				},
				"WEIGHT" : {
					"type" : "double"
				},
				"BE_OP_TRANS_RBC" : {
					"type" : "double"
				},
				"TRANS_CRYOPRECIPITATE" : {
					"type" : "double"
				},
				"TRANS_PLASMA" : {
					"type" : "double"
				},
				"TRANS_PLT" : {
					"type" : "double"
				},
				"TRANS_RBC" : {
					"type" : "double"
				},
				"TRANS_WHOLEBLD" : {
					"type" : "double"
				},
				"TRANS_HXB_AUTO" : {
					"type" : "double"
				},
				"TRANS_QX_AUTO" : {
					"type" : "double"
				},
				"TRANS_RBC_LOSS" : {
					"type" : "double"
				},
				"AUTO_BLD_ABNORMAL" : {
					"type" : "double"
				},
				"AUTO_BLD_NORMAL" : {
					"type" : "double"
				},
				"APPLY_HXB" : {
					"type" : "double"
				},
				"APPLY_LCD" : {
					"type" : "double"
				},
				"APPLY_QX" : {
					"type" : "double"
				},
				"APPLY_XJ" : {
					"type" : "double"
				},
				"APPLY_XXB" : {
					"type" : "double"
				},
				"APPLY_DEP" : {
					"type" : "text"
				},
				"APPLY_NO" : {
					"type" : "text"
				},
				"APPLY_DTIME" : {
					"type" : "date"
				},
				"AF_DIASTOLIC_PRESSURE" : {
					"type" : "double"
				},
				"AF_GLU" : {
					"type" : "double"
				},
				"AF_LAB_ALB" : {
					"type" : "double"
				},
				"AF_LAB_ALP" : {
					"type" : "double"
				},
				"AF_LAB_ALT" : {
					"type" : "double"
				},
				"AF_LAB_APOA1" : {
					"type" : "double"
				},
				"AF_LAB_APOA2" : {
					"type" : "double"
				},
				"AF_LAB_APOB" : {
					"type" : "double"
				},
				"AF_LAB_APOC2" : {
					"type" : "double"
				},
				"AF_LAB_APOC3" : {
					"type" : "double"
				},
				"AF_LAB_APOE" : {
					"type" : "double"
				},
				"AF_LAB_APTT" : {
					"type" : "double"
				},
				"AF_LAB_AST" : {
					"type" : "double"
				},
				"AF_LAB_ATIII" : {
					"type" : "double"
				},
				"AF_LAB_BA" : {
					"type" : "double"
				},
				"AF_LAB_BE" : {
					"type" : "double"
				},
				"AF_LAB_BEECF" : {
					"type" : "double"
				},
				"AF_LAB_BPC" : {
					"type" : "double"
				},
				"AF_LAB_BUN" : {
					"type" : "double"
				},
				"AF_LAB_C3" : {
					"type" : "double"
				},
				"AF_LAB_C4" : {
					"type" : "double"
				},
				"AF_LAB_CA" : {
					"type" : "double"
				},
				"AF_LAB_CAO2" : {
					"type" : "double"
				},
				"AF_LAB_CK" : {
					"type" : "double"
				},
				"AF_LAB_CK_MB" : {
					"type" : "double"
				},
				"AF_LAB_CL" : {
					"type" : "double"
				},
				"AF_LAB_CO2CP" : {
					"type" : "double"
				},
				"AF_LAB_COHB" : {
					"type" : "double"
				},
				"AF_LAB_CR" : {
					"type" : "double"
				},
				"AF_LAB_CRP" : {
					"type" : "double"
				},
				"AF_LAB_CTHB" : {
					"type" : "double"
				},
				"AF_LAB_CYC" : {
					"type" : "double"
				},
				"AF_LAB_DBIL" : {
					"type" : "double"
				},
				"AF_LAB_D_DIMER" : {
					"type" : "double"
				},
				"AF_LAB_EO" : {
					"type" : "double"
				},
				"AF_LAB_EOS" : {
					"type" : "double"
				},
				"AF_LAB_FBG" : {
					"type" : "double"
				},
				"AF_LAB_FCA2" : {
					"type" : "double"
				},
				"AF_LAB_FE" : {
					"type" : "double"
				},
				"AF_LAB_FO2HB" : {
					"type" : "double"
				},
				"AF_LAB_GGT" : {
					"type" : "double"
				},
				"AF_LAB_GLO" : {
					"type" : "double"
				},
				"AF_LAB_GLU" : {
					"type" : "double"
				},
				"AF_LAB_GSP" : {
					"type" : "double"
				},
				"AF_LAB_HB" : {
					"type" : "double"
				},
				"AF_LAB_HBDH" : {
					"type" : "double"
				},
				"AF_LAB_HBO2" : {
					"type" : "double"
				},
				"AF_LAB_HCO3" : {
					"type" : "double"
				},
				"AF_LAB_HCT" : {
					"type" : "double"
				},
				"AF_LAB_HCY" : {
					"type" : "double"
				},
				"AF_LAB_HDL_C" : {
					"type" : "double"
				},
				"AF_LAB_HHB" : {
					"type" : "double"
				},
				"AF_LAB_IGA" : {
					"type" : "double"
				},
				"AF_LAB_IGG" : {
					"type" : "double"
				},
				"AF_LAB_INR" : {
					"type" : "double"
				},
				"AF_LAB_IP" : {
					"type" : "double"
				},
				"AF_LAB_K" : {
					"type" : "double"
				},
				"AF_LAB_L" : {
					"type" : "double"
				},
				"AF_LAB_LDH" : {
					"type" : "double"
				},
				"AF_LAB_LDL_C" : {
					"type" : "double"
				},
				"AF_LAB_LP_A" : {
					"type" : "double"
				},
				"AF_LAB_M" : {
					"type" : "double"
				},
				"AF_LAB_MCH" : {
					"type" : "double"
				},
				"AF_LAB_MCHC" : {
					"type" : "double"
				},
				"AF_LAB_MCV" : {
					"type" : "double"
				},
				"AF_LAB_MG" : {
					"type" : "double"
				},
				"AF_LAB_MHB" : {
					"type" : "double"
				},
				"AF_LAB_MPV" : {
					"type" : "double"
				},
				"AF_LAB_N" : {
					"type" : "double"
				},
				"AF_LAB_NA" : {
					"type" : "double"
				},
				"AF_LAB_P" : {
					"type" : "double"
				},
				"AF_LAB_P50" : {
					"type" : "double"
				},
				"AF_LAB_PACO2" : {
					"type" : "double"
				},
				"AF_LAB_PAI1" : {
					"type" : "double"
				},
				"AF_LAB_PAO2" : {
					"type" : "double"
				},
				"AF_LAB_PAO2_DIFF" : {
					"type" : "double"
				},
				"AF_LAB_PC" : {
					"type" : "double"
				},
				"AF_LAB_PDW" : {
					"type" : "double"
				},
				"AF_LAB_PH" : {
					"type" : "double"
				},
				"AF_LAB_PLT" : {
					"type" : "double"
				},
				"AF_LAB_PS" : {
					"type" : "double"
				},
				"AF_LAB_PT" : {
					"type" : "double"
				},
				"AF_LAB_PTA" : {
					"type" : "double"
				},
				"AF_LAB_PVO2" : {
					"type" : "double"
				},
				"AF_LAB_RBC" : {
					"type" : "double"
				},
				"AF_LAB_RET" : {
					"type" : "double"
				},
				"AF_LAB_RWD" : {
					"type" : "double"
				},
				"AF_LAB_SAO2" : {
					"type" : "double"
				},
				"AF_LAB_SOD" : {
					"type" : "double"
				},
				"AF_LAB_TBA" : {
					"type" : "double"
				},
				"AF_LAB_TBIL" : {
					"type" : "double"
				},
				"AF_LAB_TCH" : {
					"type" : "double"
				},
				"AF_LAB_TCO2" : {
					"type" : "double"
				},
				"AF_LAB_TG" : {
					"type" : "double"
				},
				"AF_LAB_TIBC" : {
					"type" : "double"
				},
				"AF_LAB_TM" : {
					"type" : "double"
				},
				"AF_LAB_TP" : {
					"type" : "double"
				},
				"AF_LAB_TPA" : {
					"type" : "double"
				},
				"AF_LAB_TSA" : {
					"type" : "double"
				},
				"AF_LAB_TT" : {
					"type" : "double"
				},
				"AF_LAB_UA" : {
					"type" : "double"
				},
				"AF_LAB_UIBC" : {
					"type" : "double"
				},
				"AF_LAB_UREA" : {
					"type" : "double"
				},
				"AF_LAB_WBC" : {
					"type" : "double"
				},
				"AF_MEASURING_TIME" : {
					"type" : "date"
				},
				"AF_NX_REPORT_DTIME" : {
					"type" : "date"
				},
				"AF_RESPIRATORY_RATE" : {
					"type" : "double"
				},
				"AF_SH_REPORT_DTIME" : {
					"type" : "date"
				},
				"AF_SPHYGMUS" : {
					"type" : "double"
				},
				"AF_SPO2" : {
					"type" : "double"
				},
				"AF_SYSTOLIC_PRESSURE" : {
					"type" : "double"
				},
				"AF_TEMPERATURE" : {
					"type" : "double"
				},
				"AF_XCG_REPORT_DTIME" : {
					"type" : "date"
				},
				"AF_XQ_LAB_CO2CP" : {
					"type" : "date"
				},
				"AF_XQ_LAB_TCO2" : {
					"type" : "date"
				},
				"AF_XQ_REPORT_DTIME" : {
					"type" : "date"
				},
				"BE_DIASTOLIC_PRESSURE" : {
					"type" : "double"
				},
				"BE_GLU" : {
					"type" : "double"
				},
				"BE_LAB_ALB" : {
					"type" : "double"
				},
				"BE_LAB_ALP" : {
					"type" : "double"
				},
				"BE_LAB_ALT" : {
					"type" : "double"
				},
				"BE_LAB_APOA1" : {
					"type" : "double"
				},
				"BE_LAB_APOA2" : {
					"type" : "double"
				},
				"BE_LAB_APOB" : {
					"type" : "double"
				},
				"BE_LAB_APOC2" : {
					"type" : "double"
				},
				"BE_LAB_APOC3" : {
					"type" : "double"
				},
				"BE_LAB_APOE" : {
					"type" : "double"
				},
				"BE_LAB_APTT" : {
					"type" : "double"
				},
				"BE_LAB_AST" : {
					"type" : "double"
				},
				"BE_LAB_ATIII" : {
					"type" : "double"
				},
				"BE_LAB_BA" : {
					"type" : "double"
				},
				"BE_LAB_BE" : {
					"type" : "double"
				},
				"BE_LAB_BEECF" : {
					"type" : "double"
				},
				"BE_LAB_BPC" : {
					"type" : "double"
				},
				"BE_LAB_BUN" : {
					"type" : "double"
				},
				"BE_LAB_C3" : {
					"type" : "double"
				},
				"BE_LAB_C4" : {
					"type" : "double"
				},
				"BE_LAB_CA" : {
					"type" : "double"
				},
				"BE_LAB_CAO2" : {
					"type" : "double"
				},
				"BE_LAB_CK" : {
					"type" : "double"
				},
				"BE_LAB_CK_MB" : {
					"type" : "double"
				},
				"BE_LAB_CL" : {
					"type" : "double"
				},
				"BE_LAB_CO2CP" : {
					"type" : "double"
				},
				"BE_LAB_COHB" : {
					"type" : "double"
				},
				"BE_LAB_CR" : {
					"type" : "double"
				},
				"BE_LAB_CRP" : {
					"type" : "double"
				},
				"BE_LAB_CTHB" : {
					"type" : "double"
				},
				"BE_LAB_CYC" : {
					"type" : "double"
				},
				"BE_LAB_DBIL" : {
					"type" : "double"
				},
				"BE_LAB_D_DIMER" : {
					"type" : "double"
				},
				"BE_LAB_EO" : {
					"type" : "double"
				},
				"BE_LAB_EOS" : {
					"type" : "double"
				},
				"BE_LAB_FBG" : {
					"type" : "double"
				},
				"BE_LAB_FCA2" : {
					"type" : "double"
				},
				"BE_LAB_FE" : {
					"type" : "double"
				},
				"BE_LAB_FO2HB" : {
					"type" : "double"
				},
				"BE_LAB_GGT" : {
					"type" : "double"
				},
				"BE_LAB_GLO" : {
					"type" : "double"
				},
				"BE_LAB_GLU" : {
					"type" : "double"
				},
				"BE_LAB_GSP" : {
					"type" : "double"
				},
				"BE_LAB_HB" : {
					"type" : "double"
				},
				"BE_LAB_HBDH" : {
					"type" : "double"
				},
				"BE_LAB_HBO2" : {
					"type" : "double"
				},
				"BE_LAB_HCO3" : {
					"type" : "double"
				},
				"BE_LAB_HCT" : {
					"type" : "double"
				},
				"BE_LAB_HCY" : {
					"type" : "double"
				},
				"BE_LAB_HDL_C" : {
					"type" : "double"
				},
				"BE_LAB_HHB" : {
					"type" : "double"
				},
				"BE_LAB_IGA" : {
					"type" : "double"
				},
				"BE_LAB_IGG" : {
					"type" : "double"
				},
				"BE_LAB_INR" : {
					"type" : "double"
				},
				"BE_LAB_IP" : {
					"type" : "double"
				},
				"BE_LAB_K" : {
					"type" : "double"
				},
				"BE_LAB_L" : {
					"type" : "double"
				},
				"BE_LAB_LDH" : {
					"type" : "double"
				},
				"BE_LAB_LDL_C" : {
					"type" : "double"
				},
				"BE_LAB_LP_A" : {
					"type" : "double"
				},
				"BE_LAB_M" : {
					"type" : "double"
				},
				"BE_LAB_MCH" : {
					"type" : "double"
				},
				"BE_LAB_MCHC" : {
					"type" : "double"
				},
				"BE_LAB_MCV" : {
					"type" : "double"
				},
				"BE_LAB_MG" : {
					"type" : "double"
				},
				"BE_LAB_MHB" : {
					"type" : "double"
				},
				"BE_LAB_MPV" : {
					"type" : "double"
				},
				"BE_LAB_N" : {
					"type" : "double"
				},
				"BE_LAB_NA" : {
					"type" : "double"
				},
				"BE_LAB_P" : {
					"type" : "double"
				},
				"BE_LAB_P50" : {
					"type" : "double"
				},
				"BE_LAB_PACO2" : {
					"type" : "double"
				},
				"BE_LAB_PAI1" : {
					"type" : "double"
				},
				"BE_LAB_PAO2" : {
					"type" : "double"
				},
				"BE_LAB_PAO2_DIFF" : {
					"type" : "double"
				},
				"BE_LAB_PC" : {
					"type" : "double"
				},
				"BE_LAB_PDW" : {
					"type" : "double"
				},
				"BE_LAB_PH" : {
					"type" : "double"
				},
				"BE_LAB_PLT" : {
					"type" : "double"
				},
				"BE_LAB_PS" : {
					"type" : "double"
				},
				"BE_LAB_PT" : {
					"type" : "double"
				},
				"BE_LAB_PTA" : {
					"type" : "double"
				},
				"BE_LAB_PVO2" : {
					"type" : "double"
				},
				"BE_LAB_RBC" : {
					"type" : "double"
				},
				"BE_LAB_RET" : {
					"type" : "double"
				},
				"BE_LAB_RWD" : {
					"type" : "double"
				},
				"BE_LAB_SAO2" : {
					"type" : "double"
				},
				"BE_LAB_SOD" : {
					"type" : "double"
				},
				"BE_LAB_TBA" : {
					"type" : "double"
				},
				"BE_LAB_TBIL" : {
					"type" : "double"
				},
				"BE_LAB_TCH" : {
					"type" : "double"
				},
				"BE_LAB_TCO2" : {
					"type" : "double"
				},
				"BE_LAB_TG" : {
					"type" : "double"
				},
				"BE_LAB_TIBC" : {
					"type" : "double"
				},
				"BE_LAB_TM" : {
					"type" : "double"
				},
				"BE_LAB_TP" : {
					"type" : "double"
				},
				"BE_LAB_TPA" : {
					"type" : "double"
				},
				"BE_LAB_TSA" : {
					"type" : "double"
				},
				"BE_LAB_TT" : {
					"type" : "double"
				},
				"BE_LAB_UA" : {
					"type" : "double"
				},
				"BE_LAB_UIBC" : {
					"type" : "double"
				},
				"BE_LAB_UREA" : {
					"type" : "double"
				},
				"BE_LAB_WBC" : {
					"type" : "double"
				},
				"BE_MEASURING_TIME" : {
					"type" : "date"
				},
				"BE_NX_REPORT_DTIME" : {
					"type" : "date"
				},
				"BE_RESPIRATORY_RATE" : {
					"type" : "double"
				},
				"BE_SH_REPORT_DTIME" : {
					"type" : "date"
				},
				"BE_SPHYGMUS" : {
					"type" : "double"
				},
				"BE_SPO2" : {
					"type" : "double"
				},
				"BE_SYSTOLIC_PRESSURE" : {
					"type" : "double"
				},
				"BE_TEMPERATURE" : {
					"type" : "double"
				},
				"BE_XCG_REPORT_DTIME" : {
					"type" : "date"
				},
				"BE_XQ_LAB_CO2CP" : {
					"type" : "date"
				},
				"BE_XQ_LAB_TCO2" : {
					"type" : "date"
				},
				"BE_XQ_REPORT_DTIME" : {
					"type" : "date"
				},
				"BE_DIASTOLIC_PRESSURE_MAX" : {
					"type" : "double"
				},
				"BE_SYSTOLIC_PRESSURE_MAX" : {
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

