# coding: utf-8

import pandas as pd
from sqlalchemy import MetaData, create_engine
#sqlalchemy >= 1.2

DB_URL = "mysql+mysqldb://root:bigdata@192.168.1.159/persistence?charset=utf8"
CONN = create_engine(DB_URL)
META_DATA = MetaData(bind=CONN, reflect=True)

tables = []
cols = []
comments = []
for table in META_DATA.tables:
    if table != 'makesure':
        columns = META_DATA.tables[table].columns
        for col in columns:
            tables.append(str(table))
            cols.append(str(col).split(".")[-1])
            comments.append(str(col.comment))
        
df = pd.DataFrame({"TABLE": tables, "COLUMN": cols, "COMMENTS": comments})
df['DTYPE'] = [ '' for i in range(len(df))]

df.loc[(df.TABLE == "DICT_DEPT") & (df.COLUMN == "DEPT_PARENT_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "DICT_DEPT") & (df.COLUMN == "DEPT_PARENT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "DICT_DEPT") & (df.COLUMN == "DEPT_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "DICT_DEPT") & (df.COLUMN == "DEPT_NAME"), "DTYPE"] = 'str'

df.loc[(df.TABLE == "DICT_BLD_TYPE") & (df.COLUMN == "BLD_TYPE_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "DICT_BLD_TYPE") & (df.COLUMN == "BLD_TYPE_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "DICT_BLD_TYPE") & (df.COLUMN == "BLD_TYPES_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "DICT_BLD_TYPE") & (df.COLUMN == "BLD_TYPES_NAME"), "DTYPE"] = 'str'

df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "SEX_CODE"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "BIRTH_DATE"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "HEIGHT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "WEIGHT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "BSA"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "BLD_TYPE_CODE"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "NATIONALITY_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "MARRIAGE_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "OCCUP_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "BLD_RH_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "POSTCODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "BLD_GROUP_CODE"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_BASE_INFO") & (df.COLUMN == "AGE"), "DTYPE"] = 'int32'

df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_BEGIN_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_END_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "INCI_LEVEL_CODE"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_APPLY_NO"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_RECORD_NO"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_ANES_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_ANES_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PART_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PART_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_POSE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_DETAIL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PRE_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PRE_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "AFTER_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "AFTER_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PRE_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PRE_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "AFTER_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "AFTER_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_BLD_LOSE"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_BLD_SELF"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "OP_FLOW24"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "RBC_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PLT_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "PLASMA_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "CRYOPRECIPITATE_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "CRYSTAL_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "COLLOID_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "TOTAL_INPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "TOTAL_OUTPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "URINE_OUTPUT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OP_INFO") & (df.COLUMN == "BLD_CYCLE_TIME"), "DTYPE"] = 'tstr'


df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_DEP"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_RED_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_RED_COUNT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_RED_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_PLATELET_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_PLATELET_COUNT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_PLATELET_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_PLASMA_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_PLASMA_COUNT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_PLASMA_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_WHOLE_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_WHOLE_COUNT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_WHOLE_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_CRYOPRECITATION_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_CRYOPRECITATION_COUNT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_CRYOPRECITATION_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "APPLY_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "PURPOSE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_APP_REC") & (df.COLUMN == "BLD_INUSE"), "DTYPE"] = 'str'

df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_INUSE") , "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_SEND_NO"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_SEND_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_SEND_NO"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_TYPES"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_UNIT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "COLLECT_BLD_TIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_GROUP_CODE"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_COLLECT_TIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_EXPIRATION_TIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_SAVED_DAYS"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_TAKE_PER_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_SEND_PER_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_TAKE_PER_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_SEND_PER_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_SEND_REC") & (df.COLUMN == "BLD_PER_SEND_NAME"), "DTYPE"] = 'str'

df.loc[(df.TABLE == "TRF_BLD_TRANS_REC") & (df.COLUMN == "BLD_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_TRANS_REC") & (df.COLUMN == "BLD_TYPES"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_BLD_TRANS_REC") & (df.COLUMN == "REAL_INPUT_COUNT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_BLD_TRANS_REC") & (df.COLUMN == "TRAS_BEGIN_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_BLD_TRANS_REC") & (df.COLUMN == "TRAS_END_DTIME"), "DTYPE"] = 'tstr'

df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "INHOS_DEPT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "INHOS_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "INHOS_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "HEIGHT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "WEIGHT"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "PRE_HD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "PAS_HD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "BLD_HD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "ALG_HD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "PREGNANCY_HD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "FAM_HD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_IN_HOS_INFO") & (df.COLUMN == "CHIEF_COMPLAINTS"), "DTYPE"] = 'str'


df.loc[(df.TABLE == "TRF_VITAL_SIGNS") & (df.COLUMN == "MEASURING_TIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_VITAL_SIGNS") & (df.COLUMN == "VITAL_TYPE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_VITAL_SIGNS") & (df.COLUMN == "VITAL_VALUE"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_VITAL_SIGNS") & (df.COLUMN == "VITAL_UNIT"), "DTYPE"] = 'str'

#下面这个没有进行标准化
df.loc[(df.TABLE == "TRF_LAB_BLD_TYPE") & (df.COLUMN == "BLD_GROUP_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_LAB_BLD_TYPE") & (df.COLUMN == "RH_D"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_LAB_DIR_ANT") & (df.COLUMN == "RESULT"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_MED_REC") & (df.COLUMN == "ODER_DTIME") , "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_MED_REC") & (df.COLUMN == "DRUG_TYPE") , "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_MED_REC") & (df.COLUMN == "DRUG_NAME") , "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_MED_REC") & (df.COLUMN == "DOSE_NUM") , "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_MED_REC") & (df.COLUMN == "DOSE_UNIT") , "DTYPE"] = 'str'

df.loc[(df.TABLE == "TRF_LAB_ANT_SCR") & (df.COLUMN == "RESULT"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_LAB_ANT_SCR") & (df.COLUMN == "RESULT_I"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_LAB_ANT_SCR") & (df.COLUMN == "RESULT_II"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_LAB_ANT_SCR") & (df.COLUMN == "RESULT_III"), "DTYPE"] = 'str'

df.loc[(df.TABLE == "TRF_MRM_FEE") & (df.COLUMN == "MRMS_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_MRM_FEE") & (df.COLUMN == "FEE_TOTAL"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_MRM_FEE") & (df.COLUMN == "FEE_OP"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_MRM_FEE") & (df.COLUMN == "FEE_BLOOD"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_MRM_FEE") & (df.COLUMN == "FEE_OTHER"), "DTYPE"] = 'float32'

df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "INHOS_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTHOS_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "INHOS_DAYS"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "ICU_DAYS"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTHOS_DEPT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTHOS_WARD_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTHOS_BED_NO"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "INHOS_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "INHOS_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTH_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTH_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "DIRECTOR_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "DIRECTOR_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "TREATMENT_SCHEDULE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "TREATMENT_RECORD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTHOS_CONDITION"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTH_ORDER"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTH_RESULT_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTH_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "OUTH_WAY"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "FEE_TOTAL"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "FEE_OP"), "DTYPE"] = 'float32'
df.loc[(df.TABLE == "TRF_OUT_HOS_INFO") & (df.COLUMN == "FEE_BLOOD"), "DTYPE"] = 'float32'
df.loc[(df.COLUMN == "CHIEF_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "CHIEF_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "CHARGE_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "CHARGE_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "RESIDENT_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "RESIDENT_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "RESP_NURSE_ID"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "RESP_NURSE_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_WARD_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_DEPT_ROOM"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_BED_NO"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "PRE_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "PRE_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_WARD_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_WARD_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "REV_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "REV_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_SOURCE"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "INHOS_CIRCS_CODE"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "NURSING_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "DIRECTOR_ID"), "DTYPE"] = 'str'
df.loc[(df.COLUMN == "DIRECTOR_NAME"), "DTYPE"] = 'str'

df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_APPLY_NO"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_APPLY_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "FEE_BLOOD"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_APPLY_DEPT_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_APPLY_DEPT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "EMER_FLAG"), "DTYPE"] = 'int32'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_TYPE_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_TYPE_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "PRE_DIAG_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "PRE_DIAG_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_DTIME"), "DTYPE"] = 'tstr'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "PART_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "PART_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_DEPT_CODE"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_DEPT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_LEVEL"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_APPLY_DOCT_ID"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "OP_APPLY_DOCT_NAME"), "DTYPE"] = 'str'
df.loc[(df.TABLE == "TRF_OP_APPLY_INFO") & (df.COLUMN == "ANES_WAY_CODE"), "DTYPE"] = 'str'

df.loc[(df.COLUMN == "APPLY_DEP"), "DTYPE"] = 'str'

for indexs in df.index:
    a = df.loc[indexs].values[0]
    if a.startswith('LAB_'):
        df.loc[indexs]['DTYPE']='float32'

for target in ['PATIENT_ID','OUTP_ID','INP_ID','INHOS_TIMES','HOS_CODE','CREATE_USER','UPDATE_USER','ID',\
               'APPLY_NO','REPORT_NO','BLD_NO','SEND_NO']:
    df.loc[df["COLUMN"] == target, "DTYPE"] = 'str'
    
for target in ['CREATE_TIME','UPDATE_TIME']:
    df.loc[df["COLUMN"] == target, "DTYPE"] = 'tstamp'
    
for target in ['DATA_DTIME','REPORT_DTIME','APPLY_DTIME','GET_DTIME','SEND_DTIME','TEST_DTIME']:
    df.loc[df["COLUMN"] == target, "DTYPE"] = 'tstr'
    

df.to_csv('./target/trans_meta_301.csv',index=False, sep=',')