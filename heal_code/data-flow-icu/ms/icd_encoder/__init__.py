import functools
import os
import sqlite3 as db
from loguru import logger 

@functools.lru_cache(maxsize=2^10)
def get_code_list(searchType):
    db_dir = '/data/CodeData.db'
    cx = db.connect(db_dir)
    cursor = cx.cursor()    
    cx.row_factory = db.Row
    if searchType == 0:
        cursor.execute("select * from opeCode")        
    else:
        cursor.execute("select * from disCode")
        
    #code_list是标准ICD手术名称或者疾病名称的分词结果
    codeList=cursor.fetchall()
    cursor.close()  
    return codeList

from icd_encoder.SearchCode.searchEngine import icd_adapter

@functools.lru_cache(maxsize=2^10)
def _loadjson():
    opeCodeIDFDict = icd_adapter.readJson('opeCodeIDFDict.json')
    disCodeIDFDict = icd_adapter.readJson('disCodeIDFDict.json')
    bodyDataDict = icd_adapter.readJson('bodyDataDict.json')
    opeLength = icd_adapter.readJson('opeLength.json')
    disLength = icd_adapter.readJson('disLength.json')
    return opeCodeIDFDict, disCodeIDFDict, bodyDataDict, opeLength, disLength

def get_icd9_code(op_name, icd_search_type, max_candidate_num, matchBody, score_thre, supportMethod ):
    opeCodeIDFDict, disCodeIDFDict, bodyDataDict, opeLength, disLength = _loadjson()
    param = {'opeIDF':opeCodeIDFDict, 'disIDF':disCodeIDFDict, 'body':bodyDataDict, 
            'opeLen':opeLength, 'disLen':disLength}   
   
    try:
        target_icd9 = icd_adapter.matchDataIDF_opt(op_name, icd_search_type, max_candidate_num,
                  matchBody, score_thre, param, supportMethod)
        icd9_code = target_icd9[0]['code']
    except:
        icd9_code = ''
        logger.warning(f'{icd9_code}')
    return icd9_code
