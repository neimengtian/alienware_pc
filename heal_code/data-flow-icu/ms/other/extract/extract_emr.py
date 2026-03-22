import pandas as pd
import re
from loguru import logger
import math
import numpy as np
from lxml import etree
from sqlalchemy import create_engine
from sqlalchemy.types import NVARCHAR,Integer,Float,DateTime
import time, datetime
import arrow
import gc
import sys
import click


# env = 'test'
env = 'prod'
GLB_IN_HOS_INFO_NAME = 'glb_in_hos_info_test' if env == 'test' else 'glb_in_hos_info'
GLB_OP_INFO_NAME = 'glb_op_info_test' if env == 'test' else 'glb_op_info'
ICU_INOUT_INFO_NAME = 'icu_inout_info_test' if env == 'test' else 'icu_inout_info'


## db config info
ip = '172.31.219.30'
url_mysql = f"mysql+mysqldb://root:bigdata@{ip}:3308/persistence?charset=utf8"
# ip = '192.168.1.206'
# url_mysql = f"mysql+mysqldb://root:bigdata@{ip}:3310/persistence?charset=utf8"

#定时任务执行时间间隔（4h）
interval_time = 4*3600

################ 手术提取模板
# 手术正则内容
op_pre_diag_name_reg_list = ['术前诊断：(.*?)术后诊断']
op_after_diag_name_reg_list = ['术后诊断：(.*?)手术名称']
# op_begin_dtime_reg_list = ['手术开始时间：(.*?)手术结束时间','手术开始时间:(.*?)手术结束时间','手术开始时间(.*?)手术结束时间','手术开始时间：(.*?)手术结束间']
# op_end_dtime_reg_list = ['手术结束时间：(.*?)术前诊断','手术结束间(.*?)术前诊断','手术结束时间(.*?)术前诊断']
# op_name_reg_list = ['手术名称：(.*?)手术人员','手术名称：(.*?)手术人 员','手术名称:(.*?)手术人员','手术名称：(.*?)术人员']
op_begin_dtime_reg_list = ['手术开始时间:*：*:*：*(.*?)手术结束时*间']
op_end_dtime_reg_list = ['手术结束时*间:*：*:*：*(.*?)术前诊断']
op_name_reg_list = ['手术名称:*：*:*：*(.*?)手*术人\s*员']
# ICU名称
icu_dept_name = ['综合ICU', '滨江综合ICU','滨江ICU','GICU']
# 手术时间格式
op_time_src_format_list = ['%Y年%m月%d日 %H时%M分','%Y-%m-%d %H:%M','%Y-%m-%d %H','%Y-%m-%d,%H:%M','%Y年%m月%d日 %H时','%Y年%m月%d日%H时%M分','%Y-%m-%d', '%Y年%m月%d日%H:%M','%Y-%m-%d,%H: %M', '%Y年%m月%d日 %H时%M', '%Y年%m月%d日%H时%M', '%Y/%m/%d %H:%M','%Y-%m-%d %H: %M','%Y年%m月%d日 %H: %M', '%Y-%m-%d，%H:%M', '%Y-%m-%d %H: %M','%Y.%m.%d %H:%M','%Y-%m-%d %H：%M', '%Y.%m.%d %H：%M', '%Y/%m/%d,%H:%M', '%Y年%m月%d日%H:%M:%S','%Y年%m月%d日 %H时%M分，','%Y-%m-%d %H:%M:%S','%Y年%m月%d日 %H:%M', '%Y-%m-%d，%H：%M', '%Y-%m-%d,%H：%M', '%Y.%m.%d，%H:%M']

# 入院正则内容
inhos_diag_name_reg_list = ['初步诊断\(Diagnosis\):*：*:*：*(.*?)$']

## 日志配置
logger.add('parse_emr_{time}.log', rotation="500 MB")


def clean_data(data_str):
    '''
        清洗换行
    '''
    if data_str is None:
        return None
    
#     pattern = re.compile(r"(\r)*\n|\s*")
    pattern = re.compile(r"(\r)*\n")
    data_str = pattern.sub("", data_str)
    return data_str


def get_first_element_content(elements):
    if len(elements) < 1:
        return None
    result = elements[0].text
    return clean_data(result)

    
def extract_ParaGraph_content(element):  
    child_elements = element.xpath('child::*')
    if len(child_elements) < 1:
        return element.text

    result = []
    for child_element in child_elements:
        if child_element.tag == 'ComplexElement':
            sub_result = child_element.xpath('@Text')
            result += sub_result
        elif child_element.tag == 'Text' or child_element.tag == 'BasicElement':
            result.append(child_element.text)
            
    result = list(filter(None, result))
    total_result = ''.join(result)
    return clean_data(total_result)

'''
2016-12-26T14:41:50.000000 -> 2016-12-26 14:41:50
'''
def format_datetime(date_str):
    return date_str.replace('T',' ').replace('.000000','')

def format_date(datetime_str,src_format='%Y-%m-%d %H:%M:%S', target_format='%Y-%m-%d'):
    if pd.notna(datetime_str):
        result = None
        try:
            # 转为数组
            timeArray = time.strptime(datetime_str, src_format)
            # 转为其它显示格式
            result = time.strftime(target_format, timeArray)
        except:
            result = None
        return result
    
    return datetime_str


def format_date_list(datetime_str,src_format_list=['%Y-%m-%d %H:%M:%S'], target_format='%Y-%m-%d %H:%M:%S'):
    if datetime_str is None:
        return datetime_str
    
    result = None
    for src_format in src_format_list:
        result = format_date(datetime_str,src_format,target_format)
        if result is not None:
            break
    
    if result is None:
        logger.warning(f'未识别的时间格式：{datetime_str}************{src_format_list}')
    
    return result
    

def match_year(x):
    try:
        year = int(x.days / 365)
    except:
        year = np.nan
    return year


def match_reg(x,reg_exp):
    result = re.findall(r'{}'.format(reg_exp),x)
    if len(result) > 0:
        return result[0].strip()
    return None


def match_reg_list(x,reg_exp_list):
    if x is None:
        return x
    
    result = None
    for reg_exp in reg_exp_list:
        result = match_reg(x,reg_exp)
        if result is not None:
            break
    
    if result is None:
        logger.warning(f'未识别的正则内容：{x}-------{reg_exp_list}')
            
    return result
            
    
def fetch_data(url_mysql,sql):
    '''
        读取数据
    '''
    engine = create_engine(url_mysql)
    conn = engine.connect()
    df = pd.read_sql(sql, conn)
    conn.close()
    engine.dispose()
    return df


def fetch_emr(url_mysql,start_dtime,end_dtime,doctitle_keyword,isIcuTable=False):
    '''
        读取电子病历数据
    '''
    table = 'glb_emr_set'
    cols = 'PATIENT_ID,DOCTITLE,DOCUMENT'
    if isIcuTable:
        cols = cols + ',INP_ID'
    time_col = 'UPDATE_TIME'
    sql = f"select {cols} from {table} where {time_col} >= '{start_dtime}' and {time_col} < '{end_dtime}' and DOCTITLE like '%%%%{doctitle_keyword}%%%%'"
    return fetch_data(url_mysql,sql)


def parse_emr_inhos(DOCUMENT):
    result = {}
    root = etree.XML(DOCUMENT)
    
    result['INHOS_TIMES'] = '1'
    elements = root.xpath("./DocHeader/VisitInfo/VisitID")
    result['INP_ID'] = get_first_element_content(elements)
    
    ## 患者信息
    # 姓名
    elements = root.xpath("./DocHeader/PatientInfo/PatientName")
    result['NAME'] = get_first_element_content(elements)
    
    # 性别
    elements = root.xpath("./DocHeader/PatientInfo/GenderCode")
    result['SEX_CODE'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/PatientInfo/Gender")
    result['SEX_NAME'] = get_first_element_content(elements)
    
    # 生日
    elements = root.xpath("./DocHeader/PatientInfo/BirthTime")
    result['BIRTH_DATE'] = format_date(format_datetime(get_first_element_content(elements)))
    
    # 年龄
    dt_now = arrow.now().date()
    result['AGE'] = match_year(dt_now - arrow.get(result['BIRTH_DATE']).date())

    # 婚姻
    elements = root.xpath("./DocHeader/PatientInfo/MaritalCode")
    result['MARRIAGE_CODE'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/PatientInfo/Marital")
    result['MARRIAGE_NAME'] = get_first_element_content(elements)
    # 职业
    elements = root.xpath("./DocHeader/PatientInfo/OccupationCode")
    result['OCCUP_CODE'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/PatientInfo/OccupationCode")
    result['OCCUP_NAME'] = get_first_element_content(elements)
    # 民族
    elements = root.xpath("./DocHeader/PatientInfo/RaceCode")
    NATIONALITY_CODE = get_first_element_content(elements)
    if NATIONALITY_CODE is not None:
        NATIONALITY_CODE = NATIONALITY_CODE.zfill(2)
    result['NATIONALITY_CODE'] = NATIONALITY_CODE
    elements = root.xpath("./DocHeader/PatientInfo/RaceName")
    result['NATIONALITY_NAME'] = get_first_element_content(elements)
     
    ## 入院信息
    # 入院时间
    elements = root.xpath("./DocHeader/VisitInfo/VisitTime")
    result['INHOS_DTIME'] = format_datetime(get_first_element_content(elements))
    # 科室编码、科室名称
    elements = root.xpath("./DocHeader/VisitInfo/DeptCode")
    result['INHOS_DEPT_CODE'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/VisitInfo/DeptName")
    result['INHOS_DEPT_NAME'] = get_first_element_content(elements)
    
    # 入院诊断
    elements = root.xpath("./DocBody/ParaGraph/BasicElement[@ID='1000001594' and @AliasName='入院诊断']")
    INHOS_DIAG_NAME = get_first_element_content(elements)
    if INHOS_DIAG_NAME is None or INHOS_DIAG_NAME == '':
        elements = root.findall("./DocBody/ParaGraph[@ParaGraphID='76']")
        if len(elements)>0:
            diagnose_content = extract_ParaGraph_content(elements[0])
            INHOS_DIAG_NAME = match_reg_list(diagnose_content,inhos_diag_name_reg_list)
    if INHOS_DIAG_NAME is None or INHOS_DIAG_NAME == '':
        elements = root.findall("./DocBody/ParaGraph[@ParaGraphID='74']")
        if len(elements)>0:
            diagnose_content = extract_ParaGraph_content(elements[0])
            INHOS_DIAG_NAME = match_reg_list(diagnose_content,inhos_diag_name_reg_list)
    result['INHOS_DIAG_NAME'] = INHOS_DIAG_NAME
    
    return pd.Series(result)

def parse_emr_op(DOCUMENT):
    result = {}
    root = etree.XML(DOCUMENT)
    
    result['INHOS_TIMES'] = '1'
    elements = root.xpath("./DocHeader/VisitInfo/VisitID")
    result['INP_ID'] = get_first_element_content(elements)
    
    #科室信息+医生信息 
    elements = root.xpath("./DocHeader/AuthorInfo/CreatorDeptCode")
    result['OP_DEPT_CODE'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/AuthorInfo/CreatorDeptName")
    result['OP_DEPT_NAME'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/AuthorInfo/CreatorName")
    result['OP_DOCT_NAME'] = get_first_element_content(elements)
    elements = root.xpath("./DocHeader/AuthorInfo/CreatorID")
    result['OP_DOCT_ID'] = get_first_element_content(elements)
    
    # 术前诊断、术后诊断、手术名称、手术经过、手术时间
    elements = root.findall("./DocBody/ParaGraph")
    op_content = extract_ParaGraph_content(elements[0])
    if len(elements)>1:
        op_detail_info = extract_ParaGraph_content(elements[1])
    else:
        op_detail_info = ''
    
    PRE_DIAG_NAME = match_reg_list(op_content,op_pre_diag_name_reg_list)
    result['PRE_DIAG_NAME'] = PRE_DIAG_NAME
    
    AFTER_DIAG_NAME = match_reg_list(op_content,op_after_diag_name_reg_list)
    result['AFTER_DIAG_NAME'] = AFTER_DIAG_NAME
    
    OP_NAME = match_reg_list(op_content,op_name_reg_list)
    result['OP_NAME'] = OP_NAME
    
    #手术开始时间、结束时间    
    OP_BEGIN_DTIME_str = match_reg_list(op_content,op_begin_dtime_reg_list)
    OP_BEGIN_DTIME = format_date_list(OP_BEGIN_DTIME_str,src_format_list=op_time_src_format_list)
    result['OP_DTIME'] = OP_BEGIN_DTIME
    result['OP_BEGIN_DTIME'] = OP_BEGIN_DTIME
    
    OP_END_DTIME_str = match_reg_list(op_content,op_end_dtime_reg_list)
    OP_END_DTIME = format_date_list(OP_END_DTIME_str,src_format_list=op_time_src_format_list)
    result['OP_END_DTIME'] = OP_END_DTIME
    
     
    OP_DETAIL = match_reg_list(op_detail_info,['(.*?)主刀医师签名'])
    result['OP_DETAIL'] = OP_DETAIL
     
    # 麻醉人员
    elements = root.xpath(".//BasicElement[@ID='1000000974' and @AliasName='手术记录-麻醉人员']")
    OP_ANES_DOCT_NAME = get_first_element_content(elements)
    result['OP_ANES_DOCT_NAME'] = OP_ANES_DOCT_NAME
    
    # 麻醉方式
    elements = root.xpath(".//BasicElement[@ID='1000000974' and @AliasName='手术记录-麻醉方式']")
    ANES_WAY_NAME = get_first_element_content(elements)
    result['ANES_WAY_NAME'] = ANES_WAY_NAME

    return pd.Series(result)

def parse_emr_outhos_time(DOCUMENT):
    result = {}
    root = etree.XML(DOCUMENT)
    # OUT_ICU_DATETIME
    elements = root.xpath("./DocBody/ParaGraph/BasicElement[@AliasCode='输入框_1' and @ID='2065792509']")
    elements = get_first_element_content(elements)
    if pd.isna(elements):
        elements = root.xpath("./DocBody/ParaGraph/BasicElement[@AliasCode='输入框_2' and @ID='2065792509']")
        elements = get_first_element_content(elements)
    result['OUT_ICU_DATETIME'] = format_date_list(elements,src_format_list=op_time_src_format_list)
    
    # DEPT_NAME_TO
    out_elements = root.xpath("./DocBody/ParaGraph/BasicElement[@AliasName='转科记录-转出科室输入框' and @AliasCode='转出科室输入框_2' and @ID='1000001346']")
    out_elements = get_first_element_content(out_elements)
    
    in_elements = root.xpath("./DocBody/ParaGraph/BasicElement[@AliasName='转入科室输入框' and @AliasCode='转入科室输入框_1' and @ID='1000001347']")
    in_elements = get_first_element_content(in_elements)
    
    if (out_elements in icu_dept_name) and (in_elements not in icu_dept_name):
        result['DEPT_NAME_TO'] = in_elements
    else:
        result['DEPT_NAME_TO'] = None
    return pd.Series(result)

def fetch_biz_data_by_bid(url_mysql,table,bid_tuple, isIcuTable=False):
    '''
        解决插入更新问题
    '''
    cols = 'ID,BID'
    if isIcuTable:
        cols = 'ID,INP_ID,IN_ICU_DATETIME'
    if bid_tuple is None or len(bid_tuple)==0:
        # return pd.DataFrame(columns=['ID','BID'])
        sql = f"select {cols} from {table} limit 1"
    else:      
        if len(bid_tuple)==1:
            bid_tuple = "('" + bid_tuple[0] + "')"
        sql = f"select {cols} from {table} where BID in {bid_tuple}"
        if isIcuTable:
            sql = f"select {cols} from {table} where INP_ID in {bid_tuple}"
    df_bid = fetch_data(url_mysql,sql)
    if not isIcuTable:
        df_bid.drop_duplicates(subset=['BID'],inplace=True)
    return df_bid
        
def save_to_sql(url, df, tablename):
    '''
    将数据存入数据库中,基于ID做更新，需要在入库前根据BID做关联，ID为空insert，ID不为空update
    Store the data in the database
    '''
    df = df.replace({np.NaN:None})
    #df = df.replace({np.datetime64('NaT'):None})
    df = df.astype(object)
    
    new_df = df.copy()
    total_count = new_df.shape[0]
    if (int(total_count) % 500) == 0:
        n = (int(total_count) // 500)
    else:
        n = (int(total_count) // 500) + 1
    m = 1
    while m <= n:
        sub_df = new_df.iloc[((m - 1) * 500):(m * 500)]
        cols = new_df.columns.tolist()
        cols_name = ','.join(cols)
        wld = '%s'
        #wld = '?'
        wld_card = ','.join([wld] * len(cols))
        upsert_sql = f"insert into {tablename} ({cols_name}) values ({wld_card}) on duplicate key update "
        for col in cols[:-1]:
            upsert_sql += f'{col} = values({col}),'
        upsert_sql += f'{cols[-1]} = values({cols[-1]});'
        
        data_list = [None] * len(cols)
        blocks = sub_df._data.blocks
        for i in range(len(blocks)):
            b = blocks[i]
            if b.is_datetime:
                # convert to microsecond resolution so this yields
                # datetime.datetime
                d = b.values.astype('M8[us]').astype(object)
            else:
                d = np.array(b.get_values(), dtype=object)
            for col_loc, col in zip(b.mgr_locs, d):
                data_list[col_loc] = col
        chunk_iter = zip(*[arr for arr in data_list])
        list_data = list(chunk_iter)
        engine = create_engine(url)
        num = 0
      
        while num <= 50:
            try:
#                 logger.info(upsert_sql)
                logger.info(f"save the 【{m}】 part datas to table:【{tablename}】")
                engine.execute(upsert_sql,list_data)
                break
            except Exception as e:
                logger.error('Error,',e)
                num += 1
        
        engine.dispose()
        gc.collect()
        m += 1
        
def extract_emr_to_biz_table(start_dtime,end_dtime):
    #入院记录
    try:
        df_emr_inhos = fetch_emr(url_mysql,start_dtime,end_dtime,'入院记录') 
        logger.info(f'process emr inhos info, start_dtime = {start_dtime}, end_dtime = {end_dtime}, length = {len(df_emr_inhos)}....')
        if not df_emr_inhos.empty:
            df_p_inhos = df_emr_inhos['DOCUMENT'].apply(parse_emr_inhos)
            df_inhos = df_emr_inhos.merge(df_p_inhos, left_index=True, right_index=True)
            df_inhos.drop(columns=['DOCTITLE','DOCUMENT'],inplace = True)
            df_inhos['BID'] = df_inhos['PATIENT_ID']+'_'+df_inhos['INHOS_DTIME']

            df_inhos['BID'] = df_inhos['BID'].fillna('')
            bid_tuple = tuple(df_inhos['BID'].tolist())
            df_bid = fetch_biz_data_by_bid(url_mysql, GLB_IN_HOS_INFO_NAME,bid_tuple)
            df_inhos = pd.merge(df_inhos,df_bid,on=['BID'],how='left')
            save_to_sql(url_mysql, df_inhos, GLB_IN_HOS_INFO_NAME)
    except Exception as e:
        logger.error(f'process emr inhos info Exception, start_dtime = {start_dtime}, end_dtime = {end_dtime}, ',e) 
    
    #手术记录
    try:
        df_emr_op = fetch_emr(url_mysql,start_dtime,end_dtime,'手术记录')   
        logger.info(f'process emr op info, start_dtime = {start_dtime}, end_dtime = {end_dtime}, length = {len(df_emr_op)}....')
        if not df_emr_op.empty:
            df_p_op = df_emr_op['DOCUMENT'].apply(parse_emr_op)
            df_op = df_emr_op.merge(df_p_op, left_index=True, right_index=True)
            df_op.drop(columns=['DOCTITLE','DOCUMENT'],inplace = True)
            df_op['BID'] = df_op['PATIENT_ID']+'_'+df_op['OP_DTIME']

            df_op['BID'] = df_op['BID'].fillna('')
            bid_tuple = tuple(df_op['BID'].tolist())
            df_bid = fetch_biz_data_by_bid(url_mysql, GLB_OP_INFO_NAME,bid_tuple)
            df_op = pd.merge(df_op,df_bid,on=['BID'],how='left')
            # 因字段要求非空
            df_op['OP_DTIME'] = df_op['OP_DTIME'].fillna('')
            df_op['OP_NAME'] = df_op['OP_NAME'].fillna('')
            df_op['DATA_DTIME'] = df_op['OP_DTIME']
            save_to_sql(url_mysql, df_op, GLB_OP_INFO_NAME)
    except Exception as e:
        logger.error(f'process emr op info Exception, start_dtime = {start_dtime}, end_dtime = {end_dtime}, ',e)  
    # ICU出入表 
    try:
        df_trans_dept = fetch_emr(url_mysql,start_dtime, end_dtime, '转科记录', isIcuTable=True)
        logger.info(f'process emr icu info, start_dtime = {start_dtime}, end_dtime = {end_dtime}, length = {len(df_trans_dept)}....')
        if not df_trans_dept.empty:
            df_outhos = df_trans_dept['DOCUMENT'].apply(parse_emr_outhos_time)
            df_outhos = df_trans_dept.merge(df_outhos, left_index=True, right_index=True)
            df_outhos.drop(columns=['DOCTITLE','DOCUMENT'],inplace = True)
            df_outhos = df_outhos[df_outhos['DEPT_NAME_TO'].notna()]
            bid_tuple = tuple(df_outhos['INP_ID'].tolist())
            df_bid = fetch_biz_data_by_bid(url_mysql, ICU_INOUT_INFO_NAME,bid_tuple, isIcuTable=True)
            df_outhos = pd.merge(df_outhos,df_bid,on=['INP_ID'],how='inner')
            df_outhos = df_outhos[df_outhos['IN_ICU_DATETIME'] < df_outhos['OUT_ICU_DATETIME']]
            df_outhos.sort_values(['INP_ID','IN_ICU_DATETIME','OUT_ICU_DATETIME'],ascending=True).groupby(['INP_ID','IN_ICU_DATETIME']).head(1).reset_index()
            df_outhos['DATA_DTIME'] = df_outhos['IN_ICU_DATETIME']
            df_outhos['INHOS_TIMES'] = 1
            save_to_sql(url_mysql, df_outhos, ICU_INOUT_INFO_NAME)
    except Exception as e:
        logger.error(f'process emr icu info Exception, start_dtime = {start_dtime}, end_dtime = {end_dtime}, ',e) 



@click.group()
def cli():
    pass    

        
@cli.command()        
def timer():  
    ''''' 
    每 interval_time 秒执行一次 
    '''  
    while True:      
        end_dtime = arrow.now()
        end_dtime_str = end_dtime.format('YYYY-MM-DD HH:mm:ss')
        start_dtime_str = end_dtime.shift(days=-1).format('YYYY-MM-DD HH:mm:ss')
        
        logger.info(f'extract_emr_to_biz_table start, start_dtime = {start_dtime_str}, end_dtime = {end_dtime_str} ')
        process_start_time = arrow.utcnow().timestamp
        
        extract_emr_to_biz_table(start_dtime_str,end_dtime_str)  # 此处为要执行的任务    
        
        process_end_time = arrow.utcnow().timestamp
        process_time = process_end_time-process_start_time
        logger.info(f'extract_emr_to_biz_table end, process time: {process_time} s')  
        
        time.sleep(interval_time)        

        
if __name__ == '__main__':
    cli()
