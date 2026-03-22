# 查看申发血表和手术表匹配度，查看有手术发血但没手术的情况
# 基础数据表：P1表

from sklearn.externals import joblib
import pandas as pd
import sys
import os
sys.path.append(os.getcwd()+'/tools/')
import do_db as db_func

def check_dp_op(begin_time, end_time, dp_path, out_path, debug=False):
    # 读发血表
    sql = "select PATIENT_ID,INHOS_TIMES,APPLY_NO,BLD_UNIT,DATA_DTIME from TRF_BLD_SEND_REC \
          where BLD_TYPE_NAME like '%%红细胞%%' and DATA_DTIME>='{}' and DATA_DTIME<='{}'".format(begin_time, end_time)
    send_data = db_func.read_table_from_db('persistence_raw', sql)
    print("发血表", len(send_data))

    # 读申血主表
    sql = "select PATIENT_ID,INHOS_TIMES,APPLY_NO,APPLY_DEP_NAME,PURPOSE,INP_ID,OP_NAME from TRF_BLD_APP_REC \
          where ESTIMATED_DTIME>='{}' and ESTIMATED_DTIME<='{}'".format(begin_time, end_time)
    app_data = db_func.read_table_from_db('persistence_raw', sql)
    print("申血表", len(app_data))

    data = pd.merge(app_data, send_data, on=['APPLY_NO','PATIENT_ID','INHOS_TIMES'], how='inner')
    print("申发血表聚合后", len(data))
    print(data['PURPOSE'].value_counts())

    df = data[(data['PURPOSE']=='术前备血') | (data['PURPOSE']=='术中输血')]
    print("手术用血", len(df))
    df = df.drop_duplicates(['PATIENT_ID','INHOS_TIMES']) #,'APPLY_NO']) # 按入院人次统计手术量
    print("有手术的住院次数（不计一次入院多次手术）", len(df))
    duration = (pd.to_datetime(end_time) - pd.to_datetime(begin_time)).days
    print("时间跨度", duration)
    print("日均台数", len(df)/duration)
    print("工作日日均台数", len(df)/duration*365/250)
    if debug:
        print(df['APPLY_DEP_NAME'].value_counts())

    # 读DP数据
    all_data = joblib.load(dp_path)
    send_tmp = all_data[all_data['TRANS_RBC'] > 0]
    send_tmp = send_tmp[(send_tmp['OP_BEGIN_DTIME']>pd.to_datetime(begin_time)) & (send_tmp['OP_BEGIN_DTIME']<pd.to_datetime(end_time))]
    print("丹桥统计用血手术", len(send_tmp))
    if debug:
        print(send_tmp['DEPT_NAME'].value_counts())

    # DP中缺失数据导出文件
    arr = []
    dp_data = all_data[(all_data['OP_BEGIN_DTIME'] >= pd.to_datetime(BEGIN_TIME)) & (all_data['OP_END_DTIME'] <= pd.to_datetime(end_time))]
    for idx,item in df.iterrows():
        tmp = dp_data[(dp_data['PATIENT_ID'] == item['PATIENT_ID']) & (dp_data['INHOS_TIMES'] == item['INHOS_TIMES'])]
        if len(tmp) == 0: # 找不到DP中对应手术
            dic = {}
            dic['PATIENT_ID'] = item['PATIENT_ID']
            dic['INHOS_TIMES'] = item['INHOS_TIMES']
            dic['INP_ID'] = item['INP_ID']
            dic['OP_NAME'] = item['OP_NAME']
            arr.append(dic)
    tmp = pd.DataFrame(arr)
    print('手术发血条数',len(df),'找不到DP对应手术', len(tmp))
    tmp.to_csv(out_path, index=False)

if __name__ == '__main__':
    check_dp_op('2018-01-01', '2018-12-31', '../merge/ai_201401_to_201812.pkl', 'loss.csv')