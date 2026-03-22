from sklearn.externals import joblib
import os
import pandas as pd
import warnings
warnings.filterwarnings("ignore")

MIN_DEPT_OP = 50 # 科室最小手术量，低于 MIN_DEPT_OP 的科室不做统计

#################################
# 统计手术概况

def check_op_detail(desc, df, days):
    print(desc)
    print("\t手术记录条数",len(df))
    print("\t日均手术",round(len(df)/days, 1))
    print("\t日均手术(不含节假日)",round(len(df)/days*365/250, 1))
    print("\t用血均值", round(df["TRANS_RBC"].mean(), 3))
    print("\t术前HB", round(df['BE_LAB_HB'].mean()))
    print("\t术后HB", round(df['AF_LAB_HB'].mean()))
    df['OP_LENGTH'] = df['OP_END_DTIME'] - df['OP_BEGIN_DTIME']
    df['OP_LENGTH_H'] = df['OP_LENGTH'].apply(lambda x: x.days * 24 + x.seconds / 3600)
    print("\t平均时长", round(df['OP_LENGTH_H'].mean(), 2))

def check_op(data):
    df = data[data['APPLY_HXB'] > 0]
    df_trans = data[data['TRANS_RBC']>0]
    days = len(df_trans.groupby('day'))
    print('数据起止时间')
    print("\t", data['OP_BEGIN_DTIME'].min(), data['OP_END_DTIME'].max())
    check_op_detail('全部实例', data, days)
    check_op_detail('申血实例', df, days)
    check_op_detail('用血数据', df_trans, days)

#################################
# 统计缺失数据

# 统计数值型缺失
def check_num(desc, key, df):
    tmp = df[df[key]>0]
    print("\t", desc, "非空", len(tmp), '比例',round(len(tmp)/len(df),3), 
          '非0均值', round(tmp[key].mean(), 2))
    
# 统计字符型缺失
def check_str(desc, key, df):
    tmp = df[df['OP_NAME'].notnull()]
    print("\t", desc, "非空", len(tmp), '比例',round(len(tmp)/len(df),3))

# 统计所有重要特征缺失
def check_loss_detail(desc, data):
    print(desc, '数据量', len(data))
    check_num("用血量", "TRANS_RBC",data)
    check_num("申血量", "APPLY_HXB",data)
    check_num("体重", "WEIGHT",data)
    check_num("身高", "HEIGHT",data)
    check_num("术前HB", "BE_LAB_HB",data)
    check_num("术后HB", "AF_LAB_HB",data)
    check_num("术前HCT", "BE_LAB_HCT",data)
    check_num("术后HCT", "AF_LAB_HCT",data)
    check_num("术前INR", "AF_LAB_INR",data)
    check_num("术前TBIL", "AF_LAB_TBIL",data)
    check_num("术前CR", "AF_LAB_CR",data)
    check_num("性别", "SEX_CODE",data)
    check_num("年龄", "AGE",data)
    check_str("手术名称", "OP_NAME",data)

def check_loss(data):
    df = data[data['APPLY_HXB']>0]
    df_trans = data[data['TRANS_RBC']>0]
    df_full = data[(data['BE_LAB_HB'].isnull() == False) 
             & (data['AF_LAB_HB'].isnull() == False) 
             & (data['BE_LAB_HCT'].isnull() == False) 
             & (data['AF_LAB_HCT'].isnull() == False) 
             & (data['AGE'].isnull() == False) 
             & (data['SEX_CODE'].isnull() == False) 
        ]
    df_full_trans = df_full[df_full['TRANS_RBC'] > 0]
    print('核心指标')
    print('\t', '术前HB缺失率', 1-len(data[data['BE_LAB_HB'] > 0])/len(data))
    print('\t', '术后HB缺失率',1-len(data[data['AF_LAB_HB'] > 0])/len(data))
    print('\t', '术前/术后HB缺失率', 1-len(data[(data['AF_LAB_HB'] > 0)&(data['BE_LAB_HB'] > 0)])/len(data))
    print('\t', '重要信息不缺失实例个数', len(df_full))
    print('\t', '重要信息不缺失输血实例个数', len(df_full_trans))
    print('具体缺失')
    check_loss_detail('全部数据', data)
    check_loss_detail('申血数据', df)
    check_loss_detail('用血数据', df_trans)

#################################
# 统计用血量
def count_trans(data):
    count = len(data[data['TRANS_RBC']==0])
    print("用血量统计")
    print("\t", '用血0袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>0)&(data['TRANS_RBC']<=2)])
    print("\t", '用血0-2袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>2)&(data['TRANS_RBC']<=4)])
    print("\t", '用血2-4袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>4)&(data['TRANS_RBC']<=6)])
    print("\t", '用血4-6袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>6)&(data['TRANS_RBC']<=10)])
    print("\t", '用血6-10袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>10)&(data['TRANS_RBC']<=20)])
    print("\t", '用血10-20袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>20)&(data['TRANS_RBC']<=50)])
    print("\t", '用血2-50袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>50)&(data['TRANS_RBC']<=100)])
    print("\t", '用血5-100袋', count, '占比', round(count/float(len(data)),3))
    count = len(data[(data['TRANS_RBC']>100)])
    print("\t", '用血100袋以上', count, '占比', round(count/float(len(data)),3))

#################################
# 科室分析
def calc_dept(data, min_op = MIN_DEPT_OP):
    df = data[data['APPLY_HXB'] > 0]
    df_trans = data[data['TRANS_RBC']>0]

    # 申血科室排序
    print("申血科室排序")
    for i in df['DEPT_NAME'].value_counts().items():
        if i[1] > 50: # 申血<50的不统计
            tmp = round(df[df['DEPT_NAME'] == i[0]]['APPLY_HXB'].mean(), 2)
            print("\t", i[0], '申血实例', i[1], '占比', round(i[1]/len(df), 3), '申血均值', tmp)

    # 用血科室排序
    print("用血科室排序")
    for i in df_trans['DEPT_NAME'].value_counts().items():
        if i[1] > 50: # 申血<50的不统计
            tmp = round(df[df['DEPT_NAME'] == i[0]]['TRANS_RBC'].mean(), 2)
            print("\t", i[0], '用血实例', i[1], '占比', round(i[1]/len(df), 3), '用血均值', tmp)

    grp = data.groupby('DEPT_NAME')
    arr = []
    for desc,item in grp:
        if len(item) >= min_op:
            dic = {}
            hb = round(item['AF_LAB_HB'].mean(), 2)
            tmp = item[item['TRANS_RBC'] > 0]
            tmp_hb = round(tmp['AF_LAB_HB'].mean(), 2)
            dic['科室'] = desc
            dic['术后HB均值'] = hb
            dic['输血术后HB均值'] = tmp_hb
            dic['手术台数'] = len(item)
            dic['输血手术台数'] = len(tmp)
            dic['输血手术比例'] = round(len(tmp)/float(len(item)),2)
            arr.append(dic)

    # 科室手术量/HB统计
    print("科室手术量/HB统计")
    tmp = pd.DataFrame(arr)
    tmp = tmp[['科室','手术台数','输血手术台数','输血手术比例','术后HB均值','输血术后HB均值']]
    tmp = tmp.sort_values(['输血手术比例'])
    print(tmp)
    return tmp

#################################
# 统计每天发血手术台数
def count_op_trans_by_day(df_trans):
    df_trans = data[data['TRANS_RBC']>0]
    grp = df_trans.groupby('day')
    print("数据跨度(天)", len(grp), '台')
    for desc,item in grp:
        print(desc, len(item))

if __name__ == '__main__':
    # 用于陕西数据问题，只考虑申血实例
    #dp_file = '../data/ai_201401_to_201812_add_rbc.pkl'
    dp_file = '../merge/ai_201401_to_201812.pkl'
    data = joblib.load(dp_file)
    data['day'] = data['OP_BEGIN_DTIME'].apply(lambda x: str(x)[:10])
    check_op(data)
    check_loss(data)    
    count_trans(data)
    calc_dept(data)
    #count_op_trans_by_day(df_trans) # 只在手术缺失是查看