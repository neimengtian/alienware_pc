import pandas as pd
import numpy as np
import datetime
def dump_feas_description(data, prefix_name):
    '''
    @data: original data with dataframe type
    @prefix_name: prefix of dump csv file
    '''
    ecldata=data.copy()
    #对字符变量，空格替换为nan
    for f in ecldata.columns:
        if ecldata[f].dtype=='O':
            ecldata[f] = [np.nan if x == '' else x for x in ecldata[f]]
    #删除全为nan的列
    ecldata=ecldata.dropna(how='all', axis=1)
    ecl=pd.DataFrame(columns=['变量类型', '自变量分组', '变量名', '取值范围', 'DP缺失比例'])
    target='TRANS_RBC'
    cols=[target]
    for f in ecldata.columns:
        if f != target:
            cols.append(f)
    ecl['变量名'] = cols
    ecl['缺失比例'] = [np.round(np.sum(pd.isnull(ecldata[x])==True)/len(ecldata),2) for x in cols]
    drnge=[]
    for x in cols:
        #找到一个不为空的实例
        v=ecldata[x]
        v=v[pd.isnull(v)==False].reset_index(drop=True)    
        if isinstance(v[0], datetime.datetime):
            rng='起止时间：%s~%s'%(min(ecldata[x]).date(),max(ecldata[x]).date())
        elif ecldata[x].dtype==np.float:
            q001=ecldata[x].quantile(0.001)
            q999=ecldata[x].quantile(0.999)        
            c1=np.sum(ecldata[x]<q001)
            c2=np.sum(ecldata[x]>q999)

            rng='%4.2f ~ %4.2f, median:%4.2f, mean:%4.2f, 分位数[0.001,0.999]:[%4.2f,%4.2f], outlier count[%d, %d] '%(np.min(ecldata[x]), np.max(ecldata[x]), 
                                                            ecldata[x].quantile(0.5), np.mean(ecldata[x]),q001,q999,c1,c2)

        elif ecldata[x].dtype==np.int:
            rng='%d ~ %d,中位数:%d'%(np.min(ecldata[x]), np.max(ecldata[x]), np.mean(ecldata[x]))
        else:        
            vc=ecldata[x].value_counts()
            vname=vc.index.tolist()[0]
            vvalue=vc[vname]
            if vname=='':
                vname='数据为空'
            rng='共%d个不同取值,其中"%s"最多,有%d个'%(pd.Series.nunique(ecldata[x]), vname, vvalue)
        drnge.append(rng)               

    ecl['取值范围'] = drnge
    ecl.loc[0,'变量类型']='因变量'
    ecl.loc[1,'变量类型']='自变量'

    #merge with detail description
    temp=pd.read_excel('丹桥DP各字段解释.xlsx')
    temp=temp.rename(columns={'字段名称':'变量名'})    
    ecl = temp.merge(ecl, on='变量名', how='left')
    #save to csv and excel
    ecl.to_csv("%sdesc.csv"%(prefix_name),encoding="gbk")
    print('success')
    # excel_writer = StyleFrame.ExcelWriter("%sdesc.xlsx"%(prefix_name))
    # sf = StyleFrame(ecl)
    # sf.to_excel(excel_writer=excel_writer, row_to_add_filters=None, columns_and_rows_to_freeze='B2')
    # excel_writer.save()
    
    
from sklearn.externals import joblib
#data = joblib.load('%s/ai/ai_201601_to_201812.pkl'%('/dptrain'))
data = joblib.load('13_to_17_dp_plus_301loss.pkl')
dump_feas_description(data, 'original')    