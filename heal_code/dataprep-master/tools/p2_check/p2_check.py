# coding: utf-8
import datetime
import os
import sys
import numpy as np
import pandas as pd
from sqlalchemy import create_engine

#获取数据所在的库的定义与访问
url_mysql = "mysql+mysqldb://root:bigdata@192.168.1.182:3306/persistence?charset=utf8"
#进行统计的样本数
count=10000
df_result=pd.DataFrame(columns=['表名','表','类别枚举','是否有重复','缺失率统计'])
check_list=pd.read_excel('p2_check.xlsx')
for n in range(0,len(check_list)):
    table_name=check_list.loc[n][0]
    table=check_list.loc[n][1]
    engine = create_engine(url_mysql, echo=False)
    conn = engine.connect()
    sql = "select * from {} limit {}".format(table,count)
    print(sql)
    df = pd.read_sql(sql, conn)
    
    #类别统计
    category_dict={} 
    if str(check_list.loc[n][2])!='nan':
        category_columns_list=check_list.loc[n][2].split(',')
        if category_columns_list[0]=='ALL':
            category_columns_list=df.columns
        for col in category_columns_list:
            category_dict[col]=df[[col]][col].value_counts().index.tolist()    
    else:
        category_dict=''              
            
            
    #是否有重复情况判断  
    is_repeat_dict={} 
    if str(check_list.loc[n][3])!='nan':
        is_repeat_columns_list=check_list.loc[n][3].split(',')
        if is_repeat_columns_list[0]=='ALL':
            is_repeat_columns_list=df.columns
        for col in is_repeat_columns_list:
            if len(df[[col]].loc[(df[[col]][col].notna())].drop_duplicates())==len(df[[col]].loc[(df[[col]][col].notna())]):
                is_repeat_dict[col]=0
            else:
                is_repeat_dict[col]=1
    else:
        is_repeat_dict=''            
    
    #缺失率统计
    loss_rate_dict={}
    if str(check_list.loc[n][4])!='nan':
        loss_rate_columns_list=check_list.loc[n][4].split(',')
        if loss_rate_columns_list[0]=='ALL':
            loss_rate_columns_list=df.columns
        for col in loss_rate_columns_list:
            loss_rate=(round((len(df[[col]].loc[(df[[col]][col].isna())])/count*100),2))
            #如果缺失率为0，该字段就不做输出展示
            if loss_rate !=0:
                loss_rate_dict[col]=loss_rate
        #缺失率降序排序,每个字段统计封装为元组
        loss_rate_dict=sorted(loss_rate_dict.items(), key=lambda d:d[1], reverse = True)
    else:
        loss_rate_dict=''
    
    new= pd.DataFrame({"表名":table_name,"表":table,"类别枚举":f'{category_dict}',"缺失率统计":f'{loss_rate_dict}',"是否有重复":f'{is_repeat_dict}'},index=["0"])
    df_result= df_result.append(new,ignore_index=True)
df_result[['表名','表','类别枚举','是否有重复','缺失率统计']].to_excel('p2_check_result.xlsx')
print('success')