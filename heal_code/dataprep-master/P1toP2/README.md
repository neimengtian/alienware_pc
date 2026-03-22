#P1 to P2 codes readme
Healscitech data preparation
# P1 to P2 code
  最新 P1 to P2 code  
## P1_to_P2.py  代码主函数,其中为检验明细表及其余表的转换逻辑
## get_datas.py  全部读取数据相关函数,包括字典表,配置表,主从表,其余表等表数据的读取
## processing_values.py  全部数据处理相关函数,包括列转行,单位标准化,强类型转换,时间拆分,主表检验大项标记等
## connect_databases.py  全部数据库连接函数,用于创建各种数据库连接
## storage_datas.py  数据存储函数文件,包含数据的upsert函数
## persistence_01.sql  创建P2数据库表的建表语句
## insert_persistenct_01.sql  将配置数据插入P2库LOCALE_CONFIG表中
## persistence_raw_01.sql   创建P1数据库表的建表语句
## insert_persistence_raw_01.sql  将数据插入检验项目字典主表,检验大项字典表,强类型配置表中

#### 2019.07.01更新

1.get_datas.py

  更新读取规则,如下:
  
    a. 读取对应时间DATA_DTIME时间段的数据
    
    b. 取出数据的REPORT_NO,通过REPORT_NO读取检验明细表中的数据
    
    c. merge主从表数据
    
2.processing_values.py

  更新行转列过程:
  
    a. 在原有的基础上,index中删除DATA_DTIME,DATA_DTIME列不再参与行转列
    
    b. 将REPORT_DTIME的值传给DATA_DTIME

#### 2019.07.02更新

1.get_datas.py

  更新检验大项字典设置,读取后的格式为{'APP_LAB_BCM':('实验室检验生化表','BCM'),......}

2.processing_values.py

  根据字典变读取格式,更新检验大项拼接过程中,数据获取方式
  
3.insert_persistenct_01.sql

  补充检验大项标记需要的配置信息
 
#### 2019.07.05更新

1.storage_datas.py

  更新sql语句拼接方式,采用%s传参,预编译sql语句,避免发生sql注入异常,导致程序报错

2.persistence_raw_01.sql
  
  DICT_LAB_SUBJECT表中增加SUB_CODE字段用于存放公司定义的检验test_code

3.insert_persistence_raw_01.sql
  
  修改DICT_LAB_SUBJECT表的插入语句,增加公司定义的test_code值
 
4.get_datas.py

  修改检验主表检验大项标记字典获取方式
  
#### 2019.12.18更新

1.insert_persistence_01.sql
  
  根据优化后的P1转P2code,对配置表的配置信息进行重新制定
  
2.get_datas.py
  
  优化配置字典的生成过程
  优化检验明细表数据读取的过程
  增加将关键时间字段赋值给DATA_DTIME字段的过程
  
3.processing_values.py

  优化检验结果按照301医院单位转换过程
  优化检验主表大项标记过程
  增加数据清洗后,将空时间格式转换为None的过程
  增加不同时间模式的时间处理过程
  
4.P1_to_P2.py

  增加单独处理个别或某些表的过程
  增加按小时处理时数据量判断过程
    如果数据量过大,则会处理该时间范围内最小及最大的DATA_DTIME,然后按天的模式对该DATA_DTIME范围内的数据进行分批处理
