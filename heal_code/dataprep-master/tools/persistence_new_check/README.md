# persistence检查工具说明

## 功能点说明
* 检查库表结构
* 检查表字段数据缺失率
* 检查表字段左右两侧含有空格、tab等空情况
* 统计表枚举字段枚举值情况
* 统计表数值字段数据分布情况(最大、小、中、均值、标准差)
* 检查表时间、日期字段(varchar)是否满足标准格式
* 统计生命体征表数值字段数据分布情况(最大、小、中、均值、标准差)
* 检查存在约束的表数据缺失情况
* 检查表数据重复情况


## 输入输出
* check_persistence.py -- 检查脚本
* check_persistence_config.xlsx -- 输入配置
* check_persistence_result.xlsx -- 输出结果


## 脚本执行方法
```
python check_persistence.py check_persistence_config check_persistence_result 2017-01-01 2017-06-01
```





