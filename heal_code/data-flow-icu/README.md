# Introduction

## checklist
- [x] Dump kafka event to log
- [ ] a script to sync event between kafka topic
- [x] statistics metrics composition
- [x] X_CORRELATION_ID
- [x] Log event result to DP
- [ ] Dead letter queue in prod
- [ ] Monitor in prod
- [ ] Dynamic prediction tracking in prod

## Architecture

### System level API
`python3 model_run.py --help`
- `run`: run kafka event loop, doc `python3 model_run.py run --help`
- `sim`: simulate events and send them to kafka topic, doc `python3 model_run.py sim --help`
- `test`: run tests, doc `python3 model_run.py test --help`

### Event Loop
The event loop is designed for two modes:
- on: online mode, every single message will lead to a data process pipeline calling. This is for low-latency event processing. It is appropriate to put online prediction here. 
- off: offline mode (batch mode), the event loop will use batch processing to process a batch of events together to maximize IO & memory usage, whilst it will cause noticeable latency for each case. Thus, the offline mode is a good option for offline jobs. More often than not, many predictive models will share a run in offline mode, while it is not the case for online mode.

#### Calling stack
model_run::run --> cli entry
model_run::run_factory -->  
  1. set up connection (data source, output data stores, monitor service)  
  2. call job_getter to get event processing functions.  
  3. set up event loop `loop = asyncio.get_event_loop()`.  
  4. Release resources (db connection)  
model_run::*_job_getter -->  
  1. Set up kafka connection  
  2. Update predictive models' config for inference mode (optional).  
  3. Create async jobs so that run_factory's event loop can loop over these jobs.  

Then, the main process will loop over all jobs, when `async_ms`'s `await asyncio.sleep(0)` is called, the current processing will be blocked, and next job will continue to run. To summarize, each job will run alternately and we are able to use one endless loop to switch between jobs.

For each job, they follow a similar patterns, 
Listen to kafka topic, 
- if there is no event in the topic, give up the process by `await asyncio.sleep(0)`
- if there are events in the topic, calling dp and model prediction step by step to generate final output.

There is one thing need to be mentioned here, if it is an online mode run, no output will be written to database, instead, output will be written to `OUTPUT_KAFKA_TOPIC`.

### Kafka error processing
Kafka error handling process 
![kafka_errors](./docs/pics/kafka_errors.png)

## Development

### 开发流程
1. 添加模块接口，并完成集成。  
2. 通过单元测试，完成具体功能。 
3. 通过命令`python3 test_environment.py cdp` 和`python3 model_run.py runb` 完成功能的离线开发。
4. 添加事件处理机制，通过smoke测试，保证一般情况下代码的正常执行。  
5. 通过performance测试，保证鲁棒性和性能。  

0. 后期业务代码部分的调试和维护，可以通过`python3 test_environment.py cdp` 和`python3 model_run.py runb`进行。

### Build a docker image
In `data-flow/ms` use root user to run `./build.sh`. In case, `aws` command has not been configured appropriately, please contact devopts team to set up.

Please modify the image version number in `./build.sh` to ensure the project release to keep pace with image tag.

### Debugging
1. Flow control Env
```
export FORCE_DISABLE_TRANS=1
export FORCE_DISABLE_ANEMIA=1
export FORCE_DISABLE_AUTOB=1
```

### Testing
#### Unit tests 
```
python3.6 model_run.py test --test_type trans --ptn inference
python3.6 model_run.py test --test_type trans --ptn flows
python3.6 model_run.py test --test_type anemia --ptn inference
python3.6 model_run.py test --test_type anemia --ptn flows
python3.6 model_run.py test --test_type autob --ptn inference
python3.6 model_run.py test --test_type autob --ptn flows
```
or
`make utest` please refer to `Makefile`

#### DP test
Please update code in  `data-flow/ms/tests/*/test_dp.py` to meet ID requirement in db.
```
python3.6 model_run.py test --test_type trans --ptn dp
python3.6 model_run.py test --test_type anemia --ptn dp
```

#### Flow testing
Flow testing is to verify if an simulated event can trigger the whole offline / online process.
For offline setting, `sim` command can be used to extract information from db `INPUT_SQLALCHEMY_DATABASE_URI`'s table `GLB_OP_INFO`'s cols `PATIENT_ID, INHOS_TIMES` and produce event stream as cli parameters.
```
python3 model_run.py sim
```

For online setting, there is a demo script in `ms/tests/trans/test_inte.py` which shows how to produce a single event from a dict.

#### Robustness testing
In order to improve test coverage of data flow testing, robustness testing is recommended to be performed on a regular base,
especially for the cases where new functions have been introduced into the whole flow.

```
make ptest
```

### Deployment

#### Prototype deployment script
```
        dataflowoff:
          image: "{{ docker_registry }}/dataflow:0.1"
          command: python3 model_run.py run --mode off
          environment:
            ENV: swprod
            LC_ALL: C.UTF-8
            LANG: C.UTF-8
            KAFKA_SVR: kafka:9097
          logging:
            driver: "json-file"
            options:
              max-size: 50m
              max-file: 4
              labels: dataflow
          deploy:
            replicas: 1
            restart_policy:
              condition: any
              delay: 30s
            update_config:
              parallelism: 1
              delay: 10s
              failure_action: continue
              monitor: 60s
              max_failure_ratio: 0.3
        dataflowon:
          image: "{{ docker_registry }}/dataflow:0.1"
          command: python3 model_run.py run --mode on
          environment:
            ENV: swprod
            LC_ALL: C.UTF-8
            LANG: C.UTF-8
            KAFKA_SVR: kafka:9097
          logging:
            driver: "json-file"
            options:
              max-size: 50m
              max-file: 4
              labels: dataflow
          deploy:
            replicas: 1
            restart_policy:
              condition: any
              delay: 30s
            update_config:
              parallelism: 1
              delay: 10s
              failure_action: continue
              monitor: 60s
              max_failure_ratio: 0.3
```

### Maintainance
#### Event replay
dataflow 镜像提供event重做功能，帮助开发工程师和现场工程师更好的运行指定ID的患者的预测。
患者ID的来源有三种：
1. 任意包含患者标示和住院次的mysql表。
2. 之前进行过预测的输出。
3. json文件指定ID

执行重做需要运行命令：
```
  export IMAGE_VER=dataflow:1.0
  docker run -it -e ENV=debug -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -e ENV=swprod -v $(PWD):/opt/data $(IMAGE_VER) /bin/bash
```

进入container后，需要根据现场环境配置链接地址，例如：
 ```
export INPUT_SQLALCHEMY_DATABASE_URI=mysql+mysqldb://root:bigdata@192.168.1.203:3308/persistence_hot?charset=utf8
export OUTPUT_SQLALCHEMY_DATABASE_URI=mysql+mysqldb://root:bigdata@192.168.1.203:3308/pbm_app?charset=utf8
 ```

接着根据ID的来源可以指定不同的命令行参数。
1. 任意包含患者标示和住院次数表。
`python3 model_run.py rollback --topic DEBUG_TOPICS4 --sql_equery “select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO limit 5”`
2. 之前进行过预测的输出。
`python3 model_run.py rollback --topic DEBUG_TOPICS4 -p --sql_equery "select PARAM from A_PREDICT_FLOWING_PERF limit 5"`
3. json文件指定ID
`python3 model_run.py rollback --topic DEBUG_TOPICS4 --file auto_errors.json`

其中`auto_errors.json`的内容为:
[{"PATIENT_ID": "haha", "INHOS_TIMES": 2}]

## Deployment
### 1. 运行检查工具
1. 根据现场的镜像版本和原始服务器的IP地址，修改Makefile开头处的配置。
2. 进入结果检查程序
```
make val
```
### 2. 检查DB是否符合DP的运行条件
```
python3 test_environment.py cdb --test_type trans
python3 test_environment.py cdb --test_type anemia
python3 test_environment.py cdb --test_type autob
```
截图 / 拍照，保障运行结果没有报错。  

### 3. 生成用于预测的数据质量报告
```
python3 test_environment.py cdp --test_type autob --sql_equery 'select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO limit 1000' -s --nsamples 1000
python3 test_environment.py cdp --sql_equery "select PATIENT_ID, INHOS_TIMES from GLB_OP_INFO where PATIENT_ID='00012691949' limit 10" --test_type anemia
```

### 4. 批量预测
```
python3 model_run.py runb --ms_type anemia
```

### 帮助
```
python3 test_environment.py --help
python3 test_environment.py ptrans --help
```