FROM 192.168.1.201:5000/dp_worker:v1.3.1-20190926

MAINTAINER dengyi

COPY requirements.txt  /opt/ 
COPY luigi.cfg luigi_logging.cfg /etc/luigi/


RUN pip3 install --default-timeout=300 -r /opt/requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple \
