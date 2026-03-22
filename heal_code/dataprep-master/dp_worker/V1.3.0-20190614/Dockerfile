FROM python36-baseline:1.0.0-20190614

MAINTAINER dengyi

COPY requirements.txt  /opt/

RUN pip3 install --default-timeout=300 -r /opt/requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple \
&& mkdir  -p /dpjob/daemon \
&& mkdir -p  /dpjob/dp_code

COPY auto_daemon.py daemon_class.py /dpjob/daemon/
COPY dp_ai.py danzhi_op.py dp_danzhi_bingli.py dp_data_trend.py simhos-rowtoline-increase.py ass_op_day.py ass_dept_trans_month.py \
ass_dept_apply_day.py ass_dept_apply_month.py ass_op_month.py ass_dept_send_day.py ass_outhos_pat_trans_month.py  \
ass_dept_send_month.py ass_pat_trans_month.py  ass_dept_trans_day.py /dpjob/dp_code/