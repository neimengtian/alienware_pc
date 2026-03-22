FROM 192.168.1.206:5000/dataflow-icu-baseline:0.0.1

MAINTAINER dengyi

COPY ms/ /opt/
WORKDIR /opt
RUN mkdir -p /icu/logs/ && mkdir /icu/dp_result/

LABEL version="1.0" \
      description="This image is used to set up data flow service."
