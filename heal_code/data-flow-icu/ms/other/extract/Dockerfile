FROM 172.31.219.30:5000/dataflow-icu-baseline:0.0.1

MAINTAINER dengyuan

COPY extract_emr.py /opt/
WORKDIR /opt
RUN mkdir /emr/

LABEL version="1.0" \
      description="This image is used to set up parse emr service."
