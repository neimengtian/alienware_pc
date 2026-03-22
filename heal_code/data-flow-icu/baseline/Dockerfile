FROM python:3.6

MAINTAINER dengyi

# linux packages
COPY sources.list /etc/apt/
RUN apt-get update && apt-get upgrade -y --force-yes
RUN apt-get install -y --force-yes build-essential libssl-dev libffi-dev python-dev python-pip libsasl2-dev libldap2-dev expect vim

# Chinese support
RUN apt-get install -y --force-yes locales python3-dev
RUN locale-gen zh_CN.UTF-8 &&\
  DEBIAN_FRONTEND=noninteractive dpkg-reconfigure locales
RUN locale-gen zh_CN.UTF-8  
ENV LANG zh_CN.UTF-8  
ENV LANGUAGE zh_CN:zh  
ENV LC_ALL zh_CN.UTF-8  


# python dependency
RUN mkdir ~/.pip
COPY ms/pip.conf ~/.pip/pip.conf
COPY ms/requirements.txt requirements.txt
RUN ["pip3","--default-timeout=300 ", "install","-r","requirements.txt","-i","https://pypi.tuna.tsinghua.edu.cn/simple"]

RUN /bin/cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && echo 'Asia/Shanghai' >/etc/timezone
# COPY ms/ /opt/
# WORKDIR /opt

LABEL version="1.0" \
      description="This image is used to set up data flow service."
