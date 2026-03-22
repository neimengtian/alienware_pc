FROM python:3.6
MAINTAINER Wang

# linux packages
#COPY sources.list /etc/apt/sources.list
RUN apt-get update 
RUN apt-get upgrade -y --force-yes
RUN apt-get install -y --force-yes build-essential libssl-dev libffi-dev python-dev python-pip libsasl2-dev libldap2-dev expect vim

#vim
COPY vimrc ~/.vimrc 

# Chinese support
#RUN apt-get install -y --force-yes locales
#RUN locale-gen zh_CN.UTF-8 && DEBIAN_FRONTEND=noninteractive dpkg-reconfigure locales
#RUN locale-gen zh_CN.UTF-8
#ENV LANG zh_CN.UTF-8
#ENV LANGUAGE zh_CN:zh
#ENV LC_ALL zh_CN.UTF-8
RUN /bin/cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && echo 'Asia/Shanghai' >/etc/timezone

# python dependency
RUN mkdir ~/.pip
COPY pip.conf ~/.pip/pip.conf
COPY requirements.txt requirements.txt
RUN ["pip3","--default-timeout=300 ", "install","-r","requirements.txt","-i","https://pypi.tuna.tsinghua.edu.cn/simple"]

# ssh
COPY credentials/security.ssh /root/.ssh/id_rsa
COPY credentials/ssh_config /root/.ssh/config
RUN chmod 400 /root/.ssh/id_rsa

#jupyter
RUN mkdir /root/.jupyter && mkdir /etc/luigi 
COPY jupyter_notebook_config.json /root/.jupyter/jupyter_notebook_config.json
CMD /bin/bash -c "sed -i s/*.*.*/\${SVR_HOST}/ /root/.jupyter/jupyter_notebook_config.json; jupyter notebook --ip 0.0.0.0 --allow-root --notebook-dir /dp_jobs"

LABEL version="1.0.0" description="This image is python36_baseline."
