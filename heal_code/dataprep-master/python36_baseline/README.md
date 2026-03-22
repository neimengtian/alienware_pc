1. 从dockerhub上拉取centos7.3版本的镜像，作为我们制作新镜像的基础镜像
    docker pull centos:7.3.1611

2. 通过Dockerfdile生成新的镜像(生成新镜像的过程中会安装python3.6、vim、python模块等，详细内容请参照Dockerfile)
    docker build -t python36-baseline:1.0.0-20190611 .

2019-07-08更新内容：
修改BUG时区问题(解决方式：更换基本镜像)