#!/bin/bash
VER=`grep "__version__" ms/config.py | cut -d"\"" -f2`
DOCKER_SVR='192.168.1.206:5000'
IMAGE='dataflow-icu'

docker build . -t "$DOCKER_SVR/$IMAGE:$VER"
docker tag "$DOCKER_SVR/$IMAGE:$VER" "$IMAGE:$VER"

docker push "$DOCKER_SVR/$IMAGE:$VER"
