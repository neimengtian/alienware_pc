#!/bin/bash
VER='0.0.1'
DOCKER_SVR='192.168.1.206:5000'
IMAGE='dataflow-icu-baseline'

docker build . -t "$DOCKER_SVR/$IMAGE:$VER"
docker tag "$DOCKER_SVR/$IMAGE:$VER" "$IMAGE:$VER"

#docker push "$DOCKER_SVR/$IMAGE:$VER"
