#!/bin/bash

CLUSTER_NAME=${CLUSTER_NAME:=cluster}

if [[ "$HOSTNAME" =~ -0$ ]] && [[ "$SKIP_SEED" != "true" ]];
then
  echo "Running in $HOSTNAME as a bootstrap seed..."
  # exec so liftbridge is PID 1 and receives SIGTERM (bash as PID 1 doesn't
  # forward it, so the pod would wait for SIGKILL).
  LIFTBRIDGE_HOST=$(hostname -i | awk '{print $1}') exec liftbridge --data-dir=/data --config /etc/liftbridge.yaml --raft-bootstrap-seed --id="${CLUSTER_NAME}-$HOSTNAME" --clustering-advertise="$(hostname -i | awk '{print $1}'):9393"
else
  echo "Running in $HOSTNAME..."
  LIFTBRIDGE_HOST=$(hostname -i | awk '{print $1}') exec liftbridge --data-dir=/data --config /etc/liftbridge.yaml --id="${CLUSTER_NAME}-$HOSTNAME" --clustering-advertise="$(hostname -i | awk '{print $1}'):9393"
fi
