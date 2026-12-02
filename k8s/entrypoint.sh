#!/bin/bash

CLUSTER_NAME=${CLUSTER_NAME:=cluster}
# REPLICAS must match the StatefulSet's replicas.
REPLICAS=${REPLICAS:=3}

# Every pod bootstraps with the full list of peers (raft.bootstrap.peers)
# rather than one pod as a seed: a pod that lost its data volume then rejoins
# the cluster safely, whatever order the pods start in.
SET=${HOSTNAME%-*}
PEERS=""
for ((i = 0; i < REPLICAS; i++)); do
  PEERS="${PEERS:+$PEERS,}${CLUSTER_NAME}-${SET}-$i"
done
IP=$(hostname -i | awk '{print $1}')

echo "Running in $HOSTNAME (peers $PEERS)..."
# exec so liftbridge is PID 1 and receives SIGTERM (bash as PID 1 doesn't
# forward it, so the pod would wait for SIGKILL).
LIFTBRIDGE_HOST=$IP exec liftbridge --data-dir=/data --config /etc/liftbridge.yaml \
  --raft-bootstrap-peers="$PEERS" --id="${CLUSTER_NAME}-$HOSTNAME" \
  --clustering-advertise="$IP:9393"
