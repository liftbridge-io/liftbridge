#!/bin/bash

CLUSTER_NAME=${CLUSTER_NAME:=cluster}
# INITIAL_REPLICAS is the number of pods the cluster was created with. Never
# change it: scale with the StatefulSet's replicas only.
INITIAL_REPLICAS=${INITIAL_REPLICAS:=3}

# The pods the cluster was created with bootstrap it with the list of their
# IDs (raft.bootstrap.peers), rather than one pod as a seed: a pod that lost
# its data volume then rejoins the cluster safely, whatever order the pods
# start in. Pods added later join it: bootstrapping them with a longer list
# could form a second cluster while they outnumber the pods that have state.
SET=${HOSTNAME%-*}
ORDINAL=${HOSTNAME##*-}
IP=$(hostname -i | awk '{print $1}')
BOOTSTRAP=()
if (( ORDINAL < INITIAL_REPLICAS )); then
  PEERS=""
  for ((i = 0; i < INITIAL_REPLICAS; i++)); do
    PEERS="${PEERS:+$PEERS,}${CLUSTER_NAME}-${SET}-$i"
  done
  BOOTSTRAP=(--raft-bootstrap-peers="$PEERS")
  echo "Running in $HOSTNAME (bootstrap peers $PEERS)..."
else
  echo "Running in $HOSTNAME (joining the cluster)..."
fi

# exec so liftbridge is PID 1 and receives SIGTERM (bash as PID 1 doesn't
# forward it, so the pod would wait for SIGKILL).
LIFTBRIDGE_HOST=$IP exec liftbridge --data-dir=/data --config /etc/liftbridge.yaml \
  "${BOOTSTRAP[@]}" --id="${CLUSTER_NAME}-$HOSTNAME" \
  --clustering-advertise="$IP:9393"
