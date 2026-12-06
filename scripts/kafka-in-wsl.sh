#!/usr/bin/env bash
# Start the local KRaft Kafka broker with advertised listeners pointing at the
# WSL IP (so the Windows-side client can reach it). Run by scripts/live.py via
# `wsl -d <distro> bash <this script> <wsl-ip>`; the broker is exec'd so it
# stays in the foreground of that WSL session for as long as the session lives.
#
# Idempotent: any already-running broker (possibly with stale advertised
# listeners) is stopped first, and storage is formatted only when missing.
set -euo pipefail

IP="${1:?usage: kafka-in-wsl.sh <advertised-ip>}"
KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka_2.13-3.9.1}"
cd "$KAFKA_HOME"

# Stop any existing broker, escalating TERM -> KILL if it lingers.
if pgrep -f 'kafka\.Kafka' >/dev/null; then
  bin/kafka-server-stop.sh config/kraft/server.properties >/dev/null 2>&1 || true
  for _ in $(seq 1 15); do
    pgrep -f 'kafka\.Kafka' >/dev/null || break
    sleep 1
  done
  pkill -TERM -f 'kafka\.Kafka' || true
  for _ in $(seq 1 10); do
    pgrep -f 'kafka\.Kafka' >/dev/null || break
    sleep 1
  done
  pkill -KILL -f 'kafka\.Kafka' || true
fi

# Format KRaft storage only when unformatted (an existing cluster keeps its ID).
LOG_DIR="$(grep -E '^log\.dirs=' config/kraft/server.properties | cut -d= -f2- || true)"
LOG_DIR="${LOG_DIR:-/tmp/kraft-combined-logs}"
if [ ! -f "$LOG_DIR/meta.properties" ]; then
  CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
  bin/kafka-storage.sh format -t "$CLUSTER_ID" -c config/kraft/server.properties
fi

exec bin/kafka-server-start.sh config/kraft/server.properties \
  --override advertised.listeners="PLAINTEXT://$IP:9092,CONTROLLER://127.0.0.1:9093" \
  --override controller.quorum.voters=1@127.0.0.1:9093
