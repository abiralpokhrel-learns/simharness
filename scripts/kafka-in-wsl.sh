#!/usr/bin/env bash
# Start the local KRaft Kafka broker with advertised listeners on the given IP
# (the WSL IP when run from Windows via scripts/live.py, 127.0.0.1 natively on
# Linux). The broker is exec'd so it stays in the foreground of its session
# for as long as that session lives.
#
# Idempotent: any already-running broker (possibly with stale advertised
# listeners) is stopped first, storage is formatted only when missing, and the
# Kafka tarball is downloaded automatically when no install is found.
set -euo pipefail

IP="${1:?usage: kafka-in-wsl.sh <advertised-ip>}"

if ! command -v java >/dev/null 2>&1; then
  echo "error: java not found — install a JDK first, e.g.:" >&2
  echo "  sudo apt-get install -y default-jdk-headless   # Debian/Ubuntu" >&2
  exit 1
fi

KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka_2.13-3.9.1}"
if [ ! -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
  VER="${KAFKA_VERSION:-3.9.1}"
  CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/simharness"
  mkdir -p "$CACHE"
  TARBALL="$CACHE/kafka_2.13-$VER.tgz"
  if [ ! -f "$TARBALL" ]; then
    URL="https://archive.apache.org/dist/kafka/$VER/kafka_2.13-$VER.tgz"
    echo "kafka: downloading $URL ..." >&2
    if command -v curl >/dev/null 2>&1; then
      curl -fL "$URL" -o "$TARBALL"
    else
      wget -O "$TARBALL" "$URL"
    fi
  fi
  tar -xzf "$TARBALL" -C "$CACHE"
  KAFKA_HOME="$CACHE/kafka_2.13-$VER"
fi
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
