#!/usr/bin/env bash
# Native single-node Elasticsearch 8.15 for replays on machines without Docker.
#   scripts/plan-replay/es.sh install   # download + unpack to /opt/elasticsearch (needs artifacts.elastic.co)
#   scripts/plan-replay/es.sh start|stop|status
# Elasticsearch refuses to run as root, so it runs as the unprivileged user `elastic`.
set -euo pipefail
VERSION=8.15.0
HOME_DIR=/opt/elasticsearch
URL="https://artifacts.elastic.co/downloads/elasticsearch/elasticsearch-${VERSION}-linux-x86_64.tar.gz"
HEALTH="http://localhost:9200/_cluster/health"

case "${1:-status}" in
  install)
    id elastic >/dev/null 2>&1 || useradd -m -s /bin/bash elastic
    if [ ! -x "$HOME_DIR/bin/elasticsearch" ]; then
      mkdir -p /opt/es-dl
      [ -f /opt/es-dl/es.tgz ] || curl -fsS -o /opt/es-dl/es.tgz "$URL"
      tar -xzf /opt/es-dl/es.tgz -C /opt
      rm -rf "$HOME_DIR"
      mv "/opt/elasticsearch-${VERSION}" "$HOME_DIR"
    fi
    chown -R elastic:elastic "$HOME_DIR"
    echo "installed in $HOME_DIR"
    ;;
  start)
    if curl -fs "$HEALTH" >/dev/null 2>&1; then echo "elasticsearch already up"; exit 0; fi
    su elastic -c "ES_JAVA_OPTS='-Xms512m -Xmx512m' nohup $HOME_DIR/bin/elasticsearch -d -p /tmp/es.pid \
      -Ediscovery.type=single-node -Expack.security.enabled=false -Ehttp.port=9200 >/tmp/es-start.log 2>&1"
    for _ in $(seq 1 90); do curl -fs "$HEALTH" >/dev/null 2>&1 && { echo "elasticsearch up"; exit 0; }; sleep 2; done
    echo "elasticsearch did not become healthy in 180s; see /tmp/es-start.log and $HOME_DIR/logs" >&2
    exit 1
    ;;
  stop)
    [ -f /tmp/es.pid ] && kill "$(cat /tmp/es.pid)" 2>/dev/null || true
    ;;
  status)
    curl -fs "$HEALTH" || { echo "elasticsearch down"; exit 1; }
    ;;
esac
