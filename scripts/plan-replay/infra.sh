#!/usr/bin/env bash
# Brings up the native services every replay needs (Postgres 5432, Redis 6379, RabbitMQ 5672,
# and Elasticsearch 9200 when installed via scripts/plan-replay/es.sh install).
# Not part of any plan: it only prepares the machine the replay runs on. Idempotent.
set -euo pipefail

if ! pg_isready -q -p 5432; then
  pg_ctlcluster "$(ls /usr/lib/postgresql | tail -1)" main start
  for _ in $(seq 1 30); do pg_isready -q -p 5432 && break; sleep 0.5; done
fi
su postgres -c "psql -p 5432 -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null

if ! redis-cli -p 6379 ping >/dev/null 2>&1; then
  redis-server --port 6379 --daemonize yes --save "" --dir /tmp >/dev/null
  for _ in $(seq 1 20); do redis-cli -p 6379 ping >/dev/null 2>&1 && break; sleep 0.25; done
fi

if command -v rabbitmq-server >/dev/null 2>&1; then
  if ! rabbitmqctl status >/dev/null 2>&1; then
    rabbitmq-server -detached >/dev/null 2>&1 || true
    for _ in $(seq 1 30); do rabbitmqctl await_startup --timeout 5 >/dev/null 2>&1 && break; sleep 2; done
  fi
  rabbitmqctl list_vhosts -q | grep -qx chat_test || rabbitmqctl add_vhost chat_test >/dev/null
  rabbitmqctl list_users -q | awk '{print $1}' | grep -qx chat || rabbitmqctl add_user chat chat >/dev/null
  rabbitmqctl set_permissions -p chat_test chat ".*" ".*" ".*" >/dev/null
else
  echo "rabbitmq-server is not installed (needed from Phase 6)" >&2
fi

if [ -x /opt/elasticsearch/bin/elasticsearch ]; then
  "$(dirname "$0")/es.sh" start >/dev/null 2>&1 || echo "elasticsearch failed to start (needed from Phase 8)" >&2
fi

echo "replay infra: postgres:5432 redis:6379 rabbitmq:$(rabbitmqctl status >/dev/null 2>&1 && echo up || echo down) elasticsearch:$(curl -fs localhost:9200 >/dev/null 2>&1 && echo up || echo down)"
