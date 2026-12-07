#!/usr/bin/env bash
# Phase 9 smoke test: health/readiness of all six services, correlation ids across the event flow,
# and readiness under dependency faults (Redis, then RabbitMQ, stopped and started again).
#
# Boots auth(3010), chat(3000), gateway(3020), analytics(3030), search(3040, ES index messages_smoke9),
# notification-service (health listener on 3050, webhook -> scripts/smoke-sink.js on 3099).
#
# Usage: REDIS_CONTAINER=rc-redis RABBITMQ_CONTAINER=rc-rabbit ./scripts/smoke-phase9.sh
# The two named containers are STOPPED during the fault phase and ALWAYS started again by the
# cleanup trap (also on failure or Ctrl-C). No other container is touched.
#
# Preconditions (NOT started here): Postgres with chat_test/auth_test/analytics_test, Redis on :6379,
# RabbitMQ (vhost chat_test) and Elasticsearch on :9200, matching the .env.test files; all projects
# built (npm run build in the root and in each service package).
set -euo pipefail

usage() {
  echo "usage: REDIS_CONTAINER=<redis container> RABBITMQ_CONTAINER=<rabbitmq container> $0" >&2
  echo "       (e.g. REDIS_CONTAINER=rc-redis RABBITMQ_CONTAINER=rc-rabbit); the fault phase stops and restarts them" >&2
  exit 2
}
[ -n "${REDIS_CONTAINER:-}" ] || { echo "ERROR: REDIS_CONTAINER is not set" >&2; usage; }
[ -n "${RABBITMQ_CONTAINER:-}" ] || { echo "ERROR: RABBITMQ_CONTAINER is not set" >&2; usage; }

running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
redis_up() { docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null | grep -q PONG; }
rabbit_up() { docker exec "$RABBITMQ_CONTAINER" rabbitmq-diagnostics -q check_running >/dev/null 2>&1; }
# wait_for <seconds> <command...>: poll once per second
wait_for() { local n="$1"; shift; for _ in $(seq 1 "$n"); do "$@" && return 0; sleep 1; done; return 1; }

# Pre-flight identity check (R12), before the trap is installed and before any fault: the named
# containers must be running and actually be Redis / RabbitMQ. A typo (e.g. a Postgres container)
# or a container the user deliberately stopped makes the script refuse to run, touching nothing.
running "$REDIS_CONTAINER" && redis_up \
  || { echo "ERROR: REDIS_CONTAINER '$REDIS_CONTAINER' is not a running Redis (docker exec redis-cli ping != PONG)" >&2; usage; }
running "$RABBITMQ_CONTAINER" && docker exec "$RABBITMQ_CONTAINER" rabbitmq-diagnostics -q ping >/dev/null 2>&1 \
  || { echo "ERROR: RABBITMQ_CONTAINER '$RABBITMQ_CONTAINER' is not a running RabbitMQ (rabbitmq-diagnostics -q ping failed)" >&2; usage; }

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"
SINK_OUT="$TMP/sink.jsonl"
touch "$SINK_OUT"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
ANALYTICS_DB="$(grep '^DATABASE_URL=' analytics-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
ES_URL="${ES_URL:-http://localhost:9200}"
export ES_INDEX=messages_smoke9
export INTERNAL_SECRET=smoke-internal-secret
CORR=smoke9-corr
FAIL=0; pids=()

FAULT=""   # the container currently stopped (or being stopped) by the fault phase

# ensure_up <container> <check fn>: re-issue docker start on every poll, so a start that raced a
# still-running docker stop (its CLI killed by Ctrl-C, the daemon finishing it later) is repeated.
ensure_up() { docker start "$1" >/dev/null 2>&1; "$2"; }

cleanup() {
  set +e
  # 1. If a docker stop was in flight, let the daemon finish it first (stop grace is 10 s), so it
  #    cannot undo the start below. Bounded: if the stop never reached the daemon, go on after 15 s.
  if [ -n "$FAULT" ]; then
    for _ in $(seq 1 15); do running "$FAULT" || break; sleep 1; done
  fi
  docker start "$REDIS_CONTAINER" >/dev/null 2>&1
  docker start "$RABBITMQ_CONTAINER" >/dev/null 2>&1
  # 2. Stop the services: TERM, up to 15 s grace, then KILL, so no child can hang the trap.
  for p in "${pids[@]:-}"; do [ -n "$p" ] && kill -TERM "$p" 2>/dev/null; done
  for _ in $(seq 1 15); do
    alive=0; for p in "${pids[@]:-}"; do [ -n "$p" ] && kill -0 "$p" 2>/dev/null && alive=1; done
    [ "$alive" = 0 ] && break; sleep 1
  done
  for p in "${pids[@]:-}"; do [ -n "$p" ] && kill -KILL "$p" 2>/dev/null; done
  wait 2>/dev/null
  # 3. The containers must be up (re-starting on every poll) and still up a moment later.
  local down=""
  wait_for 60 ensure_up "$REDIS_CONTAINER" redis_up || down+=" $REDIS_CONTAINER"
  wait_for 90 ensure_up "$RABBITMQ_CONTAINER" rabbit_up || down+=" $RABBITMQ_CONTAINER"
  if [ -z "$down" ]; then
    sleep 3
    redis_up || wait_for 30 ensure_up "$REDIS_CONTAINER" redis_up || down+=" $REDIS_CONTAINER"
    rabbit_up || wait_for 60 ensure_up "$RABBITMQ_CONTAINER" rabbit_up || down+=" $RABBITMQ_CONTAINER"
  fi
  if [ -n "$down" ]; then
    echo "ERROR: container(s) still down after cleanup:$down -- start them by hand (docker start$down)" >&2
    exit 1
  fi
}
trap cleanup EXIT

# a leftover index from a previous run must not influence this one
curl -s -o /dev/null -X DELETE "$ES_URL/$ES_INDEX" || true

(set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate-chat.log" 2>&1)
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate-auth.log" 2>&1)
(cd analytics-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate-analytics.log" 2>&1)

node scripts/smoke-sink.js "$SINK_OUT" 3099 & pids+=($!)
PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" REDIS_URL="$REDIS_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 REDIS_URL="$REDIS_URL" AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 SEARCH_SERVICE_URL=http://localhost:3040 exec node dist/main.js >"$TMP/gateway.log" 2>&1) & pids+=($!)
(cd analytics-service && PORT=3030 DATABASE_URL="$ANALYTICS_DB" AMQP_URL="$AMQP_URL" exec node dist/main.js >"$TMP/analytics.log" 2>&1) & pids+=($!)
(cd search-service && PORT=3040 ES_URL="$ES_URL" AMQP_URL="$AMQP_URL" CHAT_SERVICE_URL=http://localhost:3000 AUTH_JWKS_URL="$JWKS" exec node dist/main.js >"$TMP/search.log" 2>&1) & pids+=($!)
(cd notification-service && HEALTH_PORT=3050 AMQP_URL="$AMQP_URL" REDIS_URL=redis://localhost:6379/2 PUSH_WEBHOOK_URL=http://127.0.0.1:3099/hook exec node dist/main.js >"$TMP/notification.log" 2>&1) & pids+=($!)

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
code() { curl -s -m 5 -o /dev/null -w '%{http_code}' "$@"; }

declare -A PORTS=([chat]=3000 [auth]=3010 [gateway]=3020 [analytics]=3030 [search]=3040 [notification]=3050)
ALL=(chat auth gateway analytics search notification)
live() { code "localhost:${PORTS[$1]}/health/live"; }
ready() { code "localhost:${PORTS[$1]}/health/ready"; }
# wait_ready <expected code> <seconds> <service...>: poll until every listed service's ready returns the code
wait_ready() {
  local want="$1" secs="$2"; shift 2
  for _ in $(seq 1 "$secs"); do
    local all=1
    for s in "$@"; do [ "$(ready "$s")" = "$want" ] || { all=0; break; }; done
    [ "$all" = 1 ] && return 0
    sleep 1
  done
  return 1
}
check_live_all() { for s in "${ALL[@]}"; do check "$s live 200 ($1)" 200 "$(live "$s")"; done; }
check_ready() { local want="$1" why="$2"; shift 2; for s in "$@"; do check "$s ready $want ($why)" "$want" "$(ready "$s")"; done; }

# 1. Boot: live 200 everywhere (30 s), then ready 200 everywhere (30 s)
for _ in $(seq 1 30); do
  ok=1; for s in "${ALL[@]}"; do [ "$(live "$s")" = 200 ] || { ok=0; break; }; done
  [ "$ok" = 1 ] && break; sleep 1
done
check_live_all boot
wait_ready 200 30 "${ALL[@]}" || true
check_ready 200 boot "${ALL[@]}"
check "ready body is {status,checks} with only up/down" '{"status":"ok","checks":{"postgres":"up","redis":"up","rabbitmq":"up"}}' \
  "$(curl -s localhost:3000/health/ready)"

# 2. Correlation id: gateway -> chat -> event -> search / analytics / notification
STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
TA=$(reg a | json accessToken); TB=$(reg b | json accessToken)
ROOM=$(curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d '{"name":"smoke9"}' | json id)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"
check "send with x-correlation-id via gateway (201)" 201 "$(code -X POST "localhost:3020/rooms/$ROOM/messages" \
  -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -H "x-correlation-id: $CORR" -d '{"content":"smoke9 hello"}')"
in_log() { grep -q -- "$1" "$TMP/$2.log"; }
for s in search analytics notification; do
  wait_for 20 in_log "\[$CORR\]" "$s" && R=found || R=missing
  check "$s log carries [$CORR]" found "$R"
done
# chat-service does not log the id on the happy path; it proves forwarding by putting it on the event,
# which the consumers above log and the notification webhook echoes as a header.
sink_has() { grep -q "\"x-correlation-id\":\"$CORR\"" "$SINK_OUT"; }
wait_for 20 sink_has && R=found || R=missing
check "notification webhook carries x-correlation-id $CORR" found "$R"

# 3. Fault: Redis down -> chat, gateway, notification not ready; everyone stays live
FAULT_START=$(date +%s)
FAULT="$REDIS_CONTAINER"; docker stop -t 10 "$REDIS_CONTAINER" >/dev/null
wait_ready 503 30 chat gateway notification || true
check_ready 503 "redis down" chat gateway notification
check_ready 200 "redis down" auth analytics search
check "gateway ready body names redis down" '{"status":"unavailable","checks":{"redis":"down"}}' "$(curl -s localhost:3020/health/ready)"
check_live_all "redis down"
docker start "$REDIS_CONTAINER" >/dev/null
wait_for 60 redis_up && FAULT="" || true
wait_ready 200 60 "${ALL[@]}" || true
check_ready 200 "redis back" "${ALL[@]}"
check_live_all "redis back"

# 4. Fault: RabbitMQ down -> chat, analytics, search, notification not ready; everyone stays live
FAULT="$RABBITMQ_CONTAINER"; docker stop -t 10 "$RABBITMQ_CONTAINER" >/dev/null
wait_ready 503 30 chat analytics search notification || true
check_ready 503 "rabbitmq down" chat analytics search notification
check_ready 200 "rabbitmq down" auth gateway
check_live_all "rabbitmq down"
docker start "$RABBITMQ_CONTAINER" >/dev/null
wait_for 90 rabbit_up && FAULT="" || true
wait_ready 200 60 "${ALL[@]}" || true
check_ready 200 "rabbitmq back" "${ALL[@]}"
check_live_all "rabbitmq back"
FAULT_END=$(date +%s)
echo "     (fault phase took $((FAULT_END - FAULT_START)) s)"

# 5. After recovery the event flow works end to end again
check "send after recovery (201)" 201 "$(code -X POST "localhost:3020/rooms/$ROOM/messages" \
  -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -H "x-correlation-id: smoke9-after" -d '{"content":"smoke9 after"}')"
for s in search analytics notification; do
  wait_for 30 in_log "\[smoke9-after\]" "$s" && R=found || R=missing
  check "$s consumes again after the broker restart" found "$R"
done

# 6. No unexpected errors. Every line matching error|exception fails the run unless it is on this
# ALLOWLIST of lines the fault phase legitimately produces (a client losing / failing to reach the
# stopped Redis or RabbitMQ). The health checks' own "health check <name> failed: ..." lines are WARN
# and do not contain "error"; the AMQP clients' "AMQP connect failed" / "connection closed" WARNs neither.
#  1. ioredis, for clients without an 'error' listener, prints the socket error to stderr:
#       [ioredis] Unhandled error event: Error: connect ECONNREFUSED 127.0.0.1:6379   (also read ECONNRESET,
#       write EPIPE, connect ETIMEDOUT)
#  2. ...and, in the gateway's ioredis version, a companion line: missing 'error' handler on this Redis client
#  3. amqplib connection/channel 'error' events logged by chat-service's publisher while the broker shuts
#     down (CONNECTION_FORCED / reset / closed socket):  AMQP connection error: ... / AMQP channel error: ...
ALLOW="\[ioredis\] Unhandled error event: Error: (connect ECONNREFUSED|read ECONNRESET|write EPIPE|connect ETIMEDOUT)"
ALLOW+="|^missing 'error' handler on this Redis client\$"
ALLOW+="|AMQP (connection|channel) error: .*(CONNECTION_FORCED|ECONNRESET|ECONNREFUSED|Socket closed|Connection closed)"
LOGS=("$TMP"/{auth,chat,gateway,analytics,search,notification}.log)
UNEXPECTED=""; ALLOWED=0
for f in "${LOGS[@]}"; do
  hits="$(grep -iE 'error|exception' "$f" | sed 's/\x1b\[[0-9;]*m//g' || true)"
  [ -n "$hits" ] || continue
  ALLOWED=$((ALLOWED + $(printf '%s\n' "$hits" | grep -cE "$ALLOW" || true)))
  bad="$(printf '%s\n' "$hits" | grep -vE "$ALLOW" || true)"
  [ -z "$bad" ] || UNEXPECTED+="$(printf '%s\n' "$bad" | sed "s|^|$(basename "$f"): |")"$'\n'
done
if [ -z "$UNEXPECTED" ]; then
  echo "ok   no unexpected errors in service logs ($ALLOWED allowlisted fault-time lines; see $TMP)"
else
  echo "FAIL unexpected error lines in service logs (see $TMP):"; printf '%s\n' "$UNEXPECTED" | head -40; FAIL=1
fi
exit $FAIL
