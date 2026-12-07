#!/usr/bin/env bash
# Boots auth(3010), chat(3000), gateway(3020) and search-service(3040, ES index messages_smoke);
# walks send -> accent-insensitive search (incl. a solo room) -> authz/validation -> getMessages cache.
# Preconditions (NOT started here): Postgres with chat_test/auth_test, Redis, RabbitMQ (vhost chat_test)
# and Elasticsearch on :9200, matching the .env.test files; all projects built (npm run build).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
ES_URL="${ES_URL:-http://localhost:9200}"
export ES_INDEX=messages_smoke
export INTERNAL_SECRET=smoke-internal-secret
REDIS_DB="${REDIS_URL##*/}"
FAIL=0; pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

# a leftover index from a previous run must not influence this one
curl -s -o /dev/null -X DELETE "$ES_URL/$ES_INDEX" || true

(set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate.log" 2>&1)
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate.log" 2>&1)

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" REDIS_URL="$REDIS_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 SEARCH_SERVICE_URL=http://localhost:3040 exec node dist/main.js >"$TMP/gw.log" 2>&1) & pids+=($!)
(cd search-service && PORT=3040 ES_URL="$ES_URL" AMQP_URL="$AMQP_URL" CHAT_SERVICE_URL=http://localhost:3000 AUTH_JWKS_URL="$JWKS" exec node dist/main.js >"$TMP/search.log" 2>&1) & pids+=($!)

for _ in $(seq 1 30); do
  curl -sf localhost:3010/.well-known/jwks.json >/dev/null && curl -s -o /dev/null localhost:3020/rooms \
    && curl -s -o /dev/null localhost:3040/ && break
  sleep 1
done
sleep 3

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
auth() { curl -s "$@" -H "Authorization: Bearer $TOKEN"; }
# search <room> <token> <q>
search() { curl -s "localhost:3020/rooms/$1/search?q=$3" -H "Authorization: Bearer $2"; }
# wait_search <room> <token> <q> <message id>: poll until the id appears in results (indexing is async)
wait_search() { for _ in $(seq 1 40); do body="$(search "$1" "$2" "$3")"; [[ "$body" == *"$4"* ]] && return 0; sleep 0.5; done; return 1; }

STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
TA=$(reg a | json accessToken); TB=$(reg b | json accessToken); TC=$(reg c | json accessToken)
mkroom() { curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"name\":\"$1\"}" | json id; }
ROOM=$(mkroom smoke8)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"
SOLO=$(mkroom smoke8-solo)
send() { curl -s -X POST "localhost:3020/rooms/$1/messages" -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"content\":\"$2\"}" | json id; }

# 1. accent-insensitive search in a 2-member room
M1=$(send "$ROOM" "xin chào buổi sáng")
wait_search "$ROOM" "$TA" 'chao%20buoi' "$M1" && R=found || R=missing
check "search 'chao buoi' finds 'xin chào buổi sáng'" found "$R"

# 2. solo room message is searchable
S1=$(send "$SOLO" "tin nhắn một mình")
wait_search "$SOLO" "$TA" 'mot%20minh' "$S1" && R=found || R=missing
check "solo room message is searchable" found "$R"

# 3-5. authorization and validation
check "non-member cannot search (403)" 403 "$(code "localhost:3020/rooms/$ROOM/search?q=chao" -H "Authorization: Bearer $TC")"
check "no token (401)" 401 "$(code "localhost:3020/rooms/$ROOM/search?q=chao")"
check "empty q (400)" 400 "$(code "localhost:3020/rooms/$ROOM/search?q=" -H "Authorization: Bearer $TA")"

# 6. getMessages first-page cache-aside
first_page() { curl -s "localhost:3020/rooms/$ROOM/messages?limit=20" -H "Authorization: Bearer $TA"; }
# The cache bounds each Redis call to 250 ms, so a cold first read may skip the store: poll until a data key
# (not the chat:msgs:ver:<room> version key) shows up.
FOUND=0
for _ in $(seq 1 20); do
  first_page >/dev/null
  keys="$(redis-cli -u "$REDIS_URL" --scan --pattern "chat:msgs:$ROOM:v*:first:*")"
  [ -n "$keys" ] && { FOUND=1; break; }
  sleep 0.5
done
check "cache holds a first-page data key (db $REDIS_DB)" 1 "$FOUND"
M2=$(send "$ROOM" "after cache")
PAGE="$(first_page)"; [[ "$PAGE" == *"$M2"* ]] && R=fresh || R=stale
check "new message visible on next first page (version bump)" fresh "$R"

grep -ciE "error|exception" "$TMP"/*.log | grep -v ":0" || echo "ok   no errors in service logs (see $TMP)"
exit $FAIL
