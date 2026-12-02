#!/usr/bin/env bash
# Boots auth-service(3010), chat-service(3000), gateway(3020) and analytics-service(3030) against
# the test infra; walks send -> read receipts (including a stale read) -> analytics stats.
# Requires: ./scripts/test-infra.sh and all projects built (npm run build in each).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
ANALYTICS_DB="$(grep '^DATABASE_URL=' analytics-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
export INTERNAL_SECRET=smoke-internal-secret
FAIL=0; pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)
(cd analytics-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 exec node dist/main.js >"$TMP/gw.log" 2>&1) & pids+=($!)
(cd analytics-service && PORT=3030 DATABASE_URL="$ANALYTICS_DB" AMQP_URL="$AMQP_URL" exec node dist/main.js >"$TMP/analytics.log" 2>&1) & pids+=($!)

for _ in $(seq 1 30); do
  curl -sf localhost:3010/.well-known/jwks.json >/dev/null && curl -s -o /dev/null localhost:3020/rooms \
    && curl -s -o /dev/null localhost:3030/rooms/x/stats && break
  sleep 1
done
sleep 3

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
stats() { curl -s "localhost:3030/rooms/$ROOM/stats" -H "x-internal-secret: $INTERNAL_SECRET"; }
# wait_stat <js expression on the stats body> <expected>
wait_stat() { for _ in $(seq 1 40); do [ "$(stats | json "$1" 2>/dev/null || true)" = "$2" ] && return 0; sleep 0.5; done; return 1; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
A=$(reg a); B=$(reg b); C=$(reg c)
TA=$(printf '%s' "$A" | json accessToken); TB=$(printf '%s' "$B" | json accessToken); TC=$(printf '%s' "$C" | json accessToken)
B_ID=$(curl -s localhost:3020/auth/me -H "Authorization: Bearer $TB" | json id)
ROOM=$(curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d '{"name":"smoke7"}' | json id)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"

send() { curl -s -X POST "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"content\":\"$1\"}" | json id; }
read_up_to() { code -X POST "localhost:3020/rooms/$ROOM/read" -H "Authorization: Bearer $2" -H 'Content-Type: application/json' ${3:+-H "X-Correlation-Id: $3"} -d "{\"messageId\":\"$1\"}"; }

M1=$(send one); sleep 0.1; M2=$(send two); sleep 0.1; M3=$(send three)
wait_stat messageCount 3 || true
check "analytics counted the 3 messages" 3 "$(stats | json messageCount)"

# 1. B reads up to m1 (via the gateway) -> 2 unread
check "read m1 accepted (201)" 201 "$(read_up_to "$M1" "$TB" smoke-read-corr)"
wait_stat 'readers[0].unreadCount' 2 || true
check "B has 2 unread after reading m1" 2 "$(stats | json 'readers[0].unreadCount')"
check "reader is B" "$B_ID" "$(stats | json 'readers[0].userId')"

# 2. B reads up to m3 -> 0 unread
check "read m3 accepted (201)" 201 "$(read_up_to "$M3" "$TB")"
wait_stat 'readers[0].unreadCount' 0 || true
check "B has 0 unread after reading m3" 0 "$(stats | json 'readers[0].unreadCount')"

# 3. A stale read (m1 again, e.g. a slow tab) must not move the pointer back
check "stale read of m1 accepted (201)" 201 "$(read_up_to "$M1" "$TB")"
sleep 2
check "pointer still at m3" "$M3" "$(stats | json 'readers[0].lastReadMessageId')"
check "still 0 unread" 0 "$(stats | json 'readers[0].unreadCount')"

# 4. Authorization and validation
check "non-member cannot mark read (403)" 403 "$(read_up_to "$M1" "$TC")"
check "unknown message (404)" 404 "$(read_up_to 00000000-0000-0000-0000-000000000000 "$TB")"
check "missing messageId (400)" 400 "$(code -X POST "localhost:3020/rooms/$ROOM/read" -H "Authorization: Bearer $TB" -H 'Content-Type: application/json' -d '{}')"
check "stats API needs the internal secret (401)" 401 "$(code "localhost:3030/rooms/$ROOM/stats")"

# 5. Correlation id travels gateway -> chat-service -> event -> analytics
check "correlation id reaches analytics" 1 "$(grep -c 'smoke-read-corr' "$TMP/analytics.log" | awk '{print ($1>=1)?1:0}')"

grep -ciE "error|exception" "$TMP"/*.log | grep -v ":0" || echo "ok   no errors in service logs (see $TMP)"
exit $FAIL
