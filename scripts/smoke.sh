#!/usr/bin/env bash
# Replays a realistic session against a running acp-debug-server:
# initialize → session/new → session/prompt, then POSTs every fixture in
# testdata/session-updates.jsonl the way an agent-side client (entire stream)
# would, then has a second user resume the session from a new connection.
# Checks the server's tracked state via /debug/sessions. Exits non-zero if the
# server misbehaves.
#
# usage: scripts/smoke.sh [base-url]   (default http://127.0.0.1:8787/acp)
set -euo pipefail

URL="${1:-http://127.0.0.1:8787/acp}"
DEBUG_URL="${URL%/acp}/debug/sessions"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TMP="$(mktemp -d)"
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$TMP"' EXIT

fail() { echo "smoke: FAIL: $*" >&2; exit 1; }

b64url() { base64 | tr '+/' '-_' | tr -d '=\n'; }
jwt() { # jwt <handle>: unsigned test token shaped like an Entire login JWT
  local exp=$(( $(date +%s) + 3600 ))
  printf '%s.%s.sig' "$(printf '{"alg":"RS256"}' | b64url)" \
    "$(printf '{"iss":"https://entire.io","sub":"id-%s","handle":"%s","exp":%d}' "$1" "$1" "$exp" | b64url)"
}
OWNER="Authorization: Bearer $(jwt peyton)"
OTHER="Authorization: Bearer $(jwt alice)"

post() { # post <headers...> -- <body>; prints status
  local args=()
  while [[ "$1" != "--" ]]; do args+=(-H "$1"); shift; done
  shift
  curl -s -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' "${args[@]}" -d "$1" "$URL"
}

wait_for() { # wait_for <file> <pattern>
  for _ in $(seq 50); do grep -q "$2" "$1" 2>/dev/null && return 0; sleep 0.1; done
  fail "timed out waiting for $2 in $(basename "$1")"
}

# 0. wait for the server (e.g. while `go run` is still compiling)
for _ in $(seq 100); do curl -sf "$DEBUG_URL" >/dev/null 2>&1 && break; sleep 0.1; done
curl -sf "$DEBUG_URL" >/dev/null 2>&1 || fail "server not reachable at $URL"

# 1. initialize: 200 + Acp-Connection-Id
CONN=$(curl -s -D "$TMP/init.h" -o "$TMP/init.json" -H 'Content-Type: application/json' -H "$OWNER" \
  -d '{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}' "$URL" \
  && awk -F': ' 'tolower($1)=="acp-connection-id"{print $2}' "$TMP/init.h" | tr -d '\r' || true)
[[ -n "$CONN" ]] || fail "initialize returned no Acp-Connection-Id"
echo "smoke: initialize ok (conn=$CONN)"

# 2. connection stream + session/new
curl -sN -H 'Accept: text/event-stream' -H "Acp-Connection-Id: $CONN" "$URL" > "$TMP/conn.sse" &
[[ $(post "$OWNER" "Acp-Connection-Id: $CONN" -- '{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}') == 202 ]] \
  || fail "session/new not 202"
wait_for "$TMP/conn.sse" '"sessionId"'
SESS=$(sed -n 's/.*"sessionId":"\([^"]*\)".*/\1/p' "$TMP/conn.sse" | head -1)
echo "smoke: session/new ok (sess=$SESS)"

# 3. session stream + prompt
curl -sN -H 'Accept: text/event-stream' -H "Acp-Connection-Id: $CONN" -H "Acp-Session-Id: $SESS" "$URL" > "$TMP/sess.sse" &
[[ $(post "$OWNER" "Acp-Connection-Id: $CONN" "Acp-Session-Id: $SESS" -- \
  "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session/prompt\",\"params\":{\"sessionId\":\"$SESS\",\"prompt\":[{\"type\":\"text\",\"text\":\"hi\"}]}}") == 202 ]] \
  || fail "session/prompt not 202"
wait_for "$TMP/sess.sse" '"end_turn"'
echo "smoke: session/prompt ok"

# 4. agent-side session/update notifications
n=0
while IFS= read -r line; do
  [[ $(post "$OWNER" "Acp-Connection-Id: $CONN" "Acp-Session-Id: $SESS" -- "${line//SESSION/$SESS}") == 202 ]] \
    || fail "session/update #$n not 202"
  n=$((n + 1))
done < "$ROOT/testdata/session-updates.jsonl"
echo "smoke: $n session/update notifications ok"

# 5. another user resumes the session from a new connection
CONN2=$(curl -s -D "$TMP/init2.h" -o /dev/null -H 'Content-Type: application/json' -H "$OTHER" \
  -d '{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}' "$URL" \
  && awk -F': ' 'tolower($1)=="acp-connection-id"{print $2}' "$TMP/init2.h" | tr -d '\r' || true)
[[ -n "$CONN2" ]] || fail "second initialize returned no Acp-Connection-Id"
curl -sN -H 'Accept: text/event-stream' -H "Acp-Connection-Id: $CONN2" "$URL" > "$TMP/conn2.sse" &
[[ $(post "$OTHER" "Acp-Connection-Id: $CONN2" -- \
  "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"session/resume\",\"params\":{\"sessionId\":\"$SESS\",\"cwd\":\"/tmp\",\"mcpServers\":[]}}") == 202 ]] \
  || fail "session/resume not 202"
wait_for "$TMP/conn2.sse" '"id":7'
echo "smoke: session/resume by another user ok"

# 6. check what the server tracked
# (the greps below rely on /debug/sessions being indented JSON: `"key": value`)
curl -s "$DEBUG_URL" > "$TMP/sessions.json"
check() { grep -q "$1" "$TMP/sessions.json" || fail "/debug/sessions missing $1"; }
check '"label": "@peyton'
check '": "@alice (iss='
check '"superpowers:systematic-debugging": 1'
check '"name": "Parser investigator"'
check '"state": "completed"'
check '"Bash": 1'
check '"failures": 1'
check '"title": "Fix trailing comma parsing"'
check '"air": '
grep -q 'eyJ' "$TMP/sessions.json" && fail "token leaked into /debug/sessions"
echo "smoke: tracked state ok (owner, other caller, skill, subagent, failure, title)"

# 7. terminate both connections
for c in "$CONN" "$CONN2"; do
  [[ $(curl -s -o /dev/null -w '%{http_code}' -X DELETE -H "Acp-Connection-Id: $c" "$URL") == 202 ]] \
    || fail "DELETE $c not 202"
done
echo "smoke: PASS"
