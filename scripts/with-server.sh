#!/usr/bin/env bash
# Builds acp-debug-server, starts it on a free loopback port, and runs the
# given command with the server's /acp URL appended as its last argument.
# The server is stopped when the command exits; its output is shown only if
# the command fails.
#
# usage: scripts/with-server.sh <command> [args...]
set -euo pipefail

[[ $# -gt 0 ]] || { echo "usage: $0 <command> [args...]" >&2; exit 2; }

TMP="$(mktemp -d)"
PID=""
trap '[[ -n "$PID" ]] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null; rm -rf "$TMP"' EXIT

go build -o "$TMP/acp-debug-server" ./cmd/acp-debug-server
"$TMP/acp-debug-server" --addr 127.0.0.1:0 > "$TMP/server.log" 2>&1 &
PID=$!

URL=""
for _ in $(seq 100); do
  URL="$(sed -n 's|^acp-debug-server listening on \(http://[^ ]*/acp\) .*|\1|p' "$TMP/server.log")"
  [[ -n "$URL" ]] && break
  kill -0 "$PID" 2>/dev/null || break
  sleep 0.1
done
if [[ -z "$URL" ]]; then
  echo "with-server: acp-debug-server did not start" >&2
  cat "$TMP/server.log" >&2
  exit 1
fi

status=0
"$@" "$URL" || status=$?
if [[ $status -ne 0 ]]; then
  echo "with-server: command failed ($status); server log:" >&2
  cat "$TMP/server.log" >&2
fi
exit "$status"
