#!/usr/bin/env bash
# End-to-end check of entire-stream's self-update (internal/selfupdate) on
# macOS and Linux, with an entire CLI binary (a release, or a local build)
# and a mock release host: nothing is published and nothing outside a temporary directory is
# touched, except entire-stream's self-update state in the user cache
# directory, which is backed up and restored.
#
#   scripts/selfupdate-e2e/run.sh [path/to/entire]
#
# The CLI binary defaults to $ENTIRE_BIN, then the `entire` on PATH; it must
# be v0.13.3 or later. Set KEEP=1 to keep the work directory. Steps:
#   1. publish mock release v0.0.1 (a file:// git repo whose
#      entire-plugin.yml points download_url at a loopback HTTP server);
#   2. install it with `entire plugin install`;
#   3. commands that must not self-update (version, list, -h) don't;
#   4. `entire stream claude` (fake claude) stamps, records 0.0.1 and runs
#      `entire plugin upgrade stream`, which finds nothing newer;
#   5. publish v0.0.2; within the hour nothing happens;
#   6. after the hour (stamp aged), a run upgrades the plugin to 0.0.2 while
#      it is still running;
#   7. the next run says "entire-stream updated 0.0.1 → 0.0.2", once.
set -euo pipefail

stream_src=$(cd "$(dirname "$0")/../.." && pwd)
entire_bin=${1:-${ENTIRE_BIN:-$(command -v entire || true)}}
[[ -x $entire_bin ]] || { echo "no entire CLI binary: pass its path or set ENTIRE_BIN" >&2; exit 1; }
work=$(mktemp -d "${TMPDIR:-/tmp}/selfupdate-e2e.XXXXXX")
goos=$(go env GOOS)
goarch=$(go env GOARCH)
version_var=github.com/entireio/entire-stream/internal/stream/agentrun.version

case $goos in
darwin) state="$HOME/Library/Caches/entire-stream" ;;
*) state="${XDG_CACHE_HOME:-$HOME/.cache}/entire-stream" ;;
esac

step() { printf '\n== %s\n' "$*"; }
pass() { printf 'PASS: %s\n' "$*"; }
fail() {
	printf 'FAIL: %s\n' "$*" >&2
	if [[ -f $state/self-update.log ]]; then
		printf -- '--- self-update.log\n' >&2
		cat "$state/self-update.log" >&2
	fi
	exit 1
}
mtime() { if [[ $goos == darwin ]]; then stat -f %m "$1"; else stat -c %Y "$1"; fi; }
sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }

server_pid=
# state_ours: $state has been moved aside (or there was none), so cleanup
# may remove what the test left there and put the user's back. Until then,
# an exit (a failed mv, Ctrl-C) must not touch it.
state_ours=
cleanup() {
	if [[ -n $server_pid ]]; then
		kill "$server_pid" 2>/dev/null || true
		wait "$server_pid" 2>/dev/null || true
	fi
	if [[ -n $state_ours ]]; then
		rm -rf "$state"
		if [[ -d $work/state-backup ]]; then mv "$work/state-backup" "$state"; fi
	fi
	if [[ ${KEEP:-} == 1 ]]; then echo "work directory kept: $work"; else rm -rf "$work"; fi
}
trap cleanup EXIT

if [[ -e $state ]]; then mv "$state" "$work/state-backup"; fi
state_ours=1

step "copy the entire CLI ($entire_bin) and build the helpers into $work/bin"
mkdir -p "$work/bin"
cp "$entire_bin" "$work/bin/entire"
"$work/bin/entire" version
# One binary, two names: it acts on the name it is run as.
(cd "$stream_src" && go build -o "$work/serve" ./scripts/selfupdate-e2e/testdata/helper.go)
cp "$work/serve" "$work/bin/claude"

# Our CLI first on PATH (the self-update finds `entire` there), plugins in
# the work directory, file:// plugin remotes allowed (the upgrade inherits
# this environment), and no update check of the CLI itself.
export PATH="$work/bin:$PATH"
export ENTIRE_PLUGIN_DIR="$work/plugins"
export ENTIRE_TEST_ALLOW_FILE_REMOTES=1
export ENTIRE_NO_AUTO_UPDATE=1
# The fake claude returns at once; only step 5 needs a run that lasts.
export ENTIRE_TEST_FAKE_CLAUDE_SECONDS=0

step "start the mock release host"
mkdir -p "$work/releases"
"$work/serve" "$work/releases" "$work/port" &
server_pid=$!
for _ in $(seq 50); do [[ -s $work/port ]] && break; sleep 0.1; done
[[ -s $work/port ]] || fail "release host did not start"
port=$(cat "$work/port")
echo "http://127.0.0.1:$port/"

# The runs stream to that host, not to Entire: a stand-in login (`entire
# auth token` prints ENTIRE_TOKEN; nothing verifies it here), the API and a
# repo ID, so a run starts its agent without a login and the upgrade can
# land while it is running.
b64url() { printf '%s' "$1" | base64 | tr '+/' '-_' | tr -d '=\n'; }
ENTIRE_TOKEN="$(b64url '{"alg":"RS256","typ":"JWT"}').$(b64url '{"aud":["https://entire.io"],"sub":"selfupdate-e2e","exp":4102444800}').eA"
export ENTIRE_TOKEN
export ENTIRE_STREAM_API="http://127.0.0.1:$port"
export ENTIRE_STREAM_REPO_ID=01ARZ3NDEKTSV4RRFFQ69G5FAV

repo="$work/repo"
git init -q "$repo"
git -C "$repo" config user.email e2e@example.invalid
git -C "$repo" config user.name selfupdate-e2e
# Throwaway repos: no signing (it may prompt, or fail without its agent).
git -C "$repo" config commit.gpgsign false
git -C "$repo" config tag.gpgsign false
cat >"$repo/entire-plugin.yml" <<EOF
$(cat "$stream_src/entire-plugin.yml")
download_url: "http://127.0.0.1:$port/{tag}/{asset}"
EOF
git -C "$repo" add entire-plugin.yml
git -C "$repo" commit -q -m "mock entire-stream"

# release VERSION: build entire-stream stamped VERSION, publish it as
# goreleaser would (archive + checksums.txt) and tag the mock repo.
release() {
	local v=$1 dir="$work/releases/v$1" stage="$work/stage-$1"
	mkdir -p "$dir" "$stage"
	(cd "$stream_src" && CGO_ENABLED=0 go build -trimpath -ldflags "-X $version_var=$v" -o "$stage/entire-stream" ./cmd/entire-stream)
	local archive="entire-stream_${v}_${goos}_${goarch}.tar.gz"
	tar -czf "$dir/$archive" -C "$stage" entire-stream
	printf '%s  %s\n' "$(sha256 "$dir/$archive")" "$archive" >"$dir/checksums.txt"
	git -C "$repo" tag "v$v"
	echo "released v$v"
}

# The self-update e2e test runs against the latest released entire CLI binary,
# which may predate `entire redaction-config`.
export ENTIRE_STREAM_ALLOW_BUILTIN_REDACTION=1

# run_stream: `entire stream claude` in a scratch checkout; its stderr goes
# to $work/stderr. The result doesn't matter (no ingest here), only that the
# command ran: the self-update runs before it does anything.
checkout="$work/checkout"
git init -q "$checkout"
git -C "$checkout" -c user.email=e2e@example.invalid -c user.name=e2e -c commit.gpgsign=false commit -q --allow-empty -m init
run_stream() { (cd "$checkout" && entire stream claude 2>"$work/stderr" >/dev/null) || true; }
installed_version() { entire stream version | awk '{print $2}'; }

step "1. publish v0.0.1 and install it from the mock repo"
release 0.0.1
entire plugin install "file://$repo" --yes
[[ $(installed_version) == 0.0.1 ]] || fail "installed version is $(installed_version), want 0.0.1"
pass "installed entire-stream 0.0.1 ($(entire plugin list | grep stream))"

step "2. version, list and -h don't self-update"
entire stream version >/dev/null
(cd "$checkout" && entire stream list >/dev/null 2>&1) || true
entire stream claude -h >/dev/null 2>&1 || true
[[ ! -e $state/self-update.stamp ]] || fail "a non-agent command stamped a self-update"
pass "no stamp"

step "3. a run saves the self-update state and checks for a release"
run_stream
[[ -f $state/self-update.stamp ]] || fail "no $state/self-update.stamp"
[[ $(cat "$state/last-run-version") == 0.0.1 ]] || fail "last-run-version is $(cat "$state/last-run-version")"
for _ in $(seq 60); do grep -q "up to date" "$state/self-update.log" 2>/dev/null && break; sleep 1; done
grep -q "up to date" "$state/self-update.log" || fail "the upgrade did not report up to date"
pass "state saved in $state: $(cd "$state" && echo *)"
echo "self-update.log: $(cat "$state/self-update.log")"

step "4. publish v0.0.2; within the hour a run does not upgrade"
release 0.0.2
before=$(mtime "$state/self-update.stamp")
run_stream
sleep 3
[[ $(mtime "$state/self-update.stamp") == "$before" ]] || fail "the stamp moved within the hour"
[[ $(installed_version) == 0.0.1 ]] || fail "upgraded within the hour"
pass "still 0.0.1, stamp unchanged"

step "5. an hour later a run upgrades the plugin, while it is running"
touch -t 202001010000 "$state/self-update.stamp"
(cd "$checkout" && ENTIRE_TEST_FAKE_CLAUDE_SECONDS=10 entire stream claude 2>"$work/stderr" >/dev/null) &
run_pid=$!
upgraded=
for _ in $(seq 60); do
	if [[ $(installed_version) == 0.0.2 ]]; then upgraded=1; break; fi
	sleep 1
done
running=no
kill -0 "$run_pid" 2>/dev/null && running=yes
wait "$run_pid" || true
[[ -n $upgraded ]] || fail "not upgraded to 0.0.2 while the run lasted"
[[ $running == yes ]] || fail "the run had ended before the upgrade landed; its stderr: $(cat "$work/stderr")"
pass "upgraded to 0.0.2 while the run that started it was still running"
echo "self-update.log: $(cat "$state/self-update.log")"

step "6. the next run says it was updated, once"
run_stream
grep -q "entire-stream updated 0.0.1 → 0.0.2" "$work/stderr" || fail "no update note; stderr: $(cat "$work/stderr")"
pass "$(grep 'entire-stream updated' "$work/stderr")"
run_stream
! grep -q "entire-stream updated" "$work/stderr" || fail "the update note was repeated"
pass "not repeated"

printf '\nALL PASSED\n'
