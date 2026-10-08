# Session streaming PoC — runbook

Reproduces `entire session stream`: an existing Claude Code or Codex session's
new turns rendered in the ACP debug server's viewer. Validated on macOS with
Claude Code 2.1.294, Codex CLI 0.160.1 against the shared Codex app-server
daemon 0.161.0, Go 1.27.1.

## 1. Build and install

```sh
# this repo (entire-stream), branch cli-plugin-stream-session
go build -o bin/ ./cmd/...                 # acp-debug-server, acp-chat, entire-stream
# core CLI (entireio/cli), branch cli-plugin-stream-session
go build -o /tmp/entire ./cmd/entire       # contains the `session stream` bridge
/tmp/entire plugin install ./bin/entire-stream   # local install: links into the managed plugin dir
/tmp/entire session stream --help
```

No plugin metadata file is needed for a local install. `ENTIRE_PLUGIN_DIR`
selects another managed plugin directory (the demo used a scratch one).
`entire-stream` can also be run directly during development; the public
interface is `entire session stream`.

## 2. Server

```sh
./bin/acp-debug-server --addr 127.0.0.1:8787 --compact
export ENTIRE_STREAM_SERVER=http://127.0.0.1:8787/acp   # or pass --server URL
```

The debug server has no authentication: keep it on loopback. To use one on
another machine, run it there on its loopback and tunnel
(`ssh -N -L 8787:127.0.0.1:8787 host`), then use the local URL above. (The
remote run was waived for this PoC; see the progress notes.)

## 3. Provider setup

**Claude Code:** install the hooks once (merged into the settings file; other
hooks are kept; a backup is written next to it):

```sh
entire session stream setup claude                 # ~/.claude/settings.json
entire session stream setup claude --settings <project>/.claude/settings.local.json
```

Running sessions pick the hooks up on their next event; a session appears in
the picker after its first hook. A session started before setup can also be
streamed with `--transcript <path>`.

**Codex:** nothing to install. Only sessions running in the shared
app-server daemon are visible (`codex app-server daemon version` shows it).
If a newer daemon refuses the TUI ("Background server has incompatible
feature settings"), do not restart a daemon that hosts other work; matching
the flag for that TUI (`codex --enable api_key_model_discovery`) worked here.

## 4. Stream

```sh
entire session stream                       # picker, then the status screen
entire session stream list                  # what the picker shows
entire session stream codex:<thread-id>     # direct
entire session stream claude:<session-id>
entire session stream claude:<id> --plain   # status lines instead of the screen
```

The screen shows the full source and remote IDs and the viewer URL
(`http://127.0.0.1:8787/debug/view#<remote-id>`). Capture starts at the
**next** turn: history and a turn already running are not sent. Counts are
native records accepted over HTTP, not rendered messages — check the viewer.
Claude text arrives per tool batch or at turn end; a denied or interrupted
Claude turn completes in the viewer at Claude's idle notification (~60 s) or
the next prompt.

## 5. Stop, failure, restart

- `[s]` stops streaming and keeps the final state; `[q]`/Ctrl-C stops and exits.
- From another terminal: `entire session stream stop <provider>:<id>`.
- Stopping detaches only the observer (Codex `thread/unsubscribe`; Claude
  hooks keep returning immediately). The agent, its turn and its approvals
  are untouched; approvals are only ever answered in the agent's own client.
- A lost server, a refused or uncertain upload, or a full queue ends the
  stream as `ERROR / INCOMPLETE` (exit 1); unsent records are discarded and
  nothing is retried. Restart the command: it creates a new remote session
  and a new next-turn boundary.

## 6. Checks

```sh
go test -race ./...
mise run test:stream-e2e                     # also part of go test ./...
scripts/with-server.sh scripts/smoke.sh      # includes the native-stream step
mise run test:interop
# core CLI: mise run check
```

## 7. Cleanup

```sh
entire session stream setup claude --remove [--settings PATH]
entire plugin remove stream
rm -rf /tmp/entire-stream-$(id -u)          # sockets and Claude discovery records
```

Codex keeps its own rollout files for any threads used; a Codex "trust this
folder" choice is stored in `~/.codex/config.toml`.
