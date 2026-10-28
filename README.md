# entire-stream

Streams live agent sessions to Entire: Claude Code, Pi and Codex sessions
to entire-api's live sessions, with the `entire stream` command.

## Stream Claude, Pi and Codex sessions to Entire (live, read-only)

`entire stream` streams this checkout's Claude Code sessions, and their
subagents (as linked child sessions), its Pi sessions and its Codex sessions
to entire-api, so entire.io shows them live. The content is the agent's own
transcript, converted with the CLI's transcript library (Pi's through a
streaming adapter in `internal/pi` until the CLI has one; Codex's from what
Codex's app-server daemon sends, or from its saved session file for an
attach, with the same mapping as the stored Codex transcript), so the live
view folds like the checkpoint. The session's model
is sent as a `config` event when a reply names a new one. Nothing can prompt
or control the agent, and nothing is written to its settings or files: no
hooks. The command is `entire stream`, the `entire-stream` binary from
`cmd/entire-stream`.

```text
entire stream claude [--context NAME] [-- claude-args…]   start a Claude session and stream it
entire stream pi [--context NAME] [-- pi-args…]           start a Pi session and stream it
entire stream codex [--context NAME] [-- codex-args…]     start a Codex session and stream it
entire stream attach claude:<session-id> [--context NAME]  stream a session that is already open
entire stream attach pi:<session-id> [--context NAME]      the same, for a Pi session
entire stream attach codex:<session-id> [--context NAME]   the same, for a Codex session (from its saved file)
entire stream list                                         this checkout's sessions, as claude:<id>, pi:<id> and codex:<id>
entire stream agent-help [--json]
```

Prerequisites:

- `entire login` (or `entire login --context NAME`), and the checkout's repo
  onboarded to Entire: `entire repo view --json` shows its `repoId` and
  `apiUrl`. Only a GitHub `origin` remote resolves. (`list` needs neither.)
- The plugin, built from this repository:

  ```sh
  go build -o ./bin/entire-stream ./cmd/entire-stream && entire plugin install ./bin/entire-stream
  ```

  To try a build without replacing the installed one, set `ENTIRE_PLUGIN_DIR`
  to a scratch directory before installing and keep it set while running it.

In the checkout (its root or any folder inside it; the agent runs there):

```sh
entire stream claude                          # a new session; then use Claude as usual
entire stream claude -- --resume <session>    # everything after -- goes to claude
entire stream claude -- --continue            # the newest session of this folder
entire stream list                            # claude:<id>, folder, last write, size, stream
entire stream attach claude:<session>         # a Claude started without entire stream; Ctrl-C stops
entire stream pi                              # a new Pi session
entire stream pi -- --continue                # the newest Pi session of this folder
entire stream attach pi:<session>             # a Pi started without entire stream; Ctrl-C stops
entire stream codex                           # a new Codex session, on Codex's daemon
entire stream codex -- resume <session>       # everything after -- goes to codex
entire stream codex -- resume --last          # the newest Codex session of this folder
entire stream attach codex:<session>          # any Codex session, from its saved file; Ctrl-C stops
```

`entire stream claude` checks the login and the repo, runs `claude` and exits
with its exit code. Ctrl-C goes to Claude. The session's ID must be known
before Claude starts, so it comes from Claude's arguments: none given adds
`--session-id <new uuid>`; `--session-id <uuid>` and `--resume <id>` (`-r`)
are used as given (Claude runs in the folder a resumed session ran in);
`--continue` (`-c`) becomes `--resume <the newest session of that folder>`.
The picker (`--resume` without an ID) and `--fork-session` without
`--session-id` are refused.

`entire stream pi` does the same for `pi`, and always runs it with
`--session <absolute file>`, chosen from Pi's arguments before Pi starts:
none given is a new session file in this folder's session folder;
`--session <file>` is that file (it must be in a session folder of Pi's
home, and may not exist yet); `--session <id>` is the checkout's one session
whose ID starts with it (Pi runs in the folder it ran in); `--continue`
(`-c`) is the newest session of this folder, or a new one. The picker
(`--resume`, `-r`), `--session-id`, `--fork`, `--no-session`,
`--session-dir`, `PI_CODING_AGENT_SESSION_DIR` and a `sessionDir` in Pi's
settings (`<Pi's home>/settings.json` or the project's `.pi/settings.json`)
are refused. Arguments after `--` are Pi's message text, passed on as they
are. The session's ID comes from the file's
header, so a new session's stream opens with Pi's first reply; if Pi exits
before one, nothing is streamed.

`entire stream codex` runs `codex` on Codex's app-server daemon (it starts
the daemon if it isn't running): it adds `--remote unix://` and `-C <the
folder>` itself, since a plain `codex` runs its session in-process, where
nothing outside it can see it. Codex can't be told a new session's ID, so
the session's thread is found on the daemon once Codex starts it (a new
thread of a user in this folder; two at once are refused as ambiguous); its
stream opens once Codex has saved its first turn. `resume <id>` resumes that
session (Codex runs in the folder it ran in; `--remote` and `-C` go after
`resume`), and `resume --last` the newest session of this folder. Other
subcommands (`exec`, `review`, `fork`, …), the resume picker, resuming by
name, `resume --last` with `-i` images, permission overrides (`-a`, `-s`,
`--approve-for-me`, `--dangerously-bypass-…`) with `resume` (Codex rejects
them on its daemon), `--no-daemon`, `--remote`, `-C`/`--cd`, `--worktree`,
`--help` and `--version` are refused. What the daemon sends is kept in
`.entire/tmp/codex/<session>.jsonl`, the stream's transcript.

`entire stream attach claude:<id>`, `pi:<id>` or `codex:<id>` streams a
session that is already running (or ran) in this checkout: its history,
then what it writes, until Ctrl-C. A bare ID, a Claude subagent's ID and
another checkout's session are refused. `attach codex:<id>` works for every
Codex session (plain `codex`, `codex exec`, an IDE's and the daemon's): it
follows the session's saved file in Codex's home
(`sessions/<y>/<m>/<d>/rollout-…-<id>.jsonl`), with neither `codex` nor its
daemon needed. Each step appears once it completes (no live text or command
output as it is written: those stay with the `entire stream codex` that
launched a session). A session Codex hasn't saved yet (it saves one at its
first prompt), one Codex compressed (`.jsonl.zst`: Codex compresses
inactive sessions; resuming it in Codex restores the file), a sub-agent's
and one whose file isn't in the format the stream can follow (an older
Codex's) are refused, with the reason. An attached Codex session ends only
on Ctrl-C, which leaves its stream open; a file removed or renamed while
followed is reported, and the attach stops. Attaching a session that `entire
stream codex` streamed starts a new stream: the two read different sources.

The only flag is `--context NAME` (the `entire` login context), on `claude`,
`pi`, `codex` and `attach`; `ENTIRE_CONTEXT=NAME entire stream …` works too
(the dispatcher forwards `ENTIRE_*`), but the CLI's global form `entire
--context NAME stream …` does not: the CLI rejects `live` as an unknown
command. Everything else comes from the environment:

- The checkout is the git root of the current folder; the agent runs in the
  current folder (a resumed session in the folder it ran in).
- `claude`, `pi`, `codex` and `entire` are run from `PATH`. Codex's daemon
  is the one `codex app-server daemon version` names; `list` never starts
  it (without it, `list` says so and lists Claude and Pi), and `attach`
  doesn't use it.
- Codex's home is `$CODEX_HOME`, else `~/.codex`: `attach` finds a Codex
  session's saved file there.
- Claude's home is `$CLAUDE_CONFIG_DIR`, else `~/.claude`. Entire's
  dispatcher filters `CLAUDE_CONFIG_DIR` out of a plugin's environment unless
  `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it; either way the launched
  `claude` and the observer see the same value.
- Pi's home is `$PI_CODING_AGENT_DIR`, else `~/.pi/agent`. The dispatcher
  filters it out the same way (`ENTIRE_PLUGIN_ENV=PI_CODING_AGENT_DIR`
  forwards it), and so any provider API key `pi` reads from the environment
  (forward it too, or keep it in Pi's own login).
- Local development: `ENTIRE_STREAM_API=URL` (an entire-api base URL) and
  `ENTIRE_STREAM_REPO_ID=ULID` replace the resolved target (with both, `entire
  repo view` isn't run). The live link is the API's event stream URL. The URL
  (this one or the resolved one) must be `https`, or plain `http` only to
  `localhost`, `127.0.0.1` or `::1`; anything else is refused before `claude`
  starts.

```sh
ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire stream claude --context localhost:8180
ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire stream pi --context localhost:8180
```

There, `go run ./tools/stream-replay --context localhost:8180 --api
http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --check --session <id> --transcript ~/.claude/projects/<the directory Claude
ran in, each non-alphanumeric character as ->/<id>.jsonl` prints `MATCH` when the server's
snapshot matches the transcript (add `--expect-open` for an attached session,
which stays open). For a Pi session add `--agent pi` and pass its session file
(`~/.pi/agent/sessions/<folder>/<time>_<id>.jsonl`).

For the viewer, `go run ./tools/live-session-fake --context localhost:8180 --api http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --repo-slug <forge/project/repo> --scenario tools` plays a scripted session (`basic`, `tools`, `long` or `drop`) with what a Claude transcript doesn't give yet: turn events, replies growing a few words at a time, drop records. It prints each session's viewer link, and Ctrl-C closes the sessions as detached.

Status never lands in the agent's terminal UI. `entire stream claude`'s (or
`pi`'s or `codex`'s) stderr shows the target and the log path before the
agent starts, and after it exits a summary per session (`session <id>:
closed, N events acked`, or open, plus anything that stopped streaming).
While it runs, status (each session's live link, retries, refusals) goes to
`.entire/tmp/stream.log`. `attach` prints status to stderr.

Only the agent exiting under `entire stream claude`, `pi` or `codex` closes
a stream. Stopping otherwise (Ctrl-C on `attach`, a crash) leaves it open,
and the next `entire stream claude -- --resume <id>`, `entire stream pi --
--session <id>`, `entire stream codex -- resume <id>` or `attach` resumes it
from the last acked event, with nothing lost or duplicated. Network and
server failures are retried. Resuming a closed session starts a new stream
that sends the whole transcript.

Files, in `.entire/tmp/` (kept out of git: `/.entire/tmp/` is added to
`.git/info/exclude` unless the CLI's `.entire/.gitignore` ignores it already):
`streams/`, a `<session>.json` and its `.lock` per session (its stream ID and
acked events; one `entire stream claude`, `pi`, `codex` or `attach` per
session at a time), `stream.log` and `stream.log.1`, and
`codex/<session>.jsonl` (what Codex's daemon sent for each followed session;
not cleaned up yet). A symbolic link at `.entire`, `.entire/tmp` or one of
these files is refused.

Limits:

- **Content is not redacted yet**: use it only in local or trusted environments.
- `/clear`, or `/resume` of another conversation inside a running Claude,
  switches to a new session ID that isn't followed; the first session's
  stream goes quiet. `entire stream list` shows the new ID at the top, to
  `attach` it. The same holds for `/new`, `/resume` and `/fork` inside Pi.
- Pi subagents (separate `pi` processes started by extensions) aren't
  linked or followed, and neither are Codex's.
- Codex: `entire stream codex` runs sessions on Codex's daemon (see above);
  `/new`, `/resume` and `/fork` inside a running Codex start another
  session, which is reported, not followed. Model calls finished before
  `entire stream codex` subscribed (a new session's first moments) have no
  token usage live: the daemon's history carries none. An attached Codex
  session shows each step once it completes; compressed (`.jsonl.zst`) and
  sub-agent sessions can't be attached. `list` shows Codex's sessions only
  while its daemon runs, so a plain session is attached by its ID. `list` shows at
  most 200 Codex sessions of the checkout, found among the 4,000 most
  recent of every folder (it says so when it stops there).
- An attached session never gets `session.close` (there is no end signal): it
  stays open until the next run or the server's retention.
- The `--resume` picker and `--fork-session` without `--session-id` are
  refused.
- One `entire stream claude`, `pi`, `codex` or `attach` per session at a
  time (the session's stream state lock); different sessions of one checkout
  stream side by side, each from its own `entire stream claude`, `pi`,
  `codex` or `attach`. A new Pi or Codex session's ID is known only once Pi
  writes its file or Codex's daemon starts its thread, so a clash with it
  shows then, as its stream failing to start.
- No turn events (`turn.start`, `turn.end`: postponed). Subagents are child
  sessions, linked from the parent by `subagent.spawned`.
- Repo resolution needs a GitHub `origin` remote (or `ENTIRE_STREAM_API` and
  `ENTIRE_STREAM_REPO_ID`).
- Open sessions idle for 1 h drop off the session list (no heartbeat yet);
  they stay reachable by ID.
- The server caps a session at 32 MiB: past it that stream stops
  (`session_too_large`), and the checkpoint keeps the full record.
- A transcript line over 64 MiB is not streamed (it is reported in the status:
  `.entire/tmp/stream.log` while the agent runs, stderr for `attach`); the
  stream goes on after it, and the checkpoint keeps it.
- Images stream inline. One that would put its message over 1 MiB is
  replaced by a note (`[entire-stream: N-byte image omitted, …]`); the
  message's text stays, and the checkpoint keeps the image.

Details: [the spec](docs/specs/claude-stream.md),
[the architecture](docs/stream-architecture.md) and
[the follow-ups](docs/stream-followups.md).

## Development

Tooling is pinned in `mise.toml` (Go, golangci-lint, shellcheck); `mise
install` sets it up.

```sh
mise run build     # entire-stream and the tools into bin/
mise run test      # unit tests
mise run test:ci   # unit tests with -race (what CI runs)
mise run lint      # golangci-lint, gofmt, go mod tidy, shellcheck, mise.toml
mise run check     # fmt + lint + test:ci
```

golangci-lint uses the linter set from entireio/cli but only reports issues
introduced since the merge base with `origin/main` (see `.golangci.yaml`);
run `git fetch origin main` if it complains that the ref is missing.

`internal/archtest` enforces the layering of
[the architecture](docs/stream-architecture.md). Codex sessions were
streamed by an earlier prototype over the
[Agent Client Protocol](https://agentclientprotocol.com); it was removed,
and `internal/codex` streams them through Codex's app-server daemon.
`tools/codex-capture` (a dev tool) records the daemon's messages beside a
real Codex session, for the Codex stream's design and fixtures.
