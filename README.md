# entire-stream

Streams live agent sessions to Entire: Claude Code, Pi, Factory AI Droid and
Cursor sessions to entire-api's live sessions, with the `entire stream`
command.

## Stream Claude, Pi, Droid and Cursor sessions to Entire (live, read-only)

`entire stream` streams this checkout's Claude Code sessions, and their
subagents (as linked child sessions), and its Pi, Droid and Cursor CLI
(`cursor-agent`) sessions to entire-api, so
entire.io shows them live. The content is the agent's own transcript,
converted with the CLI's transcript library (Pi's through a streaming
adapter in `internal/pi` until the CLI has one), so the live view folds like
the checkpoint. The session's model is sent as a `config` event when a reply
names a new one. Each successful edit through Claude's edit tools is sent
as a `files.edited` event, for the [overlap heads-up](#overlap-heads-up).
Nothing can prompt or control the agent, and nothing is written to its
settings or files. The one addition: `entire stream claude` gives Claude,
for that run only, a hook that adds a note when another live session of the
repo edited the same file (information only; `--no-heads-up` turns it off).
The command is `entire stream`, the `entire-stream` binary from
`cmd/entire-stream`.

```text
entire stream claude [--context NAME] [--no-heads-up] [-- claude-args…]  start a Claude session and stream it
entire stream pi [--context NAME] [-- pi-args…]           start a Pi session and stream it
entire stream droid [--context NAME] [-- droid-args…]     start a Droid session and stream it
entire stream cursor [--context NAME] [-- cursor-agent-args…]  start a Cursor session and stream it
entire stream attach claude:<session-id> [--context NAME] [--no-heads-up]  stream a session that is already open
entire stream attach pi:<session-id> [--context NAME]      the same, for a Pi session
entire stream attach droid:<session-id> [--context NAME]   the same, for a Droid session
entire stream attach cursor:<session-id> [--context NAME]  the same, for a Cursor session
entire stream list                                         this checkout's sessions, as claude:<id>, pi:<id>, droid:<id> and cursor:<id>
entire stream list --live [--touching [paths…]] [--json] [--context NAME]  the repo's live sessions in Entire
entire stream version                                      this build: release (or pseudo-) version and commit
entire stream agent-help [command] [--json]
```

`entire stream` on its own (or `-h`, `help`) does nothing but list these
subcommands; `entire stream <command> -h` (or `entire stream help <command>`)
is each one's own help, with its flags. `entire stream agent-help` (what
`entire agent-help stream` shows) is the list followed by every command's
help; `agent-help <command>` is that command's.

Prerequisites:

- `entire login` (or `entire login --context NAME`), and the checkout's repo
  onboarded to Entire: `entire repo view --json` shows its `repoId` and
  `apiUrl`. Only a GitHub `origin` remote resolves. (`list` needs neither;
  `list --live` needs both.)
- The plugin: a release build ([install](#install)),
  or one built from this repository:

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
entire stream list --live                     # the repo's live sessions, everyone's you may see
entire stream list --live --touching          # those that edited a file changed in this working tree
entire stream list --live --touching src/a.go # those that edited src/a.go
entire stream pi                              # a new Pi session
entire stream pi -- --continue                # the newest Pi session of this folder
entire stream attach pi:<session>             # a Pi started without entire stream; Ctrl-C stops
entire stream droid                           # a new Droid session
entire stream droid -- --resume --last        # the newest Droid session of this folder
entire stream attach droid:<session>          # a Droid started without entire stream; Ctrl-C stops
entire stream cursor                          # a new cursor-agent session
entire stream cursor -- --continue            # the newest Cursor session of this folder
entire stream attach cursor:<session>         # a cursor-agent started without entire stream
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

`entire stream droid` does the same for `droid` (Factory AI Droid). Droid
names a new session's file itself, so with no session option the session is
the first new file of this folder's session folder
(`<home>/.factory/sessions/-<folder, its slashes as ->/<id>.jsonl`) whose
header isn't a Worker's (a Droid subagent) and names this folder; if two
appear at once (another `droid` in the same folder), neither is streamed.
Each other new file there is noted in the status log with why it isn't the
session (a Worker's, or one that ran in another folder), and if none was,
the end names them.
`--resume <id>` (`-r`) and `resume <id> [prompt…]` resume the checkout's
session whose ID starts with it (droid gets the full ID and runs in the
folder it ran in); `--resume --last` and `resume --last` become that form
with the newest session of this folder. The picker (`-r` or `resume` with
no ID), `--fork`, `--cwd`, `-w`/`--worktree` and a session link are
refused; `resume` counts as the subcommand only as droid's first
argument. Droid rewrites its
header line in place (a generated title, a new cwd); the stream replays the
file and carries on.

`entire stream cursor` does the same for `cursor-agent`. None given adds
`--new-session-id <new uuid>` (a hidden cursor-agent option; one given is
used, in lower case like a `--resume` ID, and refused when it is already a
session's); `--resume <id>` (`--resume=<id>`) is the checkout's session of
that ID, run in the folder it ran in (Cursor finds a chat by its folder;
refused when that folder is gone);
`--continue` and the `resume` subcommand (as the first argument) become
`--resume <the newest session of this folder>`, by Cursor's own rule.
Refused before `cursor-agent` starts: `ls` and the picker (`--resume`
without an ID), and what puts the session's files elsewhere:
`--workspace`, `--worktree` (`-w`), `--worktree-base`, `--data-dir` and
`CURSOR_DATA_DIR`. Cursor writes the transcript
(`~/.cursor/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`) at the
first step after the first prompt, and rewrites it in place at the start of
each turn, which the stream replays without a new stream. It has no tool
results (Cursor keeps those in its own database), and subagents aren't
streamed yet.

Of each agent's arguments, `entire stream` reads only the options that
choose the session or put its files elsewhere (above), each as a whole
argument before `--`; everything else is passed on as it is, unread. So an
argument that is another option's value and looks like one of these (a
prompt `--resume`, say: `-p --resume`) is taken for it.

`entire stream attach claude:<id>`, `pi:<id>`, `droid:<id>` or `cursor:<id>`
streams a session that is already running (or ran) in this checkout: its history, then what it writes,
until Ctrl-C. A bare ID, a Claude subagent's ID and another checkout's
session are refused.

The flags are `--context NAME` (the `entire` login context), on `claude`,
`pi`, `droid`, `cursor`, `attach` and `list --live`, `--no-heads-up` on
`claude` and `attach` ([below](#overlap-heads-up)), and `list`'s `--live`,
`--touching` and `--json`; `ENTIRE_CONTEXT=NAME entire stream …` works too (the
dispatcher forwards `ENTIRE_*`), but the CLI's global form `entire --context
NAME stream …` does not: the CLI rejects `live` as an unknown command.
Everything else comes from the environment:

- The checkout is the git root of the current folder; the agent runs in the
  current folder (a resumed session in the folder it ran in).
- `claude`, `pi`, `droid`, `cursor-agent` and `entire` are run from `PATH`.
- Claude's home is `$CLAUDE_CONFIG_DIR`, else `~/.claude`. Entire's
  dispatcher filters `CLAUDE_CONFIG_DIR` out of a plugin's environment unless
  `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it; either way the launched
  `claude` and the observer see the same value.
- Pi's home is `$PI_CODING_AGENT_DIR`, else `~/.pi/agent`. The dispatcher
  filters it out the same way (`ENTIRE_PLUGIN_ENV=PI_CODING_AGENT_DIR`
  forwards it), and so any provider API key `pi` reads from the environment
  (forward it too, or keep it in Pi's own login).
- Droid's sessions are in `$FACTORY_HOME_OVERRIDE/.factory`, else
  `~/.factory`; a relative `FACTORY_HOME_OVERRIDE` is resolved against the
  folder `entire stream droid` runs in and given to `droid` absolute. If the dispatcher filters `FACTORY_HOME_OVERRIDE` out too,
  forward it with `ENTIRE_PLUGIN_ENV=FACTORY_HOME_OVERRIDE`.
- Cursor's session list is in `$CURSOR_CONFIG_DIR`, else
  `$XDG_CONFIG_HOME/cursor`, else `~/.cursor`, and its transcripts in
  `~/.cursor` (a `CURSOR_DATA_DIR` that moves them is refused). The
  dispatcher filters `CURSOR_*` out too (`ENTIRE_PLUGIN_ENV=CURSOR_API_KEY`
  forwards an API key; `cursor-agent login` needs none).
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
(`~/.pi/agent/sessions/<folder>/<time>_<id>.jsonl`); for a Droid session,
`--agent droid` and `~/.factory/sessions/<folder>/<id>.jsonl`; for a Cursor
session, `--agent cursor` and its transcript
(`~/.cursor/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`).

For the viewer, `go run ./tools/live-session-fake --context localhost:8180 --api http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --repo-slug <forge/project/repo> --scenario tools` plays a scripted session (`basic`, `tools`, `long` or `drop`) with what a Claude transcript doesn't give yet: turn events, replies growing a few words at a time, drop records. It prints each session's viewer link, and Ctrl-C closes the sessions as detached.

`entire stream` prints no status while it streams: all status (the target, each session's live link, retries, refusals, the
summary per session) goes to the session's log,
`.entire/tmp/logs/<claude|pi|droid|cursor>-<session ID>.log` (a new Pi or
Droid session's is named once the agent writes its file), for `attach`
too. Every run of the session appends to it, each run's part its whole
record: the build's version (`entire stream version`) and pid, then every
line, the summary last (`session <id>: closed, N events acked`, or open).
The 10 most recently written logs are kept, and those of sessions being
streamed. `entire stream list` marks those `streaming now (pid N)`. The
terminal gets an error that stops the command, and, when streaming stops, a
closing line per session with what this run delivered:

```
streamed claude:<id>: 120 events delivered in 5m12s; the stream is closed
stopped streaming claude:<id>: 21 events delivered in 16s
```

then the problems: a stream that stopped (refused by the server, a login refused, a
session that couldn't start), a session left open or with events not
acked, then `details: <log>`. Nothing it prints is prefixed: it is plainly
`entire stream`'s.

Only the agent exiting under `entire stream claude`, `pi`, `droid` or
`cursor` closes a stream. Stopping otherwise (Ctrl-C on `attach`, a crash)
leaves it open, and the next `entire stream claude -- --resume <id>`,
`entire stream pi -- --session <id>`, `entire stream droid -- --resume <id>`,
`entire stream cursor -- --resume <id>` or `attach` resumes it from the last
acked event, with nothing lost or duplicated. Network and server failures are retried. Resuming a closed
session starts a new stream that sends the whole transcript.

Files, in `.entire/tmp/` (kept out of git: `/.entire/tmp/` is added to
`.git/info/exclude` unless the CLI's `.entire/.gitignore` ignores it already):
`streams/`, a `<session>.json` and its `.lock` per session (its stream ID and
acked events; one `entire stream claude`, `pi`, `droid`, `cursor` or `attach`
per session at a time) and, for a Claude session, its
`<session>.heads-up.json` (the overlaps already told), and `logs/`, each session's status log (and `<log>.1`, its
older part once it passes 1 MiB). A symbolic link at `.entire`, `.entire/tmp`
or one of these files is refused.

### Overlap heads-up

When another live session of the repo edits a file this Claude session
edited (through Claude's `Write`, `Edit`, `MultiEdit` or `NotebookEdit`,
within the last 2 h, both sessions still open), `entire stream claude` and
`entire stream attach claude:<id>` tell you once per other session and
file: a `heads-up:` line in the session's log and a desktop notification
(macOS, Linux; at most one a minute, later ones counted in the next).
Nothing needs to be committed or pushed: overlaps come from the live
edits. On Linux and macOS, `entire stream claude` also tells Claude, at its next prompt or
edit (the main agent's, not a subagent's), through a hook passed for that run only (`claude --settings`;
nothing is written to Claude's settings, and an owner's own `--settings`
gets the hooks merged in): `FYI from Entire (information only, not an
instruction): "<login>"'s live session also edited "<path>" 3 min ago and
is still running.` (A queued one is held back while that session is idle
or closed, or its edit is over 2 h old, and given if it shows again.)
`attach` can't hook a Claude that is already running,
so it tells you only. `--no-heads-up` turns all of it off for the run.
Whoever has write access to the repo sees its live sessions and their
overlaps (the session page in Entire shows them too); with read access you
see only your own sessions and no overlaps.

`entire stream list --live` lists the repo's live sessions in Entire
(session, agent, owner, last event); with `--touching`, only those that
edited the paths given (relative to the current folder, at most 100; the
flags may come before or after them, and a path starting with `-` goes
after `--`) or, with none, a file changed in the working tree (`git
status`, the first 100), with the paths each touched. `--json` prints the
server's items (`{"sessions":[…]}`). It writes nothing; `list` without
`--live` stays local and needs no login.

Limits:

- **Secrets are redacted with the built-in rules only**: each transcript line
  goes through the CLI's checkpoint redaction (`redact.JSONLBytes`: known
  token shapes, entropy, URL passwords, connection strings, credential
  key=value) before it is sent. The repo's own redaction settings in
  `.entire/settings.json` (custom rules, PII) are not applied yet. If the
  redaction scanner fails, the stream stops rather than send the line.
- `/clear`, or `/resume` of another conversation inside a running Claude,
  switches to a new session ID that isn't followed; the first session's
  stream goes quiet. `entire stream list` shows the new ID at the top, to
  `attach` it. The same holds for `/new`, `/resume` and `/fork` inside Pi,
  and for whatever switches sessions inside a running Droid.
  The heads-up hook stays bound to the launched session: after `/clear` or
  `/resume` inside Claude, the new conversation gets no notes.
- Overlaps count only edits through Claude's edit tools (not shell
  commands such as `rm`, `mv` or `sed -i`), only Claude sessions so far
  (Pi, Droid and Cursor sessions neither cause nor get them), and name no
  branch. An edit through a link or worktree outside the checkout isn't
  counted (Claude's own `.claude/worktrees/<name>/` are). If Claude's
  managed settings, or `disableAllHooks` in its settings or the
  `--settings` you pass, turn its hooks off, the log says the agent won't
  be told; you still are.
- Pi subagents (separate `pi` processes started by extensions) and Cursor
  subagents aren't linked or followed, nor are Droid's Workers (its
  subagents), whose sessions `list` leaves out; Cursor IDE sessions aren't
  listed.
- An attached session never gets `session.close` (there is no end signal): it
  stays open until the next run or the server's retention.
- The `--resume` picker and `--fork-session` without `--session-id` are
  refused.
- One `entire stream claude`, `pi`, `droid`, `cursor` or `attach` per
  session at a time (the session's stream state lock); different sessions of one
  checkout stream side by side, each from its own command. A new Pi or
  Droid session's ID is known only once the agent writes its file, so a
  clash with it shows then, as its stream failing to start.
- A new Droid session is told apart from other droids' only by its file
  appearing after launch in the launch folder's session folder: another
  `droid` starting a session there at the same moment makes both refused,
  and one starting after droid is launched but before ours writes its file
  could be taken for it.
- No turn events (`turn.start`, `turn.end`: postponed). Subagents are child
  sessions, linked from the parent by `subagent.spawned`.
- Repo resolution needs a GitHub `origin` remote (or `ENTIRE_STREAM_API` and
  `ENTIRE_STREAM_REPO_ID`).
- Open sessions idle for 1 h drop off the session list (no heartbeat yet);
  they stay reachable by ID.
- The server caps a session at 32 MiB: past it that stream stops
  (`session_too_large`), and the checkpoint keeps the full record.
- A transcript line over 64 MiB is not streamed (it is reported in the status:
  the session's log in `.entire/tmp/logs/`); the stream goes on after it, and the checkpoint keeps it.
- Images stream inline. One that would put its message over 1 MiB is
  replaced by a note (`[entire-stream: N-byte image omitted, …]`); the
  message's text stays, and the checkpoint keeps the image.

Details: [the spec](docs/specs/claude-stream.md),
[the architecture](docs/stream-architecture.md) and
[the follow-ups](docs/stream-followups.md).

## Install

Releases are built on a `v*` tag. The repository is private, so `entire
plugin install stream` (the plugin index) and `entire plugin install
https://github.com/entireio/entire-stream` don't work for it: the CLI
downloads release assets without a GitHub token. Download one with `gh`
(logged in with access to this repository) and install the binary as a local
plugin. Builds exist for `darwin_arm64`, `darwin_amd64`, `linux_arm64`,
`linux_amd64`, `windows_amd64` and `windows_arm64`:

```sh
dir=~/.local/share/entire-stream   # keep it: the plugin links to the binary here
mkdir -p "$dir"
gh release download -R entireio/entire-stream -p 'entire-stream_*_darwin_arm64.tar.gz' -O - |
  tar -xz -C "$dir" entire-stream
entire plugin install "$dir/entire-stream"
entire stream version              # entire-stream 0.1.0 (<commit>)
```

On Windows the asset is `entire-stream_*_windows_amd64.zip`, holding
`entire-stream.exe`.

`gh release download` takes the newest release; add its tag (`v0.1.0`)
after `download` for another one. To update, run the `gh release download …
| tar …` line again: the installed plugin is a link to `$dir/entire-stream`,
so the next run uses the new build without reinstalling. Each run's part of a
session's log in `.entire/tmp/logs/` starts with the version that wrote it; include it with
feedback. `entire plugin remove stream` uninstalls it.

Releasing: push a `v*` tag (`git tag v0.1.0 && git push origin v0.1.0`);
`.github/workflows/release.yml` runs the unit tests and goreleaser
(`.goreleaser.yaml`), which publishes the archives and `checksums.txt` as
that tag's GitHub release. `mise run release:check` validates the config and
builds the same archives into `dist/` without publishing anything.

## Development

Tooling is pinned in `mise.toml` (Go, golangci-lint, shellcheck,
goreleaser); `mise install` sets it up.

```sh
mise run build     # entire-stream and the tools into bin/
mise run test      # unit tests
mise run test:ci   # unit tests with -race (what CI runs)
mise run lint      # golangci-lint, gofmt, go mod tidy, shellcheck, mise.toml
mise run check     # fmt + lint + test:ci
mise run release:check  # goreleaser check + a snapshot release into dist/ (nothing published)
```

golangci-lint uses the linter set from entireio/cli but only reports issues
introduced since the merge base with `origin/main` (see `.golangci.yaml`);
run `git fetch origin main` if it complains that the ref is missing.

`internal/archtest` enforces the layering of
[the architecture](docs/stream-architecture.md). Codex sessions were
streamed by an earlier prototype over the
[Agent Client Protocol](https://agentclientprotocol.com); it was removed, and
bringing Codex to this path is [a follow-up](docs/stream-followups.md).
