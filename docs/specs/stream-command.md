# `entire stream`: hook-free command shape

Status: phases A, B, D and E implemented, Phase C done except run 2 (the
interactive TUI, a human check). This replaces how the Claude agent package
finds and follows sessions (hooks, an opt-in variable, the loopback receiver). The
transcript, protocol and credential layers (`sessionsource`, `livestream`,
`entireapi`) and the event sequence of
[the Claude stream spec](claude-stream.md) are unchanged.

## Why

Before this spec, Claude sessions were found through Claude's hooks: a `hook`
subcommand in `.claude/settings.local.json`, an opt-in variable, a token-protected
loopback receiver, and a hook state file. Those exist only to learn *which*
session to stream and *when it ends*. Content changes are already detected by
file notifications. Two facts make the hooks unnecessary:

- Claude accepts `--session-id <uuid>` ("must be a valid UUID"), so a launched
  session's id, and therefore its transcript path, is known before Claude starts.
- Every transcript line carries the session's `sessionId`, and its
  conversation lines carry `cwd`, so an existing session can be found by id and
  checked against the checkout without hooks.

The result: nothing is written into the user's Claude settings, and opt-in is
explicit (you launched Claude through `entire stream`, or named a session to
attach). Finding and following sessions needs no hook and no local
receiver; the overlap heads-up's agent note is the one approved hook and
socket ([below](#commands)), for another purpose.

## Commands

```text
entire stream claude [--context NAME] [--no-heads-up] [-- claude-args…]   start a new Claude session and stream it
entire stream attach claude:<session-id> [--context NAME] [--no-heads-up]  stream a session that is already open
entire stream list                                         recent sessions of this checkout, as claude:<id>
entire stream list --live [--touching [paths…]] [--json] [--context NAME]  the repo's live sessions in Entire
entire stream agent-help [command] [--json]
```

The flag is `--context NAME` (the `entire` login context), on `claude`
and `attach`; `list` needs no credentials and has no flags. Since then,
the overlap heads-up added `--no-heads-up` (on `claude` and `attach`) and
`list --live` (with `--touching`, `--json` and `--context`, and
credentials), and `entire stream claude` passes Claude one hook for the run
on its command line: see [the Claude stream spec](claude-stream.md#overlap-heads-up).
`ENTIRE_CONTEXT=NAME` selects the context too (the dispatcher forwards
`ENTIRE_*`, and the `entire` the plugin runs honours it); the CLI's global
`entire --context NAME live …` does not reach plugins (the dispatcher only
runs a plugin named by the first argument, so cobra parses it and rejects
`live` as an unknown command). The rest comes from the environment:

- the checkout is the git root of the current folder, and Claude runs in
  the current folder;
- `claude` and `entire` are run from `PATH`;
- Claude's home is `$CLAUDE_CONFIG_DIR`, else `~/.claude`. Entire's
  dispatcher filters `CLAUDE_CONFIG_DIR` unless
  `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it, so the launched claude
  and the observer see the same value;
- local development: `ENTIRE_STREAM_API=URL` (entire-api base URL,
  `entireapi.WithAPIURL`) and `ENTIRE_STREAM_REPO_ID=ULID`
  (`entireapi.WithRepoID`); with both, `entire repo view` isn't run.

Removed from this command: `claude --no-launch`, `hooks install|uninstall`,
`hook`, the first-use hook consent, `--install-hooks`, and the opt-in
variable.

The overlap heads-up brings back one hook and one listening socket, for a
different purpose, and this spec approves it: not to find or follow sessions
(that stays hook-free, as above) but to hand the agent a note about other
live sessions editing its files. The hook is passed for the run only, with
`claude --settings` (merged into an owner's own `--settings`); nothing is
written to Claude's settings. It talks to the running stream over a socket
because the hook is a short-lived subprocess that must get the note from the
process that holds it and acknowledge it, so a note is given once (marked
given only on the acknowledgement). The socket (`internal/stream/agentrun`'s
`notesock.go`: `ListenNotes`, and the hidden `heads-up` subcommand's
`NoteHook`) is private to the run: in a
per-user folder of mode 0700 (checked: this user's, not a link), itself
0600, with the peer's credentials checked at both ends; at a run's start,
only sockets no run answers (and their merged settings) are removed. This
approval covers Linux (`SO_PEERCRED`) and macOS (`LOCAL_PEERCRED`) only:
where the caller can't be verified there is no socket and no hook (the
agent isn't told; people still are).
`--no-heads-up` removes all of it: no hook, no socket, no questions. See
[the Claude stream spec](claude-stream.md#overlap-heads-up).

### `entire stream claude`

1. Resolve the checkout (git root of the current folder) and credentials, as today; fail
   before launching on no login or a repo that isn't onboarded.
2. Choose the session id from the arguments after `--`:
   - none of the flags below: generate a UUID and add `--session-id <uuid>`;
   - `--session-id <uuid>`: use it;
   - `--resume <id>` / `-r <id>`: use `<id>` (a resume after a close starts a
     new stream, as today); an existing session is located like `attach`'s,
     and Claude runs in the folder it ran in;
   - `--continue` / `-c`: resolve it to the newest transcript in the cwd's
     project store and pass `--resume <that id>` instead;
   - `--resume` / `-r` without an id (the picker), or `--fork-session`
     without `--session-id`: refuse, with a hint to pass an id.
3. Start following the session (below), then run `claude` with the arguments,
   in this terminal, inheriting stdio. Ctrl-C is left to Claude; the first
   SIGTERM or SIGHUP is forwarded, a second one kills Claude.
4. When `claude` exits: read the transcript's remaining lines (settle 750 ms of
   quiet, at most 5 s), send `session.close`, flush within 5 s, and exit with
   Claude's exit code. A SIGINT, SIGTERM or SIGHUP meanwhile stops the
   streams at once, leaving them open. Status goes to the session's log in
   `.entire/tmp/logs/`; the terminal hears only of problems, after the run.

### `entire stream attach claude:<session-id>`

1. The reference is `<agent>:<id>`; only `claude:` exists now. A bare id is
   refused ("use claude:<id>"), and so is a subagent id (`…:agent:…`), with a
   hint to attach its root.
2. Find `<id>.jsonl` in `<claude-home>/projects/*/`, and check that its
   transcript's `cwd` is the checkout or a folder inside it. Otherwise refuse
   with what was found.
3. Stream it: history from line 1, then live writes, with its subagents. Status
   goes to the session's log in `.entire/tmp/logs/`.
4. Run until Ctrl-C. Stopping never sends `session.close`: the stream stays
   open, and the next `attach` (or an `entire stream claude -- --resume <id>`)
   resumes it. There is no end signal for a session someone else started.

### `entire stream list`

The checkout's Claude sessions, newest first. It scans the project stores
whose encoded name starts with the checkout's encoded path (cut to Claude's
200 characters), and keeps only
transcripts whose `cwd` is inside the checkout (the encoding is lossy:
`/repo` and `/repo-other` share a prefix). For each it prints the reference
`claude:<id>`, the folder it ran in, its last write, its size, and whether it
has a live stream in this checkout (from `.entire/tmp/streams/`). Read
only.

## Layers

Unchanged: `sessionsource`, `livestream`, `entireapi`, the event sequence,
`subagent.spawned`, the stream state and resume.

`internal/claude` becomes "find this session's transcript, watch it and its
subagents, say when it changed or ended":

```go
// Locate finds a session's transcript: by id in any project store, checked
// against the checkout (attach), or in the store of dir (launch).
func Locate(cfg Config, id string) (Session, error)
func Expect(cfg Config, dir, id string) Session   // launch: the file may not exist yet
func List(cfg Config) ([]Listed, error)

// Follow streams the session and its subagents until ctx ends (Stop, the
// stream stays open) or end is closed (Ended, then a bounded final flush).
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error
```

`Follow` keeps today's mechanics: fsnotify on the session's project store and
its `subagents/` folder, the 250 ms debounce, starting the stream once the
transcript exists, child streams `<parent>:agent:<agentId>`, the
`Transcript.Subagents` naming, the safe no-symlink opens, and the final flush.

As built in Phase A (where it differs from the sketch above):

- `Expect` returns `(Session, error)`: it refuses an invalid or subagent id,
  and a `dir` outside the checkout, before anything is launched.
- `Session` has `ID`, `Dir` (the transcript's `cwd` for `Locate`, the launch
  folder for `Expect`) and `Transcript` (the path, for messages only), plus
  its project store, unexported. `Listed` has `ID`, `Dir`, `Modified` and
  `Size`. `Config` keeps `Repo`, `ClaudeHome`, `Report` and `FinalFlush`.
- `Locate`'s refusals wrap exported errors, one each: `ErrInvalidID`,
  `ErrSubagentID` (the message names the root to use), `ErrUnknownSession`,
  `ErrOutsideCheckout` (the message says where it ran) and `ErrNotRegular`
  (a symlinked transcript or project store). It reads at most the first 100
  lines (16 MiB) for a `cwd`. If several stores have the id, the newest
  written one inside the checkout is used.
- `List` scans at most 256 matching stores (in directory order, so with more
  than 256 stores sharing the prefix the checkout's own may be left out) and
  reads the first lines of at most 16 384 transcripts, newest first, until it
  has 500 sessions inside the checkout: a sibling's newer sessions no longer
  count toward the 500.
- `Follow` reports "Waiting for Claude session …" when the transcript doesn't
  exist yet. Children are ended with the root (there is no `SubagentStop`).
- The git helpers that lived in the installer (`ResolveCheckout`,
  `EnsureExcluded`) moved to `internal/streamcmd/checkout.go`: they are the
  command's concern, and `internal/claude` no longer runs git or imports
  `net/http` (`internal/archtest` now forbids it).

Removed from `internal/claude`: `hook.go` (receiver, `HandleHook`, the opt-in
variable), `hookstate.go`, `install.go`, the opt-in and refusal logic, and the
multi-store bookkeeping for unknown sessions. `internal/streamcmd` gains
`attach` and `list`, and loses `hooks`, consent and `--no-launch`. (The
heads-up's socket and hook subcommand, above, live in
`internal/stream/agentrun` and `internal/stream/claude`, and the hooks'
settings in `internal/claude` (`settings.go`): they don't find or follow
sessions.)

## Migration

None. This command was never released, so no checkout depends on its old
hooks: its `hook` subcommand is removed outright, and nothing cleans up hook
entries an earlier development build (of it, or of the ACP prototype's
`entire stream`) may have written (remove them by hand if needed).

## Limits

- `/clear`, or `/resume` of another conversation inside a running Claude,
  switches to a new session id that isn't followed; the first session's stream
  goes quiet. `list` shows the new id at the top, to `attach` it.
- An attached session never gets `session.close` (no end signal). It stays open
  until the next run or the server's retention; after 1 h of silence it drops
  out of the server's session list, still reachable by id.
- The `--resume` picker and `--fork-session` without an id are refused.

## Plan

Each phase follows the shared definition of done of
[the implementation plan](claude-stream-plan.md#definition-of-done-every-phase).

### Phase A: `internal/claude` follows one known session

Work: `Locate`, `Expect`, `List`, `Follow` as above; delete the hook receiver,
hook state, installer and opt-in logic. Keep the copied path-safety and watch
code.

Done when:

- [ ] `Follow` on a transcript written line by line calls `Start` once,
      `Changed` per write burst (debounced), and nothing while idle.
- [ ] `Expect` for a file that doesn't exist yet starts the stream once the
      file appears.
- [ ] A subagent file under `subagents/` starts a child `<parent>:agent:<id>`
      with `ParentSessionID`, and the root gets `Transcript.Subagents`.
- [ ] Closing `end` calls `Ended()` after the settle, then a bounded flush;
      cancelling ctx calls only `Stop()`.
- [ ] `Locate` finds a session in a subfolder's store, refuses one whose `cwd`
      is outside the checkout, a symlinked transcript, an unknown id, and a
      subagent id, each with a clear error.
- [ ] `List` returns only sessions inside the checkout (a `/repo-other`
      sibling is excluded), newest first.
- [ ] `hook.go`, `hookstate.go`, `install.go` are gone, with their tests and
      `internal/archtest`'s opt-in and installer-coexistence tests.

### Phase B: `internal/streamcmd` commands

Work: `claude` with `--session-id` handling, `attach`, `list`; remove `hook`,
`hooks`, consent, `--no-launch`.

Done when:

- [x] With a fake `claude`, the launched arguments get `--session-id <uuid>`
      when none was given, keep a given `--session-id`, map `--resume <id>` to
      that id, turn `--continue` into `--resume <newest id>`, and refuse the
      picker and an id-less `--fork-session`.
- [x] Claude's exit code and stdio pass through; no status bytes reach the
      terminal while it runs; the summary prints after.
- [x] `attach claude:<id>` streams history then live, refuses a bare id, a
      subagent id, another checkout's session, and an unknown id; Ctrl-C
      leaves the stream open and a second `attach` resumes it.
- [x] `list` prints `claude:<id>` references that `attach` accepts.
- [x] `entire stream claude` and `attach` write nothing to `.claude/`.

As built in Phase B (where it differs from the sketch above):

- `list` needs no credentials, so the credential flags would do nothing
  there.
- Claude's arguments are read as its parser (commander) reads them: values
  attached or separate, other options' values skipped (a table of claude's
  value-taking options), short options combined (`-pc`), nothing after `--`.
  `--resume` with a value that isn't a UUID is refused too (claude treats it
  as a picker search), and so is `--resume` together with `--continue`.
  `--continue` resolves through `claude.Latest(cfg, dir)` (new: the newest
  transcript of `dir`'s own store).
- A refusal runs nothing and writes nothing; `attach` checks the reference
  and `Locate`s the session before it creates `.entire/tmp/` or checks the
  credentials.
- One `entire stream claude` or `attach` per session at a time: each takes
  the session's stream state lock (different sessions of a checkout stream
  side by side).
- The `entire` dispatcher, on SIGINT, prints "Interrupting…" and
  "Failed to run plugin entire-stream: context canceled" and exits 1 after
  `attach` stopped cleanly; `entire-stream attach` run directly exits 0.

As built after Phase B, the flags were cut to `--context NAME` alone (Victor's
decision): `--cwd`, `--claude`, `--claude-config-dir`, `--api`, `--repo-id`,
`--entire` and `--viewer` are gone. The checkout is the current folder's git
root, `claude` and `entire` come from `PATH` (tests put fakes first on it),
Claude's home from `CLAUDE_CONFIG_DIR`, and the local-development target from
`ENTIRE_STREAM_API` and `ENTIRE_STREAM_REPO_ID`. `list` has no flags (it would not
use `--context`). The live link is the API's event stream URL; a viewer deep
link stays a follow-up.

### Phase C: docs and end to end

Done when:

- [x] README, `agent-help`, the architecture doc, the Claude stream spec's
      agent-package section, AGENTS.md and the follow-ups describe the new
      shape; follow-up items that existed only for hooks are removed.
- [ ] Real runs against local entire-api, each ending with a
      `stream-replay --check` MATCH (all but run 2 done):
      1. [x] `entire stream claude -- -p "…"` (session closed on exit);
      2. [ ] interactive `entire stream claude` (checked by a person: TUI, permission
         prompts, Ctrl-C, `/exit`);
      3. [x] a Claude started without `entire stream`, then
         `entire stream attach claude:<id>` mid-session: history then live;
      4. [x] Ctrl-C the attach and attach again: resumes, no duplicates or gaps;
      5. [x] a subagent in a launched session: `subagent.spawned` and the child
         stream;
      6. [x] `entire stream claude -- --resume <id>` of a closed session: new stream.
- [x] The plan's runbooks use the hook-free commands (the phase 7 runbook is
      rewritten; the phases themselves are marked historical).

Run 5, as run: `entire stream claude --context localhost:8180 -- -p "Use the
Agent tool to launch one general-purpose subagent (run_in_background true)
that lists the files in this repo, then summarize its answer." --allowedTools
"Agent,Read,Glob"` (with `ENTIRE_STREAM_API` and `ENTIRE_STREAM_REPO_ID`, the
plugin from a scratch `ENTIRE_PLUGIN_DIR`). Parent
`bc4f4a0d-ea36-4a4c-883a-e7b3d924939a` (10 events) has at seq 5
`subagent.spawned {"childSessionId":"bc4f4a0d-…:agent:a4309c641c0370017",
"toolCallId":"toolu_01V3af3jAbDu8fTZFi6arDPW","name":"general-purpose",
"task":"List repo files"}`: the child stream's ID and the `Agent` tool_use's
ID. The child (19 events) opened with `parentSessionId` the parent; both are
`closed`/`ended`, and `--check` gives MATCH for each.

### Phase D: delete the ACP prototype

Everything the prototype needs is recoverable from git history; nothing of it
is kept. Codex and Pi then don't stream until they get agent packages on this
path (a follow-up, copying from history).

Work: delete the ACP prototype's `cmd/entire-stream`, `cmd/acp-debug-server`,
`cmd/acp-chat`, `internal/streamcmd`, `internal/claudehooks`,
`internal/streamobserver`, `internal/stream`, `internal/acpdebug`, `internal/acpchat`,
`internal/acpclient`; the prototype-only scripts and fixtures (smoke, interop,
observer smoke, `with-server.sh`, their `testdata/`); their `mise` tasks and
tools (`dev`, `test:smoke`, `test:interop`, `deps:interop`, Python and uv) and
CI steps; `docs/observer.md`, `docs/subagents-followups.md`, the README's ACP
sections and the prototype half of `AGENTS.md`; `internal/archtest`'s
prototype list and rules. `internal/localfs` stays only if the final path
still uses it.

Done when:

- [ ] `go build ./...`, `go vet ./...`, `go test -race ./...`, `mise run lint`
      and `mise run check` pass, and CI is green. (All pass locally; CI not
      run yet.)
- [x] `go mod tidy` has dropped the dependencies only the prototype used
      (`github.com/coder/websocket`, `golang.org/x/term`).
- [x] `grep` finds no reference to a deleted path or command (the ACP prototype's
      `entire stream`, `acp-debug-server`, `acp-chat`, `ENTIRE_STREAM`,
      `streamobserver`, …) in
      code, docs, `mise.toml`, CI or `.golangci.yaml`, outside the specs'
      history and the follow-up that says where to copy Codex and Pi from.
- [x] `entire stream claude -- -p "…"` against local entire-api still gives a
      `stream-replay --check` MATCH.
- [x] The follow-ups list Codex and Pi on the final path as the way back to
      streaming them.

As built in Phase D: the last commit with the prototype is `ef1e35c`. Also
removed: the root `testdata/` (the smoke replay's input and native Codex
fixtures nothing read any more), `mise-tasks/deps/`, dependabot's pip entry,
the prototype's `.gitignore` rules, and Python, uv and Node from `mise.toml`;
`test:ci` is now the race unit tests alone (`test:ci:unit` is gone), and CI
runs only that. `internal/localfs` stays (the final path imports it).

### Phase E: rename `entire live` to `entire stream`

After Phase D frees the name. Work: `cmd/entire-live` becomes
`cmd/entire-stream` (binary `entire-stream`, run as `entire stream`),
`internal/livecmd` becomes `internal/streamcmd`, the status prefix becomes
`entire stream:`, `ENTIRE_LIVE_API` / `ENTIRE_LIVE_REPO_ID` become
`ENTIRE_STREAM_API` / `ENTIRE_STREAM_REPO_ID`, and every doc, help text,
runbook, `AGENTS.md` and `internal/archtest` list uses the new names. The
protocol layers (`livestream`, `sessionsource`, `claude`, `entireapi`), the
state files and the wire format are unchanged.

Done when:

- [x] No reference to `entire live`, `entire-live`, `livecmd` or
      `ENTIRE_LIVE` remains (code, tests, docs, `mise.toml`, CI), outside this
      section, which names what was renamed. Where history means the ACP
      prototype's `entire stream`, it says so.
- [ ] `go build ./...`, `go vet ./...`, `go test -race ./...`, `mise run check`
      pass, and CI is green. (All pass locally, `-race -count=2` too, and
      `mise run check` in a committed scratch copy; CI not run yet.)
- [x] `entire stream claude -- -p "…"` against local entire-api gives a
      `stream-replay --check` MATCH.

As built in Phase E: `git mv` kept the history of `cmd/entire-stream` and
`internal/streamcmd` (`livecmd.go` is now `streamcmd.go`). Also renamed: the
error prefix (`entire-stream:`), `agent-help --json`'s `name` (`stream`), the
`info/exclude` comment (`# Live stream state (entire-stream)`; the rule is
unchanged), `parse stream … flags` errors, and the real-`entire` test's
`ENTIRE_STREAM_REAL_*` variables. The help test no longer checks for the
hooks' old opt-in variable. Unchanged: the state files in `.entire/tmp/`, the
lock file names, `sessionsource.Format`, and the wire format, including the
`[entire-stream: …]` truncation markers. Run 1 again, from a scratch
`ENTIRE_PLUGIN_DIR` holding `bin/entire-stream`, dispatched as `entire
stream`: session `40ca917f-4e1a-4c03-9ab7-ee9701f4eb17` (stderr prefixed
`entire stream: `), `closed, 4 events acked`, `--check` MATCH; `entire stream
list` shows it as `stream closed`; `attach` refuses a bare ID, a subagent ID
and an unknown session.
