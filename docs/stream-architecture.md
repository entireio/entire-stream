# Stream architecture

How the live stream to entire-api is layered, what each layer does and hides,
and where future additions go. The behaviour itself is specified in
[the Claude stream spec](specs/claude-stream.md).

## Principles

- **Deep modules.** Each layer does a lot behind a small interface. Callers
  never need to know how it works, only what it promises.
- **Dependencies point down only.** No layer imports a layer beside it or above
  it. A dependency test enforces the import table below.
- **Agent-specific code is as small as possible.** An agent layer answers
  *where* a transcript is and *when* it changed, and picks the CLI adapter.
  Nothing else.
- **The transcript is the source of truth.** Every event can be rebuilt from the
  agent's transcript, so the protocol layer keeps only a thin state
  (`streamId`, `lastSeq`, `lastAck`) and its buffer is a cache.
- **No shared helpers across layers.** There is no common "utils" package. The
  one exception is `internal/localfs`, a few rooted, no-symlink file helpers
  with no live stream behaviour. (Code taken from the earlier ACP prototype,
  removed after `ef1e35c`, was copied into the layer that needed it.)

## Layers

```text
            ┌────────────────────────────────────────────────────────────┐
command     │ streamcmd  `entire stream claude|pi|codex|attach|list`     │
            └───────┬───────────────┬────────────────────────┬───────────┘
                    │               │                        │
            ┌───────▼──────┐        │                ┌───────▼───────┐
agent       │ claude, pi,  │        │                │ entireapi     │  credentials
            │ codex        │        │                │ token, target │  & routing
            └───────┬──────┘        │                └───────┬───────┘
                    │ Transcript    │                        │ satisfies
            ┌───────▼───────────────▼───┐                    │ Credentials
transcript  │ sessionsource             │                    │
            └───────┬───────────────────┘                    │
                    │ Source                                 │
            ┌───────▼────────────────────────────────────────▼───────┐
protocol    │ livestream                                             │ ──▶ entire-api
            └────────────────────────────────────────────────────────┘
```

| Layer | Package | Imports | Must not know |
| --- | --- | --- | --- |
| Command | `internal/streamcmd` (binary `cmd/entire-stream`) | everything below, `localfs` | any layer's internals |
| Agent | `internal/claude` | `sessionsource`, `cli/transcript` (adapter constructor only), `localfs`, `fsnotify` (no `net/http`) | HTTP, git, seq/ack, event shapes, Claude's settings |
| Agent | `internal/pi` | like `claude` | HTTP, git, seq/ack, event shapes |
| Agent | `internal/codex` | `sessionsource`, `cli/transcript` (`CodexNotificationRecords`, `NewCodexRolloutAdapter`, `CodexItemRolloutDecided`), `localfs`, `fsnotify` (the saved rollout an attach follows), `coder/websocket` and `net/http` (the daemon's socket only) | entire-api, git, seq/ack, event shapes, Codex's files and settings |
| Credentials | `internal/entireapi` | stdlib (`os/exec`) | everything else |
| Transcript | `internal/sessionsource` | `livestream`, `cli/transcript` (`Record`) | which agent, hooks, file watching, HTTP |
| Protocol | `internal/livestream` | stdlib | agents, transcripts, the CLI library, the `entire` binary |
| Shared | `internal/localfs` | stdlib | everything: rooted file helpers only |

`internal/archtest` checks each row (and that `internal/codex/codextest`,
the fake Codex daemon tests use, imports only the standard library and
`coder/websocket`). Every package of the module must be listed in it as
final (the layers, `codextest`, `cmd/entire-stream`, `tools/stream-replay`,
`tools/live-session-fake`, `tools/codex-capture`) or shared (`localfs`, the
test itself), so a new
one is placed on purpose.

### Protocol: `livestream`

**Does:** speaks entire-api's live-session ingest for any number of streams on
one HTTP/2 connection.

**Interface:** `NewClient(Config)` (`Credentials`, `StateDir`, `Report`, and
for tests `HTTPClient`, `FlushDelay`, `MinBackoff`, `MaxBackoff`),
`Client.Err()` (a symbolic link where the state directory goes),
`Client.Claim(sessionID)` (take the session's lock early: `ErrSessionLocked`
when another observer streams it), `Client.Open(ctx, sessionID, Source)`,
`ReadSaved(dir)` (every session's saved stream, read without the locks),
`Client.Close()`, `Stream.Flush(ctx)` (once the stream ended, why),
`Stream.Stop()`, `Stream.Done()`. It consumes a `Source` (`ResetTo`, `Next`, `Ready`, `Format`;
an error matching `ErrSourceChanged` starts a new stream) and `Credentials`
(`Token`, `Target`, `RefreshToken`, `RefreshTarget`).

**Hides:**

- Numbering events (`seq`), the send buffer and its flush triggers, splitting
  into POSTs within the server's limits, one POST in flight per stream.
- Every server response: acks, retries with backoff, token refresh on 401,
  re-routing on `wrong_cell`, resending from a lower ack by seeking the source,
  terminal refusals.
- The thin stream state on disk (`.entire/tmp/streams/`, a file and a lock
  per session, never used through a symbolic link), resuming after a restart, and
  deciding when a new stream is needed (also when the server holds an
  earlier run's `session.close` whose ack was lost).

**Promises:** the server ends up with the source's events exactly once, in
order, or the stream stops with a visible reason.

### Transcript: `sessionsource`

**Does:** turns one agent transcript into a deterministic event sequence: event
N is always the same content for the same transcript.

**Interface:** `NewStarter(client, Options)`, `Starter.Start(ctx, Transcript)` returning a
`Session` (`Changed`, `Ended`, `Flush`, `Stop`). `Transcript` is `{SessionID,
Agent, CWD, NewAdapter, Open, ParentSessionID, Subagents}`, where the
optional `Subagents` (`SubagentNaming`: `ChildSessionID(agentID)`,
`Describe(toolName, input)`) is the agent-specific part of
`subagent.spawned`. It implements `livestream.Source` internally and
opens the stream itself, so agent layers never see the protocol.

**Hides:**

- Reading complete lines incrementally, feeding the CLI adapter, and the event
  rule (`session.open`, one `records` event per producing line, then one
  `subagent.spawned` per subagent launch in that line's records,
  `session.close`).
- A `config` event (`{"models":{"currentModelId":…}}`) after a line's
  other events when its records' per-call usage (`usage.model`, which the
  CLI's adapters set) names a model other than the last one sent
  (`sessionsource/4`).
- Finding launches generically (a tool result with `agent.id`, never a tool
  name or input field), remembering launching calls' descriptions (bounded),
  and sending each launch once.
- `ResetTo(n)`: rereading from line 1 with a fresh adapter, because adapter keys
  are only stable from line 1, and resuming inside a line's events.
- Deterministic size caps (including the 64 MiB line limit: a longer line is
  skipped unbuffered and reported), transcript shrink detection, the format
  version, and a transcript's `FormatTag` (appended as `+<tag>`), which
  keeps two sources of one session with different event sequences from
  resuming each other's stream.
- Later: redaction of each line before the adapter sees it.

**Promises:** the records it emits fold, with the CLI's `Folder`, to exactly what
`transcript.Convert` produces for the same transcript, except that a line over
the 64 MiB line limit is read as an empty line (not streamed; the checkpoint
keeps it).

### Agent: `claude`

**Does:** finds a Claude session's transcript, watches it and its subagents'
transcripts, and says when they changed or ended.

**Interface:** `Locate(cfg, id)` (an existing session, by ID, in any project
store, checked against the checkout), `Expect(cfg, dir, id)` (a session about
to be launched in `dir`; its transcript may not exist yet), `List(cfg)` (the
checkout's sessions, newest first, as `Listed`: `ID`, `Dir`, `Modified`,
`Size`), `Latest(cfg, dir)` (the newest session of `dir`'s store, what
`claude --continue` continues there), and `Follow(ctx, cfg, Session,
Starter, end)`: it streams the session and its subagents until `ctx` ends
(only `Stop`: the stream stays open) or `end` is closed (`Ended`, then a
bounded final flush). `Starter` is its own one-method interface (`Start(ctx,
Transcript) (Session, error)`) that `*sessionsource.Starter` satisfies, so
the package is tested with a fake. `Config` holds `Repo`, `ClaudeHome`,
`Report` and `FinalFlush`. Refusals wrap one exported error each:
`ErrInvalidID`, `ErrSubagentID`, `ErrUnknownSession`, `ErrOutsideCheckout`,
`ErrNotRegular`.

**Hides:** how Claude encodes a launch folder into a project store name (per
UTF-16 code unit; a name over 200 characters cut and hashed, so found by its
prefix), and that it is lossy (`/repo-other` shares `/repo`'s prefix, so a
session counts only when its transcript's `cwd` is inside the checkout),
native file notifications on the store and the session's `subagents/` folder, safe
transcript paths (no symbolic link below the Claude home), subagent
discovery, the 250 ms debounce and the end settle, which CLI adapter to build
(`transcript.NewClaudeAdapter`), and how a root's subagents are named
(`<parent>:agent:<agentId>`, the child stream's ID) and described (`Agent`
input's `subagent_type` and `description`). It maps all of it onto `Start`,
`Changed`, `Ended` and `Stop`.

**Promises:** only the one session it was given (and its subagents) is read;
other sessions in the same store are never opened. It never writes to
Claude's files or settings, runs no git and has no HTTP. A session is ended
only when `end` is closed; its subagents end with it.

### Agent: `pi`

**Does:** finds a Pi session file, watches it, and says when it changed or
ended. Pi has no subagents here.

**Interface:** the same shape as `claude`'s. `Expect(cfg, dir, file)` (a
session about to be launched in `dir`, writing to `file`: a path in a
session folder of Pi's home, which may not exist yet, or "" for a new file
named as Pi names them), `Locate(cfg, id)` (an existing session of the
checkout by header ID or a unique prefix of it), `List(cfg)` (the checkout's
sessions, newest first, as `Listed`: `ID`, `File`, `Dir`, `Modified`,
`Size`), `Latest(cfg, dir)` (what `pi --continue` continues in `dir`: the
newest file of its folder whose header Pi accepts), `CheckSessionDir(cfg,
dir)` (refuses a `sessionDir` in Pi's or `dir`'s project settings), and
`Follow(ctx, cfg, Session, Starter, end)` with `claude.Follow`'s stop and
final-flush semantics. `Config` holds `Repo`, `PiHome`, `Report` and
`FinalFlush`. Refusals wrap one exported error each: `ErrInvalidID`,
`ErrUnknownSession`, `ErrAmbiguousID`, `ErrOutsideCheckout`,
`ErrOutsideSessions`, `ErrSessionDirSet`, `ErrNotRegular`.

**Hides:** how Pi names a session folder under `<PiHome>/sessions` (`--`,
the cwd with links resolved, as `process.cwd()` is, without its leading
`/` and with every `/`, `\` and `:` as `-`, then `--`) and a new file (`<timestamp>_<uuidv7>.jsonl`), and that the
folder name is lossy (a session counts only when its header's `cwd` is
inside the checkout); that a
session's ID comes from its header, never its file name, and for a new file
is read once Pi writes it (its first reply); waiting for a folder Pi hasn't
created through its nearest existing folder; native file notifications on
the session folder, safe paths (no symbolic link below `<PiHome>/sessions`),
the 250 ms debounce and the end settle, which CLI adapter to build
(`transcript.NewPiAdapter`).

**Promises:** only the given session's file is read; listing reads only
headers. It never writes to Pi's files or settings, runs no git and has no
HTTP. A session is ended only when `end` is closed.

The CLI's Pi adapter keys each message by its Pi entry ID, sends it whole
with its tool results spliced in, and drops it (`OpDrop`) when it leaves the
active branch, so a `/tree` switch removes the abandoned branch; its records
fold to what `transcript.Convert` writes for the same bytes.

### Agent: `codex`

**Does:** follows a Codex session from one of two sources. For `entire
stream codex`, it finds the session's thread on Codex's app-server daemon,
subscribes to it, and writes what the daemon sends to the thread's log,
which is the transcript it hands to `sessionsource`. For `attach`, it
follows the session's saved rollout file in Codex's home, which is the
transcript itself, with the CLI's `NewCodexRolloutAdapter`.

**Interface:** the same shape as `claude`'s. Over the daemon:
`Expect(ctx, cfg, dir)` (a new session about to be launched in `dir`: it
starts the daemon if needed, connects, and notes the threads already
loaded; the ID is found by `Follow`), `Locate(ctx, cfg, id)` (a thread the
daemon knows, run in the checkout, for a resume; it starts the daemon if
needed), `List(ctx, cfg)` (the checkout's threads, newest first, as
`Listed`: `ID`, `Dir`, `Updated`, `Name`; it never starts the daemon),
`Latest(ctx, cfg, dir)` (what `codex resume --last` resumes in `dir`), and
`Follow(ctx, cfg, Session, Starter, end)` with `claude.Follow`'s stop and
final-flush semantics. Over the saved file: `LocateRollout(cfg, id)` (the
session's `Rollout`: `ID`, `Path`, `CWD`) and `FollowRollout(ctx, cfg,
Rollout, Starter)`, until ctx ends. `Config` holds `Repo`, `CodexHome`,
`CodexBin`, `Report` and `FinalFlush`. Refusals wrap one exported error
each: `ErrInvalidID`, `ErrUnknownSession`, `ErrOutsideCheckout`,
`ErrCompressed`, `ErrSubagent`, `ErrAmbiguous`, `ErrNoCodex`,
`ErrDaemonNotRunning`.

**Hides:**

- The daemon: finding its socket (`codex app-server daemon version`) and
  starting it in its own process group, JSON-RPC over WebSocket frames on
  the unix socket (64 MiB a frame), and a read loop that never blocks:
  notifications are queued from the moment of connecting (256 MiB at most).
- Discovery of a new session's thread, since Codex can't be told its ID: a
  thread started (or newly loaded) after launch, a user's, not ephemeral (not
  Codex's title thread), not a subagent's, in the launch folder; two at once
  are ambiguous, a later one is reported and not followed.
- Readiness: subscribing (`thread/resume`) only while the thread is loaded,
  retried until the daemon has its first turn saved (at most 10 minutes).
- The thread's log, `.entire/tmp/codex/<thread>.jsonl` (0600, never through a
  symbolic link, appended a line at a time): the daemon's item
  notifications as received, the history (`thread/turns/list`) of items not
  already logged completed, agent text and command output deltas
  coalesced per item every 250 ms, model changes and token usage updates. A
  rerun reads the log
  back and logs no completed item twice.
- The adapter: each item mapped with the CLI's
  `transcript.CodexNotificationRecords`, with the text and output that
  deltas gave a running item; an item from history shows its own text and
  output until it completes (deltas since the subscribe overlap it), and an item
  still running when its turn ended shows failed.
- Ending: when `end` closes (Codex exited under `entire stream codex`),
  after the history is in (at most 30 s after `end`; else the stream stops
  without ending), then `thread/unsubscribe`. Without `end`, `Follow` ends
  only with ctx: the daemon sends nothing when a thread's Codex UI quits
  (no `thread/closed`, handled should it come; the thread stays loaded).
- The saved rollout: `<CodexHome>/sessions/<y>/<m>/<d>/rollout-…-<id>.jsonl`,
  found by its name (day folders are local time), never through a link, and
  only its `session_meta` line read to locate it (at most 1 MiB): a
  compressed one (`.jsonl.zst`), a sub-agent's (`thread_source` or `source`
  in the rollout's lower-case shape) and one outside the checkout are
  refused. `FollowRollout` watches the day folder (fsnotify), decides from
  the file's prefix (at most 64 MiB) with the CLI's
  `CodexItemRolloutDecided` whether it takes the item path (it waits until
  the first prompt is saved, and refuses one that doesn't), then streams it,
  each write calling `Changed` debounced to 250 ms. Each step shows once
  Codex saves it, complete. A file removed or renamed is reported and the
  follow stops; ctx ending stops it too. Neither ends the session.
- The stream format's tag: the log streams as `codex-daemon` and a saved
  rollout as `codex-rollout`, since their event sequences differ, so
  switching a session's source starts a new stream from seq 1 rather than
  resuming the other's. Streams saved before the tag existed restart once,
  from seq 1, which is harmless.

**Promises:** only the session's thread is subscribed; it never answers the
daemon's requests to clients (approvals belong to the user's Codex) and
never writes Codex's files or settings. A completed item reads the same live
and stored: its folded line equals `transcript.Convert`'s for the same item
of the rollout, on role, message content, tool results, and the call's usage
and model (only the time and the order may differ). Each model call's usage
comes from the daemon's `thread/tokenUsage/updated`, logged in order with
the items: its `last` (never a difference of totals, since after a resume or
attach the session's earlier usage is unknown) goes on the call's last
assistant line, or on a usage-only line for a call without one, with the
latest model, as the stored path does; a repeated total is skipped, and a
counter going down stops usage, as stored. Reasoning and other items the
mapping doesn't show are shown on neither side; an item it can't read is
counted and reported (the first at once, the total when `Follow` returns).

### Credentials and routing: `entireapi`

**Does:** gets a bearer token and the repo's ID and cell URL from the `entire`
CLI.

**Interface:** `New(entireBin, context, repoDir, opts...)` (`WithAPIURL`,
`WithRepoID` for a local entire-api) with `Token`, `Target`,
`RefreshToken`, `RefreshTarget` (satisfies `livestream.Credentials` without
importing it); `ErrNotLoggedIn`, `ErrRepoNotOnboarded`, `ErrAPIURLRefused`
(not https, or plain http to a host other than localhost, 127.0.0.1 or ::1).

**Hides:** running `entire auth token` and `entire repo view --json`, caching,
and turning their failures into clear errors.

### Command: `streamcmd`

**Does:** parses flags, builds the layers and connects them. No logic of its
own beyond wiring and printing status:

- `entire stream claude`: chooses the session from claude's arguments (a new
  `--session-id`, a given `--session-id` or `--resume <id>`, `--continue`
  turned into `--resume <newest id>`; the picker and an ID-less
  `--fork-session` refused), `claude.Expect` (or `claude.Locate` for
  `--resume <id>`, running `claude` in the folder the session ran in), then
  runs `claude` in the same terminal with its exit code while
  `claude.Follow` streams, and closes `Follow`'s `end` when it exits. Status goes to `.entire/tmp/stream.log`
  while claude runs, and a summary follows.
- `entire stream pi`: the same launch loop for `pi`. It chooses the session
  file from pi's arguments and always runs `pi --session <absolute file>`,
  so Pi never resolves or forks one itself: none given is a new file
  (`pi.Expect`), `--session <path>` that file (`pi.Expect`; it must be in a
  session folder of Pi's home), `--session <id prefix>` the checkout's one
  match (`pi.Locate`), `--continue` (`-c`) `pi.Latest` or else a new file;
  the picker (`--resume`), `--session-id`, `--fork`, `--no-session`,
  `--session-dir` and `PI_CODING_AGENT_SESSION_DIR` are refused, and
  nothing after `--` is read as an option (Pi 1.1's parser). A resumed
  session runs in the folder it ran in, and `pi.CheckSessionDir` refuses a
  `sessionDir` setting where pi runs.
- `entire stream codex`: the same launch loop for `codex`, always on the
  daemon: it runs `codex --remote unix:// -C <folder> …`. None given is a
  new session (`codex.Expect`; `Follow` discovers its thread), `resume <id>`
  that thread (`codex.Locate`; `--remote` and `-C <the folder it ran in>`
  go after `resume`), `resume --last` `codex.Latest` as `resume <id>`; other
  subcommands, the resume picker and resuming by name, `--no-daemon`,
  `--remote`, `-C`/`--cd`, `--worktree`, `--help`/`--version` and, with
  `resume`, permission overrides are refused before the daemon is touched.
  As for Pi, a new session's ID is known only once its thread is found, so
  its stream claims the session when it opens; a resumed one is claimed
  before codex starts.
- `entire stream attach claude:<id>|pi:<id>|codex:<id>`: parses the
  reference (a bare ID, another agent and a Claude subagent are refused),
  `claude.Locate` or `pi.Locate` then that package's `Follow` with no end,
  or `codex.LocateRollout` then `codex.FollowRollout`, until Ctrl-C or
  SIGTERM, which leave the stream open.
- `entire stream list`: `claude.List`, `pi.List` and `codex.List` merged
  newest first, as `claude:<id>`, `pi:<id>` and `codex:<id>`, printed with
  the stream state's marks (an agent's failure is reported and the others'
  rows still print; without Codex's daemon, Codex's rows are skipped with a
  note, never by starting it); read only, without credentials.

Its only flag is `--context NAME` (on `claude`, `pi`, `codex` and
`attach`); everything else comes from the environment: the checkout is the
git root of the current folder, `claude`, `pi`, `codex` and `entire` are
run from `PATH`, Claude's home is `$CLAUDE_CONFIG_DIR` (else `~/.claude`),
Pi's is `$PI_CODING_AGENT_DIR` (else `~/.pi/agent`), Codex's is
`$CODEX_HOME` (else `~/.codex`), Codex's daemon is the one `codex
app-server daemon version` names, and a local entire-api target
is `ENTIRE_STREAM_API` and `ENTIRE_STREAM_REPO_ID`.

The streaming commands resolve the checkout (git), keep `.entire/tmp/` out
of git (`info/exclude`), check the credentials before anything starts, and
share one stream state directory per checkout (a session's lock allows one
of them per session at a time; different sessions stream side by side).
It refuses a symbolic link at `.entire` or `.entire/tmp`, and writes the
status log without following one. `cmd/entire-stream` is its `main`: it exits
with the agent's exit code.

## Where future additions go

| Addition | Where | What changes elsewhere |
| --- | --- | --- |
| A new agent that writes a JSONL transcript the CLI has an adapter for (Cursor, Droid) | A new agent package next to `claude`: its paths, its triggers, its adapter constructor | Nothing; `streamcmd` wires it |
| A new agent whose transcript the CLI can't adapt yet (OpenCode) | First an adapter in the CLI's `transcript` package (as `NewPiAdapter` was for Pi), then an agent package | Nothing here beyond the agent package |
| A new agent whose content comes from a server instead of a file (as Codex's daemon) | An agent package that writes what it receives to a log of its own and hands the log over as the transcript (as `internal/codex`) | Nothing; the log is a transcript like any other |
| An agent driven over ACP | An agent package whose trigger is the ACP connection instead of file watching | Nothing; it calls the same `Changed` / `Ended` |
| Redaction | `sessionsource`, on each complete line before `Feed` | Format version bump (streams restart once) |
| Turn lifecycle (`turn.start`, `turn.end`) | Markers from the CLI adapter, turned into events in `sessionsource` | Format version bump; agent packages unchanged |
| `subagent.spawned` for another agent | Its agent package sets `Transcript.Subagents`; its CLI adapter sets `result.agent.id` | Nothing in `sessionsource` |
| New event kinds in general | Produced in `sessionsource`, sent unchanged by `livestream` | `livestream` only if the kind needs special handling (it shouldn't) |
| Heartbeat | `livestream` (outside the seq space) | Needs the server's empty-batch support first |
| Remote control (v2 commands: prompt, cancel, permissions) | A downstream path in `livestream` delivering commands to the agent layer through a new small interface | Agent packages that can drive their agent implement it; observe-only ones don't |
| Another transport (WebSocket) | Inside `livestream` | Nothing above it |
| Another backend or a local debug sink | A second implementation behind the same `Client` shape | Nothing above it |

If an addition seems to need a layer to import a sibling or something above it,
the interface is missing something: change the interface, not the direction.
