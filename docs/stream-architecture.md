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
  *where* a transcript is and *which* changes concern it, and picks the CLI
  adapter. Noticing changes, and their timing, is `trigger`'s.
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
command     │ stream      `entire stream <agent>|list`, agentrun         │
            └───────┬───────────────┬────────────────────────┬───────────┘
                    │               │                        │
            ┌───────▼──────┐        │                ┌───────▼───────┐
agent       │ claude, pi,  │        │                │ entireapi     │  credentials
            │ droid, cursor│        │                │ token, target │  & routing
            │ codex,       │        │                │               │
            │ opencode,    │        │                │               │
            │ devin        │        │                │               │
            └───┬──────┬───┘        │                └───────┬───────┘
                │  ┌───▼───────┐    │                        │
trigger         │  │ trigger   │    │                        │
                │  └───────────┘    │                        │
                │ Transcript        │                        │ satisfies
            ┌───▼───────────────────▼───┐                    │ Credentials
transcript  │ sessionsource             │                    │
            └───────┬───────────────────┘                    │
                    │ Source                                 │
            ┌───────▼────────────────────────────────────────▼───────┐
protocol    │ livestream                                             │ ──▶ entire-api
            └────────────────────────────────────────────────────────┘
```

| Layer | Package | Imports | Must not know |
| --- | --- | --- | --- |
| Command | `internal/stream` (binary `cmd/entire-stream`): the root command and `list`, `agent-guide` and `init-agents` | `agentguide`, `stream/agentrun`, the agent commands, `livestream`, `spf13/cobra`, `charmbracelet/lipgloss` and the CLI's `interactive` and `palette` (`list`'s table) | any agent's internals |
| Guide | `internal/agentguide`: the guide for coding agents and `init-agents`' writing of it to the repo's `AGENTS.md`, `CLAUDE.md` and `.entire/stream-guide.md`, and with `--pi` of the Pi extension (`.pi/extensions/entire-stream.ts`) that adds `/entire stream` / `off` / `status`, the confirmation-gated `entire_stream` tool, and the pre-edit overlap check | `localfs`, `yuin/goldmark` (CommonMark, to tell code blocks) | any agent's internals, the network |
| Command | `internal/stream/claude`, `stream/pi`, `stream/droid`, `stream/cursor`, `stream/codex`, `stream/opencode`, `stream/devin`: one agent's command and its `list` | `stream/agentrun`, its own agent package, `spf13/cobra` | another agent |
| Command | `internal/stream/agentrun`: what the agent commands share (checkout, state folder, redaction config via `entire redaction-config --json`, launch, status and logs; the temporary self-update) | `sessionsource`, `livestream`, `entireapi`, `selfupdate`, `localfs`, `github.com/entireio/cli/redact`, `spf13/cobra` | any agent |
| Agent | `internal/claude` | `sessionsource`, `trigger`, `cli/transcript` (adapter constructor only), `localfs` (no `net/http`) | HTTP, git, seq/ack, event shapes, Claude's settings |
| Agent | `internal/pi` | like `claude` | HTTP, git, seq/ack, event shapes |
| Agent | `internal/droid` | like `claude` | HTTP, git, seq/ack, event shapes |
| Agent | `internal/cursor` | like `claude` | HTTP, git, seq/ack, event shapes, Cursor's database |
| Agent | `internal/codex` | like `claude` (`cli/transcript`: `NewCodexRolloutAdapter`, `NewCodexItemRolloutDecider`) and `cli/redact` (`JSONLBytes`: a resumed session's log is written redacted) | HTTP, git, seq/ack, event shapes, Codex's settings |
| Agent | `internal/opencode` | like `claude`, and `cli/redact` (`JSONLBytes`: its session log is written redacted) | HTTP, git, seq/ack, event shapes, OpenCode's database (it runs `opencode`) |
| Agent | `internal/devin` | like `claude` (its adapter is its own), `cli/redact` (`JSONLBytes`: its session log is written redacted) and `modernc.org/sqlite` (Devin's database, read only) | HTTP, git, seq/ack, event shapes, Devin's settings |
| Trigger | `internal/trigger` | `localfs`, `fsnotify` (no `net/http`) | sessions, transcripts, streams, agents, HTTP |
| Credentials | `internal/entireapi` | stdlib (`os/exec`) | everything else |
| Self-update | `internal/selfupdate` (temporary, testing phase) | stdlib (`os/exec`) | everything else: it only starts `entire plugin upgrade stream` |
| Transcript | `internal/sessionsource` | `livestream`, `cli/transcript` (`Record`), `cli/redact` (`JSONLBytes`), `x/text/unicode/norm` (edited paths in NFC) | which agent, hooks, file watching, HTTP |
| Protocol | `internal/livestream` | stdlib | agents, transcripts, the CLI library, the `entire` binary |
| Shared | `internal/localfs` | stdlib | everything: rooted file helpers only |
| Shared | `internal/agentcontract` (build tag `agentcontract`) | stdlib, `x/sys/windows` (a job object, on Windows) | everything: the agent contract tests' helpers (checkouts, runs, snapshots), imported only by the agent packages' `contract_test.go` |

`internal/archtest` checks each row. Every package of the module must be
listed in it as final (the layers, `trigger` among them, `cmd/entire-stream`,
`tools/stream-replay`, `tools/live-session-fake`) or shared (`localfs`, `agentcontract`, `stream/streamtest`, the test itself), so a new
one is placed on purpose.

### Optional agent plugins: `plugins/claude-code`, `plugins/opencode`

`plugins/claude-code/` is an optional Claude Code plugin module (installed from this repository's marketplace, or loaded with `claude --plugin-dir plugins/claude-code`) that adds `/entire stream`, `/entire stream off`, `/entire stream status` slash commands, plus a watch-only `stream` tool (`mcp__entire-stream__stream`, gated by a fail-closed `tool.check` confirmation prompt on `start`/`stop`). It is a thin trigger over `entire stream attach claude:<id>` via Claude Code's in-process `$.process.spawn` API: it writes nothing to Claude's settings, does nothing until a command runs or the user confirms the tool prompt, and leaves all transcript reading and streaming in the Go layers above.

The plugins (and Pi's extension, `internal/agentguide/pi-extension.ts`) read three stdout lines of `entire stream attach`: `entire stream: starting` (this build says when the session is delivered), `entire stream: live:` (the link is ready: the start returns) and `entire stream: streaming` (the server has the session: the status leaves starting). Without the starting line, an older `entire-stream`, the live line means streaming. Renaming any of them breaks the plugins.

`plugins/opencode/` is the matching optional OpenCode 1.x plugin (copied to `~/.config/opencode/plugins/entire-stream.ts` or `.opencode/plugins/entire-stream.ts`): it registers `/entire` (`stream`, `stream off`, `stream status`) via `config` and `command.execute.before`, spawns `entire stream attach opencode:<id>` via `node:child_process`, tracks streams per session ID, and stops the full process tree on `/entire stream off`, `session.deleted`, `server.instance.disposed`, or `dispose()`.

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
`Stream.Stop()`, `Stream.Done()`; the read beside the ingest,
`Client.LiveSessions(ctx, touching)` (a refusal is a `*ReadError`). It consumes a `Source` (`ResetTo`, `Next`, `Ready`, `Format`;
an error matching `ErrSourceChanged` starts a new stream) and `Credentials`
(`Token`, `Target`, `RefreshToken`, `RefreshTarget`).

**Hides:**

- Numbering events (`seq`), the send buffer and its flush triggers, splitting
  into POSTs within the server's limits, one POST in flight per stream.
- Every server response: acks, retries with jittered backoff (and a 429's or
  503's `Retry-After`), token refresh on 401,
  re-routing on `wrong_cell`, resending from a lower ack by seeking the source,
  terminal refusals.
- The read's HTTP: the same credentials, refresh on 401 and `wrong_cell`
  (once each), no redirect, bounded answers.
- The thin stream state on disk (`.entire/tmp/streams/`, a file and a lock
  per session, never used through a symbolic link; an ack alone written at
  most every 15 s or once 16 MiB of acked events wait, a resume resending what the server then drops), resuming after a restart, and
  deciding when a new stream is needed (also when the server holds an
  earlier run's `session.close` whose ack was lost).

**Promises:** the server ends up with the source's events exactly once, in
order, or the stream stops with a visible reason.

### Trigger: `trigger`

**Does:** tells an agent layer when to look at its files again.

**Interface:** `NewFileWatch(Options)` (`Debounce`, `Quiet`, `QuietMax`:
250 ms, 750 ms, 5 s by default), `Watch(*Folder, match)` (a `Home` and a
`Path` below it that may not exist yet; `match` picks the file names that
count, nil every one; watching again replaces it), `Events()` (`Event{Folder, Name}`; `Name`
"" rechecks the folder, a nil `Folder` every folder), `Settle()`,
`Settled()`, `Errors()`, `Close()`.

**Hides:** one `fsnotify` watcher for every folder, a missing folder watched
through its nearest existing ancestor, no link followed below `Home`; the
debounce (an `Event` per file `Debounce` after the first change of a burst,
not pushed back); the settle (after `Settle`, `Settled` closes once no
matching change came for `Quiet`, at most `QuietMax`, after every due
`Event` was received); overflows.

**Promises:** it never opens a watched file. A matching change is followed
by an `Event` within `Debounce`, or by an error.

### Transcript: `sessionsource`

**Does:** turns one agent transcript into a deterministic event sequence: event
N is always the same content for the same transcript.

**Interface:** `NewStarter(client, Options)`, `Starter.Start(ctx, Transcript)` returning a
`Session` (`Changed`, `Ended`, `Flush`, `Stop`), and `End(ctx, timeout,
report, what, []Named)` (end sessions and flush them together, reporting
what was not sent). `Transcript` is `{SessionID,
Agent, CWD, NewAdapter, Open, ParentSessionID, Subagents, Edits, RewritesInPlace}`.
The optional `Subagents` (`SubagentNaming`: `ChildSessionID(agentID)`,
`Describe(toolName, input)`, `OnePerChild`) is the agent-specific part of
`subagent.spawned`. `OnePerChild`, which Codex sets, sends one
`subagent.spawned` per child rather than one per call. The optional `Edits`
(`EditNaming`: `Tools`, tool name → path fields; `ToolPaths`, tool name →
a function reading the paths from its input, for paths not in top-level
fields (Codex's `FileChange`); `Root`/`RootResolved`; `WorkDir`, resolved;
`Rebase`) is the agent-specific part of `files.edited`. `RewritesInPlace`
is set by an agent that rewrites its transcript in place. `EditedPath(rel)` spells a path as `files.edited` sends it
(NFC, and whether entire-api keeps it). It implements `livestream.Source` internally and
opens the stream itself, so agent layers never see the protocol.

**Hides:**

- Redacting each complete line with the CLI's checkpoint redaction
  (`redact.JSONLBytes`, built-in rules) before the adapter reads it
  (`sessionsource/5`); a redaction error stops the stream, so a line is never
  sent unredacted. Lines found clean are remembered by digest, so a reread
  (`ResetTo`, a rewrite's replay) redacts only the lines with secrets again.
- Reading complete lines incrementally, feeding the CLI adapter, and the event
  rule (`session.open`, one `records` event per producing line, then one
  `subagent.spawned` per subagent launch in that line's records,
  `session.close`).
- A `config` event (`{"models":{"currentModelId":…}}`) after a line's
  other events when its records' per-call usage (`usage.model`, which the
  CLI's adapters set) names a model other than the last one sent
  (`sessionsource/4`).
- `files.edited` after a line's other events (`sessionsource/6`): edit
  `tool_use` blocks noted by ID with their record's time (bounded), counted
  once on a `success` result, paths placed only through spelling-invariant
  folders (the root as given and resolved, the resolved working folder),
  made relative to the checkout root, re-rooted by the agent, in NFC and
  checked as entire-api's `ValidPath`; at most 100 per event. Generic, from
  `Transcript.Edits`.
- Finding launches generically (a tool result with `agent.id`, never a tool
  name or input field), remembering launching calls' descriptions (bounded),
  and sending each launch once.
- `ResetTo(n)`: rereading from line 1 with a fresh adapter, because adapter keys
  are only stable from line 1, and resuming inside a line's events.
- Deterministic size caps (including the 64 MiB line limit: a longer line is
  skipped unbuffered and reported), the format version, and a transcript's
  `FormatTag` (appended as `+<tag>`), which keeps two sources of one
  session with different event sequences from resuming each other's
  stream (Codex's rollout streams are tagged, so a stream an earlier build
  recorded from Codex's app-server starts again once).
- Between reads, the transcript stays open (its path checked at the next
  read), except on Windows, where it is closed at its end so an agent can
  rename over it, unless the agent never replaces it
  (`Transcript.NeverReplaced`, set by Pi): the close is in `park_windows.go`.
- A transcript no longer at its path after the 2 s open retry is
  `ErrTranscriptGone`: its stream stops, never a new stream.
- Rewrites, opt-in per agent (`Transcript.RewritesInPlace`, set by Droid and
  Cursor; without it a transcript is append-only and a shrink or
  replacement starts a new stream): a transcript rewritten so that the bytes at the last read
  position move or change (the last 1 KiB read, or the 1 KiB before the last
  line boundary), or another file at its path, is replayed from line 1 as `ResetTo` does and
  verified by a digest of the events produced; the same events carry on
  unseen by the server, other ones (or still fewer after 2 s) are
  `ErrTranscriptShrunk`, a new stream. Generic: Droid's header rewrites and
  Cursor's `turn_ended` rewrites need no agent code beyond the flag.

Performance tests (`perf_test.go`, here and in `livestream`; `mise run
test:perf` prints their counts): work budgets, what streaming costs,
counted rather than timed, so they gate every CI run on every OS. None
depends on the machine's speed: the test drives every flush and read, the
flush delay and save interval are an hour, and the heap is sampled at each
POST rather than on a timer.
`livestream` `TestBatchingBudget`: 10,000 events in 20 flushed bursts (one
in 25 of 100 KB) stored once, in order, every POST but a flush's last a
full one (500 events or 1 MiB), and two state writes (the new stream's,
Stop's), the acks between coalesced. `sessionsource`
`TestTranscriptReadBudget`: every byte read once, plus the 1 KiB tail check
per wake, at most one open of the path per wake (none on Windows for a
transcript kept open), one handle all along off Windows;
`TestWakeCostIndependentOfTranscriptSize`: a wake reads and opens the same
on 1 MiB and 64 MiB, and allocates under 1 MiB (which sees a read the
source doesn't count); `TestMemoryFlatOnLongTranscript`: the peak live heap
streaming 64 MiB end to end is under 32 MiB, whatever the length;
`TestResumeCostOnALargeTranscript`: a resume rereads the whole transcript
today (follow-up 70).

**Promises:** the records it emits fold, with the CLI's `Folder`, to exactly what
`transcript.Convert` produces for the same transcript redacted as checkpoints
redact it (`redact.JSONLBytes` of the whole file), except that a line over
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
which changes concern it (a `trigger.FileWatch` on the store and the
session's `subagents/` folder, matching its transcript and `agent-*.jsonl`), safe
transcript paths (no symbolic link below the Claude home), subagent
discovery, which adapter to build (`NewAdapter`: the CLI's
`transcript.NewClaudeAdapter`, fed each prompt Claude absorbed mid-turn,
written only as a `queued_command` attachment with `commandMode`
`"prompt"`, as the user entry it would otherwise be: `queued.go`; its
`Export` does the same to a whole transcript for `stream-replay --check`;
new `claude/3` streams also unwrap entire-stream plugin prompts.
Compatible open `claude/2` streams retain their queued-only adapter and
resume at their last acknowledgement), and how a root's subagents are named
(`<parent>:agent:<agentId>`, the child stream's ID) and described (`Agent`
input's `subagent_type` and `description`), Claude's edit tools and its
worktrees inside the checkout (`.claude/worktrees/<name>/`, re-rooted:
`edits.go`). It maps all of it onto `Start`,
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
newest file of its folder whose header Pi accepts, refused with
`ErrInvalidID` naming the file when Pi accepts its ID but the stream
can't take it), `CheckSessionDir(cfg,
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
created (a `trigger.FileWatch` on the session folder, matching the session's
file), safe paths (no symbolic link below `<PiHome>/sessions`), which CLI
adapter to build
(`transcript.NewPiAdapter`), and its edit tools (`edits.go`:
`Transcript.Edits` names Pi's built-in `edit` and `write`, `Edit` and
`Write` in the adapter's records, with `ToolPaths` reading the `path`
argument as Pi's `resolveToCwd` does: a leading `@` dropped, Unicode
spaces made plain, `~` and `~/` the home folder; the root as given and
resolved, and the working folder the header's cwd, resolved, so a
launch and a resume give the same events; `bash` and
extensions' tools under other names are no edits; one replacing `edit`
or `write` is counted, by name). The stream format's tag, `pi/2`: a
stream recorded before edits were sent (untagged) starts again from seq 1
rather than resume with its later events renumbered.

**Promises:** only the given session's file is read; listing reads only
headers. It never writes to Pi's files or settings, runs no git and has no
HTTP. A session is ended only when `end` is closed.

The CLI's Pi adapter keys each message by its Pi entry ID, sends it whole
with its tool results spliced in, and drops it (`OpDrop`) when it leaves the
active branch, so a `/tree` switch removes the abandoned branch; its records
fold to what `transcript.Convert` writes for the same bytes.

### Agent: `droid`

**Does:** finds a Factory AI Droid session file, watches it, and says when
it changed or ended. Droid's Workers (subagents) are not streamed here.

**Interface:** the same shape as `pi`'s. `Expect(cfg, dir)` (the new
session Droid is about to start in `dir`: Droid names its file, so Expect
notes the files of `dir`'s session folder and `Follow` finds the new one),
`Locate(cfg, id)` (an existing session of the checkout by header ID or a
unique prefix of it), `Latest(cfg, dir)` (what `droid --resume --last`
resumes in `dir`: the newest file of its folder that isn't a Worker's),
`List(cfg)` (the checkout's sessions, newest first, as `Listed`), and
`Follow(ctx, cfg, Session, Starter, end)` with `pi.Follow`'s stop and
final-flush semantics. `Config` holds `Repo`, `Home` (the folder holding
`.factory`), `Report` and `FinalFlush`. Refusals wrap one exported error
each: `ErrInvalidID`, `ErrUnknownSession`, `ErrAmbiguousID`,
`ErrOutsideCheckout`, `ErrNotRegular`.

**Hides:** how Droid names a session folder under `<Home>/.factory/sessions`
(`-`, then the cwd with links resolved, without leading and trailing `/`,
each run of `/` as `-`; on Windows, Droid 1.5.0's Windows build: without
trailing `\` or `/`, a leading drive's `:` dropped and each run of `\` or
`/` as `-`, so `C:\Users\me\repo` is `-C-Users-me-repo`, from the cwd as
entered, links, junctions and 8.3 short names unresolved, as
`GetCurrentDirectory` reports it, and in the case it was typed in, so on
Windows a folder matches the checkout's name ignoring case, as NTFS does:
later runs typed otherwise write into it too); that the Entire CLI names it with every
non-alphanumeric character as `-`, so both names are scanned (each
followed by nothing or `-`: `/a/repo2`'s folder is not `/a/repo`'s) and a session
counts only when its header's `cwd` is inside the checkout; that a Worker's
header has `callingSessionId`; that a new session is the first new file
since the folder's files were noted (`stream/droid` notes them again just
before it launches droid, after the stream started) whose complete header is not a Worker's and names the launch
folder, that two at once are both refused, and that each other new file is
reported once with why it isn't the session (and named at the end when
none was), while one it couldn't read is read again on the folder's next
write; waiting for a folder Droid
hasn't created (a `trigger.FileWatch` on the session folder, matching every
file until the session's is known, then only it), safe paths (as `pi`'s),
and which CLI adapter to build
(`transcript.NewDroidAdapter`). Droid rewrites the header line in place, or
renames a new copy over the file: its `Transcript` sets
`RewritesInPlace`, so `sessionsource` replays the file (its
`session_start` line gives no records, so the events are the same), and
`Follow` only wakes the stream.

**Promises:** only the given session's file is read once it is known
(before, only headers of the folder's new files); listing reads only
headers. It never writes to Droid's files or settings, runs no git and has
no HTTP. A session is ended only when `end` is closed.

### Agent: `cursor`

**Does:** finds a Cursor CLI (`cursor-agent`) or Cursor IDE session's transcript,
watches it, and says when it changed or ended. Cursor subagents aren't followed
yet.

**Interface:** the same shape as `pi`'s. `Expect(cfg, dir, id)` (a session
about to be launched in `dir` with `--new-session-id id`), `Locate(cfg, id)`
(an existing CLI session of the checkout by its full ID, for `--resume`),
`LocateAttach(cfg, id)` (like `Locate`, plus Cursor IDE transcripts in the
checkout root's projects folder when no CLI chat exists, for `attach`),
`Latest(cfg, dir)` (what `cursor-agent --continue` resumes in `dir`),
`List(cfg)` (the checkout's CLI and IDE sessions, newest first, as `Listed`),
and `Follow(ctx, cfg, Session, Starter, end)` with `pi.Follow`'s semantics.
`Config` holds `Repo`, `DataDir` (transcripts), `ConfigDir` (the session
list), `Report` and `FinalFlush`. Refusals wrap `ErrInvalidID`,
`ErrUnknownSession`, `ErrOutsideCheckout`, `ErrSessionExists` (`Expect`
of an ID that is already a session's) or `ErrNotRegular`. An ID given
in upper case is taken in lower case, as Cursor makes and names them.

**Hides:** Cursor's two trees: the transcript at
`<DataDir>/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`, `<folder>`
being the launch folder with its links resolved and every run of
characters other than ASCII letters and digits as one `-`, ends trimmed
(lossy: `/a/b-c` and `/a/b/c` share one); and the session list at
`<ConfigDir>/chats/<md5 of the folder>/<id>/` (`store.db`, `meta.json`
with `cwd`, `hasConversation`, `isSubagent`, `updatedAtMs`). A session's
folder comes from its `meta.json`, so the transcript, which has no header,
never has to say; a chat without a valid `meta.json` (Cursor rebuilds it
from `store.db`, which this package doesn't read) counts only in the
checkout root's bucket. `Latest` mirrors Cursor's rule: the chat of the
folder's bucket with a `store.db`, not a subagent, with a conversation and
the newest `updatedAtMs` (else `store.db`'s time). A new session is
watched for at its own folder only: another session that appears in the
launch folder's transcripts folder (another `cursor-agent` there, an older
chat resumed, the IDE's agent, or Cursor naming its session itself) is
never streamed, and, should `cursor-agent` exit without writing the
session's transcript, the end report names it. Which changes concern it (a
`trigger.FileWatch` on the session's transcript folder, matching its
transcript), safe paths (no symbolic link below `DataDir` or `ConfigDir`),
and the adapter (`transcript.NewCursorAdapter`).

**Promises:** only the given session's transcript is read; listing reads
only `meta.json` files and file times. It never writes to Cursor's files
or settings, runs no git and has no HTTP. A session is ended only when
`end` is closed.

Cursor truncates and rewrites the transcript at the start of each turn
(dropping its trailing `turn_ended` line, the next user line in its place),
on `--resume`, and after a compaction; `Follow` sets
`Transcript.RewritesInPlace`, so `sessionsource` detects the rewrite and
replays from line 1 instead of starting a new stream, carrying on when the
events it sent are unchanged. Lines have no IDs or times, so every key is line-based and events carry the
read time; the transcript has tool calls but no tool results.

### Agent: `codex`

**Does:** finds a Codex session's saved rollout files, watches them, and
says when they changed or ended, for `entire stream codex` (which runs
plain `codex`). Its subagents (`spawn_agent`'s `thread_spawn` children)
stream as child sessions of the root, through the same follower: each a
`<root>:agent:<thread>` stream whose parent is its launcher's.

**Interface:** the same shape as `droid`'s. `Expect(cfg, dir)` (the new
session codex is about to start in `dir`: Codex names its rollout, at the
first prompt, so Expect notes the rollouts of today's and tomorrow's day
folders and `Follow` finds the new one), `Resume(cfg, id)` (a saved
session of the checkout, for `codex resume <id>`; its `Dir` the folder it
ran in), `Latest(cfg, dir)` (what `codex resume --last` resumes in `dir`:
the newest interactive session run there), `List(ctx, cfg)` (the
checkout's sessions, newest first, as `Listed`, 200 at most), and
`Follow(ctx, cfg, Session, Starter, end)` with `droid.Follow`'s stop and
final-flush semantics. `LocateRollout(cfg, id)` (a `Rollout`: `ID`,
`Path`, `CWD`) finds a saved session by its ID, for `Resume`. `ValidID`
tells a session ID. `Config` holds
`Repo`, `CodexHome`, `Report`, `FinalFlush`, `Claim` (the stream client's:
a session's stream state lock, taken before its log is touched) and
`OtherCodex` (`internal/stream/codex`'s: another interactive codex's processes in a
folder). Refusals wrap one exported
error each (`ErrInvalidID`, `ErrUnknownSession`, `ErrOutsideCheckout`,
`ErrCompressed`, `ErrArchived`, `ErrSubagent`); `NotStreaming` starts the
reports of rollouts it refused or couldn't tell apart, and of another new
session of the launch folder, which the command repeats in the summary.

**Hides:**

- Where Codex saves a session:
  `<CodexHome>/sessions/<y>/<m>/<d>/rollout-<time>-<id>.jsonl` (day
  folders in local time), first line `session_meta` (at most 1 MiB: its
  `id`, `cwd`, `source`, `thread_source`), never read through a link.
  `LocateRollout` finds a file by its name; compressed (`.jsonl.zst`),
  archived, sub-agent and outside-checkout sessions are refused, and a
  continuation's window ID names the session to resume instead. Every
  open walks from Codex's home with `localfs.Child`, so no folder below it
  is a link. `List` shows the sessions users started (a named source: not
  sub-agents', internal or custom ones); `Latest` the interactive ones
  (cli, vscode), as `codex resume --last` does; both skip sessions Codex
  compressed (their `session_meta` isn't read), and the status names the
  session `--last` chose.
- Telling a new session apart: the first new first file (not a
  continuation, not one noted by `Expect`) of the day folders from the
  launch day's to today's whose `session_meta` names the launch folder
  (as given or with links resolved, as Codex saves it), is a terminal
  TUI's (originator `codex-tui`, `codex_cli_rs` or `codex-cli`, source
  `cli` or `vscode`: 0.166's TUI runs its sessions on Codex's daemon,
  which saves `vscode`), and whose ID, a UUIDv7, was made after launch
  (less 5 s). When one is found, `OtherCodex` is asked: another
  interactive codex in the folder refuses it, for the run (a check that
  fails is reported, and the ID's time decides alone). A file whose `session_meta`
  isn't written yet, or can't be read for now, is looked at again at its
  next change and every second meanwhile; other new files are set aside
  unread. Two found together are both refused, for the run. A day folder
  Codex hasn't created is watched through its nearest existing ancestor
  (trigger), and a new day's folder is watched from the second the day
  changes. Once the session is known, a new first file of the folder run
  in the same folder (`/new`, another `codex`) is judged once and
  reported once, not streamed.
- Deciding the format: the first file is fed, as it grows and only what
  is new, to the CLI's `CodexItemRolloutDecider` (at most 64 MiB): the
  stream starts once its first turn has a user item (waiting for the
  first prompt meanwhile); a first turn that ends without one takes the
  older `response_item` path and is refused, as is, once codex has exited
  and the decider is flushed, a file still undecided.
- Continuations: Codex 0.156 saves a resumed session's turns to
  `rollout-…-<id>_<window id>.jsonl` (0.166 appends them to the first
  file, so this is the rare case). A session of one file is read where
  Codex saves it: nothing is copied. A session with a continuation is read
  through a log of its files' complete lines in order,
  `.entire/tmp/codex/<id>.redacted.jsonl` (0600, never through a link),
  each line redacted alone with the CLI's built-in rules
  (`redact.JSONLBytes`, as `sessionsource` redacts each line it reads; a
  line over 64 MiB is logged empty, as `sessionsource` streams it): the
  checkout never holds a second plaintext copy, and since redacting a
  redacted line changes nothing, the stream's events from the log are
  those from the files. A run writes the log again from the files when it
  opens the chain, and removes the unredacted `<id>.rollout.jsonl` an
  earlier build kept (and, for a session of one file, a log an earlier run
  left), after claiming the session. When a continuation appears while the
  first file is streamed, the stream is stopped (left open), the log
  written, and the stream started again on the log: the client resumes it
  after its last ack, as a rerun does, rereading the log from line 1 to
  there (its first part is the first file redacted, so those events are
  the same), so nothing is lost or sent twice and seq carries on; were the
  events different, the client would start a new stream from seq 1.
  Swapping the reader under one source instead would need the rewrite
  replay (`RewritesInPlace`) for every Codex read, for a rare case.
  Continuations are
  found by name (so in time order; one whose `session_meta` isn't written
  yet holds the later ones back; one naming another session, outside the
  checkout or a sub-agent's is refused once), at a change of a
  continuation's name or of a folder in the day folders watched for them
  (the chain's, yesterday's and today's, where a resumed session saves its
  next one), scanning from the last file's day, or yesterday's for an old
  session, on. One that can't be read for now is read again every second
  (macOS watches no file it can't open, so its change may never be
  notified), holding the later ones back; one that isn't a rollout is refused in a
  `NotStreaming` line. A file shorter than what was read of it (Codex
  only appends) stops the follow. A copy to the log that fails partway
  (or whose redaction fails: no line is written unredacted) is taken back
  (truncated) and tried again at the next change; one that can't be taken
  back stops the follow.
- Which changes concern it: a `trigger.FileWatch` on the day folders
  (with kqueue, macOS's backend, fsnotify holds a descriptor for each file
  of a watched folder, so a day folder of many sessions costs as many
  descriptors), matching, until the session is known, the new first
  files, then its files, its continuations and, while codex runs, other
  new first files; each reaction to its debounced Events reads the
  session's files and calls `Changed` when they grew, other files of a
  folder never read once the session is known. Every second the
  session's files' sizes are also looked at, and a change is reacted to
  as an Event is: Codex keeps its rollout open while it runs, and on
  Windows a write through a handle kept open notifies nothing until it is
  closed, so without it the first prompt (and every later step) was only
  read once codex exited. When codex exits, trigger's
  settle; a turn still running then (`fileScans`: a file of the session whose last
  mark is `task_started`, not `task_complete` or `turn_aborted`, which
  Codex 0.167's daemon finishes after its TUI exits) is drained: each tick
  streams and reads the session's own files, until no turn runs and they
  haven't grown for 0.75 s, or they haven't grown for `Config.TurnIdle`
  (5 minutes: the stream then stops, open); other sessions' writes don't
  count, and a file that can't be read for now keeps the turn running.
  `Config.Quit` (a Ctrl-C once codex exited: the user ends the session)
  ends the drain at once, without the rest of the turn, and says so.
  Then `sessionsource.End`. Which CLI adapter to build
  (`transcript.NewCodexRolloutAdapter`). A file removed or renamed (seen
  when it can't be opened at the next reaction) stops the follow with
  `sessionsource.ErrTranscriptGone`, as Pi's follow does; ctx stops it
  quietly. Neither ends the session. The command's `Status` keeps Codex's
  refusals in the summary when a stream starts (`KeepRefusals`): they
  concern other files and sessions than the one streaming.
- Edits (`edits.go`): `Transcript.Edits` names the CLI's `FileChange`
  tool use (a file change item, Codex's `apply_patch`) with `ToolPaths`:
  each change's `path` and `move_path`; the root as given and resolved,
  and the working folder the rollout's `session_meta` cwd, resolved, so a
  launch and a resume give the same events. Shell commands are
  no edits.
- Subagents (`subagents.go`): `subagentNaming` sets `OnePerChild`, since
  Codex names a child again in each later call that interacts with it; its
  card stays on the call that spawned it. Each file the follow streams is
  read once as it grows by a `lineScan` (`turn.go`), one pass for its turn
  marks and its spawn records (`spawnOf`: an `item_completed`
  `SubAgentActivity` of `kind` `started` names the subagent's thread; a
  line over 1 MiB names none), returning before reading when the file
  hasn't grown. The root's chain files have theirs in `fileScans`, each
  with a `headPrint` (its first bytes as read: a file rewritten from its
  start, even longer, is read again from it), read by the spawn look only
  once one of them changed (`rootDirty`, set by any Event but a
  subagent's) and by the drain. A thread not seen yet is tracked (`track`:
  at most `limits.children`, 256, followed in a run, those dropped not
  counted, finished ones counted until the root ends, then said once;
  and at most `trackedPer` times that, 1,024, tracked, those dropped
  included, as a dropped subagent stays tracked) and located (`locateChildIn`, its day folders
  listed once a look: `listDay`): the first file `rollout-*-<thread>.jsonl`
  of its own day folder (from its UUIDv7's time, else from the spawn
  line's) or the day before or after (`childDays`, each watched from the
  spawn, through `watchForChild`: at most `foldersPer` times the limit,
  768, day folders watched for subagents, past which a located
  subagent's folder is read each tick, `unwatched`), never through a link, its `session_meta` naming the thread, a
  subagent's, spawned by the launcher; spawned by another parent
  (`otherParentError`) that is the root or a subagent verified
  (`launcherOf`), that parent becomes its launcher; another waits
  (`awaits`), and a subagent located looks again at once for those
  waiting for it. Not written yet or not readable for now (a system error)
  (`ErrUnknownSession`): looked for again when its day folders change, and
  on the tick once its wait is over (`later`: each wait twice the last,
  from `limits.minRetry`, 1 s, to `limits.maxRetry`, 30 s); refused
  (`errChildRefused`): said once, never again, and those it launched are
  dropped too (`drop`). A subagent's parent stream (`parentOf`) is its
  launcher's: the root's ID or `childSessionID(root, launcher)`.
  `followChildren` looks at a subagent once its file changed (an Event
  marks it `dirty`), its wait is over, its folder isn't watched, or at
  the end (`all`), and skips a started one whose file didn't change: a
  look (`look`) opens its file once and passes the handle on. Its one
  `headPrint` is checked there (`reverified`): a file rewritten from its
  start resets its `lineScan`, its decider and its print together, and is
  verified again (`checkChild`), the subagent dropped unless still its
  own. Its stream is a `Transcript` with `ParentSessionID` its parent
  stream, its first file opened by `openChild`, which checks, through
  the handle it returns, that the file's `session_meta` still names the
  subagent and its launcher (a file that doesn't is never read, and the
  stream stops once the open has failed for sessionsource's wait), the
  CLI's `transcript.NewCodexResponseRolloutAdapter`, the root's
  `formatRollout`, `Edits` and `subagentNaming(root)`; a start that
  fails is said once and tried again on the same waits. A subagent streams
  with the response_item adapter from its start, before its first turn
  decides its path; a `CodexItemRolloutDecider` fed its file (`itemPath`,
  through `feedDecider`, which the root's `decide` shares; nil once
  decided, nothing read then) guards it: one that turns out to take the
  item path (a newer Codex) is stopped there, its stream left open, and
  said once (follow-up 162). The watch's matchers read a mutex-guarded set
  of the tracked threads, so a subagent's file is its stream's change,
  never judged as another new session. `combine` restarts the root's
  stream only (`stopRoot`), its subagents streaming on meanwhile. After
  codex exits and the files settle, `childTurns` reads each subagent's
  turns: one whose last mark is `task_started` holds the end only when
  `live`, its file's mtime not before the follow's start (or codex's
  launch), to the second, so a subagent an earlier run left mid-turn
  doesn't (it becomes live once its file is written during the follow).
  Such a subagent, mid-turn but not live, isn't closed at the end
  either: no signal tells a dead turn from a quiet one (a long command
  since before a resume; `OtherCodex` would tell only that some other
  codex runs in the folder, not that this turn does), so
  `endChildren` stops its stream, open, and says so; the root never
  waits on it. The drain goes on while the root's or a live subagent's turn
  runs, their writes all counting toward `TurnIdle`; `finish` then ends
  the root and its started subagents together through `sessionsource.End`
  (`endChildren` looks at every subagent until `followChildren` reports
  no change), and says each subagent never found or started. On a Ctrl-C
  a subagent whose turn still runs is stopped instead, its stream open;
  the Ctrl-C's line, or a drain's given up, names those left open
  (`saidKids`), not said again. A follow over before its end (the root's
  file gone, its log torn, the watch failed) stops each subagent's stream
  open and says so (`leaveChildren`); ctx's end says nothing. A resume
  reads spawn records from line 1 of every file, so the subagents are
  found again and their streams resume by ID (one closed before starts a
  new stream: follow-up 168). Only a subagent's first file is streamed
  (follow-up 161). `Config.limits` holds the bounds and the tests' hooks
  (`failWatch`, `opened`), its defaults filled once in `follow`.
- The stream format's tag, `codex-rollout/3`: a stream an earlier build
  recorded from Codex's app-server (`codex-daemon`), or from its rollouts
  before file changes were sent (`codex-rollout`) or before subagents were
  sent, one `subagent.spawned` per child (`codex-rollout/2`), has
  different events, so it starts again from seq 1 rather than resume.

**Promises:** only the session's files are read once it is known (before,
only the `session_meta` of the day folders' new files); listing reads
only `session_meta` lines. It never writes to Codex's files or settings,
runs nothing (no `codex`), no git and has no HTTP. Secrets are redacted as
for every agent: `sessionsource` redacts each line before the adapter
reads it, and a resumed session's log under `.entire/tmp/` holds its lines
redacted the same way. A session is ended only when `end` is
closed.

### Agent: `opencode`

**Does:** finds an OpenCode session (1.x or 2.x), follows it as OpenCode's
database changes, and says when it changed or ended. Its subagents (child
sessions) stream as child sessions of the root, through the same follower:
each a `<root>:agent:<child>` stream whose parent is its launcher's.

**Interface:** the same shape as `droid`'s, with a context (each runs
`opencode`). `DetectVersion(ctx, bin)` (`opencode --version`, as the CLI
reads it: only 0.x or 1.x selects OpenCode 1's commands; an unreadable
version is a guess, and a command that fails is tried with the other
version's), `Expect(ctx, cfg, dir)` (the new session about to be launched
in `dir`: OpenCode names it at the first prompt, so Expect notes the
sessions it lists now and `Follow` finds the new one), `Locate(ctx, cfg,
id)` (a top-level session of the checkout by its full ID), `Latest(ctx,
cfg, dir)` (the newest session that ran in `dir`), `List(repo)` (the
sessions with a session log in the checkout, as `Listed`: `ID`, `Modified`
and `Size`, the log's; nothing of OpenCode runs), and
`Follow(ctx, cfg, Session, Starter, end)` with `pi.Follow`'s stop and
final-flush semantics. `Config` holds `Repo`, `Bin` (opencode), `Version`,
`DataDir` (`$XDG_DATA_HOME/opencode`, else `~/.local/share/opencode`, for
both versions), `Database` (`FindDatabase(ctx, cfg)`: the file `opencode
db path`, OpenCode 2's `opencode debug paths db`, prints, asked only of a
version read as 1.2.4 or later or as 2.x, since an older one would take
`db path` for the TUI and a project, and of OpenCode 1 only once
`DataDir`'s `opencode.db` exists: OpenCode 1.2.x runs a one-time migration
of its old JSON sessions before any command when that file is missing,
creating it first, so a run cut short by the 5 s limit would leave the
file and the migration undone for good; the answer must be one absolute
path without control characters (it is printed); else `$OPENCODE_DB`,
relative to `DataDir`; else `DataDir`'s `opencode.db`, each fallback
reported, with why and the file watched; `:memory:` is refused),
`Report` and `FinalFlush`. OpenCode names the file by `OPENCODE_DB` and by
the release channel built into the binary (`opencode-<channel>.db` outside
the release channels), so only `opencode` can say which it is; the command
warns, before `opencode` starts, when the file isn't there. Refusals wrap `ErrInvalidID`,
`ErrUnknownSession` or `ErrOutsideCheckout`.

**Hides:** that OpenCode keeps sessions in SQLite (`opencode.db`, rewriting
a message's rows while it grows), so there is no transcript to tail; that
the sessions are asked of `opencode` itself: `session list --format json`
(the project's top-level sessions: every checkout of the repository, so a
session counts only when its `directory` is the checkout or inside it) and
`export <id>`, or OpenCode 2's `session list --standalone --format json
--max-count 1000` and `session export --standalone <id>` (`--standalone`: a
private server for the one command, never the shared background service),
each in a process group of its own (a Ctrl-C at the terminal, pressed again
as `opencode` quits, must not kill the session's last export; on Unix a run
cut short kills its group), within 30 s, its output bounded (256 MiB for an export) and never
shown, its stderr kept only for the error's first line, its stdout a
file of its own in the checkout's `.entire/tmp/opencode/`
(`opencode-output-<pid>-<random>`, created without following links,
0600 on Unix and macOS; on Windows Go ignores the mode, so the file has the
checkout's access rules, which may let other local users read it, where
`%TEMP%` was the user's own: follow-up 109;
unlinked as soon as it is created, so never left behind even if the
process dies (Unix and macOS; Windows too where the file system allows it,
as on CI's runners, since Go opens files with delete sharing); where it
can't be, removed when the run ends, and one a killed or crashed process left is
removed by the next process's first run there once it is older than two
command timeouts, so never one another process's run still uses; `run`
puts `/.entire/tmp/` in git's local exclude, `agentrun`'s
`Checkout.ExcludeState`, before `opencode`'s first command, so a run
killed then leaves no file git would show) and never a pipe: `opencode` (a Bun binary) exits once
its write is handed over, so to a pipe a reader a moment late gets the
first 64 KiB (the pipe's buffer) and exit status 0; when to export (a
`trigger.FileWatch` on `Config.Database` and its `-wal`, in its folder,
and their sizes
and times compared every 2 s; at most one run a second; a change that
`opencode`'s own run made, which touches the database, is told apart by the
files' state when it exited; an export that changed something is followed
by one more, and for 10 s the session is exported every 2 s whatever the
database shows, since a write made while `opencode` ran looks like the run's
own; an export that changed nothing while the database changed under it is
confirmed by one more; one that fails, or prints what isn't an export, is
reported, tried again on the next change, and marked, until one doesn't, by
an empty `.entire/tmp/opencode/<id>.export-failed`, which `list` shows as
`last export failed`); the session log, `.entire/tmp/opencode/<id>.redacted.jsonl`
(created without following links; 0600): each export's messages, split by
`transcript.OpenCodeSnapshotLines` (either version's export, as OpenCode 1
messages) and redacted (`redact.JSONLBytes`) before they are written, are
appended when their redacted line changed, new ones in the session's order,
and a message the session no longer has (a revert, a compaction) gets a
drop line (`{"entireStreamDrop":"<message id>"}`); the log is read back on
start, so a restart writes nothing twice and drops what was removed while
no run streamed; the stream reads the log with an adapter that feeds
snapshots to `transcript.NewOpenCodeAdapter` and turns a drop line into its
`Drop`; that the stream starts (taking the session's lock) before the
first write, so one writer appends at a time. A new session is the one new
session of the launch folder; two at once are both refused, and new ones
elsewhere are reported once. Edits (`edits.go`): `Transcript.Edits` names
OpenCode's `edit`, `write` and `multiedit` (`Tools`: `filePath`, absolute;
the CLI makes OpenCode 2's `path` so) and its `apply_patch` and older
`patch` (`ToolPaths`: each `*** Add File:`, `Update File:`, `Delete File:`
and `Move to:` path of `patchText`, relative to the session's folder);
the root as given and resolved, and the working folder the session's
folder, resolved, as OpenCode records it, so a launch and a resume give
the same events. A tool part has no input while pending, so a call is
noted once it runs and counted once it completed, from the next export.
Shell commands are no edits. Subagents (`subagents.go`): the sessions
the session's and its subagents' `task` calls name (`state.metadata.sessionId`
of the normalized snapshots, any status), each followed once its export
names its launcher as `info.parentID`, logged the same way in
`.entire/tmp/opencode/<root>.subagents/` with its launcher's stream ID in
`<child>.parent` (written once, before the log, so a resume starts it with
the same `session.open`), and exported on the database's changes only while
active (a call naming it running, work not done in its own export, or 10 s
after a change; the first two for at most 5 minutes without a change), then
once more, and every one once more on the end's look, within the final
flush's time; at most 256 a session. The stream format's tag, `opencode/2`:
a stream recorded before subagents (no `subagent.spawned`) starts again
once.

**Promises:** only the given session and its subagents (those its and
their exports name, and those an earlier run followed, from the child
folder) are exported (before it is known, only the session list is read).
`Follow` keeps time and watches the database through two small interfaces
(`clock`, `watcher`; the real ones are `time` and `trigger.FileWatch`), so
tests step its timing by hand. Its log is trusted as the session's own:
the command (`internal/stream/opencode`, which runs git through
`agentrun.Tracked`) refuses `run` and `list` when git tracks a file in
`LogFolder` (`.entire/tmp/opencode`, matched in any letter case with git's
`:(icase)`, since a case-insensitive file system opens a variant as the
same folder), before `opencode` runs, since a committed log could plant
content as a resumed session's; untracked files there come from the user's
own processes (a clone, checkout or pull writes only tracked files). The
other agents trust nothing of the checkout: Claude, Pi, Droid and Cursor
read the agent's own store, and Codex's log is written again from the
rollout files whenever it is used. Nothing unredacted is written to disk
but `opencode`'s own output, to the output file it reads, in the
checkout's `.entire/tmp/opencode/` (unlinked at once; on a Windows file
system that refuses that, a run killed meanwhile leaves it until the next
run in the checkout). It never writes to OpenCode's files or settings,
runs no git and has no HTTP. A session is ended only when `end` is closed,
after a last export.

### Agent: `devin`

**Does:** finds a session of Devin CLI and follows it as Devin's database
changes. `Expect(ctx, cfg, dir)` is a new session about to be launched in
`dir`: Devin names it, so Expect notes the sessions there are, and Follow takes
the one new session of `dir` once it has a message. Two there by then are
refused for good: another Devin runs in the folder, and nothing in the database
says which session is whose. One used in the folder later (`/new`, `/resume`,
or another Devin) is reported as not streamed. `Locate(ctx, cfg, id)` is a
session that ran in the checkout last, `Latest(ctx, cfg, dir)` the one last
active in `dir` (two last active at the same time are refused), `List(repo)`
the sessions with a log here and `Unstreamed(ctx, cfg)` the database's others.
`Follow(ctx, cfg, session, sessions, end)` has `claude`'s start, retry and
final-flush semantics. Refusals wrap `ErrInvalidID`, `ErrUnknownSession`,
`ErrOutsideCheckout` or `ErrAmbiguous`. A folder counts as the checkout's when
it is there and no other repository (nested, submodule, worktree) is in between.

**Leaves out what may be another repository's:** Devin can carry a session from
one repository to another, and its database has only the folder the session ran
in last. So a turn is sent only when the user's message was sent between the
launch (`Session.Launched`) and devin's exit, with the folder in the checkout
at every look, or when it is in the session's log already (`belong.go`). A
folder outside the checkout ends the stream before anything of that read is
written. A run that didn't start devin has no launch, so there is no attach.

**Hides:** that Devin keeps sessions in SQLite (`sessions.db`, with a
write-ahead log), and no command of its prints one while it runs. The database
is opened read only for each look and never kept open; a look comes when its
files change, at most once a second. Devin stores a conversation again under
new row IDs when it is resumed, so the chain that ends at the session's newest
message is the conversation, and a compaction is followed back through its
summary (`conversation.go`, adapted from external-agents'
`entire-agent-devin`). Each message is written as a snapshot, redacted, to
`.entire/tmp/devin/<id>.redacted.jsonl` when it changed, and a drop line when
it left the conversation; the package's own adapter reads that log (the CLI
has none for Devin). Devin's own prompts, its thinking and pictures are left
out. `files.edited` comes from `edit` and `write`. As for OpenCode, the
command refuses to run or list when git tracks a file of the log
folder.

**Little proven:** it was built on sessions recorded from Devin CLI 3000.18.13
and is tested with a stand-in. One real session reached Entire's server; see
[follow-up 177](stream-followups.md).

### Credentials and routing: `entireapi`

**Does:** gets a bearer token and the repo's ID and cell URL from the `entire`
CLI.

**Interface:** `New(entireBin, context, repoDir, opts...)` (`WithAPIURL`,
`WithRepoID` for a local entire-api) with `Token`, `Target`,
`RefreshToken`, `RefreshTarget` (satisfies `livestream.Credentials` without
importing it); `ErrNotLoggedIn`, `ErrUnknownContext`, `ErrRepoNotOnboarded`, `ErrAPIURLRefused`
(not https, or plain http to a host other than localhost, 127.0.0.1 or ::1).

**Hides:** running `entire auth token` and `entire repo view --json`, caching,
and turning their failures into clear errors.

### Command: `stream`

**Does:** parses flags, builds the layers and connects them. No logic of its
own beyond wiring and printing status. Each agent's command is a package of
its own, `internal/stream/<agent>` (`claude`, `pi`, `droid`, `cursor`,
`codex`, `opencode`): its
cobra subcommand, flags and `-h`, the reading of the agent's arguments
(`args.go`), its run, `Attach` and `List`. They share
`internal/stream/agentrun` (the checkout, the state folder, `StartStreaming`,
`Launch`, `Attach`, `Status` and the logs), which knows no agent. The
root package, `internal/stream`, is the cobra root (it does nothing itself,
so it lists the subcommands), `attach`, `list`, which gathers every agent's
sessions, and `version`. A new agent is a new package next to them, added
to the root's commands, `attach` and `list`. `entire stream attach` follows
an already-running session in the checkout without launching or controlling
its agent (so it cannot carry downstream messages, follow-up 114).

- `entire stream claude`: chooses the session from claude's arguments (a new
  `--session-id`, a given `--session-id` or `--resume <id>`, `--continue`
  turned into `--resume <newest id>`; the picker and an ID-less
  `--fork-session` refused), `claude.Expect` (or `claude.Locate` for
  `--resume <id>`, running `claude` in the folder the session ran in), then
  runs `claude` in the same terminal with its exit code while
  `claude.Follow` streams, and closes `Follow`'s `end` when it exits. Status goes to the
  session's log in `.entire/tmp/logs/`, `claude-<session ID>.log` (`agentrun.RunLog`;
  every run of the session appends to it; the 10 most recently written and
  those of sessions being streamed, by their stream lock's record, are
  kept), never the terminal, and a summary ends it.
  Each run's part is its whole record (`agentrun.Status`): the build's version
  and pid, then every line, the summary last. The terminal hears, after
  the run (`Status.Summary`), of problems, with the log's path, then, last,
  each root session's closing line (`closeLine`; its subagents counted in
  it, and a subagent's own problem never drops it). A new Pi or
  Droid session's log opens once its stream starts, its ID known (`toSessionLog`).
- `entire stream pi`: the same launch loop for `pi`. It chooses the session
  file from pi's arguments and always runs `pi --session <absolute file>`,
  so Pi never resolves or forks one itself: none given is a new file
  (`pi.Expect`), `--session <path>` that file (`pi.Expect`; it must be in a
  session folder of Pi's home), `--session <id prefix>` the checkout's one
  match (`pi.Locate`), `--continue` (`-c`) `pi.Latest` or else a new file;
  the picker (`--resume`), `--session-id`, `--fork`, `--no-session`,
  `--session-dir` and `PI_CODING_AGENT_SESSION_DIR` are refused, and
  nothing after `--` is read as an option. A resumed
  session runs in the folder it ran in, and `pi.CheckSessionDir` refuses a
  `sessionDir` setting where pi runs.
- `entire stream droid`: the same launch loop for `droid`, with the
  session chosen from droid's arguments: none given is
  a new session (`droid.Expect`); `-r`/`--resume <id prefix>` and `resume
  <id prefix>` the checkout's one match (`droid.Locate`, its full ID given
  to droid, run in the folder it ran in); `--resume --last` and `resume
  --last` `droid.Latest`, given to droid by ID (`resume` only as droid's
  first argument). The picker, `--fork`, `--cwd`, `-w`/`--worktree` and a
  session link are refused.
- `entire stream cursor`: the same launch loop for `cursor-agent`: none
  given adds `--new-session-id <uuidv4>` (`cursor.Expect`; one given is
  kept, in lower case like a `--resume` ID), `--resume <id>` is
  `cursor.Locate` and runs in the folder the session ran in (refused when
  it is gone), `--continue` and the `resume` subcommand become
  `--resume <cursor.Latest>` (`resume` and `ls` only as the first
  argument). `ls`, the picker (`--resume` with no ID), `--workspace`,
  `--worktree`, `--worktree-base`, `--data-dir` and `CURSOR_DATA_DIR` are
  refused.

  Each agent's command reads only the options that choose the session or
  put its files elsewhere, as whole arguments (a long one may carry its
  value, `--resume=<id>`) before `--`; the agent's other options are passed
  on unread, with no table of them to keep in step with the agent. An
  argument that is another option's value and looks like one of these is
  taken for it.
- `entire stream codex`: the same launch loop for plain `codex`, its
  arguments unchanged. None given is a new session (`codex.Expect`, noted
  again just before codex is launched; `Follow` finds its rollout),
  `resume <id>` that session (`codex.Resume`; codex runs in the folder it
  ran in), `resume --last` `codex.Latest`, passed to codex as `resume
  <id>`. Other subcommands, the resume picker and resuming by name,
  `resume --last` with `-i` images, `--remote`, `-C`/`--cd`,
  `--worktree` and `--help`/`--version` are refused before anything
  starts. As for Droid, a new session's ID is known only once its rollout
  is found, so its stream claims the session when it opens; a resumed one
  is claimed before codex starts. `$CODEX_HOME`, when set, is given to
  codex absolute. `resume --last` prints the session it resolved to. A
  `-c experimental_thread_store=…` override (no local rollouts) is
  refused. For a new session `otherCodex` (`internal/stream/codex/proc_unix.go`: `ps`, and
  each codex's folder from `/proc/<pid>/cwd` on Linux or `lsof` elsewhere;
  this process's descendants are this run's) answers `Config.OtherCodex`.
- `entire stream opencode`: the same launch loop for `opencode`, its
  version read first (`opencode.DetectVersion`), and its arguments read as
  that version's root command does (OpenCode 1's yargs options, OpenCode
  2's root and global flags): none given is a new session
  (`opencode.Expect`, noted just before the launch); `-s`/`--session <id>`
  is `opencode.Locate`, run in the folder it ran in; `-c`/`--continue`
  becomes `--session <opencode.Latest>`; OpenCode 1's `--fork` with either
  is a new session. A project path, the subcommands, `--help`,
  `--version`, `--fork` alone, OpenCode 2's `--server`, `--wizard` and
  `--completions`, and grouped short options with `-c` or `-s` are refused.
  As for Droid, a new session's ID is known only once OpenCode lists it,
  so its stream claims the session when it opens.
- `entire stream devin`: the same launch loop for `devin`: no session given
  is a new one (`devin.Expect`, noted just before the launch); `-r`/`--resume
  <id>` is `devin.Locate`, run in the folder it ran in; `-c`/`--continue`
  becomes `--resume <devin.Latest>`, since devin's own passes over a session
  open elsewhere. `--resume` without an ID, `--cloud`, a path (it opens Devin
  Desktop), the subcommands, `--help`, `--version` and grouped short options
  with `-c` or `-r` are refused. No option is added that changes what Devin
  may do.
- `entire stream <agent>:<id> [flags] [-- args…]` (`ref.go`): rewritten,
  before cobra, as `entire stream <agent> [flags] -- <agent>.ResumeArgs(id)
  [args…]`; the agent's command does the rest.
- `entire stream attach [--detach] [--context NAME] [<agent>:<id>]` (`attach.go`):
  dispatches to the agent package's `Attach`, which locates the existing
  session in this checkout, claims it via `agentrun.StartStreaming`, prints
  the live link, and follows it via `agentrun.Attach` until interrupted
  (leaving the stream open so re-attaching resumes from the last ack). In
  the foreground its stdout is `agentrun.StartingLine`, the live line, then
  once `agentrun.StreamingLine`: `LinkStarter` runs a `Flush` after each
  `Start` of the attached session (`deliverID`) until one returns nil, and
  calls `delivered`; subagents' streams don't count. With
  `--detach`, `agentrun.DetachAttach` starts a detached worker, waits for
  its startup line on stdout, prints the link and PID, and returns at once.
  With no reference given, reads the caller's session-ID environment
  variable (`claude.SessionEnv`, `codex.SessionEnv`, `opencode.SessionEnv`,
  `pi.SessionEnv`, or `cursor.SessionEnv`) when unambiguous.
- `entire stream list`: `claude.List`, `pi.List`, `droid.List`,
  `cursor.List`, `codex.List`, `opencode.List` and `devin.List` merged newest first,
  keeping those the stream state has or a run is streaming, as
  `claude:<id>`, `pi:<id>`, `droid:<id>`, `cursor:<id>`, `codex:<id>`,
  `opencode:<id>` and `devin:<id>`, printed as a table with a
  header and the stream state's marks, styled as the CLI's tables (an
  agent's failure is reported and the others' rows still print; Codex's
  come from its saved files, nothing of Codex runs, and their size, so what
  the server lacks, shows as `-`; OpenCode's come from their session logs,
  nothing of OpenCode runs, so a change not yet exported isn't seen, and a
session whose last export failed shows `last export failed` as its
`TRANSCRIPT`); read only,
  without credentials; when a listed session is stopped, a hint on stderr to
  start streaming one (`entire stream <SESSION>`). `list --live [--touching [paths…]] [--json]`
  (`agentrun.ListLive`, `listlive.go`): `livestream.LiveSessions`, with the paths given or the
  working tree's changed files (`git --no-optional-locks status`), every
  server value stripped.
  Nothing runs in the background of `claude` to tell the
  person or the agent of other sessions' edits ([follow-up 83](stream-followups.md)).
- `entire stream version`: the build (`Version`: the release version
  goreleaser sets with `-X`, else the module version Go stamped, else `dev`,
  then the commit from `debug.ReadBuildInfo`).

Its flags are `--context NAME` (on `claude`, `pi`, `droid`, `cursor`,
`codex`, `opencode`, `devin` and `list --live`) and `list`'s `--live`, `--touching`
and `--json`; everything else comes from the environment: the checkout is
the git root of the current folder, `claude`, `pi`, `droid`,
`cursor-agent`, `codex`, `opencode`, `devin` and `entire` are run from `PATH`, Claude's home is `$CLAUDE_CONFIG_DIR` (else
`~/.claude`), Pi's is `$PI_CODING_AGENT_DIR` (else `~/.pi/agent`), Droid's
`.factory` is in `$FACTORY_HOME_OVERRIDE` (else `~`; given to `droid`
absolute, as droid may run in another folder), Cursor's session list
is in `$CURSOR_CONFIG_DIR` (else `$XDG_CONFIG_HOME/cursor`, else
`~/.cursor`) and its transcripts in `~/.cursor`, Codex's home is
`$CODEX_HOME` (else `~/.codex`), OpenCode's data folder is
`$XDG_DATA_HOME/opencode` (else `~/.local/share/opencode`) and its
database the file `opencode` names (else `$OPENCODE_DB`), Devin's databases
are in `$DEVIN_SESSIONS_DIR` (else `$XDG_DATA_HOME/devin`, else
`~/.local/share/devin`; on Windows `%APPDATA%\devin`), and a local entire-api
target is `ENTIRE_STREAM_API` and `ENTIRE_STREAM_REPO_ID`.

The streaming commands resolve the checkout (git), keep `.entire/tmp/` out
of git (`info/exclude`), check the credentials before anything starts, and
share one stream state directory per checkout (a session's lock allows one
of them per session at a time; different sessions stream side by side).
It refuses a symbolic link at `.entire` or `.entire/tmp`, and writes the
status log without following one. `cmd/entire-stream` is its `main`: it exits
with the agent's exit code. Release builds come from `.goreleaser.yaml`, run
by `.github/workflows/release.yml` on a `v*` tag.

## Where future additions go

| Addition | Where | What changes elsewhere |
| --- | --- | --- |
| A new agent that writes a JSONL transcript the CLI has an adapter for (Droid and Cursor were) | A new agent package next to `claude`: its paths, its triggers, its adapter constructor, and `Transcript.RewritesInPlace` if the agent rewrites its session file rather than only appending (Droid and Cursor do) | Its command, `internal/stream/<agent>` (on `agentrun`), added to the root's commands and `list` |
| A new agent whose transcript the CLI can't adapt yet | First an adapter in the CLI's `transcript` package (as `NewPiAdapter` was for Pi), then an agent package | Nothing here beyond the agent package |
| A new agent with no transcript file (a database, as OpenCode's and Devin's) | An agent package that writes its own append-only, redacted log from the agent's export (`internal/opencode`) or database (`internal/devin`), and an adapter for that log | Nothing in `sessionsource` or `livestream` |
| A new agent whose content comes from a server instead of a file (as Codex's app-server would, for word-by-word text: follow-up 84) | An agent package that writes what it receives to a log of its own and hands the log over as the transcript | Nothing; the log is a transcript like any other |
| An agent driven over ACP | An agent package whose trigger is the ACP connection instead of file watching (a sibling of `FileWatch` in `trigger` if more than one agent needs it) | Nothing; it calls the same `Changed` / `Ended` |
| Turn lifecycle (`turn.start`, `turn.end`) | Markers from the CLI adapter, turned into events in `sessionsource` | Format version bump; agent packages unchanged |
| `files.edited` for another agent (Droid, Cursor) | Its agent package sets `Transcript.Edits` (`Tools`, or `ToolPaths` as Codex does) | Nothing in `sessionsource` or `livestream` |
| `subagent.spawned` for another agent | Its agent package sets `Transcript.Subagents`; its CLI adapter sets `result.agent.id` | Nothing in `sessionsource` |
| New event kinds in general | Produced in `sessionsource`, sent unchanged by `livestream` | `livestream` only if the kind needs special handling (it shouldn't) |
| Heartbeat | `livestream` (outside the seq space) | Needs the server's empty-batch support first |
| Remote control (v2 commands: prompt, cancel, permissions) | A downstream path in `livestream` delivering commands to the agent layer through a new small interface | Agent packages that can drive their agent implement it; observe-only ones don't |
| Another transport (WebSocket) | Inside `livestream` | Nothing above it |
| Another backend or a local debug sink | A second implementation behind the same `Client` shape | Nothing above it |

If an addition seems to need a layer to import a sibling or something above it,
the interface is missing something: change the interface, not the direction.
