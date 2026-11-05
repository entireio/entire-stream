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
command     │ streamcmd   flags, `entire stream <agent>|attach|list`     │
            └───────┬───────────────┬────────────────────────┬───────────┘
                    │               │                        │
            ┌───────▼──────┐        │                ┌───────▼───────┐
agent       │ claude, pi,  │        │                │ entireapi     │  credentials
            │ droid (…)    │        │                │ token, target │  & routing
            └───┬──┬───┬───┘        │                └───────┬───────┘
                │  │ ┌─▼──────────┐ │                        │
                │  │ │sessionfiles│ │                        │
                │  │ └────────────┘ │                        │
                │ ┌▼──────────┐     │                        │
trigger         │ │ trigger   │     │                        │
                │ └───────────┘     │                        │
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
| Command | `internal/streamcmd` (binary `cmd/entire-stream`) | everything below, `localfs` | any agent's specifics, any layer's internals |
| Agent | `internal/claude` | `sessionsource`, `trigger`, `sessionfiles`, `cli/transcript` (adapter constructor only), `localfs` (no `net/http`) | HTTP, git, seq/ack, event shapes, Claude's settings |
| Agent | `internal/pi` | like `claude` | HTTP, git, seq/ack, event shapes |
| Agent | `internal/droid` | like `claude` | HTTP, git, seq/ack, event shapes |
| Session files | `internal/sessionfiles` | `localfs` (no `net/http`) | agents' naming and header formats, watching, HTTP |
| Trigger | `internal/trigger` | `localfs`, `fsnotify` (no `net/http`) | sessions, transcripts, streams, agents, HTTP |
| Credentials | `internal/entireapi` | stdlib (`os/exec`) | everything else |
| Transcript | `internal/sessionsource` | `livestream`, `cli/transcript` (`Record`) | which agent, hooks, file watching, HTTP |
| Protocol | `internal/livestream` | stdlib | agents, transcripts, the CLI library, the `entire` binary |
| Shared | `internal/localfs` | stdlib | everything: rooted file helpers only |

`internal/archtest` checks each row. Every package of the module must be
listed in it as final (the layers, `cmd/entire-stream`, `tools/stream-replay`,
`tools/live-session-fake`) or shared (`localfs`, `followtest`, the agent
packages' shared test fakes, and the test itself), so a new one is placed on
purpose.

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

### Session files: `sessionfiles`

**Does:** reads an agent's folders of JSONL session files safely, finds a
session by ID or ID prefix and lists them newest first.

**Interface:** `Store` (`NewStore(home, path...)`: `Root`, `Open`,
`Present`, `ReadDir`), `Files`, `NewestFirst`, `Scan(sessions, match,
strict)` (the files of the folders `match` picks), `Headers[H]` (a header
reader keeping the last folder open), `Locate` (exact ID first, then a
unique prefix; `ErrUnknown`, `*AmbiguousError`), `List` (newest first),
`Checkout` (`Contains`, `Relative`), `Resolved`, and the bounds
(`MaxFolders`, `MaxFolderFiles`, `MaxListed`, `MaxHeaders`).

**Hides:** opening below the agent's home without following a link, the
bounded listings, reading headers folder by folder.

**Promises:** it only reads, and never follows a symbolic link below the
home. It knows no agent: the agent passes its folder naming, its header
reader and which headers count.

### Trigger: `trigger`

**Does:** tells an agent layer when to look at its files again.

**Interface:** `NewFileWatch(Options)` (`Debounce`, `Quiet`, `QuietMax`:
250 ms, 750 ms, 5 s by default), `Watch(*Folder, match)` (a `Home` and a
`Path` below it that may not exist yet; `match` picks the file names that
count, nil every one), `Unwatch`, `Events()` (`Event{Folder, Name}`; `Name`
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
Agent, CWD, NewAdapter, Open, ParentSessionID, Subagents, RewritesInPlace}`,
where the optional `Subagents` (`SubagentNaming`: `ChildSessionID(agentID)`,
`Describe(toolName, input)`) is the agent-specific part of `subagent.spawned`,
and `RewritesInPlace` is set by an agent that rewrites its transcript in
place. It implements `livestream.Source` internally and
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
  skipped unbuffered and reported), the format version.
- Rewrites, opt-in per agent (`Transcript.RewritesInPlace`, set by Droid and
  Cursor; without it a transcript is append-only and a shrink or
  replacement starts a new stream): a transcript rewritten so that the bytes at the last read
  position move or change (the last 1 KiB read, or the 1 KiB before the last
  line boundary), or another file at its path, is replayed from line 1 as `ResetTo` does and
  verified by a digest of the events produced; the same events carry on
  unseen by the server, other ones (or still fewer after 2 s) are
  `ErrTranscriptShrunk`, a new stream. Generic: Droid's header rewrites and
  Cursor's `turn_ended` rewrites need no agent code beyond the flag.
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
which changes concern it (a `trigger.FileWatch` on the store and the
session's `subagents/` folder, matching its transcript and `agent-*.jsonl`), safe
transcript paths (no symbolic link below the Claude home), subagent
discovery, which CLI adapter to build
(`transcript.NewClaudeAdapter`), and how a root's subagents are named
(`<parent>:agent:<agentId>`, the child stream's ID) and described (`Agent`
input's `subagent_type` and `description`). It maps all of it onto `Start`,
`Changed`, `Ended` and `Stop`.

**Promises:** only the one session it was given (and its subagents) is read;
other sessions in the same store are never opened. It never writes to
Claude's files or settings, runs no git and has no HTTP. A session is ended
only when `end` is closed; its subagents end with it.

**Launch:** `Home()` (`$CLAUDE_CONFIG_DIR`, else `~/.claude`) and
`PrepareLaunch(cfg, dir, args)`: the session claude's arguments choose (a
new `--session-id`, a given `--session-id` or `--resume <id>`, `--continue`
turned into `--resume <newest id>`; the picker and an ID-less
`--fork-session` refused), `Expect` or, for `--resume <id>`, `Locate`,
running claude in the folder the session ran in.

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
(`transcript.NewPiAdapter`).

**Promises:** only the given session's file is read; listing reads only
headers. It never writes to Pi's files or settings, runs no git and has no
HTTP. A session is ended only when `end` is closed.

The CLI's Pi adapter keys each message by its Pi entry ID, sends it whole
with its tool results spliced in, and drops it (`OpDrop`) when it leaves the
active branch, so a `/tree` switch removes the abandoned branch; its records
fold to what `transcript.Convert` writes for the same bytes.

**Launch:** `Home()` (`$PI_CODING_AGENT_DIR`, else `~/.pi/agent`) and
`PrepareLaunch(cfg, dir, args)`: pi always runs with `--session <absolute
file>`, so Pi never resolves or forks one itself: none given is a new file
(`Expect`), `--session <path>` that file (in a session folder of Pi's
home), `--session <id prefix>` the checkout's one match (`Locate`),
`--continue` (`-c`) `Latest` or else a new file; the picker (`--resume`),
`--session-id`, `--fork`, `--no-session`, `--session-dir` and
`PI_CODING_AGENT_SESSION_DIR` are refused, and nothing after `--` is read
as an option (Pi 1.1's parser). A resumed session runs in the folder it ran
in, and `CheckSessionDir` refuses a `sessionDir` setting where pi runs.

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
each run of `/` as `-`); that the Entire CLI names it with every
non-alphanumeric character as `-`, so both names are scanned (each
followed by nothing or `-`: `/a/repo2`'s folder is not `/a/repo`'s) and a session
counts only when its header's `cwd` is inside the checkout; that a Worker's
header has `callingSessionId`; that a new session is the first new file
since the folder's files were noted (`streamcmd` notes them again just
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

**Launch:** `Home()` (the folder holding `.factory`:
`$FACTORY_HOME_OVERRIDE`, else `~`; given to droid absolute) and
`PrepareLaunch(cfg, dir, args)` (Commander's rules): none given is a new
session (`Expect`, noted again by `Launch.BeforeStart` just before droid
starts); `-r`/`--resume <id prefix>` and `resume <id prefix>` the
checkout's one match (`Locate`, its full ID given to droid, run in the
folder it ran in); `--resume --last` and `resume --last` `Latest`, given by
ID. The picker, `--fork`, `--cwd`, `-w`/`--worktree`, a session link,
`exec` and the subcommands with no session (Droid 1.1.0's, aliases and
hidden ones included) are refused.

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

- `entire stream <agent>` (`claude`, `pi`, `droid`): one launch loop for
  every agent. The agent's `PrepareLaunch` chooses the session from its
  arguments; the loop checks the credentials, runs the agent in the same
  terminal with its exit code while the agent's `Follow` streams, and
  closes `Follow`'s `end` when it exits. Status goes to a log of this run
  in `.entire/tmp/logs/` (`runLog`; the newest 10 runs' and running ones'
  are kept) while the agent runs, and a summary follows.
- `entire stream attach <agent>:<id>`: parses the reference (a bare ID, an
  unknown agent and a Claude subagent are refused), the agent's `Locate`,
  then its `Follow` with no end until Ctrl-C or SIGTERM, which leave the
  stream open.
- `entire stream list`: every agent's `List` merged newest first, as
  `<agent>:<id>`, printed with the stream state's marks (an agent's failure
  is reported and the others' rows still print); read only, without
  credentials.

Each agent is one row of `agents` (`agents.go`): its name, program, help
and how to open its sessions for a checkout (`Home`, `PrepareLaunch`,
`Locate`, `List`, `Follow`). Nothing else in `streamcmd` names an agent.

Its only flag is `--context NAME` (on each agent's command and `attach`);
everything else comes from the environment: the checkout is the git root of
the current folder, the agents and `entire` are run from `PATH`, each
agent's home comes from its package's `Home()`, and a local entire-api
target is `ENTIRE_STREAM_API` and `ENTIRE_STREAM_REPO_ID`.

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
| A new agent that writes a JSONL transcript the CLI has an adapter for (Cursor; Droid was one) | A new agent package next to `claude`: its folder naming and header (on `sessionfiles`), its `Follow` (on `trigger`), its arguments (`PrepareLaunch`), its adapter constructor, and `Transcript.RewritesInPlace` if the agent rewrites its session file rather than only appending (Droid and Cursor do) | One row in `streamcmd`'s `agents` |
| A new agent whose transcript the CLI can't adapt yet (Codex, OpenCode) | First an adapter in the CLI's `transcript` package (as `NewPiAdapter` was for Pi), then an agent package | Nothing here beyond the agent package |
| An agent driven over ACP | An agent package whose trigger is the ACP connection instead of file watching (a sibling of `FileWatch` in `trigger` if more than one agent needs it) | Nothing; it calls the same `Changed` / `Ended` |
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
