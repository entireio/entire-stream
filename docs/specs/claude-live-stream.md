# Claude live stream to entire-api

Status: implemented (all phases of [the plan](claude-live-stream-plan.md);
`entire live claude` checked end to end with real Claude against a local
entire-api). Still open: the [open items](#open-items) below, Claude's
interactive TUI and permission prompts under `entire live claude` (a human
check), and [the follow-ups](../live-stream-followups.md). Usage is in the
README. This is the final implementation, with its own command (`entire live`,
binary `cmd/entire-live`), not an extension of the ACP prototype (`entire
stream`, `internal/streamcmd`, `internal/claudehooks`,
`internal/streamobserver`, `acp-debug-server`): neither imports the other
(`internal/archtest` checks it), and either can be deleted independently.

## Goal

Stream an ordinary Claude Code session (and its subagents) to entire-api's
live-session ingest, read-only, so entire.io shows it live. The content is the
agent's own transcript, converted with the CLI's transcript library, so the live
view folds exactly like checkpoints do.

References:

- Protocol: `docs/stream-protocol.md` on `soph/stream-protocol-spec` (28f8727).
- Server: entire-api `soph/live-session-stream` (+ `soph/live-session-snapshot-state`),
  `docs/live-sessions.md` there for the differences from the protocol draft.
- Library: `github.com/entireio/cli/transcript` (`Record`, `Folder`,
  `NewClaudeAdapter`).

## Scope

In:

- Claude Code sessions in the current checkout, discovered by hooks and native
  file notifications, and their subagent transcripts.
- `entire live claude`: start the stream and run `claude` opted in, in the same
  terminal.
- Resume after network failures and process restarts without losing or
  duplicating anything.

Deferred (tracked, not forgotten; the first four are in [the follow-ups](../live-stream-followups.md), with more found while building):

| Item | Why deferred | How it comes back |
| --- | --- | --- |
| Redaction | Keep the first path small | `redact.JSONLBytes` per complete line in `sessionsource`, before `Feed`; later a CLI helper that applies repo settings. **Required before any non-local environment.** |
| `turn.start` / `turn.end` | Postponed: the CLI library's turn markers are not settled | New event kinds from the records, format version bump; events keep `turn` 0 until then |
| Heartbeat | Server has no seq-less liveness signal | Empty-batch heartbeat proposed by the server side; open sessions silent > 1 h drop out of the session list until then (still reachable by ID) |
| Images | Inline base64 would bloat records | Follow the CLI's image externalization |
| Other agents (Codex, Pi, ACP-driven) | One provider first | One new agent package next to `claude`; nothing else changes |

## Architecture

The layers, what each one hides, and where future additions go are described in
[the live stream architecture](../live-stream-architecture.md).

Dependencies point down only. No package imports a sibling or a package above it.

```text
                  livecmd             wiring only: flags, builds and connects the rest
                /     |     \     \
           claude     |      \    entireapi
              \       |       \
             sessionsource     \
                    \           \
                     livestream ◀┘  entireapi satisfies livestream.Credentials (no import)
```

| Package | Owns | Must not know | Imports |
| --- | --- | --- | --- |
| `internal/livestream` | The protocol: seq, ack, send buffer, POSTs, retries, stream state file | Agents, transcripts, the CLI library, the `entire` binary | stdlib |
| `internal/sessionsource` | Reading a transcript with an adapter, the event sequence, `ResetTo`, size caps | Claude, hooks, fsnotify, HTTP | `livestream`, `cli/transcript` (`Record`) |
| `internal/claude` | Where Claude transcripts live, hooks, fsnotify, building the Claude adapter | Remote HTTP, seq/ack, event shapes | `sessionsource`, `cli/transcript` (`NewClaudeAdapter`), `localfs`, `fsnotify`; `net/http` only for the loopback hook receiver and `entire live hook`'s send to it |
| `internal/entireapi` | Token and repo target from the `entire` CLI, caching | Everything else | stdlib (`os/exec`) |
| `internal/livecmd` | `entire live` (`claude`, `hooks`, `hook`, `agent-help`), flags, wiring | Any internals | all of the above, `localfs` |

The agent package's only jobs are *where* the transcript is and *when* it
changed. Code it needs from `internal/streamobserver` (safe paths, directory
watch, hook receiver) and `internal/claudehooks` (the hook installer) is
copied, not shared, so the two paths stay independent; only
`internal/localfs` (rooted file helpers) is shared.

### Interfaces

```go
// livestream
type Event struct {
	Kind string          // "session.open", "records", "subagent.spawned", "session.close"
	Turn int             // 0 = none
	TS   time.Time
	Body json.RawMessage
}

// Source is a deterministic event sequence: event N is always the same
// content for the same transcript. The client numbers events (seq) itself.
type Source interface {
	ResetTo(seq int64) error              // the next event Next returns is `seq`
	Next() (Event, bool, error)        // false: nothing new yet
	Ready() <-chan struct{}            // signalled when Next may return more
	Format() string                    // event format version; a change starts a new stream
}

type Credentials interface {
	Token(ctx context.Context) (string, error)
	Target(ctx context.Context) (apiURL, repoID string, err error)
	RefreshToken(ctx context.Context) error
	RefreshTarget(ctx context.Context) error
}

type Config struct {
	Credentials Credentials
	StatePath   string       // stream state file; "" keeps it in memory
	Report      func(string) // status lines, serialized; nil discards them
	HTTPClient  *http.Client // nil: a clone of http.DefaultTransport, one HTTP/2 connection for all streams
	FlushDelay, MinBackoff, MaxBackoff time.Duration // 0: 250 ms, 250 ms, 10 s
}

func NewClient(cfg Config) *Client                // locks and loads StatePath at once
func (c *Client) Err() error                      // why the state could not be opened (ErrStateLocked); every Open then fails
func (c *Client) Open(ctx context.Context, sessionID string, src Source) (*Stream, error)
func (c *Client) Close()                          // stop every stream (as Stop), release the state lock
func (s *Stream) Flush(ctx context.Context) error // send all the source has now; wait for the acks; once Done, why it ended
func (s *Stream) Stop()                           // stop sending; the stream stays open for a later resume
func (s *Stream) Done() <-chan struct{}           // closed once session.close is acked, the stream failed, or Stop

// The source ends a stream: session.close is its last event, and the stream
// is finished once the server acks it.

// sessionsource
type Adapter interface{ Feed(chunk []byte) []transcript.Record }

type Transcript struct {
	SessionID  string
	Agent      string                    // session.open agent name, e.g. "Claude Code"
	CWD        string                    // session.open cwd: the checkout root
	NewAdapter func() Adapter            // a fresh adapter: ResetTo replays from line 1
	Open       func() (*os.File, error)  // read-only, from the start
	ParentSessionID string               // subagents: parent session ID; "" for a root
	Subagents  *SubagentNaming           // names launched subagents; nil: no subagent.spawned
}

// The agent-specific part of subagent.spawned. sessionsource finds launches
// itself: a tool result whose `agent.id` is set (transcript.ToolResult.Agent).
type SubagentNaming struct {
	ChildSessionID func(agentID string) string                            // the child stream's session ID; "" skips it
	Describe       func(toolName string, input json.RawMessage) (name, task string) // once per tool_use block, when first seen
}

type Session interface {
	Changed()                       // the transcript may have new content
	Ended()                         // the agent session ended → session.close {reason: "ended"}
	Flush(ctx context.Context) error // send what is readable now; wait for the acks
	Stop()                          // observer stopping; leave the stream open
}

type Options struct{ CLIVersion string } // session.open cliVersion: the installed entire CLI's version

func NewStarter(c *livestream.Client, opts Options) *Starter
func (s *Starter) Start(ctx context.Context, t Transcript) (Session, error)

// entireapi (satisfies livestream.Credentials without importing it)
func New(bin, contextName, repoDir string, opts ...Option) *Resolver // WithAPIURL, WithRepoID

// claude
const (
	AgentName = "Claude Code"
	Env       = "ENTIRE_LIVE" // the opt-in variable; the ACP observer's is ENTIRE_STREAM
	HookPath  = "/live-hook"  // the receiver's path in Env; the ACP observer uses /hook
)
type Starter interface { // *sessionsource.Starter satisfies it; tests use a fake
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}
type Config struct {
	Repo, ClaudeHome string    // absolute
	Ready  func(env string)    // the ENTIRE_LIVE value, once the receiver listens
	Report func(string)        // status lines, never content
	FinalFlush time.Duration   // bound for flushing ended sessions on cancel; 0 = 5 s
	HookState string           // receiver port + token and opted-in sessions not closed yet, kept across restarts
	Active func(n int)         // roots hooked in this run with no SessionEnd yet, on change
}
func Run(ctx context.Context, cfg Config, sessions Starter) error
func HandleHook(ctx context.Context, in io.Reader, endpoint string) error // `entire live hook`

// claude: the hook installer
const (
	SettingsPath = ".claude/settings.local.json"
	HookCommand  = "entire live hook" // one per hook event, timeout 2 s
)
func ResolveCheckout(ctx context.Context, cwd string) (*Checkout, error) // Checkout.Repo
func (c *Checkout) HooksInstalled(ctx context.Context) (bool, error)
func (c *Checkout) ChangeHooks(ctx context.Context, install bool) (changed bool, err error)
func (c *Checkout) EnsureExcluded(ctx context.Context, path, rule, comment string) error
```

## Event sequence

The sequence is a pure function of the transcript, so any seq can be produced
again by re-reading the transcript:

1. seq 1: `session.open` `{agent: "Claude Code", cliVersion, cwd, parentSessionId?}`.
   `cliVersion` is the installed entire CLI's version, the same value
   checkpoints record as `cli_version`: `ENTIRE_CLI_VERSION`, which the CLI's
   external-command dispatcher sets for plugins, else the first line of
   `entire version`, else `unknown` (reported). It is not the plugin's version.
   Only stable values: no model, no branch (they change or arrive late).
2. Then one `records` event per complete transcript line whose adapter output is
   non-empty, in file order: `{records: [...]}`. Lines producing nothing take no seq.
   When that line's records carry a subagent launch, one `subagent.spawned`
   event per launch follows its `records` event, in record order (below).
3. Last: `session.close` `{reason: "ended"}`, only when Claude's `SessionEnd`
   arrives. Stopping or crashing the observer never closes the stream.

A trailing partial line is never fed to the adapter (`Flush` is never called).
`ResetTo(n)` reopens the transcript at line 1 with a fresh adapter and discards
events until the next one is `n` (adapter keys are stable only when fed from
line 1). If the transcript ends before event `n`, `ResetTo` returns
`sessionsource.ErrTranscriptShrunk`. `Next` returns the same error when, at the
end of what it has read, the transcript is shorter than that or a different file
is at its path (truncated or replaced while streaming). It matches
`livestream.ErrSourceChanged`, so the stream starts a new one.

Event `ts` is the timestamp of the line's first record that has one, when it
parses as RFC 3339; else the read time (always for `session.open` and
`session.close`); a `subagent.spawned` event has its line's `ts`. `turn` is 0
for every event (turn events are postponed). `Ended()` closes with reason `"ended"`, the
only reason so far.

### `subagent.spawned`

On the parent's stream: `{childSessionId, toolCallId, name, task}`, all four
always present. The server stores the body as sent and keeps one per
`childSessionId`. It is produced only when `Transcript.Subagents` is set
(for Claude: root sessions), and found generically: a record whose tool
result carries an agent ID, an `OpResult` with `result.agent`, or a
`tool_use` block with an inline `result.agent` in `message`/`append`
content. `sessionsource` knows no tool names or input fields:

- `childSessionId` is `Subagents.ChildSessionID(agentId)`; when it is empty
  nothing is sent. For Claude it is `<parent>:agent:<agentId>`, the
  child stream's session ID.
- `toolCallId` is the launching `tool_use` block's ID (the result's
  `toolUseId`, or the message's last `tool_use` block when the result names
  none).
- `name` and `task` are `Subagents.Describe(toolName, input)` of that block,
  called once when the block is first seen, each cut to 4 KiB with the
  truncation marker. A result whose block was never seen (it shouldn't
  happen) gets empty ones. For Claude: `name` is `input.subagent_type`
  (else the tool's name), `task` is `input.description` (else the first line
  of `input.prompt`), at most 200 characters.
- At most one per tool call per stream: a restated result sends nothing
  more. The state is the last 1024 tool calls by ID, rebuilt from line 1 by
  `ResetTo`, and a reset that lands between a line's `records` event and its
  spawns resumes exactly there.

`Source.Format()` is the event rules' version `sessionsource/2`
(`sessionsource.Format`; 2 added `subagent.spawned`, so `sessionsource/1`
streams restart once) plus the `github.com/entireio/cli` module version this
binary was built with, from `runtime/debug.ReadBuildInfo`:
`sessionsource/2 cli@v0.11.6`, or with a `replace`
`sessionsource/2 cli@v0.11.6=>/path/to/cli` (so a binary built from another
local CLI checkout starts new streams too); `cli@unknown` without build
information. Any change to which events a transcript produces or to their
bodies (kinds, `session.open` fields, caps, markers) bumps `sessionsource.Format`.

### Size caps

A refused event blocks the stream for good, so content is capped
deterministically (same input → same output):

- Text, thinking, tool input strings and `result.output` longer than 256 KiB are
  cut on a rune boundary, with a visible marker
  (`[entire-stream: truncated N of M bytes]`).
- A record still over 1 MiB has its content replaced by one text block (and its
  `result.output` by a string) saying `[entire-stream: N bytes omitted, over the
  live stream's record size limit]`. While an event is over 2 MiB, its largest
  record not yet replaced gets the same placeholder (`event size limit`).
- A record no cap applies to is encoded as the adapter returned it, so folding
  stays byte-identical to `transcript.Convert`; a capped record's re-encoded
  blocks have sorted keys.

## Protocol client (`livestream`)

Endpoint: `POST {apiUrl}/api/v0/repos/{repoId}/stream/sessions/{sessionId}/streams/{streamId}/events`,
`Authorization: Bearer <token>`, one HTTP/2 connection for all streams.

Sending:

- Events are pulled from the source into a send buffer and numbered `lastSeq+1…`.
- Flush 250 ms after the first unsent event, or immediately once ~1 MiB is
  buffered. One POST in flight per stream, so order is kept.
- A flush is split into POSTs of at most 500 events and 3 MiB; it repeats until
  the buffer is empty.
- The buffer holds only unacked events of the running process. It is a cache:
  dropping it is always safe because the source can produce them again.
  It takes from the source only up to ~1 MiB or 500 events, so memory stays
  bounded during an outage; the rest waits in the source. An event too big
  for a 3 MiB POST goes alone (the server decides).
- Event `ts` is RFC 3339 in UTC with milliseconds; a zero `TS` is sent as the
  time the client took the event.
- `Open`'s context bounds only the opening; a stream runs until `Stop`, its
  end, or the client's failure. A client has at most one open stream per
  session. `Done` is closed when the stream ends for any reason; `Flush` then
  returns which: nil (session.close acked or `session_closed`), `ErrStopped`,
  `ErrUnauthorized`, a `*ServerError` refusal, or a source error (`Next` or
  `ResetTo` failing), which stops the stream. A source error matching
  `ErrSourceChanged` (e.g. a shrunk transcript) does not stop it: it starts a
  new stream (see below), reported through `Config.Report`.

Responses:

| Response | Action |
| --- | --- |
| `200 {ack}` | `lastAck = ack`, drop acked events, persist state; an ack below the POST's last seq (or above what was sent) is handled like `seq_gap` |
| network error, 5xx, 429 | Retry with backoff (250 ms → 10 s), keep going; shown in status. `Token`/`Target` errors are retried the same way |
| `401` | `RefreshToken`, retry once; a second 401 in a row stops the client and all its streams (`ErrUnauthorized`, login needed) |
| `409 wrong_cell` | `RefreshTarget`, retry |
| `409 seq_gap {ack}` (incl. `ack: 0`) | `lastSeq = ack`, drop buffer, `ResetTo(ack+1)`, resend |
| `409 session_closed` | Stream finished, when the server's ack covers this run's `session.close`; else (an earlier run's close was stored but its ack lost, and the session was resumed) a new stream, reported |
| `409 stream_superseded` | Another stream owns the session; stop it with a message |
| `413 session_too_large` | Stop that stream with a message; the checkpoint stays the full record |
| other 4xx (`400 invalid_*`, `403`, `404`, `422`, `413 batch_too_large`) | Stop that stream with the server's error (a bug or a permission problem) |

The first `401`, `wrong_cell` or `seq_gap` in a row is retried at once;
repeats back off like network errors, so a confused server is never hammered.

Response bodies, as checked against entire-api (`soph/live-session-snapshot-state`,
phase 4): `200` is `{"ack": n}`; `409 seq_gap` and `409 session_closed` are
`{"ack": n, "code": "...", "error": "..."}`; every other refusal is
`{"error": "<message>", "code": "<code>"}` (`401` and huma's own validation
`422` have no `code`: `{"error": "authentication required"}`,
`{"error": "validation failed"}`). The client reads `ack` and `code`, and uses
`error` as the message. A `422` comes from the path patterns too: a session ID
must match `[A-Za-z0-9._:-]{1,128}` (Claude's UUIDs and
`<uuid>:agent:<agentId>` do) and a stream ID must be a ULID.

### Stream state

`Config.StatePath`, `<checkout>/.entire/tmp/streaming.json` in the command.
`livestream` knows nothing about git: keeping the file out of git is the
caller's job (`.entire/tmp/` is ignored by the CLI's `.entire/.gitignore`; if a
repo lacks that rule, `livecmd` adds `/.entire/tmp/` to git's local
`info/exclude`). An empty `StatePath` keeps the state in memory only.

```json
{
  "<sessionId>": {"streamId": "01J…", "lastSeq": 120, "lastAck": 118, "format": "sessionsource/2 cli@v0.11.6", "closed": false}
}
```

`closed` is set once the server has the session's `session.close` (acked, or
`409 session_closed`).

- Loaded by `NewClient`; its directory is created (0700) if missing. The
  directory, the file and its lock are never used through a symbolic link:
  a link there (e.g. committed to a cloned checkout) fails `NewClient`
  (`Client.Err`), so nothing is written outside the checkout. The whole
  file is rewritten (0600, temporary file + atomic rename, serialized across the
  client's streams) when a stream starts and whenever its ack changes. It is
  not fsynced: a kill leaves the old or the new file; after a power loss it may
  read as corrupt, which only starts new streams.
- Unreadable or corrupt (or an invalid entry): reported as a warning and
  treated as empty; the next write replaces it. A failed write is reported once
  and streaming goes on (a restart would start new streams).
- `NewClient` holds `streaming.json.lock` (`flock`, released by `Client.Close`
  or the process's exit) for the client's lifetime; when another observer on
  the same checkout holds it, every `Open` fails with `ErrStateLocked`, naming
  the lock file. On systems without `flock` in the standard library (Windows),
  the lock is not enforced.
- Subagents have their own entries.

### Resume and new streams

| Situation | Action |
| --- | --- |
| Restart, state found, same format | Same `streamId`; `lastSeq = lastAck`; `ResetTo(lastAck+1)`; the first response gives the server's real ack |
| Server ack lower than ours | Same `streamId`; `ResetTo(ack+1)` |
| No state for the session | New stream |
| Format version differs (CLI library or our rules changed) | New stream |
| Transcript shorter than `lastAck` events (truncated or replaced): `ResetTo` or `Next` returns `ErrSourceChanged` | New stream, reported |
| `SessionStart` for a session whose stream was closed (Claude resume) | New stream |
| `409 session_closed` before this run's `session.close` (the close's ack was lost, then Claude resumed) | New stream, reported |

A new stream is a new ULID `streamId` (sorts after the old one, also when the
old one came from a clock that was ahead); its state entry replaces the old
one; it starts with
`session.open` at seq 1 and sends the whole transcript. The server replaces the
old stream's events.

## Credentials and routing (`entireapi`)

Shell out to the `entire` binary that dispatched `entire live`, with the same
`--context`:

- `entire auth token` → bearer token (cached; refreshed on 401).
- `entire repo view --json` in the checkout → `repoId`, `apiUrl` (cached;
  refreshed on `409 wrong_cell`). Missing fields mean the repo isn't onboarded:
  fail with that message. Only GitHub-hosted `origin` remotes resolve.
- Local development overrides: `--api URL` replaces `apiUrl`
  (`http://localhost:8082`, `entireapi.WithAPIURL`) and `--repo-id ULID`
  replaces `repoId` (`entireapi.WithRepoID`; must be 26 Crockford base32
  characters, else `Target` fails). With only one set, `repo view --json` still
  supplies the other. With both set, `repo view` is never run (a local core
  whose `repo view` can't resolve the checkout doesn't block streaming) and
  `RefreshTarget` keeps them.

Details:

- `--context NAME` is the CLI's global flag and goes before the subcommand:
  `entire --context NAME auth token`. `--insecure-http-auth` is not passed; a
  login on a plain-HTTP core must be fixed on the `entire` side.
- `apiUrl` is trimmed of trailing slashes and must be an `http(s)` URL.
- Errors: `ErrNotLoggedIn` when `auth token` fails with "Not logged in" on
  stderr (it names the login command, with `--context` when one was given);
  `ErrRepoNotOnboarded` when `repo view --json` omits `repoId`/`apiUrl` or
  fails with "no repo matching" (it says only a GitHub origin resolves and how
  to onboard it); any other failure is a `*CommandError` with the command and
  the last 4 KiB of stderr. stdout (where the token is) is never put in an
  error.
- Each run is bounded by 15 s under the caller's context, stdout
  by 1 MiB. Concurrent callers share one run; a refresh during a run keeps that
  run's result out of the cache. Failures are not cached.

## Claude agent package

> **Being replaced** by the hook-free shape in [`entire live`: hook-free command
> shape](live-command.md): `entire live claude` launches Claude with
> `--session-id`, `entire live attach claude:<id>` follows an open session, and
> hooks, `ENTIRE_LIVE` and the loopback receiver go away. This section describes
> what is implemented today.

- Hooks (`SessionStart`, `UserPromptSubmit`, `Stop`, `StopFailure`, `SessionEnd`,
  `SubagentStart`, `SubagentStop`) and file notifications only call `Start`,
  `Changed`, `Ended` or `Stop`. Opt-in: only processes with `ENTIRE_LIVE`
  are streamed.
- Sessions may run in the checkout root or any directory inside it (Claude
  started in a subfolder). Claude keys its project directory on its launch
  directory, so the transcript is
  `<claude-home>/projects/<encoded launch directory>/<sessionId>.jsonl`
  (every non-ASCII-alphanumeric as `-`), opened with the existing no-symlink
  rules. The launch directory is the hook's `cwd`, absolute and, after
  cleaning, inside the checkout root (as configured or with links resolved;
  `..` never escapes it); for a session not opted in yet, a parent of it up to
  the root also qualifies (Claude may have changed directory since its
  launch). The hook's `transcript_path` must equal the derived path: it is
  only compared, never opened, and no read is rooted at its parent. Once
  opted in, a session's later hooks must name the same store.
- Every project store with an opted-in session is watched (with its
  sessions' `subagents/` directories), with the same no-symlink rules; the
  checkout root's always is. At most 32 project stores are watched at once
  (`maxProjectStores`, the root's included; stores no tracked session uses
  are dropped to make room, ended sessions forgotten first): past that, a
  session in another directory is refused, reported once. A store that is a
  symbolic link, or can't be watched, is refused and reported; the observer
  keeps running.
- Subagent: `<sessionId>/subagents/agent-<agentId>.jsonl` → its own session,
  `SessionID = <parentSessionId>:agent:<agentId>`, `ParentSessionID` set. Stored
  checkpoints key subagents by the launching `tool_use` id; the root's stream
  links the two with `subagent.spawned` (`toolCallId`, `childSessionId`):
  a root's `Transcript.Subagents` names children with the same
  `<parent>:agent:<agentId>` and describes Claude's `Agent` input (above).
  A subagent's own transcript gets none.
- Adapter: `transcript.NewClaudeAdapter()`; `Agent` is `"Claude Code"`
  (`claude.AgentName`), `CWD` the checkout root.

The safe paths, directory watch and hook receiver are copied from
`internal/streamobserver` (`store.go`, `watch.go`, `transport.go`, `hook.go`,
`subagents.go`), not imported.

Hook receiver and opt-in:

- `Run` listens on `127.0.0.1:PORT` with a random 32-byte token and hands
  `http://127.0.0.1:PORT/live-hook#TOKEN` to `Config.Ready`; that is the
  `ENTIRE_LIVE` value. It is not the ACP observer's `ENTIRE_STREAM`, so with
  both paths' hooks installed in one checkout each hook command posts only
  to its own observer (Entire's external-command dispatcher forwards both:
  it forwards `ENTIRE_*`). The path `/live-hook` (`claude.HookPath`) also
  differs from the ACP observer's `/hook`: `entire live hook` sends to
  `claude.HandleHook` only for a `/live-hook` value. `claude.HandleHook` is the
  `entire live hook` callback: without `ENTIRE_LIVE` it returns without reading stdin;
  otherwise it posts only the session's identity (checkout, session ID,
  transcript path, event, agent ID and transcript path; at most 16 KiB, never
  the prompt or messages) to a literal loopback address, within 150 ms. A
  subagent's `StopFailure` is sent as `SubagentStop`; a subagent's other
  common hooks are dropped so they never end or reopen the parent.
- Refused, and reported once each: no or a wrong token, a browser `Origin`,
  or an invalid event (one report for these); a root session's `cwd` outside
  the checkout (reported once per directory: "Refused a hook from <cwd>:
  outside the checkout <root> this observer streams; start Claude inside the
  checkout"; subagent hooks may carry a worktree `cwd`, and their parent
  transcript must be an opted-in root's store file); an invalid session or
  agent ID, a transcript path that is not the store file of its launch
  directory, a symlinked or non-regular transcript.
- Restarts (`Config.HookState`, `<checkout>/.entire/tmp/claude-hooks.json` in
  the command: `{"port", "token", "sessions": [...], "dirs": {...},
  "ended": [...]}`, 0600,
  atomic write, directory 0700, never through a symbolic link): a Claude
  process keeps the `ENTIRE_LIVE` value it was
  started with, so a restarted observer reuses the saved token and listens on
  the saved port first. If that port is taken it listens on a new one (same
  token) and reports that Claude sessions started before the restart can't
  deliver their hooks (their transcripts still stream from file writes, but
  their end isn't seen). An unreadable or invalid file is reported and
  replaced. The file also lists the opted-in root sessions whose stream isn't
  closed yet, in opt-in order (at most 64, the earliest dropped first), and
  in `dirs` each one's launch directory (missing: the checkout root;
  validated on load like a hook's `cwd`, must be a clean absolute path, or
  the session is dropped): on start they are opted in again, from their
  launch directory's store, and started at once, so writes made while no
  observer ran are sent (resumed from the stream state) and later writes
  stream before any new hook arrives. A session Claude ended stays listed,
  marked in `ended`, until a `Flush` after its `Ended` succeeds (its
  `session.close` is acked); a restart before that (e.g. the server was down
  during the final flush) starts it and calls `Ended` at once, so its tail
  and `session.close` are sent. Its subagents are not restored. When 64 roots are tracked, ended
  ones are forgotten first, then the earliest restored root that has had no
  hook in this run (its Claude most likely exited while no observer ran; its
  stream stays open).
- A session is opted in by its first accepted hook, of any kind (the observer
  may start mid-session). It is started, once, as soon as its transcript
  exists: at that hook, or when the file appears. Transcripts no hook named
  are never read.

When:

- Hooks and file writes of a started session call `Changed` 250 ms after the
  first of a burst; a pending `Changed` is not pushed back by later ones.
  There is no polling: idle sessions have no timers and no reads (the only
  file access outside sessionsource is an `lstat` when a hook or write names a
  session not started yet).
- `SessionEnd` calls `Ended()` once the transcript has been quiet for
  750 ms (Claude may flush after the hook), at most 5 s after the hook. A
  `SessionStart` before then cancels it. Other hooks of an ended session are
  ignored.
- `SessionStart` of an ended session (Claude resume) starts it again;
  livestream decides between resuming and a new stream. The ended session is
  stopped once its replacement started. A failed `Start` (e.g. the previous
  `session.close` not acked yet: "already open") is reported once and retried
  at the session's next hook or write.
- Subagents of an opted-in root are found by watching its `subagents/`
  directory (listed when the root is opted in or started again, and on
  directory-level notifications) and by `SubagentStart`/`SubagentStop`.
  When the root ends, its subagents whose `SubagentStop` was seen are ended;
  the others are stopped (their end is unknown, so their streams stay open;
  reported) and the directory is no longer watched. On a resume, ended
  subagents stay ended unless a `SubagentStart` names them; stopped ones are
  started again.
- At most 64 root sessions (ended ones are forgotten to make room) and 256
  subagents are tracked; past that, new ones are refused with a report.
- When `Run`'s context ends, the receiver stops accepting hooks and those it
  already accepted (answered 202) are applied first, so a `SessionEnd`
  Claude sent just before exiting still ends its session. Then sessions
  Claude ended (`SessionEnd` received,
  settled or still settling; their subagents as when the root ends) are
  ended now if they aren't yet, then flushed concurrently under a fresh
  context bounded by `Config.FinalFlush` (default 5 s), so their
  `session.close` is sent and acked. Then every started session is stopped.
  A session without a `SessionEnd` is only stopped, never ended (its stream
  stays open for a resume). `Run` returns nil by the end of that bound, even
  if a flush doesn't; what was not acked by then is reported, and that
  stream stays open.

## `entire live claude`

`entire live claude [flags] [-- claude-args...]`:

1. Resolves the checkout (`--cwd`), the Claude home (`--claude-config-dir`,
   `CLAUDE_CONFIG_DIR`, `~/.claude`) and, unless `--no-launch`, `claude`
   (`--claude BIN`, default `claude` on `PATH`).
2. Installs the hooks (`claude.Checkout.ChangeHooks`: `entire live hook` for
   `SessionStart`, `UserPromptSubmit`, `Stop`, `StopFailure`, `SessionEnd`,
   `SubagentStart` and `SubagentStop` in `.claude/settings.local.json`, kept
   out of git through `info/exclude`) after first-use consent: a prompt on a
   terminal, else `--install-hooks` (which also refreshes them). `entire live
   hooks install|uninstall` does the same on its own. Only the exact `entire
   live hook` entries are added or removed: the ACP prototype's (`entire
   stream hook`) and any other hooks in the file are kept.
3. Creates `.entire/tmp/` (0700) and refuses to go on when `.entire` or
   `.entire/tmp` is a symbolic link (a cloned checkout could commit one to
   make the stream state, hook state or status log land outside it). Keeps
   `.entire/tmp/` out of git: nothing when git already ignores
   `.entire/tmp/streaming.json` (the CLI's `.entire/.gitignore` has `tmp/`),
   else `/.entire/tmp/` is added to git's `info/exclude`.
4. Builds `entireapi.New(--entire, --context, checkout, --api/--repo-id)` and
   gets the token and the target once: not logged in or a repo that isn't
   onboarded fails before Claude starts; other failures are reported and
   retried by the client.
5. `livestream.NewClient` with `<checkout>/.entire/tmp/streaming.json`; when
   another observer holds its lock (`Client.Err`, `ErrStateLocked`) it fails
   before touching the hook state, saying to stop that one first. One
   observer per checkout: a second Claude in the same checkout uses
   `--no-launch`'s export.
6. Runs `claude.Run` (hook state `<checkout>/.entire/tmp/claude-hooks.json`,
   the default `FinalFlush`, 5 s) and, once it is ready, `claude` with the
   remaining arguments, the inherited stdin/stdout/stderr and environment plus
   `ENTIRE_LIVE`.

Status lines are prefixed `entire live: ` and never carry content or the
token: the target, each session's live link the first time it starts
(`--viewer URL` with the session ID, else the API's viewer stream URL),
retries and refusals. They never land in Claude's terminal UI: they go to
stderr only before `claude` starts (the target and the log's path) and
after it exits; while it runs they are appended, timestamped, to
`<checkout>/.entire/tmp/stream.log` (0600, never through a symbolic link:
one there fails the command before `claude` starts; past 1 MiB it moves to
`stream.log.1` and a new one starts). After `claude` exits the command
prints a summary on stderr: each session streamed in this run, closed or
open with its acked events (from the stream state), the lines logged while
`claude` ran that mean streaming stopped (a stream stopped by the server, a
login refused, a session that couldn't start, the observer failing), and
the log's path. `--no-launch` prints everything to stderr. While `claude` runs, Ctrl-C is left to it (the terminal
delivers it to `claude`; the command ignores it) and SIGTERM/SIGHUP are
forwarded. When `claude` exits the command waits up to 2 s for the sessions
hooked in this run to have their `SessionEnd` (the current `Config.Active`
count reaching 0; a 0 reported before they became active doesn't count),
and reports when it doesn't arrive,
cancels `claude.Run` (which flushes the ended sessions' last events and
`session.close` within `FinalFlush`), closes the client and exits with
`claude`'s exit code (128+N when a signal killed it). Unacked events are
resent on the next run.

`--no-launch` runs only the observer and prints the `export ENTIRE_LIVE=…`
line until Ctrl-C (the streams stay open). It is how an observer is
restarted for a Claude that keeps running: thanks to the hook state it
listens on the same endpoint, so that Claude's later hooks, `SessionEnd`
included, arrive.

## Testing

Each package with fakes at its boundary:

- `livestream`: fake server (drops, duplicates, gaps, lower ack, `ack: 0`, every
  refusal above) and a fake `Source`; restart from a state file.
- `sessionsource`: real Claude transcript fixtures; `ResetTo(n)` equals reading
  straight through; folding the streamed records equals `transcript.Convert`;
  caps are deterministic; a shrunk transcript is detected; a synthetic
  Claude-shaped fixture with `Agent` calls gives `records` then
  `subagent.spawned` with the exact body, every `ResetTo(n)` included, once
  per tool call, and none with a nil `Subagents`.
- `claude`: fake hook events and files with a recording `Starter`.
- Real server (phase 4): `tools/live-stream-replay` replays a transcript file
  through `sessionsource`, `livestream` and `entireapi` to a local entire-api,
  and `--check` compares the session's snapshot with the transcript (below).
  The runbook is in [the plan](claude-live-stream-plan.md#phase-4-runbook).
- End to end: a real Claude session against a local entire-api with
  `LIVE_SESSIONS_ENABLED=true`, watched in the v2 viewer; kill and restart the
  observer mid-session; drop the network.

### When a snapshot matches a transcript

The viewer stream's first frame, `snapshot`, carries the session's messages as
entire-api renders them (`TranscriptMessage` plus `position`), not compact
lines, so "the snapshot matches `transcript.Convert`" means, for the complete
lines of the transcript file (`live-stream-replay --check`):

1. Folding the Claude adapter's records, fed one line at a time, equals
   `transcript.Convert` byte for byte (the reference).
2. Every snapshot message ID is a fold key (the record ID: the assistant's
   message ID, `@L<line>` for a user line) of a Convert line; no ID appears
   twice; and its `position` is that key's index in creation order, so order
   and gaps are checked too. A Convert line may be missing only when the
   server renders it as nothing because it has no text and no tool calls (seen
   for a user line whose only text was a system reminder the adapter strips);
   any other missing line fails the check.
3. Each message's `role` equals the line's type; its `content` equals the
   line's text blocks, ignoring whitespace and IDE context tags; its tool calls
   equal the line's `tool_use` blocks in order: `id`, `name`, `input` (as JSON),
   and the result (`success` renders as type `text`, `error` as `error`, with
   the same output).
4. `session.messageCount` equals the number of fold keys (it counts messages
   created, rendered or not), and the session is `closed` with `ended`
   (unless the session is expected to be open).

## Open items

The CLI pin is also in [the follow-ups](../live-stream-followups.md).

- `github.com/entireio/cli` is pinned to the pushed, unmerged branch
  `victor/export-jsonl-adapter` by its pseudo-version (commit `6238ba530`: the
  adapter export plus `result.agent.id` and by-id tool results). Pin the
  first v0.11.7 nightly after it merges. Importing it raises the module's Go
  version to 1.27.3 (update `mise.toml` with it).
- The 32 MiB per-session server cap is a v0 guess; report real session sizes
  if they get close. Seen so far (phase 7): the end-to-end sessions'
  transcripts were 0.2-0.4 MiB, and the largest of 303 local Claude
  transcripts on the developer's machine is 15.3 MiB (the streamed records
  are smaller than the transcript: the adapter drops Claude's metadata, and
  Claude itself keeps a tool result's transcript copy at 150 000 bytes of
  stdout and a 2 KiB preview, persisting larger outputs to a file).
