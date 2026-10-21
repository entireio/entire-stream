# Claude live stream to entire-api

Status: agreed design, not implemented yet. This is a new path, not an
extension of the ACP prototype (`internal/streamobserver`, `acp-debug-server`):
nothing here depends on it, and it can be deleted independently.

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
- `entire stream claude`: start the stream and run `claude` opted in, in the same
  terminal.
- Resume after network failures and process restarts without losing or
  duplicating anything.

Deferred (tracked, not forgotten):

| Item | Why deferred | How it comes back |
| --- | --- | --- |
| Redaction | Keep the first path small | `redact.JSONLBytes` per complete line in `sessionsource`, before `Feed`; later a CLI helper that applies repo settings. **Required before any non-local environment.** |
| `turn.start` / `turn.end` / `subagent.spawned` | They come from Claude-specific lines the adapter drops; needs a CLI library change | The adapter returns lifecycle markers next to records; new event kinds, format version bump |
| Heartbeat | Server has no seq-less liveness signal | Empty-batch heartbeat proposed by the server side; open sessions silent > 1 h drop out of the session list until then (still reachable by ID) |
| Images | Inline base64 would bloat records | Follow the CLI's image externalization |
| Other agents (Codex, Pi, ACP-driven) | One provider first | One new agent package next to `claude`; nothing else changes |

## Architecture

The layers, what each one hides, and where future additions go are described in
[the live stream architecture](../live-stream-architecture.md).

Dependencies point down only. No package imports a sibling or a package above it.

```text
                 streamcmd            wiring only: flags, builds and connects the rest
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
| `internal/claude` | Where Claude transcripts live, hooks, fsnotify, building the Claude adapter | HTTP, seq/ack, event shapes | `sessionsource`, `cli/transcript` (`NewClaudeAdapter`), `claudehooks`, `localfs`, `fsnotify` |
| `internal/entireapi` | Token and repo target from the `entire` CLI, caching | Everything else | stdlib (`os/exec`) |
| `internal/streamcmd` | `entire stream claude`, flags, wiring | Any internals | all of the above |

The agent package's only jobs are *where* the transcript is and *when* it
changed. Code it needs from `internal/streamobserver` (safe paths, directory
watch, hook receiver) is copied, not shared, so the two paths stay independent.

### Interfaces

```go
// livestream
type Event struct {
	Kind string          // "session.open", "records", "session.close"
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

func NewClient(cfg Config) *Client // Credentials, state file, limits, Report
func (c *Client) Open(ctx context.Context, sessionID string, src Source) (*Stream, error)
func (c *Client) Close()                          // stop every stream (as Stop), release the state lock
func (s *Stream) Flush(ctx context.Context) error // send all the source has now; wait for the acks
func (s *Stream) Stop()                           // stop sending; the stream stays open for a later resume
func (s *Stream) Done() <-chan struct{}           // closed once session.close is acked, the stream failed, or Stop
func (s *Stream) Status() Status                  // sent, acked, pending, last error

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
	Parent     *ParentLink               // subagents: parent session ID
}

type Session interface {
	Changed()                       // the transcript may have new content
	Ended(reason string)            // the agent session ended → session.close
	Flush(ctx context.Context) error // send what is readable now; wait for the acks
	Stop()                          // observer stopping; leave the stream open
}

type Options struct{ CLIVersion string } // session.open cliVersion: the entire-stream version

func NewStarter(c *livestream.Client, opts Options) *Starter
func (s *Starter) Start(ctx context.Context, t Transcript) (Session, error)

// claude
func Run(ctx context.Context, cfg Config, sessions *sessionsource.Starter) error
```

## Event sequence

The sequence is a pure function of the transcript, so any seq can be produced
again by re-reading the transcript:

1. seq 1: `session.open` `{agent: "Claude Code", cliVersion, cwd, parentSessionId?}`.
   Only stable values: no model, no branch (they change or arrive late).
2. Then one `records` event per complete transcript line whose adapter output is
   non-empty, in file order: `{records: [...]}`. Lines producing nothing take no seq.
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
`session.close`). `turn` is 0. `Ended("")` closes with reason `"ended"`; the first
reason wins.

`Source.Format()` is the event rules' version `sessionsource/1`
(`sessionsource.Format`) plus the `github.com/entireio/cli` module version this
binary was built with, from `runtime/debug.ReadBuildInfo`:
`sessionsource/1 cli@v0.11.6`, or with a `replace`
`sessionsource/1 cli@v0.11.6=>/path/to/cli` (so a binary built from another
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
  session. `Done` is closed when the stream ends for any reason; `Status().Err`
  says which: nil (session.close acked or `session_closed`), `ErrStopped`,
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

The first `401`, `wrong_cell` or `seq_gap` in a row is retried at once;
repeats back off like network errors, so a confused server is never hammered.
| `409 session_closed` | Stream finished; stop it |
| `409 stream_superseded` | Another stream owns the session; stop it with a message |
| `413 session_too_large` | Stop that stream with a message; the checkpoint stays the full record |
| other 4xx (`400 invalid_*`, `403`, `404`, `422`, `413 batch_too_large`) | Stop that stream with the server's error (a bug or a permission problem) |

### Stream state

`Config.StatePath`, `<checkout>/.entire/tmp/streaming.json` in the command.
`livestream` knows nothing about git: keeping the file out of git is the
caller's job (`.entire/tmp/` is ignored by the CLI's `.entire/.gitignore`; if a
repo lacks that rule, `streamcmd` adds `/.entire/tmp/` to git's local
`info/exclude`). An empty `StatePath` keeps the state in memory only.

```json
{
  "<sessionId>": {"streamId": "01J…", "lastSeq": 120, "lastAck": 118, "format": "sessionsource/1 cli@v0.11.6", "closed": false}
}
```

`closed` is set once the server has the session's `session.close` (acked, or
`409 session_closed`).

- Loaded by `NewClient`; its directory is created (0700) if missing. The whole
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

A new stream is a new ULID `streamId` (sorts after the old one, also when the
old one came from a clock that was ahead); its state entry replaces the old
one; it starts with
`session.open` at seq 1 and sends the whole transcript. The server replaces the
old stream's events.

## Credentials and routing (`entireapi`)

Shell out to the `entire` binary that dispatched `entire stream`, with the same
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
  stderr; `ErrRepoNotOnboarded` when `repo view --json` omits `repoId`/`apiUrl`
  or fails with "no repo matching"; any other failure is a `*CommandError`
  with the command and the last 4 KiB of stderr. stdout (where the token is) is
  never put in an error.
- Each run is bounded by 15 s under the caller's context (`WithTimeout`), stdout
  by 1 MiB. Concurrent callers share one run; a refresh during a run keeps that
  run's result out of the cache. Failures are not cached.

## Claude agent package

- Hooks (`SessionStart`, `UserPromptSubmit`, `Stop`, `StopFailure`, `SessionEnd`,
  `SubagentStart`, `SubagentStop`) and file notifications only call `Start`,
  `Changed` or `Ended`. Opt-in stays as today: only processes with
  `ENTIRE_STREAM` are streamed.
- Transcript: `<claude-home>/projects/<encoded checkout>/<sessionId>.jsonl`,
  opened with the existing no-symlink rules.
- Subagent: `<sessionId>/subagents/agent-<agentId>.jsonl` → its own session,
  `SessionID = <parentSessionId>:agent:<agentId>`, `Parent` set. Stored
  checkpoints key subagents by the launching `tool_use` id; that link
  (`subagent.spawned.toolCallId`) arrives with the deferred lifecycle markers.
- Adapter: `transcript.NewClaudeAdapter()`.

## `entire stream claude`

Starts the client and the Claude agent package, prints the session's live link,
then runs `claude` (remaining arguments passed through) with `ENTIRE_STREAM` set,
sharing the terminal. When `claude` exits it waits a bounded time for the final
events to be acked, then exits; unacked events are resent on the next run.

## Testing

Each package with fakes at its boundary:

- `livestream`: fake server (drops, duplicates, gaps, lower ack, `ack: 0`, every
  refusal above) and a fake `Source`; restart from a state file.
- `sessionsource`: real Claude transcript fixtures; `ResetTo(n)` equals reading
  straight through; folding the streamed records equals `transcript.Convert`;
  caps are deterministic; a shrunk transcript is detected.
- `claude`: fake hook events and files with a recording `Starter`.
- End to end: a real Claude session against a local entire-api with
  `LIVE_SESSIONS_ENABLED=true`, watched in the v2 viewer; kill and restart the
  observer mid-session; drop the network.

## Open items

- `github.com/entireio/cli` is used through a local `replace` to the unpushed
  branch `victor/export-jsonl-adapter`. Pin the first v0.11.7 nightly after it
  merges. Importing it raises the module's Go version to 1.27.3 (update
  `mise.toml` with it).
- The 32 MiB per-session server cap is a v0 guess; report real session sizes
  if they get close.
